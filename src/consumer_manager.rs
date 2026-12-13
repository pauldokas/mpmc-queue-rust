//! Consumer registry (`L2`), lock-free RCU snapshots (ADR-0006), and shared
//! queue coordination core (`QueueCore`).
//!
//! `ConsumerManager` maintains authoritative consumer/group maps under `L2`
//! (`L2RwLock`) while publishing immutable snapshots via `arc_swap` so enqueue
//! hot paths (`notify_consumers_of_new_data`) read active readiness targets
//! without acquiring any lock.
//!
//! All removal and inactivity eviction paths (`remove_consumer`,
//! `remove_group`, `close_group`, `clean_inactive`) follow ADR-0003's
//! **non-widening rule**: they acquire `L0 -> L2 (-> L3 / L4)` and **never**
//! acquire `L1` (`QueueSpine`).

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant, SystemTime};

use arc_swap::{ArcSwap, ArcSwapOption};
use uuid::Uuid;

use crate::chunk::{ChunkNode, ChunkRemovalInfo, ChunkedList};
use crate::consumer::{Consumer, ConsumerInner, DequeueRecord};
use crate::consumer_group::{ConsumerGroup, ConsumerGroupInner};
use crate::error::{QueueError, Result};
use crate::memory::MemoryTracker;
use crate::readiness::{
    CapacityState, DequeueMetricsSink, DoneHandle, ExpirationPublication, run_lifecycle_barrier,
};
use crate::sync_order::{
    CachePadded, L0Mutex, L1RwLock, L2RwLock, LockLevel, assert_lock_held, assert_lock_not_held,
};

/// Monotonic per-process queue identity counter used to bind checkpoints
/// (`ConsumerCursor`) to the exact queue instance that issued them.
static NEXT_QUEUE_ID: AtomicU64 = AtomicU64::new(1);

#[inline]
pub(crate) fn next_queue_id() -> u64 {
    NEXT_QUEUE_ID.fetch_add(1, Ordering::Relaxed)
}

/// Statistics snapshot for a single consumer.
#[derive(Debug, Clone)]
pub struct ConsumerStats {
    /// Unique string identifier (UUIDv4) of the consumer.
    pub id: String,
    /// Owning consumer group name, or `None` for an independent broadcast consumer.
    pub group_name: Option<String>,
    /// Wall-clock timestamp of the consumer's most recent read (or registration time).
    pub last_read_time: SystemTime,
    /// Estimated number of unread items currently remaining for this consumer.
    pub unread_count: usize,
    /// Number of entries currently stored in the consumer's bounded dequeue history ring.
    pub history_len: usize,
    /// Total number of items delivered to this consumer since registration.
    pub total_items_read: i64,
    /// Whether this consumer has been closed.
    pub closed: bool,
}

/// Statistics snapshot for a consumer group.
#[derive(Debug, Clone)]
pub struct ConsumerGroupStats {
    /// Unique name of the consumer group.
    pub name: String,
    /// Number of live member consumers currently attached to the group.
    pub member_count: usize,
    /// Estimated number of unread items currently remaining on the shared group cursor.
    pub unread_count: usize,
    /// Whether this consumer group has been closed.
    pub closed: bool,
}

/// Spine state protected by `L1` (`QueueCore::spine`).
pub(crate) struct QueueSpine<T> {
    pub(crate) data: ChunkedList<T>,
    pub(crate) ttl: Duration,
    pub(crate) expiration_enabled: bool,
    pub(crate) capacity: CapacityState,
}

/// Shared internal state coordinating `Queue`, `ConsumerManager`, `Consumer`,
/// and `ConsumerGroup` without reference cycles.
///
/// Ownership graph (strictly acyclic):
/// - `Queue<T>` holds `Arc<QueueGuard<T>>` -> `Arc<QueueInner<T>>` -> `Arc<QueueCore<T>>`.
/// - `QueueCore<T>` owns `ConsumerManager<T>` which holds `Arc<ConsumerInner<T>>`
///   and `Arc<ConsumerGroupInner<T>>`.
/// - `ConsumerInner<T>`, `ConsumerGroupInner<T>`, and `ConsumerManager<T>` hold
///   only `Weak<QueueCore<T>>` back-references.
pub(crate) struct QueueCore<T> {
    pub(crate) id: u64,
    pub(crate) name: String,
    pub(crate) max_consumer_history: usize,
    /// `L0`: serializes registration, removal, inactivity eviction, shutdown,
    /// and complete two-phase expiration waves; also owns the reusable
    /// expiration removal scratch buffer for zero steady-state allocations.
    pub(crate) cleanup_publication_mutex: CachePadded<L0Mutex<Vec<ChunkRemovalInfo<T>>>>,
    pub(crate) spine: CachePadded<L1RwLock<QueueSpine<T>>>,
    pub(crate) consumer_manager: ConsumerManager<T>,
    pub(crate) total_items: Arc<CachePadded<AtomicI64>>,
    pub(crate) reclamation_epoch: CachePadded<AtomicU64>,
    pub(crate) shutdown_initiated: CachePadded<AtomicBool>,
    pub(crate) closed: CachePadded<AtomicBool>,
    pub(crate) done: DoneHandle,
    pub(crate) metrics: Arc<dyn DequeueMetricsSink>,
}

impl<T> QueueCore<T>
where
    T: Clone + Send + Sync + 'static,
{
    /// Constructs a new `Arc<QueueCore<T>>` with a properly wired `Weak` back-link
    /// inside `ConsumerManager`.
    pub(crate) fn new(
        name: String,
        ttl: Duration,
        expiration_enabled: bool,
        max_consumer_history: usize,
        memory_tracker: Arc<MemoryTracker>,
        metrics: Arc<dyn DequeueMetricsSink>,
    ) -> Arc<Self> {
        let data = ChunkedList::new(memory_tracker);
        let total_items = data.total_items_counter();
        let id = next_queue_id();

        Arc::new_cyclic(|weak_core| Self {
            id,
            name,
            max_consumer_history,
            cleanup_publication_mutex: CachePadded::new(L0Mutex::new(Vec::new())),
            spine: CachePadded::new(L1RwLock::new(QueueSpine {
                data,
                ttl,
                expiration_enabled,
                capacity: CapacityState::new(),
            })),
            consumer_manager: ConsumerManager::new(weak_core.clone(), id),
            total_items,
            reclamation_epoch: CachePadded::new(AtomicU64::new(0)),
            shutdown_initiated: CachePadded::new(AtomicBool::new(false)),
            closed: CachePadded::new(AtomicBool::new(false)),
            done: DoneHandle::new(),
            metrics,
        })
    }

    #[inline]
    pub(crate) fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    #[inline]
    pub(crate) fn is_shutdown_initiated(&self) -> bool {
        self.shutdown_initiated.load(Ordering::Acquire)
    }

    #[inline]
    pub(crate) fn current_reclamation_epoch(&self) -> u64 {
        self.reclamation_epoch.load(Ordering::Acquire)
    }

    /// Lock-free backlog check from `(chunk, index)` used by Dekker
    /// clear-then-recheck readiness reconciliation.
    #[inline]
    pub(crate) fn has_data_from(&self, chunk: Option<&Arc<ChunkNode<T>>>, index: usize) -> bool {
        crate::chunk::has_backlog_from(&self.total_items, chunk, index)
    }

    /// Lock-free enqueue readiness publication using the RCU readiness target
    /// snapshot (`ArcSwapOption` single-load `None` fast path when empty).
    pub(crate) fn notify_consumers_of_new_data(&self) {
        self.consumer_manager.publish_backlog_gain();
    }

    /// Registers a new independent broadcast consumer under `L0 -> L1 (R) -> L2 (W)`.
    pub(crate) fn add_consumer(self: &Arc<Self>) -> Result<Consumer<T>> {
        let _l0 = self.cleanup_publication_mutex.lock();
        if self.is_shutdown_initiated() || self.is_closed() {
            return Err(QueueError::queue_closed("add_consumer"));
        }

        let spine = self.spine.read();
        let initial_chunk = spine.data.first_chunk();
        let has_data = !spine.data.is_empty();
        let epoch = self.current_reclamation_epoch();

        let consumer = self.consumer_manager.add_independent_consumer_under_locks(
            self,
            initial_chunk,
            has_data,
            epoch,
        );

        drop(spine);
        Ok(consumer)
    }

    /// Registers a new competing consumer group under `L0 -> L1 (R) -> L2 (W)`.
    pub(crate) fn add_consumer_group(self: &Arc<Self>, name: String) -> Result<ConsumerGroup<T>> {
        if name.trim().is_empty() {
            return Err(QueueError::other("consumer group name cannot be empty"));
        }

        let _l0 = self.cleanup_publication_mutex.lock();
        if self.is_shutdown_initiated() || self.is_closed() {
            return Err(QueueError::queue_closed("add_consumer_group"));
        }

        let spine = self.spine.read();
        let initial_chunk = spine.data.first_chunk();
        let has_data = !spine.data.is_empty();
        let epoch = self.current_reclamation_epoch();

        let result = self.consumer_manager.add_group_under_locks(
            self,
            name,
            initial_chunk,
            has_data,
            epoch,
        );

        drop(spine);
        result
    }

    /// Adds a member consumer to an existing registered group under
    /// `L0 -> L2 (W) -> L3`. Does not require `L1`.
    pub(crate) fn add_group_member(
        self: &Arc<Self>,
        group: &Arc<ConsumerGroupInner<T>>,
    ) -> Result<Consumer<T>> {
        let _l0 = self.cleanup_publication_mutex.lock();
        if self.is_shutdown_initiated() || self.is_closed() {
            return Err(QueueError::queue_closed("add_group_member"));
        }
        self.consumer_manager.add_group_member_under_l0(self, group)
    }

    /// Removes a consumer by ID without acquiring `L1` (`L0 -> L2 -> L3/L4`).
    pub(crate) fn remove_consumer(&self, consumer_id: &str) -> bool {
        assert_lock_not_held(LockLevel::L1QueueSpine, "QueueCore::remove_consumer");
        let _l0 = self.cleanup_publication_mutex.lock();
        assert_lock_not_held(LockLevel::L1QueueSpine, "QueueCore::remove_consumer");
        self.consumer_manager.remove_consumer_under_l0(consumer_id)
    }

    /// Removes a consumer group and all its members by name without acquiring
    /// `L1` (`L0 -> L2 -> L3 -> L4`).
    pub(crate) fn remove_consumer_group(&self, name: &str) -> bool {
        assert_lock_not_held(LockLevel::L1QueueSpine, "QueueCore::remove_consumer_group");
        let _l0 = self.cleanup_publication_mutex.lock();
        assert_lock_not_held(LockLevel::L1QueueSpine, "QueueCore::remove_consumer_group");
        self.consumer_manager.remove_group_under_l0(name)
    }

    /// Closes a specific consumer group instance without acquiring `L1`.
    pub(crate) fn close_consumer_group(&self, group: &Arc<ConsumerGroupInner<T>>) -> bool {
        assert_lock_not_held(LockLevel::L1QueueSpine, "QueueCore::close_consumer_group");
        let _l0 = self.cleanup_publication_mutex.lock();
        assert_lock_not_held(LockLevel::L1QueueSpine, "QueueCore::close_consumer_group");
        self.consumer_manager.close_group_under_l0(group)
    }

    /// Evicts consumers inactive longer than `inactivity_timeout` and closes
    /// any groups left with zero members, without acquiring `L1`.
    pub(crate) fn clean_inactive_consumers(&self, inactivity_timeout: Duration) -> usize {
        assert_lock_not_held(LockLevel::L1QueueSpine, "QueueCore::clean_inactive_consumers");
        let _l0 = self.cleanup_publication_mutex.lock();
        assert_lock_not_held(LockLevel::L1QueueSpine, "QueueCore::clean_inactive_consumers");
        self.consumer_manager
            .clean_inactive_under_l0(inactivity_timeout)
    }

    /// Phase 2 expiration dispatch: updates all consumer/group cursors and emits
    /// non-blocking expiration notifications outside `L1` (caller holds `L0`).
    #[allow(dead_code)] // Called by Queue expiration in Phase 5 and Phase 4 tests.
    pub(crate) fn publish_expiration_under_l0(&self, pub_: &ExpirationPublication<'_, T>) {
        assert_lock_held(
            LockLevel::L0CleanupPublication,
            "QueueCore::publish_expiration_under_l0",
        );
        assert_lock_not_held(
            LockLevel::L1QueueSpine,
            "QueueCore::publish_expiration_under_l0",
        );
        self.consumer_manager.notify_expiration_under_l0(pub_);
    }

    /// Closes every registered consumer and group during shutdown teardown.
    #[allow(dead_code)] // Called by Queue::finish_shutdown in Phase 5.
    pub(crate) fn close_all_consumers_under_l0(&self) {
        assert_lock_held(
            LockLevel::L0CleanupPublication,
            "QueueCore::close_all_consumers_under_l0",
        );
        self.consumer_manager.close_all_under_l0();
    }

    /// Computes total unread items from `(chunk, index)` under `L1 (R)`.
    pub(crate) fn unread_count_from(
        &self,
        chunk: Option<&Arc<ChunkNode<T>>>,
        index: usize,
    ) -> usize {
        let spine = self.spine.read();
        spine.data.count_items_from(chunk, index).max(0) as usize
    }
}

/// Target invoked during lock-free enqueue readiness publication.
#[allow(dead_code)] // Consumed by Phase 5 `Queue` enqueue publication.
pub(crate) enum ReadinessTarget<T> {
    Consumer(Arc<ConsumerInner<T>>),
    Group(Arc<ConsumerGroupInner<T>>),
}

#[allow(dead_code)] // Consumed by Phase 5 `Queue`.
impl<T> ReadinessTarget<T>
where
    T: Clone + Send + Sync + 'static,
{
    #[inline]
    fn publish_backlog_gain(&self) {
        match self {
            Self::Consumer(c) => c.publish_backlog_gain(),
            Self::Group(g) => g.publish_backlog_gain(),
        }
    }
}

/// Target invoked during Phase-2 expiration callback fan-out.
enum ExpirationCallbackTarget<T> {
    Consumer(Arc<ConsumerInner<T>>),
    Group(Arc<ConsumerGroupInner<T>>),
}

/// Authoritative consumer/group maps guarded by `L2`.
struct RegistryState<T> {
    consumers: HashMap<String, Arc<ConsumerInner<T>>>,
    groups: HashMap<String, Arc<ConsumerGroupInner<T>>>,
    /// Identity-keyed group map (`Arc::as_ptr as usize`) preventing stale
    /// handles from colliding with a recreated group sharing the same name.
    group_identities: HashMap<usize, Arc<ConsumerGroupInner<T>>>,
}

impl<T> Default for RegistryState<T> {
    fn default() -> Self {
        Self {
            consumers: HashMap::new(),
            groups: HashMap::new(),
            group_identities: HashMap::new(),
        }
    }
}

/// Manages active consumers and consumer groups under `L2` with lock-free RCU
/// snapshots (`arc_swap`) for enqueue readiness publication and fast observers.
pub(crate) struct ConsumerManager<T> {
    queue: Weak<QueueCore<T>>,
    queue_id: u64,
    registry: CachePadded<L2RwLock<RegistryState<T>>>,
    /// Lock-free RCU list of all active consumers (independent + grouped).
    active_consumers: ArcSwap<Vec<Arc<ConsumerInner<T>>>>,
    /// Lock-free RCU list of readiness targets (independent consumers + groups).
    /// `None` when empty for a single-atomic-load fast path on enqueue.
    readiness_targets: ArcSwapOption<Vec<ReadinessTarget<T>>>,
}

#[allow(dead_code)] // Entrypoints consumed by Phase 5 `Queue`.
impl<T> ConsumerManager<T>
where
    T: Clone + Send + Sync + 'static,
{
    pub(crate) fn new(queue: Weak<QueueCore<T>>, queue_id: u64) -> Self {
        Self {
            queue,
            queue_id,
            registry: CachePadded::new(L2RwLock::new(RegistryState::default())),
            active_consumers: ArcSwap::from_pointee(Vec::new()),
            readiness_targets: ArcSwapOption::empty(),
        }
    }

    /// Rebuilds and atomically publishes both RCU snapshots. Caller holds `L2`
    /// write lock.
    fn publish_snapshots_locked(&self, reg: &RegistryState<T>) {
        let mut active = Vec::with_capacity(reg.consumers.len());
        let mut targets = Vec::with_capacity(reg.consumers.len() + reg.groups.len());

        for consumer in reg.consumers.values() {
            active.push(Arc::clone(consumer));
            if !consumer.is_grouped() {
                targets.push(ReadinessTarget::Consumer(Arc::clone(consumer)));
            }
        }
        for group in reg.groups.values() {
            targets.push(ReadinessTarget::Group(Arc::clone(group)));
        }

        self.active_consumers.store(Arc::new(active));
        if targets.is_empty() {
            self.readiness_targets.store(None);
        } else {
            self.readiness_targets.store(Some(Arc::new(targets)));
        }
    }

    /// Lock-free enqueue readiness notification (zero locks unless a consumer
    /// has an open waiter generation or is a group with members).
    #[inline]
    pub(crate) fn publish_backlog_gain(&self) {
        let guard = self.readiness_targets.load();
        let Some(targets) = guard.as_ref() else {
            return;
        };
        for target in targets.iter() {
            target.publish_backlog_gain();
        }
    }

    /// Adds an independent consumer while caller holds `L0` and `L1 (R)`.
    pub(crate) fn add_independent_consumer_under_locks(
        &self,
        core: &Arc<QueueCore<T>>,
        initial_chunk: Option<Arc<ChunkNode<T>>>,
        has_data: bool,
        epoch: u64,
    ) -> Consumer<T> {
        assert_lock_held(
            LockLevel::L0CleanupPublication,
            "ConsumerManager::add_independent_consumer_under_locks",
        );
        assert_lock_held(
            LockLevel::L1QueueSpine,
            "ConsumerManager::add_independent_consumer_under_locks",
        );

        let uuid = Uuid::new_v4();
        let inner = ConsumerInner::new_independent(
            uuid,
            Arc::downgrade(core),
            initial_chunk,
            has_data,
            epoch,
            core.max_consumer_history,
        );

        let mut reg = self.registry.write();
        reg.consumers
            .insert(inner.id_str().to_owned(), Arc::clone(&inner));
        self.publish_snapshots_locked(&reg);
        drop(reg);

        Consumer::from_inner(inner)
    }

    /// Adds a consumer group while caller holds `L0` and `L1 (R)`.
    pub(crate) fn add_group_under_locks(
        &self,
        core: &Arc<QueueCore<T>>,
        name: String,
        initial_chunk: Option<Arc<ChunkNode<T>>>,
        has_data: bool,
        epoch: u64,
    ) -> Result<ConsumerGroup<T>> {
        assert_lock_held(
            LockLevel::L0CleanupPublication,
            "ConsumerManager::add_group_under_locks",
        );
        assert_lock_held(
            LockLevel::L1QueueSpine,
            "ConsumerManager::add_group_under_locks",
        );

        let mut reg = self.registry.write();
        if reg.groups.contains_key(&name) {
            return Err(QueueError::other(format!(
                "consumer group {name} already exists"
            )));
        }

        let inner = ConsumerGroupInner::new(
            name.clone(),
            Arc::downgrade(core),
            initial_chunk,
            has_data,
            epoch,
        );
        let ptr_key = Arc::as_ptr(&inner) as usize;
        reg.groups.insert(name, Arc::clone(&inner));
        reg.group_identities.insert(ptr_key, Arc::clone(&inner));
        self.publish_snapshots_locked(&reg);
        drop(reg);

        Ok(ConsumerGroup::from_inner(inner))
    }

    /// Adds a member consumer to `group` under `L0 -> L2 (W) -> L3`.
    pub(crate) fn add_group_member_under_l0(
        &self,
        core: &Arc<QueueCore<T>>,
        group: &Arc<ConsumerGroupInner<T>>,
    ) -> Result<Consumer<T>> {
        assert_lock_held(
            LockLevel::L0CleanupPublication,
            "ConsumerManager::add_group_member_under_l0",
        );

        let mut reg = self.registry.write();
        let ptr_key = Arc::as_ptr(group) as usize;
        if !reg.group_identities.contains_key(&ptr_key) {
            return Err(QueueError::consumer_not_found(group.name()));
        }

        let uuid = Uuid::new_v4();
        let member = group.add_member_under_l2(uuid, Arc::downgrade(core), core.max_consumer_history)?;

        reg.consumers
            .insert(member.id_str().to_owned(), Arc::clone(&member));
        self.publish_snapshots_locked(&reg);
        drop(reg);

        Ok(Consumer::from_inner(member))
    }

    /// Removes a consumer by ID under `L0 -> L2 (W) -> L3/L4` (never `L1`).
    pub(crate) fn remove_consumer_under_l0(&self, consumer_id: &str) -> bool {
        assert_lock_held(
            LockLevel::L0CleanupPublication,
            "ConsumerManager::remove_consumer_under_l0",
        );
        assert_lock_not_held(
            LockLevel::L1QueueSpine,
            "ConsumerManager::remove_consumer_under_l0",
        );

        let mut reg = self.registry.write();
        let Some(consumer) = reg.consumers.remove(consumer_id) else {
            return false;
        };

        if let Some(group) = consumer.group_ref() {
            group.remove_member(&consumer);
        }
        consumer.close_local();
        self.publish_snapshots_locked(&reg);
        true
    }

    /// Removes a consumer group by name under `L0 -> L2 (W) -> L3 -> L4` (never `L1`).
    pub(crate) fn remove_group_under_l0(&self, name: &str) -> bool {
        assert_lock_held(
            LockLevel::L0CleanupPublication,
            "ConsumerManager::remove_group_under_l0",
        );
        assert_lock_not_held(
            LockLevel::L1QueueSpine,
            "ConsumerManager::remove_group_under_l0",
        );

        let mut reg = self.registry.write();
        let Some(group) = reg.groups.get(name).cloned() else {
            return false;
        };
        self.close_group_locked(&mut reg, &group)
    }

    /// Closes a specific group instance under `L0 -> L2 (W) -> L3 -> L4` (never `L1`).
    pub(crate) fn close_group_under_l0(&self, group: &Arc<ConsumerGroupInner<T>>) -> bool {
        assert_lock_held(
            LockLevel::L0CleanupPublication,
            "ConsumerManager::close_group_under_l0",
        );
        assert_lock_not_held(
            LockLevel::L1QueueSpine,
            "ConsumerManager::close_group_under_l0",
        );

        let mut reg = self.registry.write();
        self.close_group_locked(&mut reg, group)
    }

    /// Closes `target`, detaches it from `reg`, closes all its members, and
    /// republishes RCU snapshots. Caller holds `L0` and `L2` write lock.
    fn close_group_locked(
        &self,
        reg: &mut RegistryState<T>,
        target: &Arc<ConsumerGroupInner<T>>,
    ) -> bool {
        let mut was_registered = false;
        if let Some(current) = reg.groups.get(target.name())
            && Arc::ptr_eq(current, target)
        {
            reg.groups.remove(target.name());
            was_registered = true;
        }

        let ptr_key = Arc::as_ptr(target) as usize;
        if reg.group_identities.remove(&ptr_key).is_some() {
            was_registered = true;
        }

        let (members, newly_closed) = target.close_local();
        for member in members {
            member.close_local();
        }

        let mut member_ids_to_remove = Vec::new();
        for (id, c) in &reg.consumers {
            if c.belongs_to_group(target) {
                c.close_local();
                member_ids_to_remove.push(id.clone());
                was_registered = true;
            }
        }
        for id in member_ids_to_remove {
            reg.consumers.remove(&id);
        }

        self.publish_snapshots_locked(reg);
        was_registered || newly_closed
    }

    /// Evicts consumers inactive longer than `timeout` and closes any groups
    /// left without registered members. Caller holds `L0` and NEVER holds `L1`.
    pub(crate) fn clean_inactive_under_l0(&self, timeout: Duration) -> usize {
        assert_lock_held(
            LockLevel::L0CleanupPublication,
            "ConsumerManager::clean_inactive_under_l0",
        );
        assert_lock_not_held(
            LockLevel::L1QueueSpine,
            "ConsumerManager::clean_inactive_under_l0",
        );

        let now = Instant::now();
        let mut reg = self.registry.write();
        let mut inactive_ids = Vec::new();

        for (id, consumer) in &reg.consumers {
            let last_read = consumer.last_read_instant();
            if now.saturating_duration_since(last_read) > timeout {
                inactive_ids.push(id.clone());
            }
        }

        let mut removed = 0usize;
        for id in inactive_ids {
            if let Some(consumer) = reg.consumers.remove(&id) {
                if let Some(group) = consumer.group_ref() {
                    group.remove_member(&consumer);
                }
                consumer.close_local();
                removed += 1;
            }
        }

        // Close any group with zero remaining registered members (matching Go).
        let groups_to_check: Vec<Arc<ConsumerGroupInner<T>>> =
            reg.groups.values().cloned().collect();
        let mut any_group_closed = false;
        for group in groups_to_check {
            let has_member = reg
                .consumers
                .values()
                .any(|c| c.belongs_to_group(&group));
            if !has_member {
                self.close_group_locked(&mut reg, &group);
                any_group_closed = true;
            }
        }

        if removed > 0 && !any_group_closed {
            self.publish_snapshots_locked(&reg);
        }
        removed
    }

    /// Closes all registered groups and consumers during queue shutdown.
    pub(crate) fn close_all_under_l0(&self) {
        assert_lock_held(
            LockLevel::L0CleanupPublication,
            "ConsumerManager::close_all_under_l0",
        );

        let mut reg = self.registry.write();
        let groups: Vec<Arc<ConsumerGroupInner<T>>> =
            reg.group_identities.values().cloned().collect();
        for group in groups {
            self.close_group_locked(&mut reg, &group);
        }
        let remaining_groups: Vec<Arc<ConsumerGroupInner<T>>> =
            reg.groups.values().cloned().collect();
        for group in remaining_groups {
            self.close_group_locked(&mut reg, &group);
        }
        let consumers: Vec<Arc<ConsumerInner<T>>> =
            reg.consumers.drain().map(|(_, c)| c).collect();
        for consumer in consumers {
            consumer.close_local();
        }
        self.publish_snapshots_locked(&reg);
    }

    /// Phase 2 expiration callback dispatch (caller holds `L0`, never `L1`).
    ///
    /// Snapshots registered targets under `L2 (R)`, drops `L2`, then invokes
    /// each target's epoch-fenced expiration update (`L3`/`L4`).
    pub(crate) fn notify_expiration_under_l0(&self, pub_: &ExpirationPublication<'_, T>) {
        assert_lock_held(
            LockLevel::L0CleanupPublication,
            "ConsumerManager::notify_expiration_under_l0",
        );
        assert_lock_not_held(
            LockLevel::L1QueueSpine,
            "ConsumerManager::notify_expiration_under_l0",
        );

        let targets = {
            let reg = self.registry.read();
            let mut list = Vec::with_capacity(reg.consumers.len() + reg.groups.len());
            for consumer in reg.consumers.values() {
                if !consumer.is_grouped() {
                    list.push(ExpirationCallbackTarget::Consumer(Arc::clone(consumer)));
                }
            }
            for group in reg.groups.values() {
                list.push(ExpirationCallbackTarget::Group(Arc::clone(group)));
            }
            list
        };

        run_lifecycle_barrier(self.queue_id);

        for target in targets {
            match target {
                ExpirationCallbackTarget::Consumer(c) => c.on_items_expired(pub_),
                ExpirationCallbackTarget::Group(g) => g.on_items_expired(pub_),
            }
        }
    }

    /// Returns `true` if `consumer` is currently registered as an independent
    /// (non-grouped) consumer under `L2 (R)`.
    pub(crate) fn owns_independent_consumer(&self, consumer: &Arc<ConsumerInner<T>>) -> bool {
        if consumer.is_grouped() {
            return false;
        }
        let reg = self.registry.read();
        reg.consumers
            .get(consumer.id_str())
            .is_some_and(|registered| Arc::ptr_eq(registered, consumer))
    }

    /// Returns a clone of an active consumer handle by ID.
    pub(crate) fn get_consumer(&self, consumer_id: &str) -> Option<Consumer<T>> {
        let reg = self.registry.read();
        reg.consumers
            .get(consumer_id)
            .cloned()
            .map(Consumer::from_inner)
    }

    pub(crate) fn get_all_consumers(&self) -> Vec<Consumer<T>> {
        let snap = self.active_consumers.load();
        snap.iter().cloned().map(Consumer::from_inner).collect()
    }

    /// Returns a clone of an active consumer group handle by name.
    pub(crate) fn get_consumer_group(&self, name: &str) -> Option<ConsumerGroup<T>> {
        let reg = self.registry.read();
        reg.groups
            .get(name)
            .cloned()
            .map(ConsumerGroup::from_inner)
    }

    /// Lock-free active consumer count via the RCU snapshot.
    #[inline]
    pub(crate) fn consumer_count(&self) -> usize {
        self.active_consumers.load().len()
    }

    /// Returns the number of registered consumer groups.
    pub(crate) fn group_count(&self) -> usize {
        self.registry.read().groups.len()
    }

    /// Returns IDs of all active consumers (lock-free via RCU snapshot).
    pub(crate) fn active_consumer_ids(&self) -> Vec<String> {
        self.active_consumers
            .load()
            .iter()
            .map(|c| c.id_str().to_owned())
            .collect()
    }

    /// Returns stats snapshots for all active consumers.
    pub(crate) fn all_consumer_stats(&self) -> Vec<ConsumerStats> {
        let snapshot = self.active_consumers.load_full();
        snapshot.iter().map(|c| c.stats()).collect()
    }

    /// Returns stats snapshots for all active consumer groups.
    pub(crate) fn all_group_stats(&self) -> Vec<ConsumerGroupStats> {
        let groups: Vec<Arc<ConsumerGroupInner<T>>> = {
            let reg = self.registry.read();
            reg.groups.values().cloned().collect()
        };
        groups.iter().map(|g| g.stats()).collect()
    }

    /// Returns handles to all currently registered consumer groups.
    pub(crate) fn get_all_groups(&self) -> Vec<ConsumerGroup<T>> {
        let reg = self.registry.read();
        reg.groups
            .values()
            .cloned()
            .map(ConsumerGroup::from_inner)
            .collect()
    }

    /// Returns the dequeue history of a registered consumer, if present.
    pub(crate) fn consumer_history(&self, consumer_id: &str) -> Option<Vec<DequeueRecord>> {
        let consumer = self.registry.read().consumers.get(consumer_id).cloned()?;
        Some(consumer.dequeue_history())
    }

    /// Returns the `Weak<QueueCore<T>>` back-reference (useful in tests).
    #[allow(dead_code)]
    pub(crate) fn queue_weak(&self) -> &Weak<QueueCore<T>> {
        &self.queue
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Arc, Barrier, Mutex};
    use std::thread;
    use std::time::{Duration, Instant};

    use super::*;
    use crate::cancel::{CancelContext, CancelToken};
    use crate::config::QueueConfig;
    use crate::data::QueueData;
    use crate::error::QueueError;
    use crate::memory::MemoryTracker;
    use crate::readiness::{
        DequeueMetricsSink, DequeueOutcome, NoopDequeueMetrics, NotificationTryRecvError,
        barriers::{install_read_barrier, install_ready_barrier},
    };
    use crate::sync_order::held_locks;

    #[derive(Default)]
    struct CountingMetrics {
        items: Mutex<i64>,
        calls: AtomicUsize,
        errors: AtomicUsize,
    }

    impl DequeueMetricsSink for CountingMetrics {
        fn record_dequeue(&self, _duration: Duration, outcome: DequeueOutcome) {
            self.calls.fetch_add(1, Ordering::Relaxed);
            if outcome.error {
                self.errors.fetch_add(1, Ordering::Relaxed);
            }
            if outcome.items > 0 {
                *self.items.lock().unwrap() += outcome.items;
            }
        }
    }

    fn make_core_with_history(max_history: usize) -> Arc<QueueCore<i64>> {
        let cfg = QueueConfig::new()
            .with_max_consumer_history(max_history as i64)
            .normalize();
        let tracker = Arc::new(MemoryTracker::new(cfg.max_memory));
        QueueCore::new(
            "test-q".to_owned(),
            cfg.ttl,
            cfg.expiration_enabled,
            cfg.max_consumer_history,
            tracker,
            Arc::new(NoopDequeueMetrics),
        )
    }

    fn make_core() -> Arc<QueueCore<i64>> {
        make_core_with_history(1000)
    }

    fn enqueue_one(core: &Arc<QueueCore<i64>>, payload: i64) -> QueueData<i64> {
        let item = QueueData::new(payload, "test-q");
        {
            let mut spine = core.spine.write();
            spine
                .data
                .enqueue_one_validated(item.clone(), 0)
                .expect("enqueue_one_validated");
        }
        core.notify_consumers_of_new_data();
        item
    }

    fn enqueue_backdated(core: &Arc<QueueCore<i64>>, payload: i64, age: Duration) -> QueueData<i64> {
        let mut item = QueueData::new(payload, "test-q");
        item.backdate(age);
        {
            let mut spine = core.spine.write();
            spine
                .data
                .enqueue_one_validated(item.clone(), 0)
                .expect("enqueue_one_validated");
        }
        core.notify_consumers_of_new_data();
        item
    }

    fn close_core(core: &Arc<QueueCore<i64>>) {
        let _l0 = core.cleanup_publication_mutex.lock();
        core.shutdown_initiated.store(true, Ordering::Release);
        core.done.signal();
        let mut spine = core.spine.write();
        core.closed.store(true, Ordering::Release);
        core.consumer_manager.close_all_under_l0();
        spine.data.clear();
        spine.capacity.rotate();
    }

    fn run_two_phase_expiration(core: &Arc<QueueCore<i64>>, ttl: Duration) -> usize {
        let _l0 = core.cleanup_publication_mutex.lock();
        let mut scratch = Vec::new();
        let (removed, epoch, new_first) = {
            let mut spine = core.spine.write();
            let summary = spine
                .data
                .remove_expired_summary_into(ttl, Instant::now(), &mut scratch);
            if summary.total_removed == 0 {
                return 0;
            }
            let epoch = core.reclamation_epoch.fetch_add(1, Ordering::AcqRel) + 1;
            spine.capacity.rotate();
            (summary.total_removed, epoch, spine.data.first_chunk())
        };
        // Phase 2 runs strictly outside L1.
        let pub_info = ExpirationPublication {
            epoch,
            expired_count: removed,
            removal_info: &scratch,
            new_first_chunk: new_first,
        };
        core.consumer_manager.notify_expiration_under_l0(&pub_info);
        removed
    }

    #[test]
    fn broadcast_independent_consumers_and_bounded_history() {
        let core = make_core_with_history(3);
        assert!(core.consumer_manager.readiness_targets.load().is_none());

        let c1 = core.add_consumer().unwrap();
        let c2 = core.add_consumer().unwrap();
        assert!(core.consumer_manager.readiness_targets.load().is_some());
        assert_eq!(core.consumer_manager.consumer_count(), 2);
        assert_eq!(core.consumer_manager.active_consumer_ids().len(), 2);

        for v in 1..=5 {
            enqueue_one(&core, v);
        }
        assert!(c1.has_more_data());
        assert_eq!(c1.unread_count(), 5);
        assert_eq!(c2.unread_count(), 5);

        let r1: Vec<i64> = (0..5).map(|_| c1.try_read().unwrap().payload).collect();
        let r2: Vec<i64> = (0..5).map(|_| c2.try_read().unwrap().payload).collect();
        assert_eq!(r1, vec![1, 2, 3, 4, 5]);
        assert_eq!(r2, vec![1, 2, 3, 4, 5]);
        assert!(c1.try_read().is_none());
        assert!(!c1.has_more_data());
        assert_eq!(c1.unread_count(), 0);

        // History is bounded to max_consumer_history = 3 (latest 3 entries).
        let hist = c1.dequeue_history();
        assert_eq!(hist.len(), 3);
        assert_eq!(
            core.consumer_manager.consumer_history(c1.id()).unwrap().len(),
            3
        );
        assert!(core.consumer_manager.get_consumer(c1.id()).is_some());
        assert_eq!(core.consumer_manager.all_consumer_stats().len(), 2);

        // Removing all consumers returns RCU readiness targets to empty fast path.
        assert!(core.remove_consumer(c1.id()));
        assert!(!core.remove_consumer(c1.id()));
        assert!(core.remove_consumer(c2.id()));
        assert!(core.consumer_manager.readiness_targets.load().is_none());
    }

    #[test]
    fn competing_consumer_group_delivers_each_item_once() {
        let core = make_core();
        let group = core.add_consumer_group("workers".into()).unwrap();
        assert!(core.add_consumer_group("workers".into()).is_err());
        assert!(core.consumer_manager.get_consumer_group("workers").is_some());
        assert_eq!(core.consumer_manager.group_count(), 1);

        let m1 = group.add_consumer().unwrap();
        let m2 = group.add_consumer().unwrap();
        assert_eq!(group.stats().member_count, 2);
        assert_eq!(m1.group_name(), Some("workers"));

        for v in 0..100 {
            enqueue_one(&core, v);
        }
        assert_eq!(group.unread_count(), 100);
        assert!(group.has_more_data());

        // Direct group read + two competing member threads.
        let direct = group.try_read().unwrap().payload;
        let seen = Arc::new(Mutex::new(vec![direct]));

        let s1 = Arc::clone(&seen);
        let t1 = thread::spawn(move || {
            while let Some(item) = m1.try_read() {
                s1.lock().unwrap().push(item.payload);
            }
        });
        let s2 = Arc::clone(&seen);
        let t2 = thread::spawn(move || {
            while let Some(item) = m2.try_read() {
                s2.lock().unwrap().push(item.payload);
            }
        });
        t1.join().unwrap();
        t2.join().unwrap();

        let mut all = seen.lock().unwrap().clone();
        all.sort_unstable();
        assert_eq!(all, (0..100).collect::<Vec<_>>());
        assert_eq!(group.unread_count(), 0);
        assert!(!group.has_more_data());
        assert_eq!(core.consumer_manager.all_group_stats().len(), 1);

        // Close group -> members become closed and see None.
        group.close();
        assert!(group.is_closed());
        assert!(group.add_consumer().is_err());
        assert_eq!(core.consumer_manager.group_count(), 0);
    }

    #[test]
    fn readiness_observational_never_starves_blocking_read() {
        let core = make_core();
        let c = core.add_consumer().unwrap();

        let ready_sig = c.ready();
        assert!(!ready_sig.is_ready());

        // Start a blocking reader and an observational waiter concurrently.
        let c_reader = c.clone();
        let reader_handle = thread::spawn(move || c_reader.read().map(|d| d.payload));

        let obs_handle = thread::spawn(move || {
            ready_sig.wait();
            ready_sig.is_ready()
        });

        thread::sleep(Duration::from_millis(20));
        enqueue_one(&core, 777);

        assert!(obs_handle.join().unwrap());
        assert_eq!(reader_handle.join().unwrap(), Some(777));
    }

    #[test]
    fn blocking_read_data_wins_over_simultaneous_cancellation() {
        let core = make_core();
        let c = core.add_consumer().unwrap();
        enqueue_one(&core, 42);

        let (src, tok) = CancelToken::new();
        src.cancel();
        let ctx = CancelContext::with_token(tok);

        let item = c.read_with_context(&ctx).unwrap().unwrap();
        assert_eq!(item.payload, 42);

        // Now empty + cancelled -> returns Cancelled error.
        let err = c.read_with_context(&ctx).unwrap_err();
        assert!(err.is_cancelled());
    }

    #[test]
    fn batch_read_and_partial_batch_contracts() {
        let core = make_core();
        let c = core.add_consumer().unwrap();

        // Empty try_read_batch returns empty Vec.
        assert!(c.try_read_batch(5).is_empty());
        assert!(c.try_read_batch(0).is_empty());

        for v in 1..=3 {
            enqueue_one(&core, v);
        }
        let b = c.try_read_batch(2);
        assert_eq!(
            b.into_iter().map(|d| d.payload).collect::<Vec<_>>(),
            vec![1, 2]
        );

        // Short batch when backlog runs out before limit: returns Some([3]) with error: None.
        let ctx = CancelContext::with_timeout(Duration::from_millis(25));
        let short = c.read_batch_with_context(&ctx, 5);
        assert_eq!(
            short
                .items
                .unwrap()
                .into_iter()
                .map(|d| d.payload)
                .collect::<Vec<_>>(),
            vec![3]
        );
        assert!(short.error.is_none());

        // Partial batch + Cancelled: when 2 items are readable and ctx is already
        // cancelled, the 1st item wins over simultaneous cancellation, and ctx
        // ends before the 2nd item -> Some([4]) + Some(Cancelled).
        enqueue_one(&core, 4);
        enqueue_one(&core, 5);
        let (src, tok) = CancelToken::new();
        src.cancel();
        let cancelled = CancelContext::with_token(tok);
        let partial = c.read_batch_with_context(&cancelled, 5);
        assert_eq!(
            partial
                .items
                .unwrap()
                .into_iter()
                .map(|d| d.payload)
                .collect::<Vec<_>>(),
            vec![4]
        );
        assert!(partial.error.unwrap().is_cancelled());
        // Item 5 remains unread; drain it then verify empty + cancelled returns None + Cancelled.
        assert_eq!(c.try_read().unwrap().payload, 5);
        let empty_cancelled = c.read_batch_with_context(&cancelled, 5);
        assert!(empty_cancelled.items.is_none());
        assert!(empty_cancelled.error.unwrap().is_cancelled());

        // Closure before first item returns None.
        let c2 = core.add_consumer().unwrap();
        let _ = c2.try_read_batch(10); // drain
        close_core(&core);
        assert!(c2.read_batch(5).is_none());
    }

    #[test]
    fn filter_predicates_run_without_locks_and_groups_reject_filters() {
        let core = make_core();
        let c = core.add_consumer().unwrap();
        let g = core.add_consumer_group("grp".into()).unwrap();
        let gm = g.add_consumer().unwrap();

        for v in 1..=6 {
            enqueue_one(&core, v);
        }

        // Independent consumer predicate runs strictly outside all locks and consumes non-matches.
        let even = c
            .try_read_where(|d| {
                assert!(held_locks().is_empty(), "predicate invoked while holding locks");
                d.payload % 2 == 0
            })
            .unwrap()
            .unwrap();
        assert_eq!(even.payload, 2);

        let next_four = c
            .read_where(|d| {
                assert!(held_locks().is_empty());
                d.payload >= 5
            })
            .unwrap()
            .unwrap();
        assert_eq!(next_four.payload, 5);

        // Group and group member reject filtering even when already cancelled or closed.
        let (src, tok) = CancelToken::new();
        src.cancel();
        let cancelled = CancelContext::with_token(tok);

        assert!(matches!(
            g.try_read_where(|_| true),
            Err(QueueError::FilterNotSupported)
        ));
        assert!(matches!(
            gm.try_read_where(|_| true),
            Err(QueueError::FilterNotSupported)
        ));
        assert!(matches!(
            gm.read_where_with_context(&cancelled, |_| true),
            Err(QueueError::FilterNotSupported)
        ));

        close_core(&core);
        assert!(matches!(
            gm.read_where(|_| true),
            Err(QueueError::FilterNotSupported)
        ));
    }

    #[test]
    fn validated_cursors_replay_and_reject_invalid_restores() {
        let core1 = make_core();
        let core2 = make_core();
        let c1 = core1.add_consumer().unwrap();
        let c2 = core1.add_consumer().unwrap();
        let g = core1.add_consumer_group("g".into()).unwrap();
        let gm = g.add_consumer().unwrap();

        for v in 10..=14 {
            enqueue_one(&core1, v);
        }
        assert_eq!(c1.try_read().unwrap().payload, 10);
        let checkpoint = c1.cursor().unwrap();
        assert_eq!(c1.try_read().unwrap().payload, 11);
        assert_eq!(c1.try_read().unwrap().payload, 12);

        // Replay from checkpoint.
        c1.restore_cursor(&checkpoint).unwrap();
        assert_eq!(c1.try_read().unwrap().payload, 11);

        // Cross-consumer restore rejected.
        assert!(matches!(
            c2.restore_cursor(&checkpoint),
            Err(QueueError::InvalidPosition { .. })
        ));

        // Cross-queue restore rejected.
        let other_c = core2.add_consumer().unwrap();
        assert!(matches!(
            other_c.restore_cursor(&checkpoint),
            Err(QueueError::InvalidPosition { .. })
        ));

        // Group member cursor/restore rejected.
        assert!(matches!(
            gm.cursor(),
            Err(QueueError::InvalidPosition { .. })
        ));
        assert!(matches!(
            gm.restore_cursor(&checkpoint),
            Err(QueueError::InvalidPosition { .. })
        ));

        // Clear invalidates previous clear_generation checkpoint.
        {
            let mut spine = core1.spine.write();
            spine.data.clear();
        }
        assert!(matches!(
            c1.restore_cursor(&checkpoint),
            Err(QueueError::InvalidPosition { .. })
        ));
    }

    #[test]
    fn two_phase_expiration_notifies_and_epoch_fence_prevents_regression() {
        let core = make_core();
        let c = core.add_consumer().unwrap();
        let notif = c.notification_channel();

        // Enqueue 3 expired items and 2 fresh items.
        for v in 1..=3 {
            enqueue_backdated(&core, v, Duration::from_secs(120));
        }
        for v in 4..=5 {
            enqueue_one(&core, v);
        }

        let removed = run_two_phase_expiration(&core, Duration::from_secs(60));
        assert_eq!(removed, 3);
        assert_eq!(notif.try_recv(), Ok(3));

        // Next read yields first non-expired item (4).
        assert_eq!(c.try_read().unwrap().payload, 4);

        // Stale epoch replay is fenced and must not regress cursor or notify again.
        {
            let _l0 = core.cleanup_publication_mutex.lock();
            let stale_pub = ExpirationPublication {
                epoch: 1, // equal to already applied epoch
                expired_count: 1,
                removal_info: &[],
                new_first_chunk: core.spine.read().data.first_chunk(),
            };
            core.consumer_manager
                .notify_expiration_under_l0(&stale_pub);
        }
        assert_eq!(notif.try_recv(), Err(NotificationTryRecvError::Empty));
        assert_eq!(c.try_read().unwrap().payload, 5);
    }

    #[test]
    fn non_widening_removal_and_inactive_eviction_never_acquire_l1() {
        let core = make_core();
        let c1 = core.add_consumer().unwrap();
        let g = core.add_consumer_group("evict-grp".into()).unwrap();
        let _gm = g.add_consumer().unwrap();
        let g2 = core.add_consumer_group("remove-grp".into()).unwrap();
        let _gm2 = g2.add_consumer().unwrap();

        // Hold L1 WRITE lock on this thread while a background thread executes
        // remove_consumer, remove_consumer_group, and clean_inactive_consumers.
        // If any of them attempted to touch L1, this test would deadlock!
        let _l1_write = core.spine.write();
        let core_bg = Arc::clone(&core);
        let c1_id = c1.id().to_owned();
        let done = Arc::new(AtomicBool::new(false));
        let done_bg = Arc::clone(&done);

        let handle = thread::spawn(move || {
            assert!(core_bg.remove_consumer(&c1_id));
            assert!(core_bg.remove_consumer_group("remove-grp"));
            thread::sleep(Duration::from_millis(15));
            let evicted = core_bg.clean_inactive_consumers(Duration::from_millis(5));
            assert_eq!(evicted, 1);
            // Group whose last member was evicted is also closed and removed.
            assert_eq!(core_bg.consumer_manager.group_count(), 0);
            done_bg.store(true, Ordering::Release);
        });

        handle.join().unwrap();
        assert!(done.load(Ordering::Acquire));
    }

    #[test]
    fn native_receiver_streams_cancels_and_drops_cleanly() {
        let core = make_core();
        let c = core.add_consumer().unwrap();
        enqueue_one(&core, 100);
        enqueue_one(&core, 200);

        let (src, tok) = CancelToken::new();
        let rx = c.native_channel(CancelContext::with_token(tok));
        assert_eq!(rx.recv().unwrap().payload, 100);
        assert_eq!(rx.recv().unwrap().payload, 200);

        // Cancelling wakes blocked recv and closes stream.
        let killer = thread::spawn(move || {
            thread::sleep(Duration::from_millis(20));
            src.cancel();
        });
        assert!(rx.recv().is_none());
        killer.join().unwrap();

        // Dropping receiver while feeder is blocked on empty queue joins without hanging.
        let c2 = core.add_consumer().unwrap();
        let _ = c2.try_read_batch(10);
        let rx2 = c2.native_channel(CancelContext::background());
        let start = Instant::now();
        drop(rx2);
        assert!(start.elapsed() < Duration::from_secs(2));
    }

    #[test]
    fn dekker_barriers_prevent_lost_wakeup_on_drain_race() {
        let core = make_core();
        let c = core.add_consumer().unwrap();
        enqueue_one(&core, 1);
        assert_eq!(c.try_read().unwrap().payload, 1);

        let arrived = Arc::new(Barrier::new(2));
        let proceed = Arc::new(Barrier::new(2));
        let arrived_b = Arc::clone(&arrived);
        let proceed_b = Arc::clone(&proceed);

        // Pause consumer right before readiness arming while producer enqueues item 2.
        let _read_guard = install_read_barrier(c.id(), move || {
            arrived_b.wait();
            proceed_b.wait();
        });
        let _ready_guard = install_ready_barrier(c.id(), || {});

        let c_bg = c.clone();
        let reader = thread::spawn(move || c_bg.read().map(|d| d.payload));

        arrived.wait();
        enqueue_one(&core, 2);
        proceed.wait();

        assert_eq!(reader.join().unwrap(), Some(2));
    }

    #[test]
    fn dequeue_metrics_sink_records_reads_and_no_reference_cycles() {
        let metrics = Arc::new(CountingMetrics::default());
        let cfg = QueueConfig::new().normalize();
        let tracker = Arc::new(MemoryTracker::new(cfg.max_memory));
        let core = QueueCore::new(
            "metrics-q".to_owned(),
            cfg.ttl,
            cfg.expiration_enabled,
            cfg.max_consumer_history,
            tracker,
            metrics.clone(),
        );
        let weak_core = Arc::downgrade(&core);

        let c = core.add_consumer().unwrap();
        let g = core.add_consumer_group("mg".into()).unwrap();
        let _gm = g.add_consumer().unwrap();
        enqueue_one(&core, 1);
        enqueue_one(&core, 2);
        assert_eq!(c.try_read().unwrap().payload, 1);
        assert_eq!(c.try_read_batch(2).len(), 1);
        assert_eq!(*metrics.items.lock().unwrap(), 2);
        assert!(metrics.calls.load(Ordering::Relaxed) >= 2);

        close_core(&core);
        drop(c);
        drop(g);
        drop(_gm);
        drop(core);

        // Verify strictly acyclic ownership: QueueCore was freed completely.
        assert!(weak_core.upgrade().is_none());
    }
}
