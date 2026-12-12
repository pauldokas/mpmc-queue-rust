//! Competing consumer groups (`ConsumerGroup`, `L3`) with shared cursors and
//! mirrored member readiness.
//!
//! All consumers belonging to a [`ConsumerGroup`] share a single cursor so each
//! item in the retained log is delivered at most once to the group. Group
//! readiness transitions under `L3` are mirrored onto every live member under
//! `L3 -> L4` so member `ready()` and blocking `read*()` calls track shared
//! backlog without extra queue-spine locks.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use uuid::Uuid;

use crate::chunk::ChunkNode;
use crate::config::CHUNK_SIZE;
use crate::consumer::{Consumer, ConsumerInner};
use crate::consumer_manager::{ConsumerGroupStats, QueueCore};
use crate::data::QueueData;
use crate::error::{QueueError, Result};
use crate::payload::DynamicPayload;
use crate::readiness::{
    DequeueOutcome, DoneHandle, ExpirationPublication, GenerationInner,
    NOTIFICATION_CHANNEL_CAPACITY, NotificationHub, NotificationReceiver, ReadinessAtomics,
    ReadinessGenerations, ReadySignal, adjust_expired_cursor, calculate_expired_count,
    run_read_snapshot_barrier,
};
use crate::sync_order::{CachePadded, L3Mutex};

/// Mutable group state guarded by `L3` (`ConsumerGroupInner::state`).
struct GroupState<T> {
    chunk: Option<Arc<ChunkNode<T>>>,
    index_in_chunk: usize,
    last_applied_epoch: u64,
    members: Vec<Weak<ConsumerInner<T>>>,
    readiness: ReadinessGenerations,
}

/// Shared internal state of a competing consumer group (`L3`).
pub(crate) struct ConsumerGroupInner<T> {
    name: String,
    queue: Weak<QueueCore<T>>,
    readiness_atomics: ReadinessAtomics,
    state: CachePadded<L3Mutex<GroupState<T>>>,
    notification_hub: Arc<NotificationHub>,
    closed: CachePadded<AtomicBool>,
    done: DoneHandle,
}

impl<T> ConsumerGroupInner<T>
where
    T: Clone + Send + Sync + 'static,
{
    #[allow(dead_code)] // Consumed by Phase 5 `Queue`.
    pub(crate) fn new(
        name: String,
        queue: Weak<QueueCore<T>>,
        initial_chunk: Option<Arc<ChunkNode<T>>>,
        has_data: bool,
        epoch: u64,
    ) -> Arc<Self> {
        let atomics = ReadinessAtomics::new();
        let mut gens = ReadinessGenerations::new();
        if has_data {
            gens.publish(&atomics, true);
        }

        Arc::new(Self {
            name,
            queue,
            readiness_atomics: atomics,
            state: CachePadded::new(L3Mutex::new(GroupState {
                chunk: initial_chunk,
                index_in_chunk: 0,
                last_applied_epoch: epoch,
                members: Vec::new(),
                readiness: gens,
            })),
            notification_hub: NotificationHub::new(NOTIFICATION_CHANNEL_CAPACITY),
            closed: CachePadded::new(AtomicBool::new(false)),
            done: DoneHandle::new(),
        })
    }

    #[inline]
    pub(crate) fn name(&self) -> &str {
        &self.name
    }

    #[inline]
    pub(crate) fn done_handle(&self) -> DoneHandle {
        self.done.clone()
    }

    #[inline]
    pub(crate) fn notification_receiver(&self) -> NotificationReceiver {
        NotificationReceiver::new(Arc::clone(&self.notification_hub))
    }

    #[inline]
    pub(crate) fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    /// Returns `true` if this group or its parent queue has terminated.
    #[inline]
    pub(crate) fn is_terminal(&self) -> bool {
        if self.is_closed() {
            return true;
        }
        match self.queue.upgrade() {
            None => true,
            Some(core) => core.is_closed() || core.is_shutdown_initiated(),
        }
    }

    /// Registers a new member consumer inside this group. Caller holds `L0` and
    /// `L2` write lock; acquires `L3` (and `L4` on member init is unnecessary
    /// because member is freshly constructed before publication).
    pub(crate) fn add_member_under_l2(
        self: &Arc<Self>,
        uuid: Uuid,
        queue: Weak<QueueCore<T>>,
        max_history: usize,
    ) -> Result<Arc<ConsumerInner<T>>> {
        let mut state = self.state.lock();
        if self.is_closed() {
            return Err(QueueError::queue_closed("add_member"));
        }

        let readable = self.readiness_atomics.is_readable();
        let member = ConsumerInner::new_group_member(
            uuid,
            queue,
            Arc::clone(self),
            readable,
            max_history,
        );

        state.members.retain(|w| w.strong_count() > 0);
        state.members.push(Arc::downgrade(&member));
        Ok(member)
    }

    /// Detaches a member consumer from `members` under `L3`.
    pub(crate) fn remove_member(&self, target: &Arc<ConsumerInner<T>>) {
        let mut state = self.state.lock();
        state.members.retain(|w| match w.upgrade() {
            None => false,
            Some(m) => !Arc::ptr_eq(&m, target),
        });
    }

    /// Mirrors `(readable, terminal)` onto all live members while caller holds
    /// `L3` (`L3 -> L4` top-down).
    fn mirror_members_locked(&self, state: &mut GroupState<T>, readable: bool, terminal: bool) {
        state.members.retain(|w| {
            let Some(member) = w.upgrade() else {
                return false;
            };
            member.apply_group_readiness(readable, terminal);
            true
        });
    }

    /// Updates group readiness and mirrors onto members while caller holds `L3`.
    fn set_readable_locked(&self, state: &mut GroupState<T>, readable: bool) {
        state.readiness.publish(&self.readiness_atomics, readable);
        let terminal = self.readiness_atomics.is_terminal();
        self.mirror_members_locked(state, readable, terminal);
    }

    /// Dekker clear-then-recheck on the shared group cursor while caller holds
    /// `L3` (never holds `L1`).
    fn reconcile_readiness_locked(&self, state: &mut GroupState<T>, core: &QueueCore<T>) {
        if self.is_closed() || core.is_closed() || core.is_shutdown_initiated() {
            state.readiness.mark_terminal(&self.readiness_atomics);
            self.mirror_members_locked(state, false, true);
            return;
        }
        // Step 1: clear readable BEFORE checking atomic backlog (Dekker fence).
        self.set_readable_locked(state, false);
        ReadinessAtomics::dekker_fence();
        // Step 2: lock-free atomic recheck; if an enqueue arrived concurrently,
        // republish readable = true and wake any waiters.
        if core.has_data_from(state.chunk.as_ref(), state.index_in_chunk) {
            self.set_readable_locked(state, true);
        }
    }

    /// Enqueue notification target (`L3 -> L4` to mirror onto members).
    #[allow(dead_code)] // Consumed by Phase 5 `Queue`.
    pub(crate) fn publish_backlog_gain(&self) {
        if self.is_closed() {
            return;
        }
        let mut state = self.state.lock();
        if self.is_closed() {
            return;
        }
        self.set_readable_locked(&mut state, true);
    }

    /// Marks the group terminal locally, mirrors terminal state onto all
    /// members, closes notification/done handles, and returns live members so
    /// the caller can finalize member closure.
    pub(crate) fn close_local(&self) -> (Vec<Arc<ConsumerInner<T>>>, bool) {
        let mut state = self.state.lock();
        let newly_closed = self
            .closed
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_ok();

        state.readiness.mark_terminal(&self.readiness_atomics);
        self.mirror_members_locked(&mut state, false, true);

        let members: Vec<Arc<ConsumerInner<T>>> = state
            .members
            .drain(..)
            .filter_map(|w| w.upgrade())
            .collect();

        drop(state);

        if newly_closed {
            self.done.signal();
            self.notification_hub.close();
        }
        (members, newly_closed)
    }

    /// Returns a level-triggered [`ReadySignal`] for the group.
    pub(crate) fn ready(&self) -> ReadySignal {
        if self.readiness_atomics.satisfied() || self.is_terminal() {
            return ReadySignal::satisfied();
        }
        let mut state = self.state.lock();
        if self.is_terminal() {
            state.readiness.mark_terminal(&self.readiness_atomics);
            self.mirror_members_locked(&mut state, false, true);
            return ReadySignal::satisfied();
        }
        state.readiness.observe(&self.readiness_atomics)
    }

    /// Acquires an eligibility wait generation for a group member under `L3`.
    pub(crate) fn wait_eligibility(&self) -> (Option<Arc<GenerationInner>>, bool) {
        let mut state = self.state.lock();
        if self.is_terminal() {
            state.readiness.mark_terminal(&self.readiness_atomics);
            self.mirror_members_locked(&mut state, false, true);
            return (None, true);
        }
        state.readiness.wait(&self.readiness_atomics)
    }

    /// Phase 2 epoch-fenced expiration update for this group (`L3 -> L4`, never `L1`).
    pub(crate) fn on_items_expired(&self, pub_: &ExpirationPublication<'_, T>) {
        let mut state = self.state.lock();
        if self.is_closed() {
            return;
        }
        if pub_.epoch != 0 && pub_.epoch <= state.last_applied_epoch {
            return;
        }
        if pub_.epoch > state.last_applied_epoch {
            state.last_applied_epoch = pub_.epoch;
        }

        let unread_expired =
            calculate_expired_count(state.chunk.as_ref(), state.index_in_chunk, pub_.removal_info);

        let (new_chunk, new_index) =
            adjust_expired_cursor(state.chunk.clone(), state.index_in_chunk, pub_);
        state.chunk = new_chunk;
        state.index_in_chunk = new_index;

        if let Some(core) = self.queue.upgrade() {
            self.reconcile_readiness_locked(&mut state, &core);
        }

        drop(state);

        if unread_expired > 0 && !self.is_closed() {
            self.notification_hub.try_send(unread_expired);
        }
    }

    /// Direct non-blocking notification helper (matches Go's `NotifyExpiredItems`).
    pub(crate) fn notify_expired_items(&self, count: usize) {
        if count == 0 || self.is_closed() {
            return;
        }
        let _state = self.state.lock();
        if self.is_closed() {
            return;
        }
        self.notification_hub.try_send(count);
    }

    /// Snapshot-before-read shared cursor dequeue used by both
    /// `ConsumerGroup::try_read` (`member = None`) and group-member
    /// `Consumer::try_read*` (`member = Some(consumer)`).
    ///
    /// Lock discipline:
    /// 1. Snapshot `(chunk, index, epoch)` under `L3` -> unlock `L3`.
    /// 2. Read slot / inspect spine under `L1 (R) -> L5 (R)` -> unlock `L1`.
    /// 3. Re-acquire `L3`, verify cursor invariants, commit progress, reconcile
    ///    readiness (`L3 -> L4`), and record member history (`L3 -> L4`).
    pub(crate) fn try_read_shared_for_member(
        &self,
        member: Option<&ConsumerInner<T>>,
    ) -> Option<(QueueData<T>, Instant)> {
        let core = self.queue.upgrade()?;

        loop {
            if self.is_closed() || core.is_closed() || core.is_shutdown_initiated() {
                return None;
            }
            if let Some(m) = member
                && m.is_closed()
            {
                return None;
            }

            // Step 1: Snapshot under L3.
            let (chunk_opt, index, epoch) = {
                let state = self.state.lock();
                if self.is_closed() {
                    return None;
                }
                (
                    state.chunk.clone(),
                    state.index_in_chunk,
                    state.last_applied_epoch,
                )
            };

            // Step 2a: Lazy cursor initialization when group started on an empty queue.
            let Some(chunk_arc) = chunk_opt else {
                let (front, cur_epoch) = {
                    let spine = core.spine.read();
                    (spine.data.first_chunk(), core.current_reclamation_epoch())
                };

                let mut state = self.state.lock();
                if self.is_closed() || core.is_closed() || core.is_shutdown_initiated() {
                    return None;
                }
                if state.chunk.is_some() {
                    // Another thread or expiration initialized the cursor.
                    continue;
                }
                match front {
                    None => {
                        self.reconcile_readiness_locked(&mut state, &core);
                        if self.readiness_atomics.is_readable() {
                            continue;
                        }
                        return None;
                    }
                    Some(first) => {
                        state.chunk = Some(first);
                        state.index_in_chunk = 0;
                        if cur_epoch > state.last_applied_epoch {
                            state.last_applied_epoch = cur_epoch;
                        }
                        continue;
                    }
                }
            };

            // Step 2b: Self-heal reclaimed chunk or read slot under L1 (R) -> L5 (R).
            enum ProbeResult<T> {
                Healed {
                    front: Option<Arc<ChunkNode<T>>>,
                    epoch: u64,
                },
                Slot(QueueData<T>, usize),
                Retry,
                AdvanceChunk(Arc<ChunkNode<T>>),
                AtTail(usize),
            }

            let probe = {
                let spine = core.spine.read();
                if core.is_closed() || core.is_shutdown_initiated() {
                    return None;
                }
                if chunk_arc.is_reclaimed() {
                    ProbeResult::Healed {
                        front: spine.data.first_chunk(),
                        epoch: core.current_reclamation_epoch(),
                    }
                } else {
                    let head = chunk_arc.head();
                    let effective_index = index.max(head);
                    let size = chunk_arc.size();
                    if effective_index < size {
                        match chunk_arc.get_slot_value(effective_index) {
                            Some(item) => ProbeResult::Slot(item, effective_index),
                            None => ProbeResult::Retry,
                        }
                    } else if let Some(next_chunk) = chunk_arc.next() {
                        ProbeResult::AdvanceChunk(next_chunk)
                    } else {
                        ProbeResult::AtTail(effective_index)
                    }
                }
            };

            match probe {
                ProbeResult::Retry => continue,
                ProbeResult::Healed {
                    front,
                    epoch: cur_epoch,
                } => {
                    let mut state = self.state.lock();
                    if self.is_closed() || core.is_closed() || core.is_shutdown_initiated() {
                        return None;
                    }
                    if state
                        .chunk
                        .as_ref()
                        .is_some_and(|c| Arc::ptr_eq(c, &chunk_arc))
                    {
                        state.chunk = front;
                        state.index_in_chunk = 0;
                        if cur_epoch > state.last_applied_epoch {
                            state.last_applied_epoch = cur_epoch;
                        }
                        if state.chunk.is_none() {
                            self.reconcile_readiness_locked(&mut state, &core);
                            if !self.readiness_atomics.is_readable() {
                                return None;
                            }
                        }
                    }
                    continue;
                }
                ProbeResult::AdvanceChunk(next_chunk) => {
                    let mut state = self.state.lock();
                    if self.is_closed() {
                        return None;
                    }
                    if state
                        .chunk
                        .as_ref()
                        .is_some_and(|c| Arc::ptr_eq(c, &chunk_arc))
                        && state.index_in_chunk == index
                        && state.last_applied_epoch == epoch
                    {
                        state.chunk = Some(next_chunk);
                        state.index_in_chunk = 0;
                    }
                    continue;
                }
                ProbeResult::AtTail(effective_index) => {
                    let mut state = self.state.lock();
                    if self.is_closed() || core.is_closed() || core.is_shutdown_initiated() {
                        return None;
                    }
                    if state
                        .chunk
                        .as_ref()
                        .is_some_and(|c| Arc::ptr_eq(c, &chunk_arc))
                        && state.index_in_chunk == index
                        && state.last_applied_epoch == epoch
                    {
                        if effective_index > state.index_in_chunk {
                            state.index_in_chunk = effective_index;
                        }
                        self.reconcile_readiness_locked(&mut state, &core);
                        if self.readiness_atomics.is_readable() {
                            continue;
                        }
                        return None;
                    }
                    // Cursor moved while unlocked; re-evaluate.
                    continue;
                }
                ProbeResult::Slot(item, effective_index) => {
                    run_read_snapshot_barrier(&self.name);

                    let mut state = self.state.lock();
                    if self.is_closed() || core.is_closed() || core.is_shutdown_initiated() {
                        return None;
                    }
                    if let Some(m) = member
                        && m.is_closed()
                    {
                        return None;
                    }
                    let same_cursor = state
                        .chunk
                        .as_ref()
                        .is_some_and(|c| Arc::ptr_eq(c, &chunk_arc))
                        && state.index_in_chunk == index
                        && state.last_applied_epoch == epoch;
                    if !same_cursor {
                        // Lost race to another group member or expiration wave; retry.
                        continue;
                    }

                    let next_index = effective_index + 1;
                    if next_index >= CHUNK_SIZE {
                        if let Some(next_chunk) = chunk_arc.next() {
                            state.chunk = Some(next_chunk);
                            state.index_in_chunk = 0;
                        } else {
                            state.index_in_chunk = next_index;
                        }
                    } else {
                        state.index_in_chunk = next_index;
                    }

                    if !core.has_data_from(state.chunk.as_ref(), state.index_in_chunk) {
                        self.reconcile_readiness_locked(&mut state, &core);
                    }

                    let committed_at = Instant::now();
                    if let Some(m) = member {
                        m.record_member_dequeue(item.id, committed_at);
                    }
                    drop(state);
                    return Some((item, committed_at));
                }
            }
        }
    }

    /// Returns `true` if the shared group cursor has unread items.
    pub(crate) fn has_more_data(&self) -> bool {
        if self.is_terminal() {
            return false;
        }
        let Some(core) = self.queue.upgrade() else {
            return false;
        };
        let (chunk, index) = {
            let state = self.state.lock();
            (state.chunk.clone(), state.index_in_chunk)
        };
        if self.is_terminal() {
            return false;
        }
        core.has_data_from(chunk.as_ref(), index)
    }

    /// Returns the number of unread items remaining for this group.
    pub(crate) fn unread_count(&self) -> usize {
        if self.is_terminal() {
            return 0;
        }
        let Some(core) = self.queue.upgrade() else {
            return 0;
        };
        let (chunk, index) = {
            let state = self.state.lock();
            (state.chunk.clone(), state.index_in_chunk)
        };
        if chunk.is_none() {
            let total = core.total_items.load(Ordering::Acquire).max(0) as usize;
            if self.is_terminal() {
                return 0;
            }
            return total;
        }
        let count = core.unread_count_from(chunk.as_ref(), index);
        if self.is_terminal() {
            return 0;
        }
        count
    }

    /// Returns a point-in-time statistics snapshot for this group.
    pub(crate) fn stats(&self) -> ConsumerGroupStats {
        let member_count = {
            let mut state = self.state.lock();
            state.members.retain(|w| w.strong_count() > 0);
            state.members.len()
        };
        ConsumerGroupStats {
            name: self.name.clone(),
            member_count,
            unread_count: self.unread_count(),
            closed: self.is_closed(),
        }
    }
}

/// Public handle to a competing consumer group sharing a single queue cursor.
///
/// Cloning a `ConsumerGroup` clones the lightweight handle (`Arc`).
///
/// # Examples
///
/// ```
/// use mpmc_queue::Queue;
///
/// let queue: Queue<String> = Queue::new("jobs");
/// let group = queue.try_add_consumer_group("workers").unwrap();
/// let worker_a = group.add_consumer().unwrap();
/// let worker_b = group.add_consumer().unwrap();
///
/// queue
///     .try_enqueue_batch(vec!["job-1".into(), "job-2".into(), "job-3".into()])
///     .unwrap();
///
/// // Each item in the retained log is delivered to at most one group member.
/// let mut seen = Vec::new();
/// seen.push(worker_a.try_read().unwrap().payload);
/// seen.push(worker_b.try_read().unwrap().payload);
/// seen.push(worker_a.try_read().unwrap().payload);
/// assert_eq!(seen, vec!["job-1", "job-2", "job-3"]);
/// assert!(worker_b.try_read().is_none());
///
/// group.close();
/// queue.close();
/// ```
#[derive(Clone)]
pub struct ConsumerGroup<T = DynamicPayload> {
    pub(crate) inner: Arc<ConsumerGroupInner<T>>,
}

impl<T> std::fmt::Debug for ConsumerGroup<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConsumerGroup")
            .field("name", &self.inner.name)
            .field("closed", &self.inner.closed.load(Ordering::Acquire))
            .finish()
    }
}

impl<T> ConsumerGroup<T>
where
    T: Clone + Send + Sync + 'static,
{
    #[allow(dead_code)] // Consumed by Phase 5 `Queue`.
    pub(crate) fn from_inner(inner: Arc<ConsumerGroupInner<T>>) -> Self {
        Self { inner }
    }

    /// Returns the consumer group's name.
    #[inline]
    #[must_use]
    pub fn name(&self) -> &str {
        self.inner.name()
    }

    /// Returns `true` if this consumer group has been closed.
    #[inline]
    #[must_use]
    pub fn is_closed(&self) -> bool {
        self.inner.is_closed()
    }

    /// Returns a handle signaled when this consumer group closes.
    #[must_use]
    pub fn done(&self) -> DoneHandle {
        self.inner.done_handle()
    }

    /// Returns a level-triggered readiness handle for the shared group backlog.
    #[must_use]
    pub fn ready(&self) -> ReadySignal {
        self.inner.ready()
    }

    /// Returns a receiver for bounded non-blocking expiration notifications.
    #[must_use]
    pub fn notification_channel(&self) -> NotificationReceiver {
        self.inner.notification_receiver()
    }

    /// Adds a new member [`Consumer`] that competes on this group's shared cursor.
    pub fn add_consumer(&self) -> Result<Consumer<T>> {
        let Some(core) = self.inner.queue.upgrade() else {
            return Err(QueueError::queue_closed("add_consumer"));
        };
        core.add_group_member(&self.inner)
    }

    /// Alias for [`ConsumerGroup::add_consumer`] mirroring [`crate::Queue::try_add_consumer`].
    pub fn try_add_consumer(&self) -> Result<Consumer<T>> {
        self.add_consumer()
    }

    /// Non-blocking attempt to read the next item directly from the shared group cursor.
    #[must_use]
    pub fn try_read(&self) -> Option<QueueData<T>> {
        let start = Instant::now();
        let res = self.inner.try_read_shared_for_member(None);
        if let Some(core) = self.inner.queue.upgrade() {
            let (duration, outcome) = match &res {
                Some((_, committed_at)) => (
                    committed_at.saturating_duration_since(start),
                    DequeueOutcome::single_read(true, false),
                ),
                None => (Duration::ZERO, DequeueOutcome::empty()),
            };
            core.metrics.record_dequeue(duration, outcome);
        }
        res.map(|(item, _)| item)
    }

    /// Predicate filtering is intentionally unsupported on consumer groups
    /// because skipping non-matching items permanently consumes them from the
    /// shared cursor for all other members.
    ///
    /// Always returns `Err(QueueError::FilterNotSupported)` and records a
    /// dequeue error metric.
    pub fn try_read_where<F>(&self, _predicate: F) -> Result<Option<QueueData<T>>>
    where
        F: Fn(&QueueData<T>) -> bool,
    {
        if let Some(core) = self.inner.queue.upgrade() {
            core.metrics
                .record_dequeue(Duration::ZERO, DequeueOutcome::single_read(false, true));
        }
        Err(QueueError::FilterNotSupported)
    }

    /// Manually delivers an expired-item notification to this group's channel.
    pub fn notify_expired_items(&self, count: usize) {
        self.inner.notify_expired_items(count);
    }

    /// Returns `true` if unread items remain for this group.
    #[must_use]
    pub fn has_more_data(&self) -> bool {
        self.inner.has_more_data()
    }

    /// Returns the count of unread items remaining for this group.
    #[must_use]
    pub fn unread_count(&self) -> usize {
        self.inner.unread_count()
    }

    /// Returns point-in-time statistics for this group.
    #[must_use]
    pub fn stats(&self) -> ConsumerGroupStats {
        self.inner.stats()
    }

    /// Closes this group and all of its member consumers, removing them from
    /// the queue without acquiring `L1`.
    pub fn close(&self) {
        if let Some(core) = self.inner.queue.upgrade() {
            core.close_consumer_group(&self.inner);
            return;
        }
        let (members, _) = self.inner.close_local();
        for member in members {
            member.close_local();
        }
    }
}
