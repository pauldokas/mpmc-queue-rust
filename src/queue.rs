//! Bounded, TTL-retained, in-memory MPMC log queue coordinator (`Queue<T>`).
//!
//! `Queue<T>` coordinates all six lock levels (`L0`–`L5`, ADR 0003):
//! - Pre-lock payload sizing and validation (`assert_no_locks_held`)
//! - Staged atomic single/batch admission under `L1` (`QueueSpine`) + `L5` (`ChunkNode`)
//! - Lock-free RCU readiness publication (`ArcSwapOption<ReadinessTargets>`)
//! - Fail-fast capacity waits (`CapacityState` / `wait_capacity_generation`)
//! - Two-phase TTL expiration releasing `L1` before `L2`–`L4` cursor publication
//! - Linearized single shutdown (`close()` / `close_with_context()`) + RAII `Drop`
//! - Integrated lock-free [`Metrics`] and Prometheus 0.0.4 exposition.

use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant, SystemTime};

use crate::cancel::CancelContext;
use crate::config::{NormalizedQueueConfig, QueueConfig};
use crate::consumer::Consumer;
use crate::consumer_group::ConsumerGroup;
use crate::consumer_manager::{ConsumerGroupStats, ConsumerStats, QueueCore, QueueSpine};
use crate::data::QueueData;
use crate::error::{QueueError, Result};
use crate::memory::{MemoryTracker, default_chunk_overhead_bytes};
use crate::metrics::{Metrics, MetricsSnapshot, QueueMetricsSnapshot, QueueStats};
use crate::payload::{DynamicPayload, PayloadSize, add_i64};
use crate::readiness::{
    CapacityWaitOutcome, DoneHandle, ExpirationPublication, wait_capacity_generation,
};
use crate::sync_order::{CachePadded, LockLevel, assert_lock_not_held, assert_no_locks_held};

/// Bounded, TTL-retained, in-memory multi-producer multi-consumer log queue.
///
/// Cloning a `Queue<T>` returns another handle to the same underlying queue.
/// Dropping the last `Queue<T>` handle automatically closes the queue and joins
/// its background expiration worker thread.
///
/// # Examples
///
/// ```
/// use std::time::Duration;
/// use mpmc_queue::{Queue, QueueConfig};
///
/// let queue: Queue<String> = Queue::with_config(
///     "audit-log",
///     QueueConfig::new()
///         .with_ttl(Duration::from_secs(60))
///         .with_max_items(1_000),
/// );
///
/// let consumer = queue.try_add_consumer().unwrap();
/// queue.try_enqueue("created".to_owned()).unwrap();
/// queue
///     .try_enqueue_batch(vec!["updated".to_owned(), "archived".to_owned()])
///     .unwrap();
///
/// let batch = consumer.try_read_batch(10);
/// let payloads: Vec<&str> = batch.iter().map(|d| d.payload.as_str()).collect();
/// assert_eq!(payloads, vec!["created", "updated", "archived"]);
///
/// let metrics = queue.get_metrics();
/// assert_eq!(metrics.enqueued_items, 3);
/// assert_eq!(metrics.dequeued_items, 3);
///
/// queue.close();
/// assert!(queue.is_closed());
/// ```
pub struct Queue<T = DynamicPayload>
where
    T: PayloadSize + Clone + Send + Sync + 'static,
{
    guard: Arc<QueueGuard<T>>,
}

impl<T> Clone for Queue<T>
where
    T: PayloadSize + Clone + Send + Sync + 'static,
{
    fn clone(&self) -> Self {
        Self {
            guard: Arc::clone(&self.guard),
        }
    }
}

impl<T> fmt::Debug for Queue<T>
where
    T: PayloadSize + Clone + Send + Sync + 'static,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Queue")
            .field("name", &self.guard.inner.core.name)
            .field("closed", &self.guard.inner.core.is_closed())
            .finish()
    }
}

struct QueueGuard<T>
where
    T: PayloadSize + Clone + Send + Sync + 'static,
{
    inner: Arc<QueueInner<T>>,
}

impl<T> Drop for QueueGuard<T>
where
    T: PayloadSize + Clone + Send + Sync + 'static,
{
    fn drop(&mut self) {
        self.inner.close();
    }
}

pub(crate) struct QueueInner<T>
where
    T: PayloadSize + Clone + Send + Sync + 'static,
{
    pub(crate) core: Arc<QueueCore<T>>,
    pub(crate) metrics: Arc<Metrics>,
    pub(crate) memory_tracker: Arc<MemoryTracker>,
    pub(crate) config: NormalizedQueueConfig,
    pub(crate) created_at: SystemTime,
    pub(crate) expiration_worker_running: CachePadded<AtomicBool>,
    worker_handle: Mutex<Option<JoinHandle<()>>>,
    close_done: DoneHandle,
}

impl<T> Queue<T>
where
    T: PayloadSize + Clone + Send + Sync + 'static,
{
    /// Creates a new queue with the given name and default configuration.
    pub fn new(name: impl Into<String>) -> Self {
        Self::with_config(name, QueueConfig::default())
    }

    /// Creates a queue with a custom TTL and default memory/item bounds.
    pub fn with_ttl(name: impl Into<String>, ttl: Duration) -> Self {
        Self::with_config(name, QueueConfig::default().with_ttl(ttl))
    }

    /// Creates a new queue with explicit configuration (normalized per ADR 0005).
    pub fn with_config(name: impl Into<String>, config: QueueConfig) -> Self {
        let name = name.into();
        let norm = config.normalize();
        let created_at = SystemTime::now();
        let memory_tracker = Arc::new(MemoryTracker::with_chunk_overhead(
            norm.max_memory,
            default_chunk_overhead_bytes::<T>(),
        ));

        let inner = Arc::new_cyclic(|weak_inner: &Weak<QueueInner<T>>| {
            let stats_weak = weak_inner.clone();
            let stats_name = name.clone();
            let metrics = Arc::new(Metrics::new(
                stats_name,
                Arc::new(move || {
                    stats_weak
                        .upgrade()
                        .map(|q| q.get_queue_stats())
                        .unwrap_or_default()
                }),
            ));

            let core = QueueCore::new(
                name.clone(),
                norm.ttl,
                norm.expiration_enabled,
                norm.max_consumer_history,
                Arc::clone(&memory_tracker),
                metrics.clone(),
            );

            QueueInner {
                core,
                metrics,
                memory_tracker,
                config: norm,
                created_at,
                expiration_worker_running: CachePadded::new(AtomicBool::new(false)),
                worker_handle: Mutex::new(None),
                close_done: DoneHandle::new(),
            }
        });

        inner.start_expiration_worker();

        Self {
            guard: Arc::new(QueueGuard { inner }),
        }
    }

    #[inline]
    fn inner(&self) -> &Arc<QueueInner<T>> {
        &self.guard.inner
    }

    /// Returns the queue name.
    #[inline]
    pub fn name(&self) -> &str {
        &self.inner().core.name
    }

    /// Returns whether the queue has been closed or shutdown has begun.
    #[inline]
    pub fn is_closed(&self) -> bool {
        self.inner().core.is_closed()
    }

    /// Returns a handle that signals immediately when queue shutdown initiates.
    pub fn done(&self) -> DoneHandle {
        self.inner().core.done.clone()
    }

    /// Attempts to enqueue a single payload without waiting for capacity.
    ///
    /// Sizing runs before acquiring `L1`; invalid payloads return
    /// [`QueueError::InvalidPayloadSize`] without locking.
    pub fn try_enqueue(&self, payload: T) -> Result<()> {
        self.inner().try_enqueue(payload)
    }

    /// Enqueues a single payload, waiting for capacity only while expiration can
    /// reclaim space (`expiration_enabled && ttl > 0 && worker running`).
    ///
    /// Fails fast with [`QueueError::QueueFull`] or [`QueueError::MemoryLimit`]
    /// if the request is impossible or expiration is ineffective.
    pub fn enqueue(&self, payload: T) -> Result<()> {
        self.inner()
            .enqueue_with_context(&CancelContext::background(), payload)
    }

    /// Enqueues a single payload, respecting cancellation or deadlines on `ctx`.
    ///
    /// A committed write wins over late cancellation; otherwise cancellation
    /// outranks simultaneous shutdown or capacity changes.
    pub fn enqueue_with_context(&self, ctx: &CancelContext, payload: T) -> Result<()> {
        self.inner().enqueue_with_context(ctx, payload)
    }

    /// Attempts to atomically enqueue all payloads in `payloads` without waiting.
    ///
    /// Empty slices succeed immediately (unless closed). On failure, zero items
    /// are admitted and all reserved memory is refunded.
    pub fn try_enqueue_batch(&self, payloads: Vec<T>) -> Result<()> {
        self.inner().try_enqueue_batch(payloads)
    }

    /// Atomically enqueues all payloads in `payloads`, waiting for capacity only
    /// while expiration can reclaim space.
    pub fn enqueue_batch(&self, payloads: Vec<T>) -> Result<()> {
        self.inner()
            .enqueue_batch_with_context(&CancelContext::background(), payloads)
    }

    /// Atomically enqueues all payloads in `payloads`, respecting `ctx`.
    pub fn enqueue_batch_with_context(&self, ctx: &CancelContext, payloads: Vec<T>) -> Result<()> {
        self.inner().enqueue_batch_with_context(ctx, payloads)
    }

    /// Registers a new independent broadcast consumer, returning `Err(QueueClosed)`
    /// if the queue is closed.
    pub fn try_add_consumer(&self) -> Result<Consumer<T>> {
        self.inner().core.add_consumer()
    }

    /// Registers a new independent broadcast consumer.
    ///
    /// Convenience alias returning `Option<Consumer<T>>` (`None` when closed),
    /// matching Go's `AddConsumer() *Consumer`.
    pub fn add_consumer(&self) -> Option<Consumer<T>> {
        self.try_add_consumer().ok()
    }

    /// Registers a new competing consumer group, returning an error if closed,
    /// empty name, or duplicate name.
    pub fn try_add_consumer_group(&self, name: impl Into<String>) -> Result<ConsumerGroup<T>> {
        self.inner().core.add_consumer_group(name.into())
    }

    /// Registers a new competing consumer group (`None` on error), matching Go's
    /// `AddConsumerGroup(name) *ConsumerGroup`.
    pub fn add_consumer_group(&self, name: impl Into<String>) -> Option<ConsumerGroup<T>> {
        self.try_add_consumer_group(name).ok()
    }

    /// Removes a consumer by ID (non-widening `L0 -> L2 -> L3/L4`, never locks `L1`).
    pub fn remove_consumer(&self, consumer_id: &str) -> bool {
        self.inner().core.remove_consumer(consumer_id)
    }

    /// Removes a consumer group and all its members by name (non-widening `L0 -> L2`).
    pub fn remove_consumer_group(&self, name: &str) -> bool {
        self.inner().core.remove_consumer_group(name)
    }

    /// Evicts consumers inactive longer than `timeout` and closes empty groups
    /// (non-widening `L0 -> L2`, never locks `L1`).
    pub fn clean_inactive_consumers(&self, timeout: Duration) -> usize {
        self.inner().core.clean_inactive_consumers(timeout)
    }

    /// Looks up a registered consumer by ID.
    pub fn get_consumer(&self, consumer_id: &str) -> Option<Consumer<T>> {
        self.inner().core.consumer_manager.get_consumer(consumer_id)
    }

    /// Looks up a registered consumer group by name.
    pub fn get_consumer_group(&self, name: &str) -> Option<ConsumerGroup<T>> {
        self.inner().core.consumer_manager.get_consumer_group(name)
    }

    /// Returns a snapshot of all currently registered consumers.
    pub fn get_all_consumers(&self) -> Vec<Consumer<T>> {
        self.inner().core.consumer_manager.get_all_consumers()
    }

    /// Returns a snapshot of all currently registered consumer groups.
    pub fn get_all_groups(&self) -> Vec<ConsumerGroup<T>> {
        self.inner().core.consumer_manager.get_all_groups()
    }

    /// Returns current queue statistics.
    pub fn get_queue_stats(&self) -> QueueStats {
        self.inner().get_queue_stats()
    }

    /// Returns statistics for all currently registered consumers.
    pub fn get_consumer_stats(&self) -> Vec<ConsumerStats> {
        self.inner().core.consumer_manager.all_consumer_stats()
    }

    /// Returns statistics for all currently registered consumer groups.
    pub fn get_group_stats(&self) -> Vec<ConsumerGroupStats> {
        self.inner().core.consumer_manager.all_group_stats()
    }

    /// Returns the number of currently registered consumers.
    pub fn consumer_count(&self) -> usize {
        self.inner().core.consumer_manager.consumer_count()
    }

    /// Returns the number of currently registered consumer groups.
    pub fn group_count(&self) -> usize {
        self.inner().core.consumer_manager.group_count()
    }

    /// Returns `true` if the queue currently retains zero items (lock-free).
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.inner().core.total_items.load(Ordering::Acquire) == 0
    }

    /// Returns currently tracked memory usage in bytes.
    pub fn get_memory_usage(&self) -> i64 {
        let _spine = self.inner().core.spine.read();
        self.inner().memory_tracker.memory_usage()
    }

    /// Updates the retention TTL.
    ///
    /// Setting a positive TTL does **not** override an explicit [`Queue::disable_expiration`].
    /// Rotates the capacity generation so blocked producers re-evaluate admission/fail-fast.
    pub fn set_ttl(&self, ttl: Duration) {
        let mut spine = self.inner().core.spine.write();
        spine.ttl = ttl;
        spine.capacity.rotate();
    }

    /// Returns the currently configured TTL.
    pub fn get_ttl(&self) -> Duration {
        let spine = self.inner().core.spine.read();
        spine.ttl
    }

    /// Enables TTL-based expiration and wakes blocked producers to re-evaluate.
    pub fn enable_expiration(&self) {
        let mut spine = self.inner().core.spine.write();
        spine.expiration_enabled = true;
        spine.capacity.rotate();
    }

    /// Disables TTL-based expiration and wakes blocked producers so they fail fast
    /// instead of hanging indefinitely.
    pub fn disable_expiration(&self) {
        let mut spine = self.inner().core.spine.write();
        spine.expiration_enabled = false;
        spine.capacity.rotate();
    }

    /// Manually runs a complete two-phase expiration wave and returns the count
    /// of reclaimed items. Returns `0` once shutdown has initiated.
    pub fn force_expiration(&self) -> usize {
        self.inner().force_expiration()
    }

    /// Returns a reference to the queue's singleton [`Metrics`] collector.
    pub fn metrics(&self) -> Arc<Metrics> {
        Arc::clone(&self.inner().metrics)
    }

    /// Returns a comprehensive metrics snapshot for the current reset window.
    pub fn get_metrics(&self) -> QueueMetricsSnapshot {
        self.inner().metrics.snapshot()
    }

    /// Returns the legacy compatibility metrics snapshot.
    pub fn get_legacy_metrics(&self) -> MetricsSnapshot {
        self.inner().metrics.legacy_snapshot()
    }

    /// Resets interval metrics counters, rates, and latency samples while
    /// preserving live gauges and lifetime Prometheus `*_total` counters.
    pub fn reset_metrics(&self) {
        self.inner().metrics.reset();
    }

    /// Formats all lifetime counters and current interval gauges in Prometheus
    /// 0.0.4 text exposition format.
    pub fn get_prometheus_metrics(&self) -> String {
        self.inner().metrics.get_prometheus_metrics()
    }

    /// Shuts down the queue idempotently, closing all consumers/groups, clearing
    /// retained items, waking blocked producers, and joining the background worker.
    pub fn close(&self) {
        self.inner().close();
    }

    /// Shuts down the queue idempotently while respecting `ctx` for waiting on
    /// completion. Teardown still completes once even if the caller's `ctx` expires.
    pub fn close_with_context(&self, ctx: &CancelContext) -> Result<()> {
        self.inner().close_with_context(ctx)
    }

    /// Test-only helper to backdate retained items' timestamps so TTL expiration
    /// can be exercised deterministically without sleeping.
    #[cfg(test)]
    pub(crate) fn backdate_all_items(&self, delta: Duration) {
        let spine = self.inner().core.spine.write();
        let mut cursor = spine.data.first_chunk();
        while let Some(chunk) = cursor {
            chunk.backdate_slots(delta);
            cursor = chunk.next();
        }
    }

    /// Test-only helper to arm `ChunkedList`'s staged batch rollback fault injector.
    #[cfg(test)]
    pub(crate) fn set_commit_failure_step(&self, step: i32) {
        let spine = self.inner().core.spine.read();
        spine.data.set_commit_failure_step(step);
    }

    /// Test-only helper returning a `Weak` to `QueueCore` to verify zero cycles on drop.
    #[cfg(test)]
    pub(crate) fn weak_core(&self) -> Weak<QueueCore<T>> {
        Arc::downgrade(&self.inner().core)
    }

    /// Test-only helper returning this queue's unique per-process ID for scoping test barriers.
    #[cfg(test)]
    pub(crate) fn queue_id(&self) -> u64 {
        self.inner().core.id
    }
}

enum CommitResult {
    Committed,
    CapacityUnavailable,
    Error(QueueError),
}

impl<T> QueueInner<T>
where
    T: PayloadSize + Clone + Send + Sync + 'static,
{
    fn start_expiration_worker(self: &Arc<Self>) {
        // Spawn worker if expiration check interval is positive (always >= 1ns after normalization).
        if self.config.expiration_check_interval.is_zero() {
            return;
        }
        self.expiration_worker_running
            .store(true, Ordering::Release);
        let worker_inner = Arc::clone(self);
        let handle = thread::Builder::new()
            .name(format!("mpmc-exp-{}", self.core.name))
            .spawn(move || {
                worker_inner.expiration_worker_loop();
            });

        match handle {
            Ok(h) => {
                *self
                    .worker_handle
                    .lock()
                    .unwrap_or_else(|e| e.into_inner()) = Some(h);
            }
            Err(_) => {
                self.expiration_worker_running
                    .store(false, Ordering::Release);
            }
        }
    }

    fn expiration_worker_loop(&self) {
        let interval = self.config.expiration_check_interval;
        let eviction_timeout = self.config.consumer_eviction_timeout;

        loop {
            // Wait until shutdown signals or interval elapses.
            if self.core.done.wait_timeout(interval) {
                break;
            }
            if self.core.is_shutdown_initiated() || self.core.is_closed() {
                break;
            }

            let should_expire = {
                let spine = self.core.spine.read();
                spine.expiration_enabled && !spine.ttl.is_zero()
            };
            if should_expire {
                let expired = self.run_expiration_wave();
                if expired > 0 {
                    self.metrics.record_expired(expired as i64);
                }
            }

            if let Some(timeout) = eviction_timeout
                && !timeout.is_zero()
                && !self.core.is_shutdown_initiated()
            {
                let _ = self.core.clean_inactive_consumers(timeout);
            }
        }

        self.expiration_worker_running
            .store(false, Ordering::Release);

        // Wake any waiting producers so they re-check reclamation_effective().
        let mut spine = self.core.spine.write();
        spine.capacity.rotate();
    }

    fn get_queue_stats(&self) -> QueueStats {
        let ttl = {
            let spine = self.core.spine.read();
            spine.ttl
        };
        QueueStats {
            name: self.core.name.clone(),
            total_items: self.core.total_items.load(Ordering::Acquire),
            memory_usage: self.memory_tracker.memory_usage(),
            memory_percent: self.memory_tracker.memory_usage_percent(),
            consumer_count: self.core.consumer_manager.consumer_count(),
            created_at: self.created_at,
            ttl,
        }
    }

    fn build_queue_data(&self, payload: T) -> Result<(QueueData<T>, i64)> {
        assert_no_locks_held("Queue::build_queue_data");
        let payload_bytes = self.memory_tracker.estimate_payload_size(&payload)?;
        let mut qd = QueueData::new(payload, &self.core.name);
        let meta_bytes = (qd.enqueue_event().queue_name.len() + qd.enqueue_event().event_type.len()) as i64;
        let size = add_i64(meta_bytes, payload_bytes)?;
        qd.set_trusted_size(size);
        Ok((qd, size))
    }

    fn try_enqueue(&self, payload: T) -> Result<()> {
        let start = Instant::now();
        let res = self.try_enqueue_raw(payload);
        let elapsed = if res.is_ok() {
            start.elapsed()
        } else {
            Duration::ZERO
        };
        let (had_err, mem_limit) = match &res {
            Ok(()) => (false, false),
            Err(e) => (true, e.is_memory_limit()),
        };
        self.metrics
            .record_enqueue(1, false, elapsed, had_err, mem_limit);
        res
    }

    fn try_enqueue_raw(&self, payload: T) -> Result<()> {
        if self.core.is_closed() {
            return Err(QueueError::queue_closed("enqueue"));
        }
        let (qd, size) = self.build_queue_data(payload)?;

        let mut spine = self.core.spine.write();
        if self.core.is_closed() {
            return Err(QueueError::queue_closed("enqueue"));
        }
        if let Some(max_items) = self.item_limit_rejects(&spine, 1) {
            return Err(QueueError::QueueFull { max_items });
        }
        spine.data.enqueue_one_validated(qd, size)?;
        drop(spine);

        self.core.notify_consumers_of_new_data();
        Ok(())
    }

    fn enqueue_with_context(&self, ctx: &CancelContext, payload: T) -> Result<()> {
        let start = Instant::now();
        let res = self.enqueue_one_inner(ctx, payload);
        let elapsed = if res.is_ok() {
            start.elapsed()
        } else {
            Duration::ZERO
        };
        let (had_err, mem_limit) = match &res {
            Ok(()) => (false, false),
            Err(e) => (true, e.is_memory_limit()),
        };
        self.metrics
            .record_enqueue(1, false, elapsed, had_err, mem_limit);
        res
    }

    fn enqueue_one_inner(&self, ctx: &CancelContext, payload: T) -> Result<()> {
        ctx.check()?;
        if self.core.is_closed() {
            return Err(QueueError::queue_closed("enqueue"));
        }
        let (qd, size) = self.build_queue_data(payload)?;
        let mut pending = Some(qd);

        self.await_capacity(ctx, "enqueue", size, 1, |spine| {
            let item = pending
                .take()
                .expect("single pending item consumed at most once");
            match spine.data.enqueue_one_validated(item, size) {
                Ok(()) => CommitResult::Committed,
                Err(QueueError::MemoryLimit { .. }) => CommitResult::CapacityUnavailable,
                Err(e) => CommitResult::Error(e),
            }
        })
    }

    fn try_enqueue_batch(&self, payloads: Vec<T>) -> Result<()> {
        let start = Instant::now();
        let item_count = payloads.len() as i64;
        let res = self.try_enqueue_batch_raw(payloads);
        let elapsed = if res.is_ok() {
            start.elapsed()
        } else {
            Duration::ZERO
        };
        let (had_err, mem_limit) = match &res {
            Ok(()) => (false, false),
            Err(e) => (true, e.is_memory_limit()),
        };
        self.metrics
            .record_enqueue(item_count, true, elapsed, had_err, mem_limit);
        res
    }

    fn try_enqueue_batch_raw(&self, payloads: Vec<T>) -> Result<()> {
        if self.core.is_closed() {
            return Err(QueueError::queue_closed("enqueue_batch"));
        }
        if payloads.is_empty() {
            return Ok(());
        }

        let (items, _total_dynamic) = self.prepare_batch(payloads)?;
        let item_count = items.len();

        let mut spine = self.core.spine.write();
        if self.core.is_closed() {
            return Err(QueueError::queue_closed("enqueue_batch"));
        }
        if let Some(max_items) = self.item_limit_rejects(&spine, item_count) {
            return Err(QueueError::QueueFull { max_items });
        }
        spine.data.enqueue_batch_validated(items)?;
        drop(spine);

        self.core.notify_consumers_of_new_data();
        Ok(())
    }

    fn enqueue_batch_with_context(&self, ctx: &CancelContext, payloads: Vec<T>) -> Result<()> {
        let start = Instant::now();
        let item_count = payloads.len() as i64;
        let res = self.enqueue_batch_inner(ctx, payloads);
        let elapsed = if res.is_ok() {
            start.elapsed()
        } else {
            Duration::ZERO
        };
        let (had_err, mem_limit) = match &res {
            Ok(()) => (false, false),
            Err(e) => (true, e.is_memory_limit()),
        };
        self.metrics
            .record_enqueue(item_count, true, elapsed, had_err, mem_limit);
        res
    }

    fn enqueue_batch_inner(&self, ctx: &CancelContext, payloads: Vec<T>) -> Result<()> {
        ctx.check()?;
        if self.core.is_closed() {
            return Err(QueueError::queue_closed("enqueue_batch"));
        }
        if payloads.is_empty() {
            return Ok(());
        }

        let (items, total_dynamic) = self.prepare_batch(payloads)?;
        let item_count = items.len();
        let mut pending = Some(items);

        self.await_capacity(ctx, "enqueue_batch", total_dynamic, item_count, |spine| {
            // Check memory fit BEFORE moving `pending` so retries retain the Vec
            // without extra clones.
            match spine.data.reservation_bytes(total_dynamic, item_count) {
                Ok(needed) => {
                    let current = self.memory_tracker.memory_usage();
                    let max_mem = self.memory_tracker.max_memory();
                    if current.checked_add(needed).is_none_or(|sum| sum > max_mem) {
                        return CommitResult::CapacityUnavailable;
                    }
                }
                Err(e) => return CommitResult::Error(e),
            }

            let batch = pending
                .take()
                .expect("pending batch consumed at most once");
            match spine.data.enqueue_batch_validated(batch) {
                Ok(()) => CommitResult::Committed,
                Err(QueueError::MemoryLimit { .. }) => CommitResult::CapacityUnavailable,
                Err(e) => CommitResult::Error(e),
            }
        })
    }

    fn prepare_batch(&self, payloads: Vec<T>) -> Result<(Vec<QueueData<T>>, i64)> {
        assert_no_locks_held("Queue::prepare_batch");
        let mut items = Vec::with_capacity(payloads.len());
        let mut total_dynamic = 0i64;
        for payload in payloads {
            let (qd, size) = self.build_queue_data(payload)?;
            total_dynamic = add_i64(total_dynamic, size)?;
            items.push(qd);
        }
        Ok((items, total_dynamic))
    }

    #[inline]
    fn reclamation_effective(&self, spine: &QueueSpine<T>) -> bool {
        spine.expiration_enabled
            && !spine.ttl.is_zero()
            && self.expiration_worker_running.load(Ordering::Acquire)
            && !self.config.expiration_check_interval.is_zero()
    }

    #[inline]
    fn item_limit_rejects(&self, spine: &QueueSpine<T>, item_count: usize) -> Option<i64> {
        let max_items = self.config.max_items?;
        if max_items <= 0 {
            return None;
        }
        let current = spine.data.total_items();
        if current.saturating_add(item_count as i64) > max_items {
            Some(max_items)
        } else {
            None
        }
    }

    fn prospective_reservation(
        &self,
        spine: &QueueSpine<T>,
        dynamic_bytes: i64,
        item_count: usize,
    ) -> Result<i64> {
        let needed = spine.data.reservation_bytes(dynamic_bytes, item_count)?;
        let _ = add_i64(self.memory_tracker.memory_usage(), needed)?;
        Ok(needed)
    }

    fn impossible_request(
        &self,
        spine: &QueueSpine<T>,
        dynamic_bytes: i64,
        item_count: usize,
    ) -> Option<QueueError> {
        // MaxItems evaluated first so QueueFull wins when both limits reject.
        if let Some(max_items) = self.config.max_items
            && max_items > 0
            && (item_count as i64) > max_items
        {
            return Some(QueueError::QueueFull { max_items });
        }

        let needed = match self.prospective_reservation(spine, dynamic_bytes, item_count) {
            Ok(n) => n,
            Err(e) => return Some(e),
        };
        let max_mem = self.memory_tracker.max_memory();
        if needed > max_mem {
            return Some(QueueError::MemoryLimit {
                current: self.memory_tracker.memory_usage(),
                max: max_mem,
                needed,
            });
        }
        None
    }

    fn capacity_error(
        &self,
        spine: &QueueSpine<T>,
        dynamic_bytes: i64,
        item_count: usize,
    ) -> QueueError {
        if let Some(max_items) = self.item_limit_rejects(spine, item_count) {
            return QueueError::QueueFull { max_items };
        }
        match self.prospective_reservation(spine, dynamic_bytes, item_count) {
            Ok(needed) => QueueError::MemoryLimit {
                current: self.memory_tracker.memory_usage(),
                max: self.memory_tracker.max_memory(),
                needed,
            },
            Err(e) => e,
        }
    }

    fn await_capacity<F>(
        &self,
        ctx: &CancelContext,
        operation: &'static str,
        dynamic_bytes: i64,
        item_count: usize,
        mut try_commit: F,
    ) -> Result<()>
    where
        F: FnMut(&mut QueueSpine<T>) -> CommitResult,
    {
        loop {
            ctx.check()?;

            let wait_gen = {
                let mut spine = self.core.spine.write();
                if self.core.is_closed() {
                    return Err(QueueError::queue_closed(operation));
                }

                if let Some(err) = self.impossible_request(&spine, dynamic_bytes, item_count) {
                    return Err(err);
                }

                if self.item_limit_rejects(&spine, item_count).is_none() {
                    // Pre-check memory so the closure never moves the item(s) if
                    // memory is currently insufficient.
                    let fits_memory = {
                        let needed = spine.data.reservation_bytes(dynamic_bytes, item_count)?;
                        let cur = self.memory_tracker.memory_usage();
                        let max_mem = self.memory_tracker.max_memory();
                        cur.checked_add(needed).is_some_and(|sum| sum <= max_mem)
                    };

                    if fits_memory {
                        match try_commit(&mut spine) {
                            CommitResult::Committed => {
                                drop(spine);
                                self.core.notify_consumers_of_new_data();
                                return Ok(());
                            }
                            CommitResult::CapacityUnavailable => {}
                            CommitResult::Error(e) => return Err(e),
                        }
                    }
                }

                if !self.reclamation_effective(&spine) {
                    return Err(self.capacity_error(&spine, dynamic_bytes, item_count));
                }

                spine.capacity.current_or_create()
            };

            // Zero locks held across barrier & blocking wait (ADR 0003).
            assert_no_locks_held("Queue::await_capacity before wait");

            match wait_capacity_generation(&wait_gen, &self.core.done, ctx, self.core.id) {
                CapacityWaitOutcome::Retry => continue,
                CapacityWaitOutcome::Cancelled => {
                    return Err(ctx.err().unwrap_or(QueueError::Cancelled));
                }
                CapacityWaitOutcome::Closed => {
                    return Err(QueueError::queue_closed(operation));
                }
            }
        }
    }

    /// Runs one complete two-phase expiration wave under `L0`:
    /// - Phase 1 (`L0 -> L1 -> L5`): trims expired prefix items, updates epoch,
    ///   rotates capacity generation if anything expired, then **releases `L1`**.
    /// - Phase 2 (`L0 -> L2 -> L3 -> L4`): publishes cursor updates and non-blocking
    ///   notifications outside `L1`, clearing the reused scratch buffer on exit.
    fn run_expiration_wave(&self) -> usize {
        if self.core.is_shutdown_initiated() || self.core.is_closed() {
            return 0;
        }

        let mut removal_buf = self.core.cleanup_publication_mutex.lock();
        if self.core.is_shutdown_initiated() || self.core.is_closed() {
            return 0;
        }

        // Phase 1: L0 -> L1 -> L5.
        let (total_expired, epoch, new_first_chunk) = {
            let mut spine = self.core.spine.write();
            if self.core.is_closed() || !spine.expiration_enabled || spine.ttl.is_zero() {
                return 0;
            }
            let ttl = spine.ttl;
            let now = Instant::now();
            let summary = spine
                .data
                .remove_expired_summary_into(ttl, now, &mut removal_buf);
            if summary.total_removed == 0 {
                removal_buf.clear();
                return 0;
            }
            let epoch = self.core.reclamation_epoch.fetch_add(1, Ordering::AcqRel) + 1;
            spine.capacity.rotate();
            (summary.total_removed, epoch, summary.new_first_chunk)
        };
        // L1 is now released!

        // Phase 2: L0 -> L2 -> L3 -> L4 (strictly outside L1).
        assert_lock_not_held(
            LockLevel::L1QueueSpine,
            "Queue::run_expiration_wave phase 2",
        );
        let publication = ExpirationPublication {
            epoch,
            expired_count: total_expired,
            new_first_chunk,
            removal_info: &removal_buf,
        };
        self.core.publish_expiration_under_l0(&publication);

        // Drop Arc<ChunkNode> references immediately while retaining Vec capacity.
        removal_buf.clear();
        total_expired
    }

    fn force_expiration(&self) -> usize {
        let expired = self.run_expiration_wave();
        if expired > 0 {
            self.metrics.record_expired(expired as i64);
        }
        expired
    }

    /// Initiates single-owner shutdown under `L0`, returning `true` for the one
    /// caller responsible for running `finish_shutdown`.
    fn begin_shutdown(&self) -> bool {
        let _l0 = self.core.cleanup_publication_mutex.lock();
        if self.core.shutdown_initiated.swap(true, Ordering::AcqRel) {
            return false;
        }
        self.core.closed.store(true, Ordering::Release);
        self.core.done.signal();
        true
    }

    /// Completes shutdown teardown outside `L0` while joining the background worker,
    /// then clears chunks, closes consumers/groups, wakes capacity waiters, and
    /// signals `close_done`.
    fn finish_shutdown(&self) {
        assert_no_locks_held("Queue::finish_shutdown");

        // Join expiration worker with ZERO locks held to avoid L0 deadlock.
        let handle = self
            .worker_handle
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        if let Some(h) = handle
            && h.thread().id() != thread::current().id()
        {
            let _ = h.join();
        }

        // Re-acquire L0 -> L1 to clear retained chunks & wake capacity waiters,
        // then release L1 before closing consumers/groups under L0 -> L2 -> L3 -> L4.
        let mut removal_buf = self.core.cleanup_publication_mutex.lock();
        removal_buf.clear();
        {
            let mut spine = self.core.spine.write();
            spine.data.clear();
            spine.capacity.rotate();
        }
        self.core.close_all_consumers_under_l0();
        drop(removal_buf);

        self.close_done.signal();
    }

    fn close(self: &Arc<Self>) {
        if self.begin_shutdown() {
            self.finish_shutdown();
        } else {
            self.close_done.wait();
        }
    }

    fn close_with_context(self: &Arc<Self>, ctx: &CancelContext) -> Result<()> {
        if self.begin_shutdown() {
            // If caller passed a cancellable or deadline context, run teardown on
            // a helper thread so the caller can return early on ctx expiry while
            // teardown still runs to completion exactly once.
            if ctx.has_deadline_or_token() {
                let this = Arc::clone(self);
                let _ = thread::Builder::new()
                    .name(format!("mpmc-close-{}", self.core.name))
                    .spawn(move || this.finish_shutdown());
            } else {
                self.finish_shutdown();
                return Ok(());
            }
        }

        if self.close_done.is_done() {
            return Ok(());
        }
        ctx.check()?;
        self.close_done.wait_with_context(ctx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cancel::CancelToken;
    use crate::payload::{DynamicPayload, Sizeable};
    use crate::readiness::barriers::install_capacity_barrier;
    use std::sync::Barrier;
    use std::sync::atomic::AtomicUsize;

    #[derive(Debug, Clone)]
    struct TrackingSizer {
        bytes: i64,
        calls: Arc<AtomicUsize>,
        panic_now: bool,
    }

    impl Sizeable for TrackingSizer {
        fn size(&self) -> i64 {
            assert_no_locks_held("TrackingSizer::size");
            self.calls.fetch_add(1, Ordering::AcqRel);
            if self.panic_now {
                panic!("boom from sizer");
            }
            self.bytes
        }
    }

    #[test]
    fn enqueue_try_enqueue_batch_and_consumer_delivery() {
        let q: Queue<String> = Queue::new("basic");
        let c1 = q.try_add_consumer().unwrap();
        let c2 = q.try_add_consumer().unwrap();

        q.try_enqueue("hello".to_owned()).unwrap();
        q.enqueue("world".to_owned()).unwrap();
        q.enqueue_batch(vec!["a".to_owned(), "b".to_owned()])
            .unwrap();
        // Empty batch succeeds without adding items.
        q.try_enqueue_batch(vec![]).unwrap();
        q.enqueue_batch(vec![]).unwrap();

        assert_eq!(q.get_queue_stats().total_items, 4);
        assert!(!q.is_empty());

        let items1: Vec<String> = (0..4)
            .map(|_| c1.try_read().unwrap().payload)
            .collect();
        let items2: Vec<String> = (0..4)
            .map(|_| c2.try_read().unwrap().payload)
            .collect();
        assert_eq!(items1, vec!["hello", "world", "a", "b"]);
        assert_eq!(items2, items1);
        assert!(c1.try_read().is_none());

        q.close();
        assert!(q.is_closed());
        assert!(q.try_enqueue("after".to_owned()).unwrap_err().is_closed());
        assert!(q.try_add_consumer().unwrap_err().is_closed());
    }

    #[test]
    fn pre_lock_sizing_rejects_negative_and_panicking_sizers_outside_locks() {
        let q = Queue::new("sizing");
        let calls = Arc::new(AtomicUsize::new(0));

        let neg = DynamicPayload::custom(TrackingSizer {
            bytes: -5,
            calls: Arc::clone(&calls),
            panic_now: false,
        });
        assert!(q.try_enqueue(neg).unwrap_err().is_invalid_payload_size());

        let panicking = DynamicPayload::custom(TrackingSizer {
            bytes: 10,
            calls: Arc::clone(&calls),
            panic_now: true,
        });
        assert!(q.enqueue(panicking).unwrap_err().is_invalid_payload_size());

        let valid = DynamicPayload::custom(TrackingSizer {
            bytes: 64,
            calls: Arc::clone(&calls),
            panic_now: false,
        });
        q.try_enqueue(valid).unwrap();
        assert_eq!(calls.load(Ordering::Acquire), 3);
        assert_eq!(q.get_queue_stats().total_items, 1);
    }

    #[test]
    fn capacity_fail_fast_rules_and_disable_expiration_wakes_producer() {
        // 1. Expiration disabled (TTL = 0) fails fast instead of hanging.
        let q_no_ttl: Queue<String> = Queue::with_config(
            "no-ttl",
            QueueConfig::default().with_ttl(Duration::ZERO).with_max_items(2),
        );
        q_no_ttl.enqueue("1".into()).unwrap();
        q_no_ttl.enqueue("2".into()).unwrap();
        let err = q_no_ttl.enqueue("3".into()).unwrap_err();
        assert!(err.is_queue_full());

        // 2. MaxItems beats MemoryLimit when both reject an impossible batch.
        let q_both: Queue<Vec<u8>> = Queue::with_config(
            "both",
            QueueConfig::default()
                .with_ttl(Duration::from_secs(60))
                .with_max_items(2)
                .with_max_memory(default_chunk_overhead_bytes::<Vec<u8>>() + 100),
        );
        let err = q_both
            .enqueue_batch(vec![vec![0u8; 200], vec![0u8; 200], vec![0u8; 200]])
            .unwrap_err();
        assert!(err.is_queue_full());

        // 3. Impossible single item fails immediately even with active expiration.
        let err = q_both.enqueue(vec![0u8; 500]).unwrap_err();
        assert!(err.is_memory_limit());

        // 4. Blocking producer waiting on full queue wakes and fails fast on disable_expiration().
        let q_wait: Queue<String> = Queue::with_config(
            "wait-disable",
            QueueConfig::default()
                .with_ttl(Duration::from_secs(60))
                .with_expiration_check_interval(Duration::from_secs(30))
                .with_max_items(1),
        );
        q_wait.enqueue("fill".into()).unwrap();

        let arrived = Arc::new(Barrier::new(2));
        let arrived_b = Arc::clone(&arrived);
        let guard = install_capacity_barrier(q_wait.queue_id(), move || {
            arrived_b.wait();
        });

        let q_prod = q_wait.clone();
        let prod = thread::spawn(move || q_prod.enqueue("blocked".into()));
        arrived.wait();
        drop(guard);
        // Give producer a moment to park on Condvar, then disable expiration.
        thread::sleep(Duration::from_millis(15));
        q_wait.disable_expiration();

        let res = prod.join().unwrap();
        assert!(res.unwrap_err().is_queue_full());

        // set_ttl does NOT re-enable explicit disable_expiration().
        q_wait.set_ttl(Duration::from_secs(10));
        assert_eq!(q_wait.get_ttl(), Duration::from_secs(10));
        assert!(q_wait.enqueue("still-full".into()).unwrap_err().is_queue_full());
    }

    #[test]
    fn blocking_enqueue_unblocks_after_force_expiration_and_background_worker() {
        let q: Queue<String> = Queue::with_config(
            "expire-unblock",
            QueueConfig::default()
                .with_ttl(Duration::from_millis(40))
                .with_expiration_check_interval(Duration::from_millis(15))
                .with_max_items(2),
        );
        let c = q.try_add_consumer().unwrap();
        let notif = c.notification_channel();

        q.enqueue("a".into()).unwrap();
        q.enqueue("b".into()).unwrap();
        // Blocking enqueue should wait for automatic background expiration, then succeed!
        let ctx = CancelContext::with_timeout(Duration::from_secs(2));
        q.enqueue_with_context(&ctx, "c".into()).unwrap();

        // Notification channel received expired count from background worker.
        let expired_notified = notif.recv_timeout(Duration::from_secs(1)).unwrap();
        assert!(expired_notified >= Some(1));

        // Consumer heals forward to the surviving item "c".
        let got = c.read_with_context(&ctx).unwrap().unwrap();
        assert_eq!(got.payload, "c");

        let m = q.get_metrics();
        assert!(m.total_expired >= 2);
        assert_eq!(m.enqueued_items, 3);
    }

    #[test]
    fn two_phase_force_expiration_and_post_shutdown_noop() {
        let q: Queue<String> = Queue::with_config(
            "two-phase",
            QueueConfig::default()
                .with_ttl(Duration::from_secs(10))
                .with_expiration_check_interval(Duration::from_secs(60)),
        );
        let c = q.try_add_consumer().unwrap();
        q.enqueue("old1".into()).unwrap();
        q.enqueue("old2".into()).unwrap();
        q.backdate_all_items(Duration::from_secs(20));
        q.enqueue("fresh".into()).unwrap();

        let expired = q.force_expiration();
        assert_eq!(expired, 2);
        assert_eq!(q.get_queue_stats().total_items, 1);
        assert_eq!(c.try_read().unwrap().payload, "fresh");

        q.close();
        assert_eq!(q.force_expiration(), 0);
    }

    #[test]
    fn staged_batch_rollback_on_injected_fault_refunds_memory() {
        let q: Queue<String> = Queue::new("rollback");
        let before_mem = q.get_memory_usage();
        q.set_commit_failure_step(1);

        let err = q.try_enqueue_batch(vec!["x".into(), "y".into()]).unwrap_err();
        assert!(!err.is_closed());
        assert_eq!(q.get_queue_stats().total_items, 0);
        assert_eq!(q.get_memory_usage(), before_mem);

        q.set_commit_failure_step(0);
        q.try_enqueue_batch(vec!["x".into(), "y".into()]).unwrap();
        assert_eq!(q.get_queue_stats().total_items, 2);
    }

    #[test]
    fn enqueue_with_context_cancellation_and_close_with_context() {
        let q: Queue<String> = Queue::with_config(
            "ctx",
            QueueConfig::default()
                .with_ttl(Duration::from_secs(60))
                .with_expiration_check_interval(Duration::from_secs(60))
                .with_max_items(1),
        );
        q.enqueue("full".into()).unwrap();

        let (src, tok) = CancelToken::new();
        let ctx = CancelContext::with_token(tok);
        let q2 = q.clone();
        let t = thread::spawn(move || q2.enqueue_with_context(&ctx, "wait".into()));
        thread::sleep(Duration::from_millis(15));
        src.cancel();
        assert!(t.join().unwrap().unwrap_err().is_cancelled());

        // Concurrent close_with_context callers both complete cleanly.
        let done = q.done();
        let q3 = q.clone();
        let c1 = thread::spawn(move || q3.close_with_context(&CancelContext::with_timeout(Duration::from_secs(2))));
        let c2 = q.close_with_context(&CancelContext::with_timeout(Duration::from_secs(2)));
        assert!(c1.join().unwrap().is_ok());
        assert!(c2.is_ok());
        assert!(done.is_done());
    }

    #[test]
    fn drop_closes_worker_and_leaves_zero_reference_cycles() {
        let weak_core = {
            let q: Queue<u64> = Queue::with_config(
                "raii",
                QueueConfig::default().with_expiration_check_interval(Duration::from_millis(10)),
            );
            let _c = q.try_add_consumer().unwrap();
            let _g = q.try_add_consumer_group("workers").unwrap();
            q.enqueue(42).unwrap();
            let weak = q.weak_core();
            assert!(weak.upgrade().is_some());
            weak
        };
        // After Queue, Consumer, and ConsumerGroup are dropped, QueueCore must be freed!
        assert!(weak_core.upgrade().is_none());
    }

    #[test]
    fn end_to_end_metrics_and_prometheus_exposition() {
        let q: Queue<String> = Queue::with_config(
            "orders",
            QueueConfig::default()
                .with_ttl(Duration::from_secs(60))
                .with_max_items(3),
        );
        let c = q.try_add_consumer().unwrap();

        q.enqueue("a".into()).unwrap();
        q.enqueue_batch(vec!["b".into(), "c".into()]).unwrap();
        assert!(q.try_enqueue("overflow".into()).unwrap_err().is_queue_full());

        let _ = c.try_read().unwrap();
        let batch = c.try_read_batch(5);
        assert_eq!(batch.len(), 2);

        let snap = q.get_metrics();
        assert_eq!(snap.queue_name, "orders");
        assert_eq!(snap.total_items, 3);
        assert_eq!(snap.consumer_count, 1);
        assert_eq!(snap.enqueue_attempts, 3);
        assert_eq!(snap.enqueue_successes, 2);
        assert_eq!(snap.enqueued_items, 3);
        assert_eq!(snap.enqueue_errors, 1);
        assert_eq!(snap.dequeue_successes, 2);
        assert_eq!(snap.dequeued_items, 3);

        q.reset_metrics();
        let after = q.get_metrics();
        assert_eq!(after.enqueued_items, 0);
        assert_eq!(after.dequeued_items, 0);
        assert_eq!(after.total_items, 3);

        let prom = q.get_prometheus_metrics();
        assert!(prom.contains("mpmc_queue_enqueued_items_total{queue=\"orders\"} 3\n"));
        assert!(prom.contains("mpmc_queue_dequeued_items_total{queue=\"orders\"} 3\n"));
        assert!(prom.contains("mpmc_queue_depth{queue=\"orders\"} 3\n"));
    }
}
