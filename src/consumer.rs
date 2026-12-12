//! Independent broadcast consumers and competing group-member consumers (`L4`).
//!
//! Each [`Consumer`] holds:
//! - A unique [`Uuid`] and string identifier.
//! - An independent cursor `(chunk, index_in_chunk)` (or delegates cursor
//!   operations to its owning [`crate::ConsumerGroup`] when grouped).
//! - A bounded circular [`DequeueRecord`] ring buffer (`max_history`, default `1000`).
//! - Packed 64-bit atomic readiness state with separate observational (`ready()`)
//!   and eligibility (blocking `read*`) generations plus Dekker clear-then-recheck.
//! - Bounded non-blocking expiration notifications (`notification_channel()`) and
//!   cancellable channel streaming (`native_channel(ctx)`).
//! - Opaque validated checkpoints (`cursor()` / `restore_cursor()`).
//!
//! All read paths follow ADR-0003's snapshot-before-read discipline and never
//! invoke user predicates or block while holding any `L0..=L5` lock.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, Weak};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant, SystemTime};

use uuid::Uuid;

use crate::cancel::CancelContext;
use crate::chunk::{ChunkNode, ConsumerCursor};
use crate::config::CHUNK_SIZE;
use crate::consumer_group::ConsumerGroupInner;
use crate::consumer_manager::{ConsumerStats, QueueCore};
use crate::data::QueueData;
use crate::error::{QueueError, Result};
use crate::payload::DynamicPayload;
use crate::readiness::{
    DequeueOutcome, DoneHandle, ExpirationPublication, NOTIFICATION_CHANNEL_CAPACITY,
    NotificationHub, NotificationReceiver, ReadinessAtomics, ReadinessGenerations, ReadySignal,
    adjust_expired_cursor, calculate_expired_count, run_read_barrier, run_read_snapshot_barrier,
    run_ready_barrier,
};
use crate::sync_order::{CachePadded, L4Mutex, assert_no_locks_held};

/// Cap on upfront `Vec` preallocation for large batch limits (matching Go's
/// `maxBatchPrealloc = 1024`).
const MAX_BATCH_PREALLOC: usize = 1024;

#[inline]
fn batch_capacity(limit: usize) -> usize {
    limit.min(MAX_BATCH_PREALLOC)
}

/// Record of a single item read by a consumer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DequeueRecord {
    /// Monotonic queue-assigned identifier of the dequeued [`QueueData`] item.
    pub data_id: u64,
    /// Wall-clock timestamp recorded when the item was dequeued.
    pub timestamp: SystemTime,
}

/// Bounded FIFO ring buffer storing the most recent `capacity` [`DequeueRecord`]s.
struct HistoryRing {
    records: Vec<DequeueRecord>,
    capacity: usize,
    head: usize,
    len: usize,
}

impl HistoryRing {
    fn new(capacity: usize) -> Self {
        Self {
            records: Vec::new(),
            capacity,
            head: 0,
            len: 0,
        }
    }

    fn push(&mut self, record: DequeueRecord) {
        if self.capacity == 0 {
            return;
        }
        if self.records.len() < self.capacity {
            self.records.push(record);
            self.len = self.records.len();
        } else {
            self.records[self.head] = record;
            self.head = (self.head + 1) % self.capacity;
            self.len = self.capacity;
        }
    }

    fn snapshot(&self) -> Vec<DequeueRecord> {
        if self.len == 0 {
            return Vec::new();
        }
        let mut out = Vec::with_capacity(self.len);
        if self.records.len() < self.capacity || self.head == 0 {
            out.extend_from_slice(&self.records[..self.len]);
        } else {
            out.extend_from_slice(&self.records[self.head..]);
            out.extend_from_slice(&self.records[..self.head]);
        }
        out
    }

    #[inline]
    fn len(&self) -> usize {
        self.len
    }
}

/// Result of [`Consumer::read_batch_with_context`], preserving Go's partial
/// non-empty batch plus cancellation/deadline error contract losslessly.
///
/// - `items == None && error == None`: consumer, group, or queue closed before
///   the first item was read (or `limit == 0`).
/// - `items == None && error == Some(err)`: `ctx` cancelled/timed out before
///   any item was read.
/// - `items == Some(vec) && error == None`: 1..=`limit` items read cleanly.
/// - `items == Some(vec) && error == Some(err)`: >= 1 items read before `ctx`
///   ended mid-batch.
#[derive(Debug, Clone)]
pub struct BatchRead<T = DynamicPayload> {
    /// Items read before the batch limit, backlog exhaustion, closure, or cancellation.
    pub items: Option<Vec<QueueData<T>>>,
    /// Cancellation or deadline error encountered before or during the batch read, if any.
    pub error: Option<QueueError>,
}

/// Mutable consumer state guarded by `L4` (`ConsumerInner::state`).
struct ConsumerState<T> {
    chunk: Option<Arc<ChunkNode<T>>>,
    index_in_chunk: usize,
    last_applied_epoch: u64,
    last_read_time: SystemTime,
    last_read_instant: Instant,
    history: HistoryRing,
    total_items_read: i64,
    readiness: ReadinessGenerations,
}

/// Shared internal state of an independent or grouped consumer (`L4`).
pub(crate) struct ConsumerInner<T> {
    uuid: Uuid,
    id: String,
    queue: Weak<QueueCore<T>>,
    group: Option<Arc<ConsumerGroupInner<T>>>,
    readiness_atomics: ReadinessAtomics,
    state: CachePadded<L4Mutex<ConsumerState<T>>>,
    notification_hub: Arc<NotificationHub>,
    closed: CachePadded<AtomicBool>,
    done: DoneHandle,
}

impl<T> ConsumerInner<T>
where
    T: Clone + Send + Sync + 'static,
{
    /// Constructs a new independent broadcast consumer.
    #[allow(dead_code)] // Consumed by Phase 5 `Queue`.
    pub(crate) fn new_independent(
        uuid: Uuid,
        queue: Weak<QueueCore<T>>,
        initial_chunk: Option<Arc<ChunkNode<T>>>,
        has_data: bool,
        epoch: u64,
        max_history: usize,
    ) -> Arc<Self> {
        let atomics = ReadinessAtomics::new();
        let mut gens = ReadinessGenerations::new();
        if has_data {
            gens.publish(&atomics, true);
        }

        let now_sys = SystemTime::now();
        let now_inst = Instant::now();

        Arc::new(Self {
            uuid,
            id: uuid.to_string(),
            queue,
            group: None,
            readiness_atomics: atomics,
            state: CachePadded::new(L4Mutex::new(ConsumerState {
                chunk: initial_chunk,
                index_in_chunk: 0,
                last_applied_epoch: epoch,
                last_read_time: now_sys,
                last_read_instant: now_inst,
                history: HistoryRing::new(max_history),
                total_items_read: 0,
                readiness: gens,
            })),
            notification_hub: NotificationHub::new(NOTIFICATION_CHANNEL_CAPACITY),
            closed: CachePadded::new(AtomicBool::new(false)),
            done: DoneHandle::new(),
        })
    }

    /// Constructs a new member consumer attached to `group`.
    pub(crate) fn new_group_member(
        uuid: Uuid,
        queue: Weak<QueueCore<T>>,
        group: Arc<ConsumerGroupInner<T>>,
        initial_readable: bool,
        max_history: usize,
    ) -> Arc<Self> {
        let atomics = ReadinessAtomics::new();
        let mut gens = ReadinessGenerations::new();
        if initial_readable {
            gens.publish(&atomics, true);
        }

        let now_sys = SystemTime::now();
        let now_inst = Instant::now();

        Arc::new(Self {
            uuid,
            id: uuid.to_string(),
            queue,
            group: Some(group),
            readiness_atomics: atomics,
            state: CachePadded::new(L4Mutex::new(ConsumerState {
                chunk: None,
                index_in_chunk: 0,
                last_applied_epoch: 0,
                last_read_time: now_sys,
                last_read_instant: now_inst,
                history: HistoryRing::new(max_history),
                total_items_read: 0,
                readiness: gens,
            })),
            notification_hub: NotificationHub::new(NOTIFICATION_CHANNEL_CAPACITY),
            closed: CachePadded::new(AtomicBool::new(false)),
            done: DoneHandle::new(),
        })
    }

    #[inline]
    pub(crate) fn id_str(&self) -> &str {
        &self.id
    }

    #[inline]
    pub(crate) fn uuid(&self) -> Uuid {
        self.uuid
    }

    #[inline]
    pub(crate) fn is_grouped(&self) -> bool {
        self.group.is_some()
    }

    #[inline]
    pub(crate) fn group_ref(&self) -> Option<&Arc<ConsumerGroupInner<T>>> {
        self.group.as_ref()
    }

    #[inline]
    pub(crate) fn belongs_to_group(&self, target: &Arc<ConsumerGroupInner<T>>) -> bool {
        self.group
            .as_ref()
            .is_some_and(|g| Arc::ptr_eq(g, target))
    }

    #[inline]
    pub(crate) fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    #[inline]
    pub(crate) fn done_handle(&self) -> DoneHandle {
        self.done.clone()
    }

    #[inline]
    pub(crate) fn notification_receiver(&self) -> NotificationReceiver {
        NotificationReceiver::new(Arc::clone(&self.notification_hub))
    }

    /// Returns `true` if this consumer, its group, or its parent queue is closed
    /// or shutting down.
    #[inline]
    pub(crate) fn is_terminal(&self) -> bool {
        if self.is_closed() {
            return true;
        }
        if let Some(group) = &self.group
            && group.is_closed()
        {
            return true;
        }
        match self.queue.upgrade() {
            None => true,
            Some(core) => core.is_closed() || core.is_shutdown_initiated(),
        }
    }

    /// Lock-free enqueue readiness fast path for independent consumers.
    ///
    /// - Already readable -> 0 locks.
    /// - Not readable, no waiters -> single CAS, 0 locks.
    /// - Waiters present -> acquires `L4` to close open generations.
    #[allow(dead_code)] // Consumed by Phase 5 `Queue`.
    pub(crate) fn publish_backlog_gain(&self) {
        if self.is_closed() {
            return;
        }
        if !self.readiness_atomics.try_publish_backlog_gain_lock_free() {
            return;
        }
        let mut state = self.state.lock();
        if self.is_closed() {
            state.readiness.mark_terminal(&self.readiness_atomics);
            return;
        }
        state.readiness.publish(&self.readiness_atomics, true);
    }

    /// Mirrors parent group readiness onto this member under `L3 -> L4`.
    pub(crate) fn apply_group_readiness(&self, readable: bool, terminal: bool) {
        let mut state = self.state.lock();
        if terminal || self.is_closed() {
            state.readiness.mark_terminal(&self.readiness_atomics);
        } else {
            state.readiness.publish(&self.readiness_atomics, readable);
        }
    }

    /// Records a member's dequeue history and activity timestamp while the
    /// group holds `L3` (`L3 -> L4`).
    pub(crate) fn record_member_dequeue(&self, data_id: u64, committed_at: Instant) {
        let mut state = self.state.lock();
        let now_sys = SystemTime::now();
        state.last_read_time = now_sys;
        state.last_read_instant = committed_at;
        state.history.push(DequeueRecord {
            data_id,
            timestamp: now_sys,
        });
        state.total_items_read += 1;
    }

    /// Marks this consumer permanently closed locally under `L4`, closing open
    /// readiness generations, notification hub, and `done`.
    pub(crate) fn close_local(&self) -> bool {
        let mut state = self.state.lock();
        let newly_closed = self
            .closed
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_ok();
        state.readiness.mark_terminal(&self.readiness_atomics);
        drop(state);

        if newly_closed {
            self.done.signal();
            self.notification_hub.close();
        }
        newly_closed
    }

    /// Dekker clear-then-recheck on an independent consumer's cursor while
    /// caller holds `L4` (never holds `L1`).
    fn reconcile_readiness_locked(&self, state: &mut ConsumerState<T>, core: &QueueCore<T>) {
        if self.is_closed() || core.is_closed() || core.is_shutdown_initiated() {
            state.readiness.mark_terminal(&self.readiness_atomics);
            return;
        }
        // Step 1: clear FLAG_READABLE before checking atomic backlog.
        state.readiness.publish(&self.readiness_atomics, false);
        ReadinessAtomics::dekker_fence();
        // Step 2: lock-free atomic recheck.
        if core.has_data_from(state.chunk.as_ref(), state.index_in_chunk) {
            state.readiness.publish(&self.readiness_atomics, true);
        }
    }

    /// Returns a level-triggered [`ReadySignal`] (observational generation).
    pub(crate) fn ready(&self) -> ReadySignal {
        run_ready_barrier(&self.id);
        if let Some(_group) = &self.group {
            if self.readiness_atomics.satisfied() || self.is_terminal() {
                return ReadySignal::satisfied();
            }
            // Mirror member terminal state if closed before observing group.
            let mut state = self.state.lock();
            if self.is_terminal() {
                state.readiness.mark_terminal(&self.readiness_atomics);
                return ReadySignal::satisfied();
            }
            return state.readiness.observe(&self.readiness_atomics);
        }

        if self.readiness_atomics.satisfied() || self.is_terminal() {
            return ReadySignal::satisfied();
        }
        let mut state = self.state.lock();
        if self.is_terminal() {
            state.readiness.mark_terminal(&self.readiness_atomics);
            return ReadySignal::satisfied();
        }
        state.readiness.observe(&self.readiness_atomics)
    }

    /// Phase 2 epoch-fenced expiration update for an independent consumer
    /// (`L4`, never `L1`).
    pub(crate) fn on_items_expired(&self, pub_: &ExpirationPublication<'_, T>) {
        if self.is_grouped() {
            return;
        }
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

    /// Uninstrumented single-item non-blocking read backing all read APIs.
    pub(crate) fn try_read_raw(&self) -> Option<(QueueData<T>, Instant)> {
        if let Some(group) = &self.group {
            return group.try_read_shared_for_member(Some(self));
        }
        self.try_read_independent()
    }

    /// Snapshot-before-read for an independent consumer (`L4` -> unlock -> `L1 (R) -> L5 (R)` -> unlock -> `L4`).
    fn try_read_independent(&self) -> Option<(QueueData<T>, Instant)> {
        let core = self.queue.upgrade()?;

        loop {
            if self.is_closed() || core.is_closed() || core.is_shutdown_initiated() {
                return None;
            }

            // Step 1: Snapshot under L4.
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

            // Step 2a: Lazy cursor initialization on previously empty queue.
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

            // Step 2b: Self-heal or value-copy slot under L1 (R) -> L5 (R).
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
                    continue;
                }
                ProbeResult::Slot(item, effective_index) => {
                    run_read_snapshot_barrier(&self.id);

                    let mut state = self.state.lock();
                    if self.is_closed() || core.is_closed() || core.is_shutdown_initiated() {
                        return None;
                    }
                    let same_cursor = state
                        .chunk
                        .as_ref()
                        .is_some_and(|c| Arc::ptr_eq(c, &chunk_arc))
                        && state.index_in_chunk == index
                        && state.last_applied_epoch == epoch;
                    if !same_cursor {
                        // Concurrent reader on same Consumer handle, RestoreCursor,
                        // or expiration wave updated our cursor; retry.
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

                    let committed_at = Instant::now();
                    let now_sys = SystemTime::now();
                    state.last_read_time = now_sys;
                    state.last_read_instant = committed_at;
                    state.history.push(DequeueRecord {
                        data_id: item.id,
                        timestamp: now_sys,
                    });
                    state.total_items_read += 1;

                    if !core.has_data_from(state.chunk.as_ref(), state.index_in_chunk) {
                        self.reconcile_readiness_locked(&mut state, &core);
                    }

                    drop(state);
                    return Some((item, committed_at));
                }
            }
        }
    }

    /// Parks on this consumer's (or its group's) eligibility generation until
    /// readable, terminal, or `ctx` cancels/times out.
    ///
    /// Returns `Ok(true)` if caller should retry reading, `Ok(false)` if
    /// terminal, or `Err(ctx_err)` if `ctx` ended while blocked.
    fn await_readable(&self, ctx: &CancelContext) -> Result<bool> {
        assert_no_locks_held("ConsumerInner::await_readable");

        let (elig_opt, is_terminal) = if let Some(group) = &self.group {
            if self.is_closed() {
                (None, true)
            } else {
                group.wait_eligibility()
            }
        } else {
            let mut state = self.state.lock();
            if self.is_terminal() {
                state.readiness.mark_terminal(&self.readiness_atomics);
                (None, true)
            } else {
                state.readiness.wait(&self.readiness_atomics)
            }
        };

        if is_terminal {
            return Ok(false);
        }
        let Some(elig_gen) = elig_opt else {
            // Immediately readable!
            return Ok(true);
        };

        // Wire wake callbacks from all terminal / cancellation sources.
        let gen_self = Arc::clone(&elig_gen);
        let _self_guard = self.done.register_wake(move || gen_self.notify_waiters());

        let _group_guard = self.group.as_ref().and_then(|group| {
            let gen_group = Arc::clone(&elig_gen);
            group
                .done_handle()
                .register_wake(move || gen_group.notify_waiters())
        });

        let core_opt = self.queue.upgrade();
        let _queue_guard = core_opt.as_ref().and_then(|core| {
            let gen_queue = Arc::clone(&elig_gen);
            core.done.register_wake(move || gen_queue.notify_waiters())
        });

        let _ctx_guard = ctx.token().and_then(|token| {
            let gen_ctx = Arc::clone(&elig_gen);
            token.register_wake(move || gen_ctx.notify_waiters())
        });

        run_read_barrier(&self.id);

        elig_gen.wait_while_with_context(ctx, || {
            elig_gen.is_closed() || self.is_terminal() || ctx.is_done()
        });

        // If eligibility generation closed (data arrived), let caller try reading
        // before deciding cancellation vs data!
        if elig_gen.is_closed() {
            return Ok(true);
        }
        if let Some(err) = ctx.err() {
            return Err(err);
        }
        Ok(!self.is_terminal())
    }

    /// Core blocking read loop backing `read`, `read_with_context`, `read_batch*`,
    /// and `read_where*`.
    ///
    /// Readable data always wins over simultaneous cancellation.
    pub(crate) fn read_with_context_raw(
        &self,
        ctx: &CancelContext,
    ) -> Result<Option<(QueueData<T>, Instant)>> {
        assert_no_locks_held("ConsumerInner::read_with_context_raw");

        loop {
            if let Some(item) = self.try_read_raw() {
                return Ok(Some(item));
            }
            if let Some(err) = ctx.err() {
                return Err(err);
            }
            if self.is_terminal() {
                return Ok(None);
            }
            match self.await_readable(ctx) {
                Ok(true) => continue,
                Ok(false) => {
                    // One final check in case data beat shutdown.
                    if let Some(item) = self.try_read_raw() {
                        return Ok(Some(item));
                    }
                    return Ok(None);
                }
                Err(err) => {
                    // Readable data still wins if it became available right as
                    // cancellation fired.
                    if let Some(item) = self.try_read_raw() {
                        return Ok(Some(item));
                    }
                    return Err(err);
                }
            }
        }
    }

    /// Captures an opaque validated checkpoint for an independent consumer
    /// (`L1 (R) -> L2 (R) -> L4`).
    pub(crate) fn cursor(self: &Arc<Self>) -> Result<ConsumerCursor> {
        if self.is_grouped() {
            return Err(QueueError::invalid_position(
                0,
                "cursors are not supported for consumer group members",
            ));
        }
        let Some(core) = self.queue.upgrade() else {
            return Err(QueueError::queue_closed("cursor"));
        };
        if self.is_closed() || core.is_closed() || core.is_shutdown_initiated() {
            return Err(QueueError::queue_closed("cursor"));
        }

        let spine = core.spine.read();
        if core.is_closed() || core.is_shutdown_initiated() {
            return Err(QueueError::queue_closed("cursor"));
        }
        if !core.consumer_manager.owns_independent_consumer(self) {
            return Err(QueueError::queue_closed("cursor"));
        }

        let state = self.state.lock();
        if self.is_closed() {
            return Err(QueueError::queue_closed("cursor"));
        }

        let clear_gen = spine.data.clear_generation();
        let offset = match &state.chunk {
            None => spine.data.base_offset(),
            Some(chunk) => {
                if chunk.is_reclaimed() {
                    spine.data.base_offset()
                } else {
                    spine
                        .data
                        .offset_at_position(Some(chunk), state.index_in_chunk, true)
                        .unwrap_or_else(|_| spine.data.base_offset())
                }
            }
        };

        Ok(ConsumerCursor::new_issued(
            core.id, self.uuid, offset, clear_gen,
        ))
    }

    /// Restores a previously captured [`ConsumerCursor`] (`L1 (R) -> L2 (R) -> L4`).
    pub(crate) fn restore_cursor(self: &Arc<Self>, cursor: &ConsumerCursor) -> Result<()> {
        if self.is_grouped() {
            return Err(QueueError::invalid_position(
                0,
                "cursors are not supported for consumer group members",
            ));
        }
        if !cursor.is_issued() {
            return Err(QueueError::invalid_position(
                0,
                "cursor was not issued by Consumer::cursor",
            ));
        }
        let Some(core) = self.queue.upgrade() else {
            return Err(QueueError::queue_closed("restore_cursor"));
        };
        if self.is_closed() || core.is_closed() || core.is_shutdown_initiated() {
            return Err(QueueError::queue_closed("restore_cursor"));
        }
        if cursor.queue_id != core.id {
            return Err(QueueError::invalid_position(
                cursor.offset as i64,
                "cursor belongs to a different queue",
            ));
        }
        if cursor.consumer_id != self.uuid {
            return Err(QueueError::invalid_position(
                cursor.offset as i64,
                "cursor belongs to a different consumer",
            ));
        }

        let spine = core.spine.read();
        if core.is_closed() || core.is_shutdown_initiated() {
            return Err(QueueError::queue_closed("restore_cursor"));
        }
        if !core.consumer_manager.owns_independent_consumer(self) {
            return Err(QueueError::queue_closed("restore_cursor"));
        }

        if cursor.clear_generation != spine.data.clear_generation() {
            return Err(QueueError::invalid_position(
                cursor.offset as i64,
                "cursor invalidated by queue clear",
            ));
        }

        let base = spine.data.base_offset();
        let next = spine.data.next_offset();
        if cursor.offset < base || cursor.offset > next {
            return Err(QueueError::invalid_position(
                cursor.offset as i64,
                format!(
                    "cursor offset {} is outside retained stream range [{}..={}]",
                    cursor.offset, base, next,
                ),
            ));
        }
        let (target_chunk, target_index) = spine.data.position_at_offset(cursor.offset);

        let cur_epoch = core.current_reclamation_epoch();
        let has_backlog = core.has_data_from(target_chunk.as_ref(), target_index);

        let mut state = self.state.lock();
        if self.is_closed() {
            return Err(QueueError::queue_closed("restore_cursor"));
        }
        state.chunk = target_chunk;
        state.index_in_chunk = target_index;
        if cur_epoch > state.last_applied_epoch {
            state.last_applied_epoch = cur_epoch;
        }
        state.readiness.publish(&self.readiness_atomics, has_backlog);
        Ok(())
    }

    #[allow(dead_code)] // Consumed by Phase 5 `Queue`.
    pub(crate) fn last_read_instant(&self) -> Instant {
        self.state.lock().last_read_instant
    }

    pub(crate) fn last_read_time(&self) -> SystemTime {
        self.state.lock().last_read_time
    }

    pub(crate) fn dequeue_history(&self) -> Vec<DequeueRecord> {
        self.state.lock().history.snapshot()
    }

    pub(crate) fn has_more_data(&self) -> bool {
        if self.is_terminal() {
            return false;
        }
        if let Some(group) = &self.group {
            return group.has_more_data();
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

    pub(crate) fn unread_count(&self) -> usize {
        if self.is_terminal() {
            return 0;
        }
        if let Some(group) = &self.group {
            return group.unread_count();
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

    pub(crate) fn stats(&self) -> ConsumerStats {
        let (last_read_time, history_len, total_items_read) = {
            let state = self.state.lock();
            (
                state.last_read_time,
                state.history.len(),
                state.total_items_read,
            )
        };
        ConsumerStats {
            id: self.id.clone(),
            group_name: self.group.as_ref().map(|g| g.name().to_owned()),
            last_read_time,
            unread_count: self.unread_count(),
            history_len,
            total_items_read,
            closed: self.is_closed(),
        }
    }

    #[inline]
    pub(crate) fn record_dequeue_metric(&self, duration: Duration, outcome: DequeueOutcome) {
        if let Some(core) = self.queue.upgrade() {
            core.metrics.record_dequeue(duration, outcome);
        }
    }
}

// ---------------------------------------------------------------------------
// NativeReceiver<T> (Rust equivalent of Go's Consumer.NativeChannel(ctx))
// ---------------------------------------------------------------------------

struct RendezvousState<T> {
    slot: Option<QueueData<T>>,
    producer_closed: bool,
    receiver_dropped: bool,
}

struct RendezvousSlot<T> {
    state: Mutex<RendezvousState<T>>,
    cv: Condvar,
}

impl<T> RendezvousSlot<T> {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(RendezvousState {
                slot: None,
                producer_closed: false,
                receiver_dropped: false,
            }),
            cv: Condvar::new(),
        })
    }

    /// Feeder thread puts `item` into the 1-slot buffer, blocking until empty
    /// or until `ctx` cancels, receiver drops, or consumer/queue terminates.
    fn send_with_context(
        &self,
        item: QueueData<T>,
        ctx: &CancelContext,
        consumer: &ConsumerInner<T>,
    ) -> bool
    where
        T: Clone + Send + Sync + 'static,
    {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        while guard.slot.is_some() {
            if guard.receiver_dropped || ctx.is_done() || consumer.is_terminal() {
                return false;
            }
            if let Some(deadline) = ctx.deadline() {
                let now = Instant::now();
                if now >= deadline {
                    return false;
                }
                let (next, _) = self
                    .cv
                    .wait_timeout(guard, deadline.saturating_duration_since(now))
                    .unwrap_or_else(|e| e.into_inner());
                guard = next;
            } else {
                guard = self.cv.wait(guard).unwrap_or_else(|e| e.into_inner());
            }
        }
        if guard.receiver_dropped {
            return false;
        }
        guard.slot = Some(item);
        self.cv.notify_all();
        true
    }

    fn close_producer(&self) {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        guard.producer_closed = true;
        self.cv.notify_all();
    }

    fn mark_receiver_dropped(&self) {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        guard.receiver_dropped = true;
        guard.slot = None;
        self.cv.notify_all();
    }

    fn notify_all(&self) {
        let _guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        self.cv.notify_all();
    }
}

/// Error returned by [`NativeReceiver::try_recv`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NativeTryRecvError {
    /// No item is buffered right now, but the feeder thread is still active.
    Empty,
    /// The stream has ended (queue/consumer closed or `CancelContext` ended).
    Closed,
}

/// Cancellable, single-item-buffered stream returned by
/// [`Consumer::native_channel`].
///
/// Mirrors Go's `Consumer.NativeChannel(ctx)`: a background feeder thread
/// delivers items through a capacity-1 channel and exits cleanly when the
/// `CancelContext` ends, the consumer/group/queue closes, or the
/// `NativeReceiver` is dropped.
pub struct NativeReceiver<T = DynamicPayload> {
    slot: Arc<RendezvousSlot<T>>,
    drop_cancel: crate::cancel::CancelSource,
    feeder: Option<JoinHandle<()>>,
}

impl<T> std::fmt::Debug for NativeReceiver<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NativeReceiver").finish_non_exhaustive()
    }
}

impl<T: Send + 'static> NativeReceiver<T> {
    /// Non-blocking attempt to take the next buffered item.
    pub fn try_recv(&self) -> std::result::Result<QueueData<T>, NativeTryRecvError> {
        let mut guard = self.slot.state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(item) = guard.slot.take() {
            self.slot.cv.notify_all();
            return Ok(item);
        }
        if guard.producer_closed {
            Err(NativeTryRecvError::Closed)
        } else {
            Err(NativeTryRecvError::Empty)
        }
    }

    /// Blocks until the next item arrives or the channel closes (`None`).
    #[must_use]
    pub fn recv(&self) -> Option<QueueData<T>> {
        assert_no_locks_held("NativeReceiver::recv");
        let mut guard = self.slot.state.lock().unwrap_or_else(|e| e.into_inner());
        loop {
            if let Some(item) = guard.slot.take() {
                self.slot.cv.notify_all();
                return Some(item);
            }
            if guard.producer_closed {
                return None;
            }
            guard = self.slot.cv.wait(guard).unwrap_or_else(|e| e.into_inner());
        }
    }

    /// Blocks until the next item arrives, the channel closes (`Ok(None)`), or
    /// `timeout` elapses (`Err(QueueError::DeadlineExceeded)`).
    pub fn recv_timeout(&self, timeout: Duration) -> Result<Option<QueueData<T>>> {
        let ctx = CancelContext::with_timeout(timeout);
        self.recv_with_context(&ctx)
    }

    /// Blocks until the next item arrives, the channel closes (`Ok(None)`), or
    /// `ctx` cancels/times out.
    pub fn recv_with_context(&self, ctx: &CancelContext) -> Result<Option<QueueData<T>>> {
        assert_no_locks_held("NativeReceiver::recv_with_context");
        {
            let mut guard = self.slot.state.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(item) = guard.slot.take() {
                self.slot.cv.notify_all();
                return Ok(Some(item));
            }
            if guard.producer_closed {
                return Ok(None);
            }
        }
        if let Some(err) = ctx.err() {
            return Err(err);
        }

        let slot_wake = Arc::clone(&self.slot);
        let _wake = ctx
            .token()
            .and_then(|token| token.register_wake(move || slot_wake.notify_all()));

        let mut guard = self.slot.state.lock().unwrap_or_else(|e| e.into_inner());
        loop {
            if let Some(item) = guard.slot.take() {
                self.slot.cv.notify_all();
                return Ok(Some(item));
            }
            if guard.producer_closed {
                return Ok(None);
            }
            if let Some(err) = ctx.err() {
                return Err(err);
            }
            if let Some(deadline) = ctx.deadline() {
                let now = Instant::now();
                if now >= deadline {
                    return Err(QueueError::DeadlineExceeded);
                }
                let (next, _) = self
                    .slot
                    .cv
                    .wait_timeout(guard, deadline.saturating_duration_since(now))
                    .unwrap_or_else(|e| e.into_inner());
                guard = next;
            } else {
                guard = self.slot.cv.wait(guard).unwrap_or_else(|e| e.into_inner());
            }
        }
    }
}

impl<T: Send + 'static> Iterator for NativeReceiver<T> {
    type Item = QueueData<T>;

    fn next(&mut self) -> Option<Self::Item> {
        self.recv()
    }
}

impl<T> Drop for NativeReceiver<T> {
    fn drop(&mut self) {
        self.drop_cancel.cancel();
        self.slot.mark_receiver_dropped();
        if let Some(handle) = self.feeder.take() {
            let _ = handle.join();
        }
    }
}

// ---------------------------------------------------------------------------
// Public Consumer<T> handle
// ---------------------------------------------------------------------------

/// Public handle to an independent or group-member queue consumer.
///
/// Cloning a `Consumer` clones the lightweight handle (`Arc`).
///
/// # Examples
///
/// ```
/// use mpmc_queue::Queue;
///
/// let queue: Queue<u64> = Queue::new("numbers");
/// let consumer = queue.try_add_consumer().unwrap();
///
/// queue.try_enqueue_batch(vec![10, 20, 30]).unwrap();
///
/// // Save a validated checkpoint before reading.
/// let checkpoint = consumer.cursor().unwrap();
/// assert_eq!(consumer.try_read().unwrap().payload, 10);
///
/// // Restore the checkpoint and replay from item 10.
/// consumer.restore_cursor(&checkpoint).unwrap();
/// let matched = consumer
///     .try_read_where(|item| item.payload >= 20)
///     .unwrap()
///     .unwrap();
/// assert_eq!(matched.payload, 20);
/// assert_eq!(consumer.try_read().unwrap().payload, 30);
///
/// consumer.close();
/// queue.close();
/// ```
#[derive(Clone)]
pub struct Consumer<T = DynamicPayload> {
    pub(crate) inner: Arc<ConsumerInner<T>>,
}

impl<T> std::fmt::Debug for Consumer<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Consumer")
            .field("id", &self.inner.id)
            .field("grouped", &self.inner.group.is_some())
            .field("closed", &self.inner.closed.load(Ordering::Acquire))
            .finish()
    }
}

impl<T> Consumer<T>
where
    T: Clone + Send + Sync + 'static,
{
    pub(crate) fn from_inner(inner: Arc<ConsumerInner<T>>) -> Self {
        Self { inner }
    }

    /// Returns this consumer's unique string identifier (UUIDv4).
    #[inline]
    #[must_use]
    pub fn id(&self) -> &str {
        self.inner.id_str()
    }

    /// Returns this consumer's [`Uuid`].
    #[inline]
    #[must_use]
    pub fn uuid(&self) -> Uuid {
        self.inner.uuid()
    }

    /// Returns `true` if this consumer belongs to a [`crate::ConsumerGroup`].
    #[inline]
    #[must_use]
    pub fn is_grouped(&self) -> bool {
        self.inner.is_grouped()
    }

    /// Returns the name of the consumer group if grouped.
    #[inline]
    #[must_use]
    pub fn group_name(&self) -> Option<&str> {
        self.inner.group_ref().map(|g| g.name())
    }

    /// Returns `true` if this consumer has been closed.
    #[inline]
    #[must_use]
    pub fn is_closed(&self) -> bool {
        self.inner.is_closed()
    }

    /// Returns a broadcast handle signaled when this consumer closes.
    #[must_use]
    pub fn done(&self) -> DoneHandle {
        self.inner.done_handle()
    }

    /// Returns a level-triggered readiness handle. Observing `ready()` never
    /// consumes unread items or starves blocking `read*` calls.
    #[must_use]
    pub fn ready(&self) -> ReadySignal {
        self.inner.ready()
    }

    /// Returns a receiver for bounded non-blocking expiration notifications.
    #[must_use]
    pub fn notification_channel(&self) -> NotificationReceiver {
        self.inner.notification_receiver()
    }

    /// Manually delivers an expired-item notification to this consumer.
    pub fn notify_expired_items(&self, count: usize) {
        self.inner.notify_expired_items(count);
    }

    /// Non-blocking attempt to read the next item.
    #[must_use]
    pub fn try_read(&self) -> Option<QueueData<T>> {
        let start = Instant::now();
        let res = self.inner.try_read_raw();
        let (duration, outcome) = match &res {
            Some((_, committed_at)) => (
                committed_at.saturating_duration_since(start),
                DequeueOutcome::single_read(true, false),
            ),
            None => (Duration::ZERO, DequeueOutcome::empty()),
        };
        self.inner.record_dequeue_metric(duration, outcome);
        res.map(|(item, _)| item)
    }

    /// Blocking read returning `Some(item)`, or `None` once the consumer, its
    /// group, or the queue closes.
    #[must_use]
    pub fn read(&self) -> Option<QueueData<T>> {
        let start = Instant::now();
        let ctx = CancelContext::background();
        let res = self.inner.read_with_context_raw(&ctx);
        match res {
            Ok(Some((item, committed_at))) => {
                self.inner.record_dequeue_metric(
                    committed_at.saturating_duration_since(start),
                    DequeueOutcome::single_read(true, false),
                );
                Some(item)
            }
            _ => {
                self.inner
                    .record_dequeue_metric(Duration::ZERO, DequeueOutcome::empty());
                None
            }
        }
    }

    /// Blocking read bounded by `ctx`.
    ///
    /// Readable data wins over simultaneous cancellation. Returns:
    /// - `Ok(Some(item))` on read
    /// - `Ok(None)` when the consumer, its group, or the queue closed
    /// - `Err(QueueError::Cancelled | QueueError::DeadlineExceeded)` when `ctx` ends
    pub fn read_with_context(&self, ctx: &CancelContext) -> Result<Option<QueueData<T>>> {
        let start = Instant::now();
        match self.inner.read_with_context_raw(ctx) {
            Ok(Some((item, committed_at))) => {
                self.inner.record_dequeue_metric(
                    committed_at.saturating_duration_since(start),
                    DequeueOutcome::single_read(true, false),
                );
                Ok(Some(item))
            }
            Ok(None) => {
                self.inner
                    .record_dequeue_metric(Duration::ZERO, DequeueOutcome::empty());
                Ok(None)
            }
            Err(err) => {
                self.inner
                    .record_dequeue_metric(Duration::ZERO, DequeueOutcome::single_read(false, true));
                Err(err)
            }
        }
    }

    /// Non-blocking batch read up to `limit` items. Returns an empty `Vec`
    /// when no data is readable (or `limit == 0`).
    #[must_use]
    pub fn try_read_batch(&self, limit: usize) -> Vec<QueueData<T>> {
        let start = Instant::now();
        if limit == 0 {
            self.inner
                .record_dequeue_metric(Duration::ZERO, DequeueOutcome::empty());
            return Vec::new();
        }
        let mut batch = Vec::with_capacity(batch_capacity(limit));
        while batch.len() < limit {
            match self.inner.try_read_raw() {
                Some((item, _)) => batch.push(item),
                None => break,
            }
        }
        let duration = if batch.is_empty() {
            Duration::ZERO
        } else {
            start.elapsed()
        };
        self.inner
            .record_dequeue_metric(duration, DequeueOutcome::batch_read(batch.len(), false));
        batch
    }

    /// Blocking batch read up to `limit` items.
    ///
    /// Returns `None` if `limit == 0` or if closed before reading the first
    /// item; otherwise returns `Some(batch)` containing `1..=limit` items.
    #[must_use]
    pub fn read_batch(&self, limit: usize) -> Option<Vec<QueueData<T>>> {
        let start = Instant::now();
        let ctx = CancelContext::background();
        let res = self.read_batch_with_context_inner(&ctx, limit);
        let count = res.items.as_ref().map_or(0, Vec::len);
        let duration = if count > 0 {
            start.elapsed()
        } else {
            Duration::ZERO
        };
        self.inner
            .record_dequeue_metric(duration, DequeueOutcome::batch_read(count, false));
        res.items
    }

    /// Blocking batch read bounded by `ctx`.
    ///
    /// - The first readable item wins over simultaneous cancellation.
    /// - If `ctx` ends before the first item: `BatchRead { items: None, error: Some(err) }`.
    /// - If closed before the first item (or `limit == 0`): `BatchRead { items: None, error: None }`.
    /// - If `>= 1` items are collected and `ctx` ends before the next item:
    ///   `BatchRead { items: Some(partial), error: Some(err) }`.
    #[must_use]
    pub fn read_batch_with_context(&self, ctx: &CancelContext, limit: usize) -> BatchRead<T> {
        let start = Instant::now();
        let res = self.read_batch_with_context_inner(ctx, limit);
        let count = res.items.as_ref().map_or(0, Vec::len);
        let duration = if count > 0 {
            start.elapsed()
        } else {
            Duration::ZERO
        };
        self.inner.record_dequeue_metric(
            duration,
            DequeueOutcome::batch_read(count, res.error.is_some()),
        );
        res
    }

    fn read_batch_with_context_inner(&self, ctx: &CancelContext, limit: usize) -> BatchRead<T> {
        if limit == 0 {
            return BatchRead {
                items: None,
                error: None,
            };
        }
        let first = match self.inner.read_with_context_raw(ctx) {
            Ok(Some((item, _))) => item,
            Ok(None) => {
                return BatchRead {
                    items: None,
                    error: None,
                };
            }
            Err(err) => {
                return BatchRead {
                    items: None,
                    error: Some(err),
                };
            }
        };

        let mut batch = Vec::with_capacity(batch_capacity(limit));
        batch.push(first);

        while batch.len() < limit {
            if let Some(err) = ctx.err() {
                return BatchRead {
                    items: Some(batch),
                    error: Some(err),
                };
            }
            match self.inner.try_read_raw() {
                Some((item, _)) => batch.push(item),
                None => break,
            }
        }

        BatchRead {
            items: Some(batch),
            error: None,
        }
    }

    /// Non-blocking filtered read. Advances the consumer cursor past
    /// non-matching items until a match is found or the backlog is exhausted.
    ///
    /// Group members immediately fail with `Err(QueueError::FilterNotSupported)`
    /// ahead of closed checks. The predicate is always executed strictly outside
    /// all `L0..=L5` locks.
    pub fn try_read_where<F>(&self, mut predicate: F) -> Result<Option<QueueData<T>>>
    where
        F: FnMut(&QueueData<T>) -> bool,
    {
        let start = Instant::now();
        if self.inner.is_grouped() {
            self.inner
                .record_dequeue_metric(Duration::ZERO, DequeueOutcome::single_read(false, true));
            return Err(QueueError::FilterNotSupported);
        }

        while let Some((item, _)) = self.inner.try_read_raw() {
            assert_no_locks_held("Consumer::try_read_where predicate");
            if predicate(&item) {
                self.inner.record_dequeue_metric(
                    start.elapsed(),
                    DequeueOutcome::single_read(true, false),
                );
                return Ok(Some(item));
            }
        }

        self.inner
            .record_dequeue_metric(Duration::ZERO, DequeueOutcome::empty());
        Ok(None)
    }

    /// Blocking filtered read. Advances the consumer cursor past non-matching
    /// items until a match arrives or the consumer/queue closes (`Ok(None)`).
    ///
    /// Group members immediately fail with `Err(QueueError::FilterNotSupported)`.
    pub fn read_where<F>(&self, predicate: F) -> Result<Option<QueueData<T>>>
    where
        F: FnMut(&QueueData<T>) -> bool,
    {
        let ctx = CancelContext::background();
        self.read_where_with_context(&ctx, predicate)
    }

    /// Blocking filtered read bounded by `ctx`.
    ///
    /// Group members immediately fail with `Err(QueueError::FilterNotSupported)`
    /// ahead of closed or cancelled checks.
    pub fn read_where_with_context<F>(
        &self,
        ctx: &CancelContext,
        mut predicate: F,
    ) -> Result<Option<QueueData<T>>>
    where
        F: FnMut(&QueueData<T>) -> bool,
    {
        let start = Instant::now();
        if self.inner.is_grouped() {
            self.inner
                .record_dequeue_metric(Duration::ZERO, DequeueOutcome::single_read(false, true));
            return Err(QueueError::FilterNotSupported);
        }

        loop {
            match self.inner.read_with_context_raw(ctx) {
                Ok(Some((item, _))) => {
                    assert_no_locks_held("Consumer::read_where_with_context predicate");
                    if predicate(&item) {
                        self.inner.record_dequeue_metric(
                            start.elapsed(),
                            DequeueOutcome::single_read(true, false),
                        );
                        return Ok(Some(item));
                    }
                    // Non-matching item was already consumed; loop for next.
                }
                Ok(None) => {
                    self.inner
                        .record_dequeue_metric(Duration::ZERO, DequeueOutcome::empty());
                    return Ok(None);
                }
                Err(err) => {
                    self.inner.record_dequeue_metric(
                        Duration::ZERO,
                        DequeueOutcome::single_read(false, true),
                    );
                    return Err(err);
                }
            }
        }
    }

    /// Starts a dedicated background feeder thread streaming items into a
    /// capacity-1 [`NativeReceiver`] until `ctx` ends, the consumer/group/queue
    /// closes, or the receiver is dropped.
    #[must_use]
    pub fn native_channel(&self, ctx: CancelContext) -> NativeReceiver<T> {
        let slot = RendezvousSlot::new();
        let slot_bg = Arc::clone(&slot);
        let consumer_bg = Arc::clone(&self.inner);
        let (drop_cancel, drop_token) = crate::cancel::CancelToken::new();
        let feeder_ctx = match ctx.deadline() {
            Some(deadline) => CancelContext::with_token_and_deadline(drop_token, deadline),
            None => CancelContext::with_token(drop_token),
        };
        let parent_forward = drop_cancel.clone();

        let feeder = thread::spawn(move || {
            // Forward caller cancellation into `feeder_ctx` and wake any
            // blocked rendezvous wait immediately.
            let slot_parent = Arc::clone(&slot_bg);
            let _parent_guard = ctx.token().and_then(|token| {
                token.register_wake(move || {
                    parent_forward.cancel();
                    slot_parent.notify_all();
                })
            });
            if ctx.is_done() {
                slot_bg.close_producer();
                return;
            }

            let slot_ctx = Arc::clone(&slot_bg);
            let _ctx_guard = feeder_ctx
                .token()
                .and_then(|token| token.register_wake(move || slot_ctx.notify_all()));

            let slot_self = Arc::clone(&slot_bg);
            let _self_guard = consumer_bg
                .done_handle()
                .register_wake(move || slot_self.notify_all());

            let _group_guard = consumer_bg.group_ref().and_then(|group| {
                let slot_group = Arc::clone(&slot_bg);
                group
                    .done_handle()
                    .register_wake(move || slot_group.notify_all())
            });

            let core_opt = consumer_bg.queue.upgrade();
            let _queue_guard = core_opt.as_ref().and_then(|core| {
                let slot_queue = Arc::clone(&slot_bg);
                core.done.register_wake(move || slot_queue.notify_all())
            });

            loop {
                if feeder_ctx.is_done() || consumer_bg.is_terminal() {
                    break;
                }
                let start = Instant::now();
                match consumer_bg.read_with_context_raw(&feeder_ctx) {
                    Ok(Some((item, committed_at))) => {
                        consumer_bg.record_dequeue_metric(
                            committed_at.saturating_duration_since(start),
                            DequeueOutcome::single_read(true, false),
                        );
                        if !slot_bg.send_with_context(item, &feeder_ctx, &consumer_bg) {
                            break;
                        }
                    }
                    Ok(None) | Err(_) => break,
                }
            }
            slot_bg.close_producer();
        });

        NativeReceiver {
            slot,
            drop_cancel,
            feeder: Some(feeder),
        }
    }

    /// Captures an opaque validated checkpoint for this independent consumer.
    ///
    /// Returns `Err(QueueError::InvalidPosition)` for group members and
    /// `Err(QueueError::QueueClosed)` if closed or unregistered.
    pub fn cursor(&self) -> Result<ConsumerCursor> {
        self.inner.cursor()
    }

    /// Restores a previously captured [`ConsumerCursor`] for this consumer.
    pub fn restore_cursor(&self, cursor: &ConsumerCursor) -> Result<()> {
        self.inner.restore_cursor(cursor)
    }

    /// Returns `true` if unread items remain for this consumer.
    #[must_use]
    pub fn has_more_data(&self) -> bool {
        self.inner.has_more_data()
    }

    /// Returns the number of unread items remaining for this consumer.
    #[must_use]
    pub fn unread_count(&self) -> usize {
        self.inner.unread_count()
    }

    /// Returns the consumer's bounded dequeue history (oldest to newest).
    #[must_use]
    pub fn dequeue_history(&self) -> Vec<DequeueRecord> {
        self.inner.dequeue_history()
    }

    /// Returns the wall-clock timestamp of the consumer's last read (or creation).
    #[must_use]
    pub fn last_read_time(&self) -> SystemTime {
        self.inner.last_read_time()
    }

    /// Returns a point-in-time statistics snapshot for this consumer.
    #[must_use]
    pub fn stats(&self) -> ConsumerStats {
        self.inner.stats()
    }

    /// Closes this consumer and detaches it from its queue (and group, if any)
    /// without acquiring `L1`.
    pub fn close(&self) {
        if let Some(core) = self.inner.queue.upgrade() {
            core.remove_consumer(self.inner.id_str());
        } else {
            self.inner.close_local();
        }
    }
}
