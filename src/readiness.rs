//! Packed readiness state, close-based generation handles, bounded expiration
//! notifications, and capacity-wait coordination.
//!
//! This module mirrors Go's `readiness.go`, `capacity.go`, and channel-based
//! signaling primitives using safe Rust (`#![forbid(unsafe_code)]`) with:
//!
//! - Separate **observational** (`ReadySignal`) and **eligibility** (blocking
//!   read) generations so `ready()` observers never consume or starve blocking
//!   read wakeups.
//! - Zero-allocation satisfied fast path (`ReadySignal` with `None` generation).
//! - Packed 64-bit atomic readiness word (`FLAG_READABLE`, `FLAG_HAS_WAITERS`,
//!   `FLAG_TERMINAL`, `GAIN_SEQ_STEP`) enabling lock-free `publish_backlog_gain`
//!   and Dekker clear-then-recheck.
//! - Race-free multi-source wakeups (`DoneHandle`, `CancelContext`, and
//!   `GenerationInner`) with ADR-0003 `assert_no_locks_held()` checks before
//!   every blocking wait.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering, fence};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use crate::cancel::{CancelContext, WakeGuard};
use crate::chunk::{ChunkNode, ChunkRemovalInfo};
use crate::error::{QueueError, Result};
use crate::sync_order::{CachePadded, assert_no_locks_held};

/// Bit 0: consumer or group currently has unread backlog.
pub(crate) const FLAG_READABLE: u64 = 1 << 0;
/// Bit 1: at least one observational or eligibility generation is currently open.
pub(crate) const FLAG_HAS_WAITERS: u64 = 1 << 1;
/// Bit 2: consumer, group, or queue has permanently terminated.
pub(crate) const FLAG_TERMINAL: u64 = 1 << 2;
/// Bits 3..63: monotonic ABA counter incremented on lock-free backlog gains.
#[allow(dead_code)] // Consumed by Phase 5 `Queue`.
pub(crate) const GAIN_SEQ_STEP: u64 = 1 << 3;

/// Default bounded capacity of each consumer/group expiration notification queue.
pub const NOTIFICATION_CHANNEL_CAPACITY: usize = 100;

/// Internal one-shot broadcast signal equivalent to a close-only `chan struct{}`
/// in Go.
///
/// The internal `Mutex` is a pure wakeup leaf used solely with `Condvar` and
/// never participates in `L0..=L5` or calls external code.
pub(crate) struct GenerationInner {
    closed: AtomicBool,
    mu: Mutex<()>,
    cv: Condvar,
}

impl GenerationInner {
    #[inline]
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self {
            closed: AtomicBool::new(false),
            mu: Mutex::new(()),
            cv: Condvar::new(),
        })
    }

    #[inline]
    pub(crate) fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    /// Permanently closes this generation and wakes all waiters.
    pub(crate) fn close(&self) {
        if self.closed.swap(true, Ordering::AcqRel) {
            return;
        }
        let _guard = self.mu.lock().unwrap_or_else(|e| e.into_inner());
        self.cv.notify_all();
    }

    /// Wakes parked waiters without closing this generation (used when a
    /// per-waiter `CancelContext` or shutdown handle fires).
    pub(crate) fn notify_waiters(&self) {
        let _guard = self.mu.lock().unwrap_or_else(|e| e.into_inner());
        self.cv.notify_all();
    }

    /// Waits until `self.is_closed()` becomes `true`.
    pub(crate) fn wait(&self) {
        assert_no_locks_held("GenerationInner::wait");
        if self.is_closed() {
            return;
        }
        let mut guard = self.mu.lock().unwrap_or_else(|e| e.into_inner());
        while !self.is_closed() {
            guard = self.cv.wait(guard).unwrap_or_else(|e| e.into_inner());
        }
    }

    /// Waits until `self.is_closed()` becomes `true` or `timeout` elapses.
    pub(crate) fn wait_timeout(&self, timeout: Duration) -> bool {
        assert_no_locks_held("GenerationInner::wait_timeout");
        if self.is_closed() {
            return true;
        }
        if timeout.is_zero() {
            return self.is_closed();
        }
        let deadline = Instant::now() + timeout;
        let mut guard = self.mu.lock().unwrap_or_else(|e| e.into_inner());
        while !self.is_closed() {
            let now = Instant::now();
            if now >= deadline {
                return self.is_closed();
            }
            let (next_guard, _) = self
                .cv
                .wait_timeout(guard, deadline.saturating_duration_since(now))
                .unwrap_or_else(|e| e.into_inner());
            guard = next_guard;
        }
        true
    }

    /// Waits until `self.is_closed()` becomes `true` or `ctx` cancels/times out.
    ///
    /// Readiness wins over simultaneous cancellation when checked at entry or
    /// upon wakeup.
    pub(crate) fn wait_with_context(self: &Arc<Self>, ctx: &CancelContext) -> Result<()> {
        assert_no_locks_held("GenerationInner::wait_with_context");
        if self.is_closed() {
            return Ok(());
        }
        if let Some(err) = ctx.err() {
            return Err(err);
        }
        let weak = Arc::downgrade(self);
        let _wake_guard: Option<WakeGuard> = ctx.register_wake(move || {
            if let Some(generation) = weak.upgrade() {
                generation.notify_waiters();
            }
        });
        let mut guard = self.mu.lock().unwrap_or_else(|e| e.into_inner());
        loop {
            if self.is_closed() {
                return Ok(());
            }
            if let Some(err) = ctx.err() {
                return Err(err);
            }
            if let Some(deadline) = ctx.deadline() {
                let now = Instant::now();
                if now >= deadline {
                    return if self.is_closed() {
                        Ok(())
                    } else {
                        Err(QueueError::DeadlineExceeded)
                    };
                }
                let (next_guard, _) = self
                    .cv
                    .wait_timeout(guard, deadline.saturating_duration_since(now))
                    .unwrap_or_else(|e| e.into_inner());
                guard = next_guard;
            } else {
                guard = self.cv.wait(guard).unwrap_or_else(|e| e.into_inner());
            }
        }
    }

    /// Parks until `predicate()` returns `true` or `ctx`'s deadline expires,
    /// waking immediately on any registered wake guard pointing at `self`.
    pub(crate) fn wait_while_with_context<P>(
        &self,
        ctx: &CancelContext,
        mut predicate: P,
    ) where
        P: FnMut() -> bool,
    {
        assert_no_locks_held("GenerationInner::wait_while_with_context");
        if predicate() {
            return;
        }
        let mut guard = self.mu.lock().unwrap_or_else(|e| e.into_inner());
        while !predicate() {
            if let Some(deadline) = ctx.deadline() {
                let now = Instant::now();
                if now >= deadline {
                    return;
                }
                let (next_guard, _) = self
                    .cv
                    .wait_timeout(guard, deadline.saturating_duration_since(now))
                    .unwrap_or_else(|e| e.into_inner());
                guard = next_guard;
            } else {
                guard = self.cv.wait(guard).unwrap_or_else(|e| e.into_inner());
            }
        }
    }
}

/// Level-triggered observational readiness handle returned by `Consumer::ready`.
///
/// Observing or waiting on a `ReadySignal` never consumes readiness or starves
/// blocking reads. When data is already readable or the consumer is terminal,
/// `ReadySignal` contains no heap allocation (`generation == None`).
#[derive(Clone)]
pub struct ReadySignal {
    generation: Option<Arc<GenerationInner>>,
}

impl std::fmt::Debug for ReadySignal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReadySignal")
            .field("is_ready", &self.is_ready())
            .finish()
    }
}

impl ReadySignal {
    /// Returns an already-satisfied signal with zero allocations.
    #[inline]
    #[must_use]
    pub(crate) const fn satisfied() -> Self {
        Self { generation: None }
    }

    /// Wraps an open generation handle.
    #[inline]
    #[must_use]
    pub(crate) fn from_generation(generation: Arc<GenerationInner>) -> Self {
        Self {
            generation: Some(generation),
        }
    }

    /// Returns `true` if this generation is already closed (readable or terminal).
    #[inline]
    #[must_use]
    pub fn is_ready(&self) -> bool {
        match &self.generation {
            None => true,
            Some(generation) => generation.is_closed(),
        }
    }

    /// Blocks until the signal transitions to ready (readable or terminal).
    pub fn wait(&self) {
        assert_no_locks_held("ReadySignal::wait");
        if let Some(generation) = &self.generation {
            generation.wait();
        }
    }

    /// Blocks until ready or `timeout` elapses, returning `true` if ready.
    #[must_use]
    pub fn wait_timeout(&self, timeout: Duration) -> bool {
        assert_no_locks_held("ReadySignal::wait_timeout");
        match &self.generation {
            None => true,
            Some(generation) => generation.wait_timeout(timeout),
        }
    }

    /// Blocks until ready or `ctx` ends. Readiness wins if already satisfied.
    pub fn wait_with_context(&self, ctx: &CancelContext) -> Result<()> {
        assert_no_locks_held("ReadySignal::wait_with_context");
        match &self.generation {
            None => Ok(()),
            Some(generation) => generation.wait_with_context(ctx),
        }
    }

    /// Returns `true` if two signals share the exact same open generation
    /// allocation, or both are the shared satisfied fast path.
    #[cfg(test)]
    pub(crate) fn same_generation(&self, other: &Self) -> bool {
        match (&self.generation, &other.generation) {
            (None, None) => true,
            (Some(a), Some(b)) => Arc::ptr_eq(a, b),
            _ => false,
        }
    }
}

/// Internal waiter list backing [`DoneHandle`], allowing zero-polling wakeup of
/// `await_readable`, `await_capacity`, and `NativeReceiver` threads.
struct DoneWaiterEntry {
    id: u64,
    callback: Arc<dyn Fn() + Send + Sync>,
}

struct DoneInner {
    done: AtomicBool,
    next_waiter_id: AtomicU64,
    mu: Mutex<Vec<DoneWaiterEntry>>,
    cv: Condvar,
}

/// RAII guard unregistering a wake callback from a [`DoneHandle`].
pub(crate) struct DoneWakeGuard {
    inner: Arc<DoneInner>,
    id: u64,
}

impl Drop for DoneWakeGuard {
    fn drop(&mut self) {
        let mut waiters = self.inner.mu.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(pos) = waiters.iter().position(|w| w.id == self.id) {
            waiters.swap_remove(pos);
        }
    }
}

/// Broadcast shutdown/close signal handle (Rust equivalent of Go's
/// `<-chan struct{}` for `Queue.Done()`, `Consumer.done`, and `ConsumerGroup.done`).
#[derive(Clone)]
pub struct DoneHandle {
    inner: Arc<DoneInner>,
}

impl std::fmt::Debug for DoneHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DoneHandle")
            .field("is_done", &self.is_done())
            .finish()
    }
}

impl Default for DoneHandle {
    fn default() -> Self {
        Self::new()
    }
}

impl DoneHandle {
    /// Creates an unsignaled `DoneHandle`.
    #[must_use]
    pub fn new() -> Self {
        Self {
            inner: Arc::new(DoneInner {
                done: AtomicBool::new(false),
                next_waiter_id: AtomicU64::new(1),
                mu: Mutex::new(Vec::new()),
                cv: Condvar::new(),
            }),
        }
    }

    /// Marks the handle done (idempotent) and wakes all waiters and callbacks.
    pub(crate) fn signal(&self) {
        if self.inner.done.swap(true, Ordering::AcqRel) {
            return;
        }
        let callbacks: Vec<Arc<dyn Fn() + Send + Sync>> = {
            let mut waiters = self.inner.mu.lock().unwrap_or_else(|e| e.into_inner());
            self.inner.cv.notify_all();
            waiters.drain(..).map(|entry| entry.callback).collect()
        };
        for cb in callbacks {
            cb();
        }
    }

    /// Returns `true` once signaled.
    #[inline]
    #[must_use]
    pub fn is_done(&self) -> bool {
        self.inner.done.load(Ordering::Acquire)
    }

    /// Blocks until signaled.
    pub fn wait(&self) {
        assert_no_locks_held("DoneHandle::wait");
        if self.is_done() {
            return;
        }
        let mut guard = self.inner.mu.lock().unwrap_or_else(|e| e.into_inner());
        while !self.is_done() {
            guard = self.inner.cv.wait(guard).unwrap_or_else(|e| e.into_inner());
        }
    }

    /// Blocks until signaled or `timeout` elapses, returning `true` if done.
    #[must_use]
    pub fn wait_timeout(&self, timeout: Duration) -> bool {
        assert_no_locks_held("DoneHandle::wait_timeout");
        if self.is_done() {
            return true;
        }
        if timeout.is_zero() {
            return self.is_done();
        }
        let deadline = Instant::now() + timeout;
        let mut guard = self.inner.mu.lock().unwrap_or_else(|e| e.into_inner());
        while !self.is_done() {
            let now = Instant::now();
            if now >= deadline {
                return self.is_done();
            }
            let (next_guard, _) = self
                .inner
                .cv
                .wait_timeout(guard, deadline.saturating_duration_since(now))
                .unwrap_or_else(|e| e.into_inner());
            guard = next_guard;
        }
        true
    }

    /// Blocks until signaled or `ctx` cancels/times out.
    pub fn wait_with_context(&self, ctx: &CancelContext) -> Result<()> {
        assert_no_locks_held("DoneHandle::wait_with_context");
        if self.is_done() {
            return Ok(());
        }
        if let Some(err) = ctx.err() {
            return Err(err);
        }
        let weak = Arc::downgrade(&self.inner);
        let _wake_guard = ctx.register_wake(move || {
            if let Some(inner) = weak.upgrade() {
                let _g = inner.mu.lock().unwrap_or_else(|e| e.into_inner());
                inner.cv.notify_all();
            }
        });
        let mut guard = self.inner.mu.lock().unwrap_or_else(|e| e.into_inner());
        loop {
            if self.is_done() {
                return Ok(());
            }
            if let Some(err) = ctx.err() {
                return Err(err);
            }
            if let Some(deadline) = ctx.deadline() {
                let now = Instant::now();
                if now >= deadline {
                    return if self.is_done() {
                        Ok(())
                    } else {
                        Err(QueueError::DeadlineExceeded)
                    };
                }
                let (next_guard, _) = self
                    .inner
                    .cv
                    .wait_timeout(guard, deadline.saturating_duration_since(now))
                    .unwrap_or_else(|e| e.into_inner());
                guard = next_guard;
            } else {
                guard = self.inner.cv.wait(guard).unwrap_or_else(|e| e.into_inner());
            }
        }
    }

    /// Registers a wake callback invoked immediately if already done, or when
    /// [`signal`](Self::signal) is called.
    pub(crate) fn register_wake<F>(&self, callback: F) -> Option<DoneWakeGuard>
    where
        F: Fn() + Send + Sync + 'static,
    {
        if self.is_done() {
            callback();
            return None;
        }
        let cb: Arc<dyn Fn() + Send + Sync> = Arc::new(callback);
        let id = self.inner.next_waiter_id.fetch_add(1, Ordering::Relaxed);
        let mut waiters = self.inner.mu.lock().unwrap_or_else(|e| e.into_inner());
        if self.is_done() {
            drop(waiters);
            cb();
            return None;
        }
        waiters.push(DoneWaiterEntry { id, callback: cb });
        Some(DoneWakeGuard {
            inner: Arc::clone(&self.inner),
            id,
        })
    }
}

/// Lock-free packed 64-bit readiness atomic word owned by a consumer or group.
pub(crate) struct ReadinessAtomics {
    state: CachePadded<AtomicU64>,
}

impl ReadinessAtomics {
    #[inline]
    pub(crate) const fn new() -> Self {
        Self {
            state: CachePadded::new(AtomicU64::new(0)),
        }
    }

    #[inline]
    pub(crate) fn load(&self) -> u64 {
        self.state.load(Ordering::Acquire)
    }

    #[inline]
    pub(crate) fn is_readable(&self) -> bool {
        self.load() & FLAG_READABLE != 0
    }

    #[inline]
    pub(crate) fn is_terminal(&self) -> bool {
        self.load() & FLAG_TERMINAL != 0
    }

    #[inline]
    pub(crate) fn satisfied(&self) -> bool {
        self.load() & (FLAG_READABLE | FLAG_TERMINAL) != 0
    }

    #[inline]
    pub(crate) fn set_bits(&self, mask: u64) {
        self.state.fetch_or(mask, Ordering::AcqRel);
    }

    #[inline]
    pub(crate) fn clear_bits(&self, mask: u64) {
        self.state.fetch_and(!mask, Ordering::AcqRel);
    }

    /// Lock-free fast path for backlog gain on an independent consumer.
    ///
    /// Returns `true` if `FLAG_HAS_WAITERS` was observed on the winning CAS and
    /// the caller must acquire the owner lock (`L4`) to close open generations.
    ///
    /// Uses a `SeqCst` fence to pair with the consumer's Dekker clear-then-recheck
    /// so ARM64/weakly-ordered architectures cannot reorder the producer's
    /// chunk-size publication past this readiness load.
    #[inline]
    #[allow(dead_code)] // Consumed by Phase 5 `Queue`.
    pub(crate) fn try_publish_backlog_gain_lock_free(&self) -> bool {
        fence(Ordering::SeqCst);
        let mut s = self.state.load(Ordering::Acquire);
        loop {
            if s & FLAG_READABLE != 0 {
                return false;
            }
            let next = s.wrapping_add(GAIN_SEQ_STEP) | FLAG_READABLE;
            match self
                .state
                .compare_exchange_weak(s, next, Ordering::AcqRel, Ordering::Acquire)
            {
                Ok(_) => return s & FLAG_HAS_WAITERS != 0,
                Err(actual) => s = actual,
            }
        }
    }

    /// Full memory barrier pairing `clear_bits(FLAG_READABLE)` with subsequent
    /// lock-free `has_data_from` loads in Dekker clear-then-recheck.
    #[inline]
    pub(crate) fn dekker_fence() {
        fence(Ordering::SeqCst);
    }
}

/// Owner-lock-guarded (`L3` or `L4`) open readiness generations.
///
/// Storing these inside the lock-guarded state struct guarantees at compile time
/// that open generations can only be created or closed while holding the owner's
/// mutex, matching Go's `readinessState` invariant.
#[derive(Default)]
pub(crate) struct ReadinessGenerations {
    observational: Option<Arc<GenerationInner>>,
    eligibility: Option<Arc<GenerationInner>>,
}

impl ReadinessGenerations {
    #[inline]
    pub(crate) const fn new() -> Self {
        Self {
            observational: None,
            eligibility: None,
        }
    }

    /// Records the owner-local readable predicate and closes open generations
    /// when `readable` is `true`. Caller must hold owner's mutex (`L3` or `L4`).
    pub(crate) fn publish(&mut self, atomics: &ReadinessAtomics, readable: bool) {
        if readable {
            atomics.set_bits(FLAG_READABLE);
            self.close_open_generations(atomics);
        } else {
            atomics.clear_bits(FLAG_READABLE);
        }
    }

    /// Records permanent shutdown and closes all open generations. Caller must
    /// hold owner's mutex (`L3` or `L4`).
    pub(crate) fn mark_terminal(&mut self, atomics: &ReadinessAtomics) {
        atomics.set_bits(FLAG_TERMINAL);
        self.close_open_generations(atomics);
    }

    /// Closes and drops any open observational/eligibility generations and
    /// clears `FLAG_HAS_WAITERS`. Caller must hold owner's mutex (`L3` or `L4`).
    pub(crate) fn close_open_generations(&mut self, atomics: &ReadinessAtomics) {
        if let Some(obs) = self.observational.take() {
            obs.close();
        }
        if let Some(elig) = self.eligibility.take() {
            elig.close();
        }
        atomics.clear_bits(FLAG_HAS_WAITERS);
    }

    /// Returns the public observational [`ReadySignal`] for the recorded state.
    /// Caller must hold owner's mutex (`L3` or `L4`).
    pub(crate) fn observe(&mut self, atomics: &ReadinessAtomics) -> ReadySignal {
        if atomics.satisfied() {
            self.close_open_generations(atomics);
            return ReadySignal::satisfied();
        }
        let generation = Arc::clone(self.observational.get_or_insert_with(GenerationInner::new));
        atomics.set_bits(FLAG_HAS_WAITERS);
        if atomics.satisfied() {
            self.close_open_generations(atomics);
            return ReadySignal::satisfied();
        }
        ReadySignal::from_generation(generation)
    }

    /// Returns `(Option<open eligibility generation>, is_terminal)`.
    /// `None` means immediately satisfied (either readable or terminal).
    /// Caller must hold owner's mutex (`L3` or `L4`).
    pub(crate) fn wait(&mut self, atomics: &ReadinessAtomics) -> (Option<Arc<GenerationInner>>, bool) {
        let s = atomics.load();
        if s & (FLAG_READABLE | FLAG_TERMINAL) != 0 {
            return (None, s & FLAG_TERMINAL != 0);
        }
        let generation = Arc::clone(self.eligibility.get_or_insert_with(GenerationInner::new));
        atomics.set_bits(FLAG_HAS_WAITERS);
        let s = atomics.load();
        if s & (FLAG_READABLE | FLAG_TERMINAL) != 0 {
            self.close_open_generations(atomics);
            return (None, s & FLAG_TERMINAL != 0);
        }
        (Some(generation), false)
    }
}

/// Non-blocking bounded expiration notification stream (capacity 100), matching
/// Go's `notificationCh chan int` semantics.
struct NotificationInner {
    buf: VecDeque<usize>,
    closed: bool,
    capacity: usize,
}

pub(crate) struct NotificationHub {
    state: Mutex<NotificationInner>,
    cv: Condvar,
}

impl NotificationHub {
    pub(crate) fn new(capacity: usize) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(NotificationInner {
                buf: VecDeque::with_capacity(capacity.min(16)),
                closed: false,
                capacity,
            }),
            cv: Condvar::new(),
        })
    }

    /// Attempts to enqueue `count` without blocking. Drops the notification if
    /// the buffer is full or already closed (matching Go's `select { case ch <- n: default: }`).
    pub(crate) fn try_send(&self, count: usize) -> bool {
        let mut inner = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if inner.closed || inner.buf.len() >= inner.capacity {
            return false;
        }
        inner.buf.push_back(count);
        self.cv.notify_one();
        true
    }

    /// Marks the notification channel closed and wakes all receivers.
    pub(crate) fn close(&self) {
        let mut inner = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if inner.closed {
            return;
        }
        inner.closed = true;
        self.cv.notify_all();
    }
}

/// Error returned by [`NotificationReceiver::try_recv`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NotificationTryRecvError {
    /// No notification is currently buffered, but the sender is still open.
    Empty,
    /// The owning consumer/group has closed and all buffered notifications were drained.
    Closed,
}

/// Cloneable receiver for bounded non-blocking expiration notifications.
#[derive(Clone)]
pub struct NotificationReceiver {
    hub: Arc<NotificationHub>,
}

impl std::fmt::Debug for NotificationReceiver {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NotificationReceiver").finish_non_exhaustive()
    }
}

impl NotificationReceiver {
    pub(crate) fn new(hub: Arc<NotificationHub>) -> Self {
        Self { hub }
    }

    /// Non-blocking attempt to receive the next expired-item count.
    pub fn try_recv(&self) -> std::result::Result<usize, NotificationTryRecvError> {
        let mut inner = self.hub.state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(count) = inner.buf.pop_front() {
            return Ok(count);
        }
        if inner.closed {
            Err(NotificationTryRecvError::Closed)
        } else {
            Err(NotificationTryRecvError::Empty)
        }
    }

    /// Blocks until a notification arrives or the owner closes (`None`).
    #[must_use]
    pub fn recv(&self) -> Option<usize> {
        assert_no_locks_held("NotificationReceiver::recv");
        let mut inner = self.hub.state.lock().unwrap_or_else(|e| e.into_inner());
        loop {
            if let Some(count) = inner.buf.pop_front() {
                return Some(count);
            }
            if inner.closed {
                return None;
            }
            inner = self.hub.cv.wait(inner).unwrap_or_else(|e| e.into_inner());
        }
    }

    /// Blocks until a notification arrives, `timeout` elapses, or the owner closes.
    ///
    /// Returns `Ok(Some(count))` on notification, `Ok(None)` when closed, or
    /// `Err(QueueError::DeadlineExceeded)` on timeout.
    pub fn recv_timeout(&self, timeout: Duration) -> Result<Option<usize>> {
        let ctx = CancelContext::with_timeout(timeout);
        self.recv_with_context(&ctx)
    }

    /// Blocks until a notification arrives, the owner closes (`Ok(None)`), or
    /// `ctx` cancels/times out.
    pub fn recv_with_context(&self, ctx: &CancelContext) -> Result<Option<usize>> {
        assert_no_locks_held("NotificationReceiver::recv_with_context");
        // Fast check before registering any wake guard.
        {
            let mut inner = self.hub.state.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(count) = inner.buf.pop_front() {
                return Ok(Some(count));
            }
            if inner.closed {
                return Ok(None);
            }
        }
        if let Some(err) = ctx.err() {
            return Err(err);
        }

        let hub_for_wake = Arc::clone(&self.hub);
        let _wake_guard: Option<WakeGuard> = ctx.token().and_then(|token| {
            token.register_wake(move || {
                let _g = hub_for_wake.state.lock().unwrap_or_else(|e| e.into_inner());
                hub_for_wake.cv.notify_all();
            })
        });

        let mut inner = self.hub.state.lock().unwrap_or_else(|e| e.into_inner());
        loop {
            if let Some(count) = inner.buf.pop_front() {
                return Ok(Some(count));
            }
            if inner.closed {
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
                    .hub
                    .cv
                    .wait_timeout(inner, deadline.saturating_duration_since(now))
                    .unwrap_or_else(|e| e.into_inner());
                inner = next;
            } else {
                inner = self.hub.cv.wait(inner).unwrap_or_else(|e| e.into_inner());
            }
        }
    }

    /// Returns the number of currently buffered notifications.
    #[must_use]
    pub fn len(&self) -> usize {
        self.hub
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .buf
            .len()
    }

    /// Returns `true` if no notifications are currently buffered.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// Capacity-wait generation state stored inside `L1` (`QueueSpine`).
#[derive(Default)]
pub(crate) struct CapacityState {
    generation: Option<Arc<GenerationInner>>,
}

/// Result of parking on a capacity generation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[allow(dead_code)] // Consumed by Queue::await_capacity in Phase 5.
pub(crate) enum CapacityWaitOutcome {
    Retry,
    Closed,
    Cancelled,
}

impl CapacityState {
    #[inline]
    #[allow(dead_code)] // Consumed by Phase 5 `Queue`.
    pub(crate) const fn new() -> Self {
        Self { generation: None }
    }

    /// Closes and drops the current capacity generation so every waiting
    /// producer wakes and re-evaluates its admission predicate.
    #[allow(dead_code)]
    pub(crate) fn rotate(&mut self) {
        if let Some(generation) = self.generation.take() {
            generation.close();
        }
    }

    /// Returns `true` if a capacity generation is currently allocated.
    #[inline]
    #[allow(dead_code)]
    pub(crate) fn has_waiters(&self) -> bool {
        self.generation.is_some()
    }

    /// Returns the current capacity generation, allocating one lazily if needed.
    #[allow(dead_code)]
    pub(crate) fn current_or_create(&mut self) -> Arc<GenerationInner> {
        Arc::clone(self.generation.get_or_insert_with(GenerationInner::new))
    }
}

/// Parks a producer waiting on `generation`, waking immediately on generation
/// rotation, queue `shutdown`, or `ctx` cancellation/timeout.
///
/// Cancellation outranks shutdown (matching Go's `awaitCapacity` contract).
#[allow(dead_code)]
pub(crate) fn wait_capacity_generation(
    generation: &Arc<GenerationInner>,
    shutdown: &DoneHandle,
    ctx: &CancelContext,
    queue_id: u64,
) -> CapacityWaitOutcome {
    assert_no_locks_held("wait_capacity_generation");

    let gen_for_shutdown = Arc::clone(generation);
    let _shutdown_guard = shutdown.register_wake(move || {
        gen_for_shutdown.notify_waiters();
    });

    let gen_for_cancel = Arc::clone(generation);
    let _cancel_guard = ctx.token().and_then(|token| {
        token.register_wake(move || {
            gen_for_cancel.notify_waiters();
        })
    });

    run_capacity_barrier(queue_id);

    generation.wait_while_with_context(ctx, || {
        generation.is_closed() || shutdown.is_done() || ctx.is_done()
    });

    if ctx.is_done() {
        return CapacityWaitOutcome::Cancelled;
    }
    if shutdown.is_done() {
        return CapacityWaitOutcome::Closed;
    }
    CapacityWaitOutcome::Retry
}

/// Immutable Phase-1 expiration publication delivered to consumers and groups in
/// Phase 2 outside `L1`.
pub(crate) struct ExpirationPublication<'a, T> {
    pub(crate) epoch: u64,
    pub(crate) expired_count: usize,
    pub(crate) new_first_chunk: Option<Arc<ChunkNode<T>>>,
    pub(crate) removal_info: &'a [ChunkRemovalInfo<T>],
}

/// Computes how many **unread** items expired ahead of `(chunk, index_in_chunk)`.
pub(crate) fn calculate_expired_count<T>(
    chunk: Option<&Arc<ChunkNode<T>>>,
    index_in_chunk: usize,
    removal_info: &[ChunkRemovalInfo<T>],
) -> usize {
    let Some(chunk) = chunk else {
        return removal_info.iter().map(|info| info.removed_count).sum();
    };

    let mut expired_count = 0usize;
    let mut found_consumer_chunk = false;

    for info in removal_info {
        if found_consumer_chunk {
            expired_count += info.removed_count;
        } else if Arc::ptr_eq(&info.chunk, chunk) {
            found_consumer_chunk = true;
            if index_in_chunk < info.new_head {
                if index_in_chunk <= info.old_head {
                    expired_count += info.removed_count;
                } else {
                    expired_count += info.new_head - index_in_chunk;
                }
            }
        }
    }
    expired_count
}

/// Computes the adjusted cursor `(chunk, index)` after an expiration wave.
///
/// Uses immutable removal snapshots and the chunk's atomic `reclaimed` marker,
/// never traversing the queue spine or acquiring `L1`.
pub(crate) fn adjust_expired_cursor<T>(
    chunk: Option<Arc<ChunkNode<T>>>,
    mut index: usize,
    pub_: &ExpirationPublication<'_, T>,
) -> (Option<Arc<ChunkNode<T>>>, usize) {
    let Some(chunk_arc) = chunk else {
        return (None, index);
    };
    if pub_.expired_count == 0 {
        return (Some(chunk_arc), index);
    }
    if chunk_arc.is_reclaimed() {
        let next_idx = pub_.new_first_chunk.as_ref().map_or(0, |c| c.head());
        return (pub_.new_first_chunk.clone(), next_idx);
    }
    for info in pub_.removal_info {
        if Arc::ptr_eq(&info.chunk, &chunk_arc) && index < info.new_head {
            index = info.new_head;
        }
    }
    (Some(chunk_arc), index)
}

/// Outcome metadata reported by consumer/group read calls into the queue's
/// metrics subsystem.
#[derive(Debug, Clone, Copy, Default)]
#[allow(dead_code)] // Fields consumed by Phase 5 `Metrics`.
pub(crate) struct DequeueOutcome {
    pub(crate) items: i64,
    pub(crate) success: bool,
    pub(crate) error: bool,
}

impl DequeueOutcome {
    #[inline]
    pub(crate) const fn empty() -> Self {
        Self {
            items: 0,
            success: false,
            error: false,
        }
    }

    #[inline]
    pub(crate) const fn single_read(has_item: bool, is_err: bool) -> Self {
        Self {
            items: if has_item { 1 } else { 0 },
            success: has_item,
            error: is_err,
        }
    }

    #[inline]
    pub(crate) const fn batch_read(count: usize, is_err: bool) -> Self {
        Self {
            items: count as i64,
            success: count > 0,
            error: is_err,
        }
    }
}

/// Abstraction decoupling consumer/group dequeue paths from the concrete
/// `Metrics` type implemented in Phase 5.
pub(crate) trait DequeueMetricsSink: Send + Sync {
    fn record_dequeue(&self, duration: Duration, outcome: DequeueOutcome);
}

/// Zero-overhead no-op metrics sink used in standalone unit tests.
#[allow(dead_code)] // Used in unit tests and Phase 5 fallback.
pub(crate) struct NoopDequeueMetrics;

impl DequeueMetricsSink for NoopDequeueMetrics {
    #[inline]
    fn record_dequeue(&self, _duration: Duration, _outcome: DequeueOutcome) {}
}

// ---------------------------------------------------------------------------
// Test-only deterministic concurrency barriers (zero cost in non-test builds)
// ---------------------------------------------------------------------------

#[cfg(test)]
pub(crate) mod barriers {
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex, OnceLock};

    type BarrierFn = Arc<dyn Fn() + Send + Sync>;

    struct ScopedRegistry {
        active: AtomicUsize,
        map: OnceLock<Mutex<HashMap<String, BarrierFn>>>,
    }

    impl ScopedRegistry {
        const fn new() -> Self {
            Self {
                active: AtomicUsize::new(0),
                map: OnceLock::new(),
            }
        }

        fn map(&self) -> &Mutex<HashMap<String, BarrierFn>> {
            self.map.get_or_init(|| Mutex::new(HashMap::new()))
        }

        fn install(&'static self, key: String, f: BarrierFn) -> BarrierGuard {
            let mut guard = self.map().lock().unwrap_or_else(|e| e.into_inner());
            if guard.insert(key.clone(), f).is_none() {
                self.active.fetch_add(1, Ordering::Release);
            }
            BarrierGuard {
                registry: self,
                key,
            }
        }

        fn run(&self, key: &str) {
            if self.active.load(Ordering::Acquire) == 0 {
                return;
            }
            let cb = self
                .map()
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(key)
                .cloned();
            if let Some(f) = cb {
                f();
            }
        }

        fn run_id(&self, id: u64) {
            if self.active.load(Ordering::Acquire) == 0 {
                return;
            }
            let key = id.to_string();
            let cb = self
                .map()
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(&key)
                .cloned();
            if let Some(f) = cb {
                f();
            }
        }
    }

    static READY_BARRIER: ScopedRegistry = ScopedRegistry::new();
    static READ_BARRIER: ScopedRegistry = ScopedRegistry::new();
    static READ_SNAPSHOT_BARRIER: ScopedRegistry = ScopedRegistry::new();
    static LIFECYCLE_BARRIER: ScopedRegistry = ScopedRegistry::new();
    static CAPACITY_BARRIER: ScopedRegistry = ScopedRegistry::new();

    /// RAII guard removing a target-scoped test barrier on drop.
    pub(crate) struct BarrierGuard {
        registry: &'static ScopedRegistry,
        key: String,
    }

    impl Drop for BarrierGuard {
        fn drop(&mut self) {
            let mut guard = self
                .registry
                .map()
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if guard.remove(&self.key).is_some() {
                self.registry.active.fetch_sub(1, Ordering::Release);
            }
        }
    }

    pub(crate) fn install_ready_barrier(
        target_id: impl Into<String>,
        f: impl Fn() + Send + Sync + 'static,
    ) -> BarrierGuard {
        READY_BARRIER.install(target_id.into(), Arc::new(f))
    }

    pub(crate) fn install_read_barrier(
        target_id: impl Into<String>,
        f: impl Fn() + Send + Sync + 'static,
    ) -> BarrierGuard {
        READ_BARRIER.install(target_id.into(), Arc::new(f))
    }

    #[allow(dead_code)]
    pub(crate) fn install_read_snapshot_barrier(
        target_id: impl Into<String>,
        f: impl Fn() + Send + Sync + 'static,
    ) -> BarrierGuard {
        READ_SNAPSHOT_BARRIER.install(target_id.into(), Arc::new(f))
    }

    #[allow(dead_code)]
    pub(crate) fn install_lifecycle_barrier(
        queue_id: u64,
        f: impl Fn() + Send + Sync + 'static,
    ) -> BarrierGuard {
        LIFECYCLE_BARRIER.install(queue_id.to_string(), Arc::new(f))
    }

    pub(crate) fn install_capacity_barrier(
        queue_id: u64,
        f: impl Fn() + Send + Sync + 'static,
    ) -> BarrierGuard {
        CAPACITY_BARRIER.install(queue_id.to_string(), Arc::new(f))
    }

    #[inline]
    pub(crate) fn run_ready_barrier(target_id: &str) {
        READY_BARRIER.run(target_id);
    }

    #[inline]
    pub(crate) fn run_read_barrier(target_id: &str) {
        READ_BARRIER.run(target_id);
    }

    #[inline]
    pub(crate) fn run_read_snapshot_barrier(target_id: &str) {
        READ_SNAPSHOT_BARRIER.run(target_id);
    }

    #[inline]
    pub(crate) fn run_lifecycle_barrier(queue_id: u64) {
        LIFECYCLE_BARRIER.run_id(queue_id);
    }

    #[inline]
    pub(crate) fn run_capacity_barrier(queue_id: u64) {
        CAPACITY_BARRIER.run_id(queue_id);
    }
}

#[cfg(test)]
#[allow(unused_imports)] // Barriers consumed across Phase 4 and Phase 5 tests.
pub(crate) use barriers::{
    run_capacity_barrier, run_lifecycle_barrier, run_read_barrier, run_read_snapshot_barrier,
    run_ready_barrier,
};

#[cfg(not(test))]
#[inline]
pub(crate) fn run_ready_barrier(_target_id: &str) {}

#[cfg(not(test))]
#[inline]
pub(crate) fn run_read_barrier(_target_id: &str) {}

#[cfg(not(test))]
#[inline]
pub(crate) fn run_read_snapshot_barrier(_target_id: &str) {}

#[cfg(not(test))]
#[inline]
pub(crate) fn run_lifecycle_barrier(_queue_id: u64) {}

#[cfg(not(test))]
#[inline]
pub(crate) fn run_capacity_barrier(_queue_id: u64) {}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cancel::CancelToken;
    use std::thread;

    #[test]
    fn readiness_observational_and_eligibility_are_independent() {
        let atomics = ReadinessAtomics::new();
        let mut gens = ReadinessGenerations::new();

        let obs1 = gens.observe(&atomics);
        let obs2 = gens.observe(&atomics);
        assert!(!obs1.is_ready());
        assert!(obs1.same_generation(&obs2));

        let (elig1, term1) = gens.wait(&atomics);
        assert!(!term1);
        let elig1 = elig1.expect("eligibility generation should be open");
        assert!(!elig1.is_closed());
        assert_ne!(atomics.load() & FLAG_HAS_WAITERS, 0);

        // Publishing readable closes BOTH generations and clears FLAG_HAS_WAITERS.
        gens.publish(&atomics, true);
        assert!(obs1.is_ready());
        assert!(obs2.is_ready());
        assert!(elig1.is_closed());
        assert_eq!(atomics.load() & FLAG_HAS_WAITERS, 0);
        assert!(atomics.is_readable());

        // Subsequent observe/wait return zero-alloc satisfied fast path.
        let obs3 = gens.observe(&atomics);
        assert!(obs3.is_ready());
        assert!(obs3.same_generation(&ReadySignal::satisfied()));
        let (elig2, term2) = gens.wait(&atomics);
        assert!(elig2.is_none());
        assert!(!term2);
    }

    #[test]
    fn readiness_lock_free_backlog_gain_detects_waiters() {
        let atomics = ReadinessAtomics::new();
        let mut gens = ReadinessGenerations::new();

        // No waiters yet -> lock-free gain sets FLAG_READABLE without needing lock.
        assert!(!atomics.try_publish_backlog_gain_lock_free());
        assert!(atomics.is_readable());
        // Already readable -> second gain is a no-op.
        assert!(!atomics.try_publish_backlog_gain_lock_free());

        // Clear readable, install a waiter, then gain -> must return true so caller locks to wake.
        gens.publish(&atomics, false);
        let sig = gens.observe(&atomics);
        assert!(!sig.is_ready());
        assert!(atomics.try_publish_backlog_gain_lock_free());
        gens.publish(&atomics, true);
        assert!(sig.is_ready());
    }

    #[test]
    fn notification_hub_drops_when_full_and_drains_on_close() {
        let hub = NotificationHub::new(2);
        let rx1 = NotificationReceiver::new(Arc::clone(&hub));
        let rx2 = rx1.clone();

        assert!(hub.try_send(5));
        assert!(hub.try_send(7));
        assert!(!hub.try_send(9)); // Full: dropped without blocking

        hub.close();
        assert!(!hub.try_send(11)); // Closed

        assert_eq!(rx1.try_recv(), Ok(5));
        assert_eq!(rx2.try_recv(), Ok(7));
        assert_eq!(rx1.try_recv(), Err(NotificationTryRecvError::Closed));
        assert_eq!(rx2.recv(), None);
    }

    #[test]
    fn capacity_wait_cancellation_outranks_shutdown() {
        let mut cap = CapacityState::new();
        let generation = cap.current_or_create();
        let done = DoneHandle::new();
        let (src, tok) = CancelToken::new();
        let ctx = CancelContext::with_token(tok);

        done.signal();
        src.cancel();

        let outcome = wait_capacity_generation(&generation, &done, &ctx, 0);
        assert_eq!(outcome, CapacityWaitOutcome::Cancelled);
    }

    #[test]
    fn capacity_barrier_is_scoped_to_queue_id() {
        use crate::consumer_manager::next_queue_id;
        use crate::readiness::barriers::install_capacity_barrier;
        use std::sync::atomic::AtomicUsize;

        let scoped_id = next_queue_id();
        let other_id = next_queue_id();
        let hits = Arc::new(AtomicUsize::new(0));
        let hits_cb = Arc::clone(&hits);
        let guard = install_capacity_barrier(scoped_id, move || {
            hits_cb.fetch_add(1, Ordering::SeqCst);
        });

        let mut cap = CapacityState::new();
        let generation = cap.current_or_create();
        let done = DoneHandle::new();
        let (src, tok) = CancelToken::new();
        let ctx = CancelContext::with_token(tok);
        src.cancel();

        // Unrelated queue IDs (including standalone `0`) must never trigger `scoped_id`'s barrier.
        assert_eq!(
            wait_capacity_generation(&generation, &done, &ctx, 0),
            CapacityWaitOutcome::Cancelled
        );
        assert_eq!(
            wait_capacity_generation(&generation, &done, &ctx, other_id),
            CapacityWaitOutcome::Cancelled
        );
        assert_eq!(hits.load(Ordering::SeqCst), 0);

        // Matching queue ID triggers the barrier once while guard is live.
        assert_eq!(
            wait_capacity_generation(&generation, &done, &ctx, scoped_id),
            CapacityWaitOutcome::Cancelled
        );
        assert_eq!(hits.load(Ordering::SeqCst), 1);

        // After guard drop, the barrier is unregistered.
        drop(guard);
        assert_eq!(
            wait_capacity_generation(&generation, &done, &ctx, scoped_id),
            CapacityWaitOutcome::Cancelled
        );
        assert_eq!(hits.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn done_handle_wakes_blocked_waiters() {
        let done = DoneHandle::new();
        let done_bg = done.clone();
        let handle = thread::spawn(move || {
            done_bg.wait();
            done_bg.is_done()
        });
        thread::sleep(Duration::from_millis(10));
        done.signal();
        assert!(handle.join().unwrap());
    }
}
