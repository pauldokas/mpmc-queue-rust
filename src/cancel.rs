//! Cooperative OS-thread cancellation and deadline primitives.
//!
//! Mirrors Go's `context.Context` for synchronous Rust threads without requiring
//! an async runtime or polling loops. Parked `Condvar` waiters register a lightweight
//! wake hook and unblock immediately when [`CancelSource::cancel`] is invoked or
//! when a deadline expires.

use crate::error::{QueueError, Result};
use crate::sync_order::assert_no_locks_held;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, Weak};
use std::time::{Duration, Instant};

static NEXT_WAKE_ID: AtomicU64 = AtomicU64::new(1);

type WakeCallback = Box<dyn Fn() + Send + Sync>;

struct CancelState {
    cancelled: AtomicBool,
    waiters: Mutex<Vec<(u64, WakeCallback)>>,
    condvar: Condvar,
}

impl CancelState {
    fn new() -> Self {
        Self {
            cancelled: AtomicBool::new(false),
            waiters: Mutex::new(Vec::new()),
            condvar: Condvar::new(),
        }
    }

    fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }

    fn cancel(&self) {
        if self.cancelled.swap(true, Ordering::AcqRel) {
            return;
        }
        let callbacks = {
            let mut waiters = self.waiters.lock().expect("cancel state mutex poisoned");
            self.condvar.notify_all();
            std::mem::take(&mut *waiters)
        };
        // Invoke callbacks strictly after releasing `self.waiters` mutex.
        for (_, cb) in callbacks {
            cb();
        }
    }

    fn register_wake(state: &Arc<Self>, cb: WakeCallback) -> Option<WakeGuard> {
        if state.is_cancelled() {
            cb();
            return None;
        }
        let id = NEXT_WAKE_ID.fetch_add(1, Ordering::Relaxed);
        let mut waiters = state.waiters.lock().expect("cancel state mutex poisoned");
        if state.is_cancelled() {
            drop(waiters);
            cb();
            return None;
        }
        waiters.push((id, cb));
        drop(waiters);
        Some(WakeGuard {
            state: Arc::downgrade(state),
            id,
        })
    }

    fn unregister_wake(&self, id: u64) {
        if self.is_cancelled() {
            return;
        }
        let mut waiters = self.waiters.lock().expect("cancel state mutex poisoned");
        if let Some(pos) = waiters.iter().position(|(wid, _)| *wid == id) {
            drop(waiters.swap_remove(pos));
        }
    }
}

/// RAII handle that unregisters a wake callback when dropped.
pub struct WakeGuard {
    state: Weak<CancelState>,
    id: u64,
}

impl Drop for WakeGuard {
    fn drop(&mut self) {
        if let Some(state) = self.state.upgrade() {
            state.unregister_wake(self.id);
        }
    }
}

/// Owner handle capable of triggering cooperative cancellation on its paired [`CancelToken`]s.
#[derive(Clone)]
pub struct CancelSource {
    state: Arc<CancelState>,
}

impl CancelSource {
    /// Creates a new paired `(CancelSource, CancelToken)`.
    pub fn new() -> (Self, CancelToken) {
        let state = Arc::new(CancelState::new());
        (
            Self {
                state: Arc::clone(&state),
            },
            CancelToken { state },
        )
    }

    /// Cancels all associated tokens and wakes every parked waiter immediately.
    /// Idempotent across repeated or concurrent calls.
    pub fn cancel(&self) {
        self.state.cancel();
    }

    /// Returns `true` if cancellation has already been triggered.
    pub fn is_cancelled(&self) -> bool {
        self.state.is_cancelled()
    }

    /// Creates another [`CancelToken`] linked to this source.
    pub fn token(&self) -> CancelToken {
        CancelToken {
            state: Arc::clone(&self.state),
        }
    }
}

/// Read-only cooperative cancellation token passed into [`CancelContext`].
#[derive(Clone)]
pub struct CancelToken {
    state: Arc<CancelState>,
}

impl CancelToken {
    /// Convenience constructor returning a paired `(CancelSource, CancelToken)`.
    pub fn new() -> (CancelSource, Self) {
        CancelSource::new()
    }

    /// Returns `true` if the paired [`CancelSource`] has been cancelled.
    #[inline]
    pub fn is_cancelled(&self) -> bool {
        self.state.is_cancelled()
    }

    /// Registers a wake callback invoked upon cancellation.
    ///
    /// If the token is already cancelled, `cb` is invoked immediately and `None` is returned.
    /// Dropping the returned [`WakeGuard`] unregisters the callback so long-lived tokens
    /// never accumulate stale waiters.
    pub fn register_wake(&self, cb: impl Fn() + Send + Sync + 'static) -> Option<WakeGuard> {
        CancelState::register_wake(&self.state, Box::new(cb))
    }

    /// Blocks the calling thread until this token is cancelled.
    pub fn wait(&self) {
        assert_no_locks_held("CancelToken::wait");
        if self.is_cancelled() {
            return;
        }
        let mut guard = self
            .state
            .waiters
            .lock()
            .expect("cancel state mutex poisoned");
        while !self.is_cancelled() {
            guard = self
                .state
                .condvar
                .wait(guard)
                .expect("cancel condvar poisoned");
        }
    }

    /// Blocks the calling thread until this token is cancelled or `timeout` elapses.
    /// Returns `true` if cancelled, `false` if timed out.
    pub fn wait_timeout(&self, timeout: Duration) -> bool {
        assert_no_locks_held("CancelToken::wait_timeout");
        if self.is_cancelled() {
            return true;
        }
        let deadline = Instant::now() + timeout;
        let mut guard = self
            .state
            .waiters
            .lock()
            .expect("cancel state mutex poisoned");
        while !self.is_cancelled() {
            let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
                return false;
            };
            if remaining.is_zero() {
                return false;
            }
            let (next_guard, wait_res) = self
                .state
                .condvar
                .wait_timeout(guard, remaining)
                .expect("cancel condvar poisoned");
            guard = next_guard;
            if wait_res.timed_out() && !self.is_cancelled() {
                return false;
            }
        }
        true
    }
}

impl std::fmt::Debug for CancelSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CancelSource")
            .field("cancelled", &self.is_cancelled())
            .finish()
    }
}

impl std::fmt::Debug for CancelToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CancelToken")
            .field("cancelled", &self.is_cancelled())
            .finish()
    }
}

/// Cooperative cancellation and deadline context for blocking queue operations.
///
/// [`CancelContext::background()`] performs zero heap allocations.
///
/// # Examples
///
/// ```
/// use std::time::Duration;
/// use mpmc_queue::{CancelContext, CancelToken, Queue, QueueError};
///
/// let queue: Queue<String> = Queue::new("events");
/// let consumer = queue.try_add_consumer().unwrap();
///
/// // 1. Explicit cancellation via a paired (CancelSource, CancelToken).
/// let (source, token) = CancelToken::new();
/// let ctx = CancelContext::with_token(token);
/// source.cancel();
/// assert_eq!(
///     consumer.read_with_context(&ctx).unwrap_err(),
///     QueueError::Cancelled
/// );
///
/// // 2. Bounded timeout when no items arrive before the deadline.
/// let timed_ctx = CancelContext::with_timeout(Duration::from_millis(5));
/// assert_eq!(
///     consumer.read_with_context(&timed_ctx).unwrap_err(),
///     QueueError::DeadlineExceeded
/// );
///
/// queue.close();
/// ```
#[derive(Clone, Default, Debug)]
pub struct CancelContext {
    token: Option<CancelToken>,
    deadline: Option<Instant>,
}

impl CancelContext {
    /// Returns a non-cancelling background context (zero allocations).
    pub const fn background() -> Self {
        Self {
            token: None,
            deadline: None,
        }
    }

    /// Creates a context bound to a [`CancelToken`].
    pub fn with_token(token: CancelToken) -> Self {
        Self {
            token: Some(token),
            deadline: None,
        }
    }

    /// Creates a context that expires after `timeout`.
    pub fn with_timeout(timeout: Duration) -> Self {
        Self {
            token: None,
            deadline: Some(Instant::now() + timeout),
        }
    }

    /// Creates a context that expires at `deadline`.
    pub const fn with_deadline(deadline: Instant) -> Self {
        Self {
            token: None,
            deadline: Some(deadline),
        }
    }

    /// Creates a context with both a [`CancelToken`] and a relative `timeout`.
    pub fn with_token_and_timeout(token: CancelToken, timeout: Duration) -> Self {
        Self {
            token: Some(token),
            deadline: Some(Instant::now() + timeout),
        }
    }

    /// Creates a context with both a [`CancelToken`] and an absolute `deadline`.
    pub const fn with_token_and_deadline(token: CancelToken, deadline: Instant) -> Self {
        Self {
            token: Some(token),
            deadline: Some(deadline),
        }
    }

    /// Returns the optional [`CancelToken`] attached to this context.
    pub fn token(&self) -> Option<&CancelToken> {
        self.token.as_ref()
    }

    /// Returns the optional deadline attached to this context.
    pub fn deadline(&self) -> Option<Instant> {
        self.deadline
    }

    /// Returns the remaining duration before the deadline, or `None` if no deadline is set.
    /// Returns `Some(Duration::ZERO)` if the deadline has already passed.
    pub fn remaining(&self) -> Option<Duration> {
        self.deadline
            .map(|d| d.saturating_duration_since(Instant::now()))
    }

    /// Returns `Some(QueueError::Cancelled)` or `Some(QueueError::DeadlineExceeded)`
    /// if the context has been cancelled or its deadline has elapsed.
    pub fn err(&self) -> Option<QueueError> {
        if let Some(ref token) = self.token
            && token.is_cancelled()
        {
            return Some(QueueError::Cancelled);
        }
        if let Some(deadline) = self.deadline
            && Instant::now() >= deadline
        {
            return Some(QueueError::DeadlineExceeded);
        }
        None
    }

    /// Returns `Err(QueueError)` if this context is cancelled or expired, else `Ok(())`.
    #[inline]
    pub fn check(&self) -> crate::error::Result<()> {
        match self.err() {
            Some(err) => Err(err),
            None => Ok(()),
        }
    }

    /// Returns `true` if this context has either a cancel token or a deadline.
    #[inline]
    pub fn has_deadline_or_token(&self) -> bool {
        self.token.is_some() || self.deadline.is_some()
    }

    /// Returns `true` if the context is cancelled or past its deadline.
    #[inline]
    pub fn is_done(&self) -> bool {
        self.err().is_some()
    }

    /// Registers a wake hook on the attached [`CancelToken`], if present.
    pub fn register_wake(&self, cb: impl Fn() + Send + Sync + 'static) -> Option<WakeGuard> {
        self.token.as_ref().and_then(|t| t.register_wake(cb))
    }

    /// Parks on a `(Mutex<T>, Condvar)` signaling pair until `predicate(&state)` returns `true`
    /// or this context finishes.
    ///
    /// - Enforces ADR-0003: panics in debug/test/lock-check builds if any queue/metrics lock is held.
    /// - `predicate` is evaluated before checking cancellation so ready data wins over simultaneous
    ///   cancellation (matching Go's blocking-read contract).
    /// - Uses a race-free wake hook that briefly locks the signaling mutex before calling
    ///   `condvar.notify_all()`, eliminating lost wakeups without polling.
    pub fn wait_condvar<T: Send + 'static>(
        &self,
        pair: &Arc<(Mutex<T>, Condvar)>,
        mut predicate: impl FnMut(&T) -> bool,
    ) -> Result<()> {
        assert_no_locks_held("CancelContext::wait_condvar");

        let _wake_guard = self.token.as_ref().and_then(|token| {
            let weak = Arc::downgrade(pair);
            token.register_wake(move || {
                if let Some(pair) = weak.upgrade() {
                    let _g = pair.0.lock().expect("wait_condvar mutex poisoned");
                    pair.1.notify_all();
                }
            })
        });

        let (mutex, condvar) = &**pair;
        let mut guard = mutex.lock().expect("wait_condvar mutex poisoned");
        loop {
            if predicate(&guard) {
                return Ok(());
            }
            if let Some(err) = self.err() {
                return Err(err);
            }
            match self.remaining() {
                None => {
                    guard = condvar.wait(guard).expect("wait_condvar condvar poisoned");
                }
                Some(rem) if rem.is_zero() => {
                    return Err(QueueError::DeadlineExceeded);
                }
                Some(rem) => {
                    let (next_guard, _) = condvar
                        .wait_timeout(guard, rem)
                        .expect("wait_condvar condvar poisoned");
                    guard = next_guard;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sync_order::L1RwLock;
    use std::sync::atomic::AtomicUsize;
    use std::thread;

    #[test]
    fn background_context_never_expires() {
        let ctx = CancelContext::background();
        assert!(!ctx.is_done());
        assert_eq!(ctx.err(), None);
        assert_eq!(ctx.remaining(), None);
        assert!(ctx.token().is_none());
    }

    #[test]
    fn token_cancellation_wakes_wait_condvar_immediately() {
        let (source, token) = CancelToken::new();
        let ctx = CancelContext::with_token(token);
        let pair = Arc::new((Mutex::new(false), Condvar::new()));

        let pair_bg = Arc::clone(&pair);
        let handle = thread::spawn(move || {
            let start = Instant::now();
            let res = ctx.wait_condvar(&pair_bg, |ready| *ready);
            (res, start.elapsed())
        });

        thread::sleep(Duration::from_millis(20));
        source.cancel();

        let (res, elapsed) = handle.join().expect("thread panicked");
        assert_eq!(res, Err(QueueError::Cancelled));
        assert!(
            elapsed < Duration::from_secs(2),
            "expected prompt wake on cancel, got {elapsed:?}"
        );
    }

    #[test]
    fn deadline_context_returns_deadline_exceeded() {
        let ctx = CancelContext::with_timeout(Duration::from_millis(30));
        let pair = Arc::new((Mutex::new(false), Condvar::new()));

        let start = Instant::now();
        let res = ctx.wait_condvar(&pair, |ready| *ready);
        let elapsed = start.elapsed();

        assert_eq!(res, Err(QueueError::DeadlineExceeded));
        assert!(elapsed >= Duration::from_millis(20));
        assert!(elapsed < Duration::from_secs(2));
    }

    #[test]
    fn ready_predicate_wins_over_simultaneous_cancellation() {
        let (source, token) = CancelToken::new();
        source.cancel();
        let ctx = CancelContext::with_token(token);
        let pair = Arc::new((Mutex::new(true), Condvar::new()));

        let res = ctx.wait_condvar(&pair, |ready| *ready);
        assert_eq!(res, Ok(()));
    }

    #[test]
    fn wake_guard_unregisters_on_drop_without_leaking() {
        let (source, token) = CancelToken::new();
        let fired = Arc::new(AtomicUsize::new(0));

        for _ in 0..100 {
            let f = Arc::clone(&fired);
            let guard = token.register_wake(move || {
                f.fetch_add(1, Ordering::Relaxed);
            });
            drop(guard);
        }

        // Keep one active callback to confirm cancellation still dispatches.
        let active = Arc::clone(&fired);
        let _keep = token.register_wake(move || {
            active.fetch_add(1, Ordering::Relaxed);
        });

        source.cancel();
        // Repeat cancel must be idempotent.
        source.cancel();
        assert_eq!(fired.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn register_wake_on_already_cancelled_token_fires_immediately() {
        let (source, token) = CancelToken::new();
        source.cancel();

        let fired = Arc::new(AtomicUsize::new(0));
        let f = Arc::clone(&fired);
        let guard = token.register_wake(move || {
            f.fetch_add(1, Ordering::Relaxed);
        });
        assert!(guard.is_none());
        assert_eq!(fired.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn cancel_token_wait_and_wait_timeout() {
        let (source, token) = CancelToken::new();
        assert!(!token.wait_timeout(Duration::from_millis(15)));

        let t = token.clone();
        let handle = thread::spawn(move || {
            t.wait();
            true
        });

        thread::sleep(Duration::from_millis(15));
        source.cancel();
        assert!(handle.join().expect("thread panicked"));
        assert!(token.wait_timeout(Duration::from_millis(1)));
    }

    #[test]
    #[should_panic(expected = "ADR-0003 lock isolation violation")]
    fn wait_condvar_panics_if_queue_lock_is_held() {
        let l1 = L1RwLock::new(());
        let _g1 = l1.read();
        let ctx = CancelContext::background();
        let pair = Arc::new((Mutex::new(true), Condvar::new()));
        let _ = ctx.wait_condvar(&pair, |ready| *ready);
    }
}
