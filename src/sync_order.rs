//! Cache-line padding and strict ADR-0003 lock-hierarchy wrappers.
//!
//! Every queue mutex/rwlock obeys one strict top-down partial order:
//!
//! ```text
//! L0: Queue::cleanup_publication_mutex (Mutex)
//!   -> L1: Queue::spine_lock (RwLock)
//!     -> L2: ConsumerManager::registry_lock (RwLock)
//!       -> L3: ConsumerGroup::state_lock (Mutex)
//!         -> L4: Consumer::state_lock (Mutex)
//!           -> L5: ChunkNode::slots_lock (RwLock, leaf)
//!
//! Standalone orthogonal leaf: MetricsLeaf (Metrics::reset_lock via MetricsMutex<()>)
//! ```
//!
//! Under `cfg(any(test, debug_assertions, feature = "lock-check"))`, every lock
//! acquisition validates the partial order against a thread-local lock stack,
//! and `assert_no_locks_held` enforces that blocking waits, user callbacks
//! (`Sizeable`, filter predicates, `iterate_from` callbacks), metrics recorders,
//! and cross-subsystem stats observers never execute while holding any lock.
//!
//! In release builds without the `lock-check` feature, the wrappers compile down
//! directly to `std::sync::{Mutex, RwLock}` with zero thread-local overhead.

use std::fmt;
use std::ops::{Deref, DerefMut};
use std::sync::{Mutex, MutexGuard, RwLock, RwLockReadGuard, RwLockWriteGuard, TryLockError};

/// Wrapper aligned to 64 bytes to prevent false sharing across CPU cache lines.
#[repr(align(64))]
#[derive(Default)]
pub struct CachePadded<T>(pub T);

impl<T> CachePadded<T> {
    /// Wraps a value with 64-byte cache-line alignment.
    pub const fn new(value: T) -> Self {
        Self(value)
    }

    /// Consumes the wrapper and returns the inner value.
    pub fn into_inner(self) -> T {
        self.0
    }
}

impl<T> Deref for CachePadded<T> {
    type Target = T;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl<T> DerefMut for CachePadded<T> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

impl<T: fmt::Debug> fmt::Debug for CachePadded<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("CachePadded").field(&self.0).finish()
    }
}

impl<T> From<T> for CachePadded<T> {
    fn from(value: T) -> Self {
        Self::new(value)
    }
}

/// Numeric rank constants for ADR-0003 lock hierarchy levels.
pub mod rank {
    /// Rank 0: top-level expiration/cleanup publication serialization (`L0`).
    pub const L0_CLEANUP_PUBLICATION: u8 = 0;
    /// Rank 1: queue chunk spine and capacity state (`L1`).
    pub const L1_QUEUE_SPINE: u8 = 1;
    /// Rank 2: consumer and consumer-group registry (`L2`).
    pub const L2_CONSUMER_MANAGER: u8 = 2;
    /// Rank 3: competing consumer-group shared cursor and member list (`L3`).
    pub const L3_CONSUMER_GROUP: u8 = 3;
    /// Rank 4: individual consumer cursor, history, and readiness state (`L4`).
    pub const L4_CONSUMER: u8 = 4;
    /// Rank 5: per-chunk slot array leaf (`L5`).
    pub const L5_CHUNK_NODE: u8 = 5;
    /// Rank 100: standalone orthogonal metrics leaf (`MetricsLeaf`).
    pub const METRICS_LEAF: u8 = 100;
}

/// Named lock hierarchy levels defined by ADR-0003.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum LockLevel {
    /// Level 0: expiration/cleanup publication lock (`QueueCore::cleanup_publication_mutex`).
    L0CleanupPublication = rank::L0_CLEANUP_PUBLICATION,
    /// Level 1: queue spine and capacity state lock (`QueueCore::spine_lock`).
    L1QueueSpine = rank::L1_QUEUE_SPINE,
    /// Level 2: consumer and consumer-group registry lock (`ConsumerManager::registry_lock`).
    L2ConsumerManager = rank::L2_CONSUMER_MANAGER,
    /// Level 3: consumer-group state lock (`ConsumerGroupInner::state_lock`).
    L3ConsumerGroup = rank::L3_CONSUMER_GROUP,
    /// Level 4: consumer state lock (`ConsumerInner::state_lock`).
    L4Consumer = rank::L4_CONSUMER,
    /// Level 5: chunk slot array leaf lock (`ChunkNode::slots_lock`).
    L5ChunkNode = rank::L5_CHUNK_NODE,
    /// Standalone orthogonal leaf lock (`Metrics::reset_lock`).
    MetricsLeaf = rank::METRICS_LEAF,
}

impl LockLevel {
    /// Converts a const rank value into its `LockLevel`.
    pub const fn from_rank(level: u8) -> Self {
        match level {
            rank::L0_CLEANUP_PUBLICATION => Self::L0CleanupPublication,
            rank::L1_QUEUE_SPINE => Self::L1QueueSpine,
            rank::L2_CONSUMER_MANAGER => Self::L2ConsumerManager,
            rank::L3_CONSUMER_GROUP => Self::L3ConsumerGroup,
            rank::L4_CONSUMER => Self::L4Consumer,
            rank::L5_CHUNK_NODE => Self::L5ChunkNode,
            rank::METRICS_LEAF => Self::MetricsLeaf,
            _ => panic!("invalid ADR-0003 lock rank"),
        }
    }

    /// Returns `true` if this level is the orthogonal metrics leaf.
    pub const fn is_metrics_leaf(self) -> bool {
        matches!(self, Self::MetricsLeaf)
    }

    /// Returns `true` if this level is a pure leaf (`L5ChunkNode` or `MetricsLeaf`).
    pub const fn is_leaf(self) -> bool {
        matches!(self, Self::L5ChunkNode | Self::MetricsLeaf)
    }
}

impl fmt::Display for LockLevel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::L0CleanupPublication => write!(f, "L0(cleanup_publication)"),
            Self::L1QueueSpine => write!(f, "L1(queue_spine)"),
            Self::L2ConsumerManager => write!(f, "L2(consumer_manager)"),
            Self::L3ConsumerGroup => write!(f, "L3(consumer_group)"),
            Self::L4Consumer => write!(f, "L4(consumer)"),
            Self::L5ChunkNode => write!(f, "L5(chunk_node)"),
            Self::MetricsLeaf => write!(f, "MetricsLeaf"),
        }
    }
}

#[cfg(any(test, debug_assertions, feature = "lock-check"))]
mod tracker {
    use super::LockLevel;
    use std::cell::RefCell;

    thread_local! {
        static HELD_LOCKS: RefCell<Vec<LockLevel>> = const { RefCell::new(Vec::new()) };
    }

    pub(crate) struct LockToken {
        level: LockLevel,
    }

    impl Drop for LockToken {
        fn drop(&mut self) {
            HELD_LOCKS.with(|stack| {
                let mut stack = stack.borrow_mut();
                if let Some(pos) = stack.iter().rposition(|&lvl| lvl == self.level) {
                    stack.remove(pos);
                }
            });
        }
    }

    pub(crate) fn validate_acquire(next: LockLevel) {
        HELD_LOCKS.with(|stack| {
            let stack = stack.borrow();
            if let Some(&top) = stack.last() {
                if top.is_metrics_leaf() {
                    panic!(
                        "ADR-0003 lock-order violation: cannot acquire {next} while holding standalone {top} (stack={stack:?})"
                    );
                }
                if next.is_metrics_leaf() {
                    panic!(
                        "ADR-0003 lock-order violation: cannot acquire standalone {next} while holding {top} (stack={stack:?})"
                    );
                }
                if top.is_leaf() {
                    panic!(
                        "ADR-0003 lock-order violation: cannot acquire {next} while holding leaf {top} (stack={stack:?})"
                    );
                }
                if (next as u8) <= (top as u8) {
                    panic!(
                        "ADR-0003 lock-order violation: cannot acquire {next} while holding {top} (stack={stack:?})"
                    );
                }
            }
        });
    }

    pub(crate) fn push_acquired(level: LockLevel) -> LockToken {
        HELD_LOCKS.with(|stack| {
            stack.borrow_mut().push(level);
        });
        LockToken { level }
    }

    pub(crate) fn assert_no_locks_held(context: &str) {
        HELD_LOCKS.with(|stack| {
            let stack = stack.borrow();
            assert!(
                stack.is_empty(),
                "ADR-0003 lock isolation violation during `{context}`: expected no held locks, found {stack:?}"
            );
        });
    }

    pub(crate) fn assert_lock_held(level: LockLevel, context: &str) {
        HELD_LOCKS.with(|stack| {
            let stack = stack.borrow();
            assert!(
                stack.contains(&level),
                "ADR-0003 invariant violation during `{context}`: expected {level} to be held, found {stack:?}"
            );
        });
    }

    pub(crate) fn assert_lock_not_held(level: LockLevel, context: &str) {
        HELD_LOCKS.with(|stack| {
            let stack = stack.borrow();
            assert!(
                !stack.contains(&level),
                "ADR-0003 invariant violation during `{context}`: expected {level} NOT to be held, found {stack:?}"
            );
        });
    }

    pub(crate) fn held_locks() -> Vec<LockLevel> {
        HELD_LOCKS.with(|stack| stack.borrow().clone())
    }
}

#[cfg(not(any(test, debug_assertions, feature = "lock-check")))]
mod tracker {
    use super::LockLevel;

    pub(crate) struct LockToken;

    #[inline(always)]
    pub(crate) fn validate_acquire(_next: LockLevel) {}

    #[inline(always)]
    pub(crate) fn push_acquired(_level: LockLevel) -> LockToken {
        LockToken
    }

    #[inline(always)]
    pub(crate) fn assert_no_locks_held(_context: &str) {}

    #[inline(always)]
    pub(crate) fn assert_lock_held(_level: LockLevel, _context: &str) {}

    #[inline(always)]
    pub(crate) fn assert_lock_not_held(_level: LockLevel, _context: &str) {}

    #[inline(always)]
    pub(crate) fn held_locks() -> Vec<LockLevel> {
        Vec::new()
    }
}

/// Asserts that the current thread holds zero queue/metrics locks.
///
/// Enforced in tests, debug builds, and when `--features lock-check` is enabled.
/// Used before blocking waits, user callbacks (`Sizeable`, filter predicates,
/// `iterate_from` callbacks), metrics recorder entry, and cross-subsystem stats.
#[inline]
pub fn assert_no_locks_held(context: &str) {
    tracker::assert_no_locks_held(context);
}

/// Asserts that the current thread currently holds `level`.
#[inline]
pub fn assert_lock_held(level: LockLevel, context: &str) {
    tracker::assert_lock_held(level, context);
}

/// Asserts that the current thread does NOT currently hold `level`.
///
/// Used, for example, to enforce non-widening removal/eviction (`L0 -> L2`
/// without holding `L1`).
#[inline]
pub fn assert_lock_not_held(level: LockLevel, context: &str) {
    tracker::assert_lock_not_held(level, context);
}

/// Returns the list of lock levels currently held by the calling thread when
/// lock checking is enabled (empty otherwise).
#[inline]
pub fn held_locks() -> Vec<LockLevel> {
    tracker::held_locks()
}

/// A `Mutex<T>` tagged with its compile-time ADR-0003 lock rank.
pub struct OrderedMutex<const LEVEL: u8, T> {
    inner: Mutex<T>,
}

impl<const LEVEL: u8, T> OrderedMutex<LEVEL, T> {
    /// Creates a new rank-tagged mutex.
    pub const fn new(value: T) -> Self {
        let _ = LockLevel::from_rank(LEVEL);
        Self {
            inner: Mutex::new(value),
        }
    }

    /// Returns the ADR-0003 [`LockLevel`] of this mutex.
    pub const fn level(&self) -> LockLevel {
        LockLevel::from_rank(LEVEL)
    }

    /// Acquires the mutex, checking ADR-0003 ordering before blocking.
    pub fn lock(&self) -> OrderedMutexGuard<'_, LEVEL, T> {
        let level = LockLevel::from_rank(LEVEL);
        tracker::validate_acquire(level);
        let guard = self.inner.lock().expect("ordered mutex poisoned");
        let token = tracker::push_acquired(level);
        OrderedMutexGuard {
            guard,
            _token: token,
        }
    }

    /// Attempts to acquire the mutex without blocking, checking ADR-0003 ordering first.
    pub fn try_lock(&self) -> Result<OrderedMutexGuard<'_, LEVEL, T>, TryLockError<()>> {
        let level = LockLevel::from_rank(LEVEL);
        tracker::validate_acquire(level);
        match self.inner.try_lock() {
            Ok(guard) => {
                let token = tracker::push_acquired(level);
                Ok(OrderedMutexGuard {
                    guard,
                    _token: token,
                })
            }
            Err(TryLockError::WouldBlock) => Err(TryLockError::WouldBlock),
            Err(TryLockError::Poisoned(_)) => panic!("ordered mutex poisoned"),
        }
    }
}

impl<const LEVEL: u8, T: Default> Default for OrderedMutex<LEVEL, T> {
    fn default() -> Self {
        Self::new(T::default())
    }
}

impl<const LEVEL: u8, T: fmt::Debug> fmt::Debug for OrderedMutex<LEVEL, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OrderedMutex")
            .field("level", &LockLevel::from_rank(LEVEL))
            .finish_non_exhaustive()
    }
}

/// RAII guard for [`OrderedMutex`].
pub struct OrderedMutexGuard<'a, const LEVEL: u8, T> {
    guard: MutexGuard<'a, T>,
    _token: tracker::LockToken,
}

impl<const LEVEL: u8, T> Deref for OrderedMutexGuard<'_, LEVEL, T> {
    type Target = T;

    fn deref(&self) -> &Self::Target {
        &self.guard
    }
}

impl<const LEVEL: u8, T> DerefMut for OrderedMutexGuard<'_, LEVEL, T> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.guard
    }
}

/// An `RwLock<T>` tagged with its compile-time ADR-0003 lock rank.
pub struct OrderedRwLock<const LEVEL: u8, T> {
    inner: RwLock<T>,
}

impl<const LEVEL: u8, T> OrderedRwLock<LEVEL, T> {
    /// Creates a new rank-tagged reader-writer lock.
    pub const fn new(value: T) -> Self {
        let _ = LockLevel::from_rank(LEVEL);
        Self {
            inner: RwLock::new(value),
        }
    }

    /// Returns the ADR-0003 [`LockLevel`] of this lock.
    pub const fn level(&self) -> LockLevel {
        LockLevel::from_rank(LEVEL)
    }

    /// Acquires a shared read lock, checking ADR-0003 ordering before blocking.
    pub fn read(&self) -> OrderedRwLockReadGuard<'_, LEVEL, T> {
        let level = LockLevel::from_rank(LEVEL);
        tracker::validate_acquire(level);
        let guard = self.inner.read().expect("ordered rwlock poisoned");
        let token = tracker::push_acquired(level);
        OrderedRwLockReadGuard {
            guard,
            _token: token,
        }
    }

    /// Acquires an exclusive write lock, checking ADR-0003 ordering before blocking.
    pub fn write(&self) -> OrderedRwLockWriteGuard<'_, LEVEL, T> {
        let level = LockLevel::from_rank(LEVEL);
        tracker::validate_acquire(level);
        let guard = self.inner.write().expect("ordered rwlock poisoned");
        let token = tracker::push_acquired(level);
        OrderedRwLockWriteGuard {
            guard,
            _token: token,
        }
    }

    /// Attempts to acquire a shared read lock without blocking.
    pub fn try_read(&self) -> Result<OrderedRwLockReadGuard<'_, LEVEL, T>, TryLockError<()>> {
        let level = LockLevel::from_rank(LEVEL);
        tracker::validate_acquire(level);
        match self.inner.try_read() {
            Ok(guard) => {
                let token = tracker::push_acquired(level);
                Ok(OrderedRwLockReadGuard {
                    guard,
                    _token: token,
                })
            }
            Err(TryLockError::WouldBlock) => Err(TryLockError::WouldBlock),
            Err(TryLockError::Poisoned(_)) => panic!("ordered rwlock poisoned"),
        }
    }

    /// Attempts to acquire an exclusive write lock without blocking.
    pub fn try_write(&self) -> Result<OrderedRwLockWriteGuard<'_, LEVEL, T>, TryLockError<()>> {
        let level = LockLevel::from_rank(LEVEL);
        tracker::validate_acquire(level);
        match self.inner.try_write() {
            Ok(guard) => {
                let token = tracker::push_acquired(level);
                Ok(OrderedRwLockWriteGuard {
                    guard,
                    _token: token,
                })
            }
            Err(TryLockError::WouldBlock) => Err(TryLockError::WouldBlock),
            Err(TryLockError::Poisoned(_)) => panic!("ordered rwlock poisoned"),
        }
    }
}

impl<const LEVEL: u8, T: Default> Default for OrderedRwLock<LEVEL, T> {
    fn default() -> Self {
        Self::new(T::default())
    }
}

impl<const LEVEL: u8, T: fmt::Debug> fmt::Debug for OrderedRwLock<LEVEL, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OrderedRwLock")
            .field("level", &LockLevel::from_rank(LEVEL))
            .finish_non_exhaustive()
    }
}

/// Shared read guard for [`OrderedRwLock`].
pub struct OrderedRwLockReadGuard<'a, const LEVEL: u8, T> {
    guard: RwLockReadGuard<'a, T>,
    _token: tracker::LockToken,
}

impl<const LEVEL: u8, T> Deref for OrderedRwLockReadGuard<'_, LEVEL, T> {
    type Target = T;

    fn deref(&self) -> &Self::Target {
        &self.guard
    }
}

/// Exclusive write guard for [`OrderedRwLock`].
pub struct OrderedRwLockWriteGuard<'a, const LEVEL: u8, T> {
    guard: RwLockWriteGuard<'a, T>,
    _token: tracker::LockToken,
}

impl<const LEVEL: u8, T> Deref for OrderedRwLockWriteGuard<'_, LEVEL, T> {
    type Target = T;

    fn deref(&self) -> &Self::Target {
        &self.guard
    }
}

impl<const LEVEL: u8, T> DerefMut for OrderedRwLockWriteGuard<'_, LEVEL, T> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.guard
    }
}

// Type aliases matching ADR-0003 levels.
/// Level 0 (`L0CleanupPublication`) ordered mutex serializing cleanup and expiration publication.
pub type L0Mutex<T> = OrderedMutex<{ rank::L0_CLEANUP_PUBLICATION }, T>;
/// Level 1 (`L1QueueSpine`) ordered read-write lock protecting the queue chunk spine and capacity state.
pub type L1RwLock<T> = OrderedRwLock<{ rank::L1_QUEUE_SPINE }, T>;
/// Level 2 (`L2ConsumerManager`) ordered read-write lock protecting the consumer and group registry.
pub type L2RwLock<T> = OrderedRwLock<{ rank::L2_CONSUMER_MANAGER }, T>;
/// Level 3 (`L3ConsumerGroup`) ordered mutex protecting shared consumer-group cursor and member state.
pub type L3Mutex<T> = OrderedMutex<{ rank::L3_CONSUMER_GROUP }, T>;
/// Level 4 (`L4Consumer`) ordered mutex protecting per-consumer cursor, history, and readiness state.
pub type L4Mutex<T> = OrderedMutex<{ rank::L4_CONSUMER }, T>;
/// Level 5 (`L5ChunkNode`) ordered read-write leaf lock protecting a chunk's slot array.
pub type L5RwLock<T> = OrderedRwLock<{ rank::L5_CHUNK_NODE }, T>;
/// Standalone orthogonal [`LockLevel::MetricsLeaf`] ordered read-write lock.
pub type MetricsRwLock<T> = OrderedRwLock<{ rank::METRICS_LEAF }, T>;
/// Standalone orthogonal [`LockLevel::MetricsLeaf`] ordered mutex (used by `Metrics::reset_lock`).
pub type MetricsMutex<T> = OrderedMutex<{ rank::METRICS_LEAF }, T>;

#[cfg(test)]
mod tests {
    use super::*;
    use std::mem::{align_of, size_of};

    #[test]
    fn cache_padded_is_64_byte_aligned() {
        assert_eq!(align_of::<CachePadded<u64>>(), 64);
        assert!(size_of::<CachePadded<u64>>() >= 64);

        let mut padded = CachePadded::new(41u64);
        *padded += 1;
        assert_eq!(*padded, 42);
        assert_eq!(padded.into_inner(), 42);
    }

    #[test]
    fn valid_top_down_hierarchy_and_non_widening_chains_succeed() {
        let l0 = L0Mutex::new(());
        let l1 = L1RwLock::new(());
        let l2 = L2RwLock::new(());
        let l3 = L3Mutex::new(());
        let l4 = L4Mutex::new(());
        let l5 = L5RwLock::new(());
        let metrics = MetricsRwLock::new(());

        assert_no_locks_held("initial");

        // Full chain L0 -> L1 -> L2 -> L3 -> L4 -> L5
        {
            let _g0 = l0.lock();
            assert_lock_held(LockLevel::L0CleanupPublication, "holding L0");
            let _g1 = l1.read();
            let _g2 = l2.read();
            let _g3 = l3.lock();
            let _g4 = l4.lock();
            let _g5 = l5.read();
            assert_eq!(
                held_locks(),
                vec![
                    LockLevel::L0CleanupPublication,
                    LockLevel::L1QueueSpine,
                    LockLevel::L2ConsumerManager,
                    LockLevel::L3ConsumerGroup,
                    LockLevel::L4Consumer,
                    LockLevel::L5ChunkNode,
                ]
            );
        }

        assert_no_locks_held("after full chain drop");

        // Non-widening removal/eviction chain: L0 -> L2 -> L3 -> L4 without L1
        {
            let _g0 = l0.lock();
            let _g2 = l2.write();
            assert_lock_not_held(LockLevel::L1QueueSpine, "non-widening removal");
            let _g3 = l3.lock();
            let _g4 = l4.lock();
        }

        assert_no_locks_held("before standalone metrics");

        // Standalone metrics leaf succeeds when no queue locks are held
        {
            let _gm = metrics.read();
            assert_eq!(held_locks(), vec![LockLevel::MetricsLeaf]);
        }

        assert_no_locks_held("final");
    }

    #[test]
    #[should_panic(expected = "ADR-0003 lock-order violation")]
    fn panics_on_l4_to_l1_inversion() {
        let l1 = L1RwLock::new(());
        let l4 = L4Mutex::new(());
        let _g4 = l4.lock();
        let _g1 = l1.read();
    }

    #[test]
    #[should_panic(expected = "ADR-0003 lock-order violation")]
    fn panics_on_l2_to_l1_inversion() {
        let l1 = L1RwLock::new(());
        let l2 = L2RwLock::new(());
        let _g2 = l2.read();
        let _g1 = l1.read();
    }

    #[test]
    #[should_panic(expected = "ADR-0003 lock-order violation")]
    fn panics_on_l5_leaf_acquiring_l4() {
        let l4 = L4Mutex::new(());
        let l5 = L5RwLock::new(());
        let _g5 = l5.read();
        let _g4 = l4.lock();
    }

    #[test]
    #[should_panic(expected = "ADR-0003 lock-order violation")]
    fn panics_on_same_level_reentrancy() {
        let l4_a = L4Mutex::new(());
        let l4_b = L4Mutex::new(());
        let _ga = l4_a.lock();
        let _gb = l4_b.lock();
    }

    #[test]
    #[should_panic(expected = "ADR-0003 lock-order violation")]
    fn panics_on_metrics_leaf_acquiring_l1() {
        let l1 = L1RwLock::new(());
        let metrics = MetricsRwLock::new(());
        let _gm = metrics.read();
        let _g1 = l1.read();
    }

    #[test]
    #[should_panic(expected = "ADR-0003 lock-order violation")]
    fn panics_on_l1_acquiring_metrics_leaf() {
        let l1 = L1RwLock::new(());
        let metrics = MetricsRwLock::new(());
        let _g1 = l1.read();
        let _gm = metrics.read();
    }

    #[test]
    #[should_panic(expected = "ADR-0003 lock isolation violation")]
    fn panics_when_callback_or_wait_runs_under_lock() {
        let l1 = L1RwLock::new(());
        let _g1 = l1.read();
        assert_no_locks_held("user_callback");
    }

    #[test]
    fn panic_unwind_cleans_up_thread_local_lock_stack() {
        let l1 = L1RwLock::new(());
        let l4 = L4Mutex::new(());

        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _g4 = l4.lock();
            let _g1 = l1.read();
        }));
        assert!(result.is_err());

        // Thread-local stack must be empty after unwind so subsequent ops succeed.
        assert_no_locks_held("post-unwind");
        let _g1 = l1.read();
    }

    #[test]
    fn non_lifo_drop_keeps_lock_stack_consistent() {
        let l0 = L0Mutex::new(());
        let l1 = L1RwLock::new(());
        let l2 = L2RwLock::new(());

        let g0 = l0.lock();
        let g1 = l1.read();
        drop(g0);
        assert_eq!(held_locks(), vec![LockLevel::L1QueueSpine]);
        let g2 = l2.read();
        assert_eq!(
            held_locks(),
            vec![LockLevel::L1QueueSpine, LockLevel::L2ConsumerManager]
        );
        drop(g1);
        drop(g2);
        assert_no_locks_held("after non-lifo drop");
    }
}
