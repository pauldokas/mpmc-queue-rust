//! Queue configuration, defaults, and normalization rules.
//!
//! [`QueueConfig`] exposes builder helpers for TTL retention, tracked memory
//! and item bounds, per-consumer dequeue history, background expiration cadence,
//! and inactive consumer eviction. Calling [`QueueConfig::normalize`] produces a
//! validated [`NormalizedQueueConfig`] used internally by [`crate::Queue`].

use std::time::Duration;

/// Default time-to-live for queue items (10 minutes).
pub const DEFAULT_TTL: Duration = Duration::from_secs(10 * 60);

/// Default interval between background expiration scans (30 seconds).
pub const DEFAULT_EXPIRATION_CHECK_INTERVAL: Duration = Duration::from_secs(30);

/// Fixed number of item slots stored inline in each chunk node.
pub const CHUNK_SIZE: usize = 1000;

/// Default bounded ring-buffer size for per-consumer dequeue history.
pub const DEFAULT_MAX_CONSUMER_HISTORY: usize = 1000;

/// Default tracked memory cap per queue (1 MiB).
pub const MAX_QUEUE_MEMORY: i64 = 1024 * 1024;

/// Configuration for constructing a [`crate::Queue`].
///
/// Normalization rules match the Go reference implementation:
/// - `max_memory <= 0` normalizes to [`MAX_QUEUE_MEMORY`] (1 MiB).
/// - `max_items <= 0` disables the item-count limit (`None`).
/// - `expiration_check_interval == Duration::ZERO` normalizes to
///   [`DEFAULT_EXPIRATION_CHECK_INTERVAL`] (30 seconds).
/// - `max_consumer_history < 0` normalizes to `0`.
/// - `expiration_enabled` is `true` if and only if `ttl > Duration::ZERO`.
///
/// # Examples
///
/// ```
/// use std::time::Duration;
/// use mpmc_queue::{Queue, QueueConfig};
///
/// let config = QueueConfig::new()
///     .with_ttl(Duration::from_secs(60))
///     .with_max_items(100)
///     .with_max_memory(2 * 1024 * 1024)
///     .with_max_consumer_history(50)
///     .with_expiration_check_interval(Duration::from_secs(5));
///
/// let normalized = config.normalize();
/// assert!(normalized.expiration_enabled);
/// assert_eq!(normalized.max_items, Some(100));
/// assert_eq!(normalized.max_memory, 2 * 1024 * 1024);
/// assert_eq!(normalized.max_consumer_history, 50);
///
/// let queue: Queue<String> = Queue::with_config("events", config);
/// queue.try_enqueue("hello".to_owned()).unwrap();
/// assert_eq!(queue.get_queue_stats().total_items, 1);
/// queue.close();
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueueConfig {
    /// Item retention duration. `Duration::ZERO` disables TTL expiration at construction.
    pub ttl: Duration,
    /// Maximum tracked memory in bytes (`<= 0` normalizes to [`MAX_QUEUE_MEMORY`]).
    pub max_memory: i64,
    /// Maximum retained item count (`<= 0` disables the item-count limit).
    pub max_items: i64,
    /// Maximum dequeue history entries per consumer (`< 0` normalizes to `0`).
    pub max_consumer_history: i64,
    /// Background expiration scan interval (`Duration::ZERO` normalizes to 30s).
    pub expiration_check_interval: Duration,
    /// Inactivity timeout for automatic consumer eviction (`Duration::ZERO` disables eviction).
    pub consumer_eviction_timeout: Duration,
}

impl Default for QueueConfig {
    fn default() -> Self {
        Self {
            ttl: DEFAULT_TTL,
            max_memory: MAX_QUEUE_MEMORY,
            max_items: 0,
            max_consumer_history: DEFAULT_MAX_CONSUMER_HISTORY as i64,
            expiration_check_interval: DEFAULT_EXPIRATION_CHECK_INTERVAL,
            consumer_eviction_timeout: Duration::ZERO,
        }
    }
}

impl QueueConfig {
    /// Creates a new configuration starting from [`QueueConfig::default()`].
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the item retention TTL.
    pub fn with_ttl(mut self, ttl: Duration) -> Self {
        self.ttl = ttl;
        self
    }

    /// Sets the maximum tracked memory in bytes.
    pub fn with_max_memory(mut self, max_memory: i64) -> Self {
        self.max_memory = max_memory;
        self
    }

    /// Sets the maximum retained item count.
    pub fn with_max_items(mut self, max_items: i64) -> Self {
        self.max_items = max_items;
        self
    }

    /// Sets the maximum dequeue history ring size per consumer.
    pub fn with_max_consumer_history(mut self, max_consumer_history: i64) -> Self {
        self.max_consumer_history = max_consumer_history;
        self
    }

    /// Sets the background expiration check interval.
    pub fn with_expiration_check_interval(mut self, interval: Duration) -> Self {
        self.expiration_check_interval = interval;
        self
    }

    /// Sets the inactive consumer eviction timeout.
    pub fn with_consumer_eviction_timeout(mut self, timeout: Duration) -> Self {
        self.consumer_eviction_timeout = timeout;
        self
    }

    /// Normalizes all user-provided fields according to queue construction contracts.
    pub fn normalize(&self) -> NormalizedQueueConfig {
        let max_memory = if self.max_memory <= 0 {
            MAX_QUEUE_MEMORY
        } else {
            self.max_memory
        };

        let max_items = if self.max_items <= 0 {
            None
        } else {
            Some(self.max_items)
        };

        let max_consumer_history = if self.max_consumer_history <= 0 {
            0
        } else {
            usize::try_from(self.max_consumer_history).unwrap_or(usize::MAX)
        };

        let expiration_check_interval = if self.expiration_check_interval.is_zero() {
            DEFAULT_EXPIRATION_CHECK_INTERVAL
        } else {
            self.expiration_check_interval
        };

        let expiration_enabled = !self.ttl.is_zero();

        let consumer_eviction_timeout = if self.consumer_eviction_timeout.is_zero() {
            None
        } else {
            Some(self.consumer_eviction_timeout)
        };

        NormalizedQueueConfig {
            ttl: self.ttl,
            expiration_enabled,
            max_memory,
            max_items,
            max_consumer_history,
            expiration_check_interval,
            consumer_eviction_timeout,
        }
    }
}

/// Validated, normalized queue configuration used internally by queue components.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NormalizedQueueConfig {
    /// Effective item retention duration (`Duration::ZERO` disables TTL expiration).
    pub ttl: Duration,
    /// Whether TTL expiration is enabled at construction (`ttl > Duration::ZERO`).
    pub expiration_enabled: bool,
    /// Effective tracked memory cap in bytes (always positive; defaults to [`MAX_QUEUE_MEMORY`]).
    pub max_memory: i64,
    /// Effective maximum retained item count, or `None` when unbounded by item count.
    pub max_items: Option<i64>,
    /// Effective ring-buffer capacity for per-consumer dequeue history.
    pub max_consumer_history: usize,
    /// Effective interval between background expiration scans (always positive).
    pub expiration_check_interval: Duration,
    /// Optional inactivity duration after which idle consumers are evicted automatically.
    pub consumer_eviction_timeout: Option<Duration>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_config_matches_go_defaults() {
        let cfg = QueueConfig::default();
        assert_eq!(cfg.ttl, Duration::from_secs(600));
        assert_eq!(cfg.max_memory, 1_048_576);
        assert_eq!(cfg.max_items, 0);
        assert_eq!(cfg.max_consumer_history, 1000);
        assert_eq!(cfg.expiration_check_interval, Duration::from_secs(30));
        assert_eq!(cfg.consumer_eviction_timeout, Duration::ZERO);

        let norm = cfg.normalize();
        assert!(norm.expiration_enabled);
        assert_eq!(norm.max_memory, MAX_QUEUE_MEMORY);
        assert_eq!(norm.max_items, None);
        assert_eq!(norm.max_consumer_history, DEFAULT_MAX_CONSUMER_HISTORY);
        assert_eq!(norm.expiration_check_interval, DEFAULT_EXPIRATION_CHECK_INTERVAL);
        assert_eq!(norm.consumer_eviction_timeout, None);
    }

    #[test]
    fn zero_and_negative_values_normalize_identically_to_go() {
        let cfg = QueueConfig {
            ttl: Duration::ZERO,
            max_memory: -512,
            max_items: -10,
            max_consumer_history: -5,
            expiration_check_interval: Duration::ZERO,
            consumer_eviction_timeout: Duration::ZERO,
        };

        let norm = cfg.normalize();
        assert!(!norm.expiration_enabled);
        assert_eq!(norm.ttl, Duration::ZERO);
        assert_eq!(norm.max_memory, MAX_QUEUE_MEMORY);
        assert_eq!(norm.max_items, None);
        assert_eq!(norm.max_consumer_history, 0);
        assert_eq!(norm.expiration_check_interval, DEFAULT_EXPIRATION_CHECK_INTERVAL);
        assert_eq!(norm.consumer_eviction_timeout, None);

        let zero_mem = QueueConfig::new().with_max_memory(0).normalize();
        assert_eq!(zero_mem.max_memory, MAX_QUEUE_MEMORY);
    }

    #[test]
    fn explicit_positive_values_are_preserved() {
        let cfg = QueueConfig::new()
            .with_ttl(Duration::from_secs(5))
            .with_max_memory(4096)
            .with_max_items(250)
            .with_max_consumer_history(42)
            .with_expiration_check_interval(Duration::from_millis(250))
            .with_consumer_eviction_timeout(Duration::from_secs(60));

        let norm = cfg.normalize();
        assert!(norm.expiration_enabled);
        assert_eq!(norm.ttl, Duration::from_secs(5));
        assert_eq!(norm.max_memory, 4096);
        assert_eq!(norm.max_items, Some(250));
        assert_eq!(norm.max_consumer_history, 42);
        assert_eq!(norm.expiration_check_interval, Duration::from_millis(250));
        assert_eq!(norm.consumer_eviction_timeout, Some(Duration::from_secs(60)));
    }
}
