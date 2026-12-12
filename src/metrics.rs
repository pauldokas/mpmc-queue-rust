//! Lock-free queue metrics, resettable interval windows, and Prometheus 0.0.4 exposition.
//!
//! # Lock Hierarchy (ADR 0003)
//! `Metrics` uses a standalone `MetricsLeaf` mutex solely for serializing `reset()`
//! window swaps. It is **never** acquired while holding `L0`–`L5`, and is never held
//! when calling back into `Queue::stats()`. Hot-path enqueue/dequeue/expiration
//! recording is completely lock-free.

use std::fmt;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant, SystemTime};

use arc_swap::ArcSwap;

use crate::readiness::{DequeueMetricsSink, DequeueOutcome};
use crate::sync_order::{CachePadded, MetricsMutex, assert_no_locks_held};

/// Maximum number of recent successful call latencies retained per window.
pub const MAX_LATENCY_SAMPLES: usize = 1000;

const LATENCY_GEN_SHIFT: u32 = 44;
const LATENCY_DURATION_MASK: u64 = (1u64 << LATENCY_GEN_SHIFT) - 1;
const LATENCY_MAX_INLINE_NS: u64 = (1u64 << 43) - 1;
const LATENCY_MAX_INLINE_GEN: u64 = (1u64 << 20) - 1;
const LATENCY_OVERFLOW_WAYS: usize = 4;

/// Point-in-time operational statistics for a [`crate::Queue`].
#[derive(Debug, Clone, PartialEq)]
pub struct QueueStats {
    /// Queue name.
    pub name: String,
    /// Number of currently retained items in the queue.
    pub total_items: i64,
    /// Currently tracked memory usage in bytes.
    pub memory_usage: i64,
    /// Percentage of the configured memory limit currently in use.
    pub memory_percent: f64,
    /// Number of currently registered consumers (independent + group members).
    pub consumer_count: usize,
    /// Queue creation timestamp.
    pub created_at: SystemTime,
    /// Current item retention TTL.
    pub ttl: Duration,
}

impl Default for QueueStats {
    fn default() -> Self {
        Self {
            name: String::new(),
            total_items: 0,
            memory_usage: 0,
            memory_percent: 0.0,
            consumer_count: 0,
            created_at: SystemTime::UNIX_EPOCH,
            ttl: Duration::ZERO,
        }
    }
}

impl fmt::Display for QueueStats {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "Queue[{}]: items={}, memory={} bytes ({:.1}%), consumers={}, ttl={:?}",
            self.name,
            self.total_items,
            self.memory_usage,
            self.memory_percent,
            self.consumer_count,
            self.ttl
        )
    }
}

/// Comprehensive point-in-time snapshot of queue metrics for the current window.
#[derive(Debug, Clone, PartialEq)]
pub struct QueueMetricsSnapshot {
    /// Queue name.
    pub queue_name: String,
    /// Wall-clock timestamp when the snapshot was captured.
    pub timestamp: SystemTime,
    /// Currently retained items in the queue.
    pub total_items: i64,
    /// Currently tracked memory in bytes.
    pub memory_usage: i64,
    /// Percentage of configured memory limit in use.
    pub memory_percent: f64,
    /// Current active consumer count.
    pub consumer_count: usize,

    /// Enqueue call attempts since construction or last reset.
    pub enqueue_attempts: i64,
    /// Successful enqueue calls since construction or last reset.
    pub enqueue_successes: i64,
    /// Successfully enqueued items since construction or last reset.
    pub enqueued_items: i64,
    /// Failed enqueue calls since construction or last reset.
    pub enqueue_errors: i64,

    /// Dequeue call attempts since construction or last reset.
    pub dequeue_attempts: i64,
    /// Successful dequeue calls since construction or last reset.
    pub dequeue_successes: i64,
    /// Consumed items (including filter skips) since construction or last reset.
    pub dequeued_items: i64,
    /// Failed dequeue calls since construction or last reset.
    pub dequeue_errors: i64,

    /// Expired items reclaimed since construction or last reset.
    pub total_expired: i64,
    /// Memory limit rejections since construction or last reset.
    pub memory_limit_hits: i64,

    /// Average successful enqueue call latency over up to 1,000 recent samples.
    pub avg_enqueue_latency: Duration,
    /// 95th percentile (nearest-rank `ceil(0.95*N)`) enqueue call latency.
    pub p95_enqueue_latency: Duration,
    /// Number of recent enqueue latency samples included in the current window (`0..=1000`).
    pub enqueue_latency_samples: usize,
    /// Average successful dequeue call latency over up to 1,000 recent samples.
    pub avg_dequeue_latency: Duration,
    /// 95th percentile (nearest-rank `ceil(0.95*N)`) dequeue call latency.
    pub p95_dequeue_latency: Duration,
    /// Number of recent dequeue latency samples included in the current window (`0..=1000`).
    pub dequeue_latency_samples: usize,

    /// Cumulative-average successfully enqueued items/sec over `[window_start, now]`.
    pub enqueue_rate: f64,
    /// Cumulative-average consumed items/sec over `[window_start, now]`.
    pub dequeue_rate: f64,
}

/// Legacy compatibility snapshot view matching Go's `MetricsSnapshot`.
#[derive(Debug, Clone, PartialEq)]
pub struct MetricsSnapshot {
    /// Queue name.
    pub queue_name: String,
    /// Wall-clock timestamp when captured.
    pub timestamp: SystemTime,
    /// Currently retained items.
    pub total_items: i64,
    /// Tracked memory in bytes.
    pub memory_usage: i64,
    /// Percentage of memory limit in use.
    pub memory_percent: f64,
    /// Active consumer count.
    pub consumer_count: usize,
    /// Alias of `enqueue_attempts`.
    pub total_enqueued: i64,
    /// Alias of `dequeue_successes`.
    pub total_dequeued: i64,
    /// Expired items in the current window.
    pub total_expired: i64,
    /// Enqueue errors in the current window.
    pub enqueue_errors: i64,
    /// Dequeue errors in the current window.
    pub dequeue_errors: i64,
    /// Memory limit hits in the current window.
    pub memory_limit_hits: i64,
    /// Average enqueue latency.
    pub avg_enqueue_latency: Duration,
    /// P95 enqueue latency.
    pub p95_enqueue_latency: Duration,
    /// Average dequeue latency.
    pub avg_dequeue_latency: Duration,
    /// P95 dequeue latency.
    pub p95_dequeue_latency: Duration,
    /// Enqueue items/sec rate.
    pub enqueue_rate: f64,
    /// Dequeue items/sec rate.
    pub dequeue_rate: f64,
}

impl From<QueueMetricsSnapshot> for MetricsSnapshot {
    fn from(s: QueueMetricsSnapshot) -> Self {
        Self {
            queue_name: s.queue_name,
            timestamp: s.timestamp,
            total_items: s.total_items,
            memory_usage: s.memory_usage,
            memory_percent: s.memory_percent,
            consumer_count: s.consumer_count,
            total_enqueued: s.enqueue_attempts,
            total_dequeued: s.dequeue_successes,
            total_expired: s.total_expired,
            enqueue_errors: s.enqueue_errors,
            dequeue_errors: s.dequeue_errors,
            memory_limit_hits: s.memory_limit_hits,
            avg_enqueue_latency: s.avg_enqueue_latency,
            p95_enqueue_latency: s.p95_enqueue_latency,
            avg_dequeue_latency: s.avg_dequeue_latency,
            p95_dequeue_latency: s.p95_dequeue_latency,
            enqueue_rate: s.enqueue_rate,
            dequeue_rate: s.dequeue_rate,
        }
    }
}

/// Cache-line padded atomic counters for either lifetime totals or a reset window.
#[derive(Debug, Default)]
struct MetricsCounters {
    enqueue_single_successes: CachePadded<AtomicI64>,
    enqueue_batch_successes: CachePadded<AtomicI64>,
    enqueue_batch_items: CachePadded<AtomicI64>,
    enqueue_errors: CachePadded<AtomicI64>,
    memory_limit_hits: CachePadded<AtomicI64>,

    dequeue_single_successes: CachePadded<AtomicI64>,
    dequeue_batch_successes: CachePadded<AtomicI64>,
    dequeue_extra_items: CachePadded<AtomicI64>,
    dequeue_empty_attempts: CachePadded<AtomicI64>,
    dequeue_error_only_attempts: CachePadded<AtomicI64>,
    dequeue_errors: CachePadded<AtomicI64>,

    total_expired: CachePadded<AtomicI64>,
}

#[derive(Debug, Clone, Copy, Default)]
struct DerivedCounts {
    enqueue_attempts: i64,
    enqueue_successes: i64,
    enqueued_items: i64,
    enqueue_errors: i64,
    dequeue_attempts: i64,
    dequeue_successes: i64,
    dequeued_items: i64,
    dequeue_errors: i64,
    total_expired: i64,
    memory_limit_hits: i64,
}

impl MetricsCounters {
    #[inline]
    fn record_enqueue(&self, items: i64, is_batch: bool, err: bool, memory_limit: bool) {
        if err {
            self.enqueue_errors.fetch_add(1, Ordering::Relaxed);
            if memory_limit {
                self.memory_limit_hits.fetch_add(1, Ordering::Relaxed);
            }
            return;
        }
        if is_batch {
            self.enqueue_batch_successes.fetch_add(1, Ordering::Relaxed);
            if items > 0 {
                self.enqueue_batch_items.fetch_add(items, Ordering::Relaxed);
            }
        } else {
            self.enqueue_single_successes
                .fetch_add(1, Ordering::Relaxed);
        }
    }

    #[inline]
    fn record_dequeue(&self, outcome: DequeueOutcome) {
        if outcome.success {
            if outcome.items == 1 {
                self.dequeue_single_successes
                    .fetch_add(1, Ordering::Relaxed);
            } else {
                self.dequeue_batch_successes.fetch_add(1, Ordering::Relaxed);
                if outcome.items > 0 {
                    self.dequeue_extra_items
                        .fetch_add(outcome.items, Ordering::Relaxed);
                }
            }
            if outcome.error {
                self.dequeue_errors.fetch_add(1, Ordering::Relaxed);
            }
            return;
        }

        if outcome.items > 0 {
            self.dequeue_extra_items
                .fetch_add(outcome.items, Ordering::Relaxed);
        }
        if outcome.error {
            self.dequeue_error_only_attempts
                .fetch_add(1, Ordering::Relaxed);
            self.dequeue_errors.fetch_add(1, Ordering::Relaxed);
        } else {
            self.dequeue_empty_attempts.fetch_add(1, Ordering::Relaxed);
        }
    }

    #[inline]
    fn record_expired(&self, count: i64) {
        if count > 0 {
            self.total_expired.fetch_add(count, Ordering::Relaxed);
        }
    }

    fn derived(&self) -> DerivedCounts {
        let eq_single = self.enqueue_single_successes.load(Ordering::Relaxed);
        let eq_batch = self.enqueue_batch_successes.load(Ordering::Relaxed);
        let eq_batch_items = self.enqueue_batch_items.load(Ordering::Relaxed);
        let eq_errors = self.enqueue_errors.load(Ordering::Relaxed);
        let mem_hits = self.memory_limit_hits.load(Ordering::Relaxed);

        let dq_single = self.dequeue_single_successes.load(Ordering::Relaxed);
        let dq_batch = self.dequeue_batch_successes.load(Ordering::Relaxed);
        let dq_extra = self.dequeue_extra_items.load(Ordering::Relaxed);
        let dq_empty = self.dequeue_empty_attempts.load(Ordering::Relaxed);
        let dq_err_only = self.dequeue_error_only_attempts.load(Ordering::Relaxed);
        let dq_errors = self.dequeue_errors.load(Ordering::Relaxed);
        let expired = self.total_expired.load(Ordering::Relaxed);

        let enqueue_successes = eq_single + eq_batch;
        let enqueued_items = eq_single + eq_batch_items;
        let enqueue_attempts = enqueue_successes + eq_errors;

        let dequeue_successes = dq_single + dq_batch;
        let dequeued_items = dq_single + dq_extra;
        let dequeue_attempts = dequeue_successes + dq_empty + dq_err_only;

        DerivedCounts {
            enqueue_attempts,
            enqueue_successes,
            enqueued_items,
            enqueue_errors: eq_errors,
            dequeue_attempts,
            dequeue_successes,
            dequeued_items,
            dequeue_errors: dq_errors,
            total_expired: expired,
            memory_limit_hits: mem_hits,
        }
    }
}

/// Overflow cell for durations `>= 1<<43` ns (~2.44h) or generations `>= 1<<20` (~1B calls).
#[derive(Debug, Default)]
struct LatencyOverflowCell {
    claim_seq: AtomicU64,
    commit_seq: AtomicU64,
    ns: AtomicU64,
}

struct LatencyOverflow {
    ways: Box<[[LatencyOverflowCell; MAX_LATENCY_SAMPLES]; LATENCY_OVERFLOW_WAYS]>,
}

impl LatencyOverflow {
    fn new() -> Box<Self> {
        let ways: Vec<[LatencyOverflowCell; MAX_LATENCY_SAMPLES]> = (0..LATENCY_OVERFLOW_WAYS)
            .map(|_| std::array::from_fn(|_| LatencyOverflowCell::default()))
            .collect();
        let ways: Box<[[LatencyOverflowCell; MAX_LATENCY_SAMPLES]; LATENCY_OVERFLOW_WAYS]> = ways
            .into_boxed_slice()
            .try_into()
            .unwrap_or_else(|_| unreachable!("LATENCY_OVERFLOW_WAYS matches exact length"));
        Box::new(Self { ways })
    }
}

/// Lock-free 1,000-slot latency ring buffer with 2-atomic hot path and zero-allocation reads.
pub(crate) struct LatencyRing {
    slots: Box<[AtomicU64; MAX_LATENCY_SAMPLES]>,
    write_seq: CachePadded<AtomicU64>,
    overflow: OnceLock<Box<LatencyOverflow>>,
}

impl fmt::Debug for LatencyRing {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LatencyRing")
            .field("write_seq", &self.write_seq.load(Ordering::Relaxed))
            .field("has_overflow", &self.overflow.get().is_some())
            .finish()
    }
}

impl Default for LatencyRing {
    fn default() -> Self {
        Self::new()
    }
}

impl LatencyRing {
    pub(crate) fn new() -> Self {
        let slots: Vec<AtomicU64> = (0..MAX_LATENCY_SAMPLES)
            .map(|_| AtomicU64::new(0))
            .collect();
        let slots: Box<[AtomicU64; MAX_LATENCY_SAMPLES]> = slots
            .into_boxed_slice()
            .try_into()
            .unwrap_or_else(|_| unreachable!("MAX_LATENCY_SAMPLES matches exact length"));
        Self {
            slots,
            write_seq: CachePadded::new(AtomicU64::new(0)),
            overflow: OnceLock::new(),
        }
    }

    #[inline]
    pub(crate) fn record(&self, duration: Duration) {
        let ns = duration.as_nanos().min(u64::MAX as u128) as u64;
        let seq = self.write_seq.fetch_add(1, Ordering::AcqRel) + 1;
        let idx = ((seq - 1) as usize) % MAX_LATENCY_SAMPLES;
        let generation = (seq - 1) / (MAX_LATENCY_SAMPLES as u64) + 1;

        if ns <= LATENCY_MAX_INLINE_NS && generation <= LATENCY_MAX_INLINE_GEN {
            let packed = (generation << LATENCY_GEN_SHIFT) | ns;
            let prev = self.slots[idx].swap(packed, Ordering::AcqRel);
            if (prev >> LATENCY_GEN_SHIFT) > generation {
                self.rollback_slot(idx, prev, packed);
            }
            return;
        }
        self.record_overflow(seq, idx, ns);
    }

    #[cold]
    fn rollback_slot(&self, idx: usize, mut newer: u64, mut expected: u64) {
        let slot = &self.slots[idx];
        loop {
            match slot.compare_exchange_weak(
                expected,
                newer,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return,
                Err(cur) => {
                    if (cur >> LATENCY_GEN_SHIFT) >= (newer >> LATENCY_GEN_SHIFT) {
                        return;
                    }
                    expected = cur;
                    if (newer >> LATENCY_GEN_SHIFT) < (cur >> LATENCY_GEN_SHIFT) {
                        newer = cur;
                    }
                }
            }
        }
    }

    #[cold]
    fn record_overflow(&self, seq: u64, idx: usize, ns: u64) {
        let overflow = self.overflow.get_or_init(LatencyOverflow::new);
        let generation = (seq - 1) / (MAX_LATENCY_SAMPLES as u64) + 1;
        let way = (generation as usize) % LATENCY_OVERFLOW_WAYS;
        let cell = &overflow.ways[way][idx];

        let mut cur_claim = cell.claim_seq.load(Ordering::Acquire);
        loop {
            if cur_claim >= seq {
                return;
            }
            match cell.claim_seq.compare_exchange_weak(
                cur_claim,
                seq,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => break,
                Err(actual) => cur_claim = actual,
            }
        }

        // Publish duration only if still owning claim_seq, then mark committed.
        cell.ns.store(ns, Ordering::Release);
        if cell.claim_seq.load(Ordering::Acquire) == seq {
            cell.commit_seq.store(seq, Ordering::Release);
        }
    }

    /// Populates `dst` with up to `MAX_LATENCY_SAMPLES` recent samples and returns the count.
    /// Zero heap allocations.
    pub(crate) fn fill_window(&self, dst: &mut [Duration; MAX_LATENCY_SAMPLES]) -> usize {
        let head = self.write_seq.load(Ordering::Acquire);
        if head == 0 {
            return 0;
        }
        let min_seq = head.saturating_sub(MAX_LATENCY_SAMPLES as u64) + 1;
        let overflow = self.overflow.get();
        let mut count = 0usize;

        for idx in 0..MAX_LATENCY_SAMPLES {
            let mut best_seq = 0u64;
            let mut best_ns = 0u64;

            let packed = self.slots[idx].load(Ordering::Acquire);
            let generation = packed >> LATENCY_GEN_SHIFT;
            if generation > 0 {
                let seq = (generation - 1) * (MAX_LATENCY_SAMPLES as u64) + (idx as u64) + 1;
                if seq >= min_seq && seq <= head {
                    best_seq = seq;
                    best_ns = packed & LATENCY_DURATION_MASK;
                }
            }

            if let Some(ov) = overflow {
                for way in 0..LATENCY_OVERFLOW_WAYS {
                    let cell = &ov.ways[way][idx];
                    let commit = cell.commit_seq.load(Ordering::Acquire);
                    if commit < min_seq || commit > head || commit <= best_seq {
                        continue;
                    }
                    let ns = cell.ns.load(Ordering::Acquire);
                    let claim = cell.claim_seq.load(Ordering::Acquire);
                    if claim == commit {
                        best_seq = commit;
                        best_ns = ns;
                    }
                }
            }

            if best_seq > 0 {
                dst[count] = Duration::from_nanos(best_ns);
                count += 1;
            }
        }
        count
    }

    pub(crate) fn stats(&self) -> (Duration, Duration, usize) {
        let mut buf = [Duration::ZERO; MAX_LATENCY_SAMPLES];
        let n = self.fill_window(&mut buf);
        let (avg, p95) = latency_stats(&mut buf[..n]);
        (avg, p95, n)
    }
}

/// Computes exact average (truncated toward zero) and nearest-rank P95 (`ceil(0.95*N)`).
pub(crate) fn latency_stats(samples: &mut [Duration]) -> (Duration, Duration) {
    if samples.is_empty() {
        return (Duration::ZERO, Duration::ZERO);
    }
    let total_ns: u128 = samples.iter().map(|d| d.as_nanos()).sum();
    let avg_ns = total_ns / (samples.len() as u128);
    let avg = Duration::new(
        (avg_ns / 1_000_000_000) as u64,
        (avg_ns % 1_000_000_000) as u32,
    );

    samples.sort_unstable();
    let rank = (95 * samples.len()).div_ceil(100);
    let p95_idx = rank.saturating_sub(1).min(samples.len() - 1);
    (avg, samples[p95_idx])
}

struct MetricsWindow {
    is_initial: bool,
    window_start: Instant,
    counts: MetricsCounters,
    enqueue_latency: LatencyRing,
    dequeue_latency: LatencyRing,
}

impl MetricsWindow {
    fn new(is_initial: bool, window_start: Instant) -> Self {
        Self {
            is_initial,
            window_start,
            counts: MetricsCounters::default(),
            enqueue_latency: LatencyRing::new(),
            dequeue_latency: LatencyRing::new(),
        }
    }
}

/// Singleton queue metrics collector providing resettable snapshots and Prometheus exposition.
pub struct Metrics {
    queue_name: String,
    stats_provider: Arc<dyn Fn() -> QueueStats + Send + Sync>,
    lifetime: MetricsCounters,
    window: ArcSwap<MetricsWindow>,
    reset_lock: MetricsMutex<()>,
}

impl fmt::Debug for Metrics {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Metrics")
            .field("queue_name", &self.queue_name)
            .finish()
    }
}

impl Metrics {
    pub(crate) fn new(
        queue_name: String,
        stats_provider: Arc<dyn Fn() -> QueueStats + Send + Sync>,
    ) -> Self {
        Self {
            queue_name,
            stats_provider,
            lifetime: MetricsCounters::default(),
            window: ArcSwap::from_pointee(MetricsWindow::new(true, Instant::now())),
            reset_lock: MetricsMutex::new(()),
        }
    }

    /// Records an enqueue operation outcome and (on success) its call duration.
    #[inline]
    pub(crate) fn record_enqueue(
        &self,
        items: i64,
        is_batch: bool,
        duration: Duration,
        had_error: bool,
        memory_limit: bool,
    ) {
        let w = self.window.load();
        if !w.is_initial {
            w.counts
                .record_enqueue(items, is_batch, had_error, memory_limit);
        }
        self.lifetime
            .record_enqueue(items, is_batch, had_error, memory_limit);
        if !had_error {
            w.enqueue_latency.record(duration);
        }
    }

    /// Records reclaimed expired items.
    #[inline]
    pub(crate) fn record_expired(&self, count: i64) {
        if count <= 0 {
            return;
        }
        let w = self.window.load();
        if !w.is_initial {
            w.counts.record_expired(count);
        }
        self.lifetime.record_expired(count);
    }

    /// Returns a point-in-time metrics snapshot for the current window.
    ///
    /// Executes lock-free with respect to `MetricsLeaf` and queries live queue stats
    /// with zero locks held (ADR 0003).
    pub fn snapshot(&self) -> QueueMetricsSnapshot {
        assert_no_locks_held("Metrics::snapshot");

        let w = self.window.load();
        let now_instant = Instant::now();
        let now_system = SystemTime::now();

        let counts = if w.is_initial {
            self.lifetime.derived()
        } else {
            w.counts.derived()
        };

        let (avg_enqueue_latency, p95_enqueue_latency, enqueue_latency_samples) =
            w.enqueue_latency.stats();
        let (avg_dequeue_latency, p95_dequeue_latency, dequeue_latency_samples) =
            w.dequeue_latency.stats();

        let elapsed = now_instant.saturating_duration_since(w.window_start);
        let elapsed_secs = elapsed.as_secs_f64();
        let enqueue_rate = if elapsed_secs > 0.0 && counts.enqueued_items > 0 {
            (counts.enqueued_items as f64) / elapsed_secs
        } else {
            0.0
        };
        let dequeue_rate = if elapsed_secs > 0.0 && counts.dequeued_items > 0 {
            (counts.dequeued_items as f64) / elapsed_secs
        } else {
            0.0
        };

        // Release window guard before querying live queue stats (ADR 0003).
        drop(w);
        let stats = (self.stats_provider)();
        let queue_name = if stats.name.is_empty() {
            self.queue_name.clone()
        } else {
            stats.name
        };

        QueueMetricsSnapshot {
            queue_name,
            timestamp: now_system,
            total_items: stats.total_items,
            memory_usage: stats.memory_usage,
            memory_percent: stats.memory_percent,
            consumer_count: stats.consumer_count,
            enqueue_attempts: counts.enqueue_attempts,
            enqueue_successes: counts.enqueue_successes,
            enqueued_items: counts.enqueued_items,
            enqueue_errors: counts.enqueue_errors,
            dequeue_attempts: counts.dequeue_attempts,
            dequeue_successes: counts.dequeue_successes,
            dequeued_items: counts.dequeued_items,
            dequeue_errors: counts.dequeue_errors,
            total_expired: counts.total_expired,
            memory_limit_hits: counts.memory_limit_hits,
            avg_enqueue_latency,
            p95_enqueue_latency,
            enqueue_latency_samples,
            avg_dequeue_latency,
            p95_dequeue_latency,
            dequeue_latency_samples,
            enqueue_rate,
            dequeue_rate,
        }
    }

    /// Returns the legacy compatibility snapshot view.
    pub fn legacy_snapshot(&self) -> MetricsSnapshot {
        self.snapshot().into()
    }

    /// Resets interval counters, rate window, and latency samples.
    ///
    /// Live queue gauges and monotonic lifetime Prometheus `*_total` counters are preserved.
    pub fn reset(&self) {
        let _guard = self.reset_lock.lock();
        let fresh = Arc::new(MetricsWindow::new(false, Instant::now()));
        self.window.store(fresh);
    }

    /// Formats all lifetime counters and current interval gauges in Prometheus 0.0.4 text format.
    pub fn get_prometheus_metrics(&self) -> String {
        assert_no_locks_held("Metrics::get_prometheus_metrics");

        let s = self.snapshot();
        let lifetime = self.lifetime.derived();

        let mut text = String::with_capacity(2048);

        let gauges = [
            (
                "depth",
                "Currently retained queue items.",
                s.total_items as f64,
            ),
            (
                "memory_bytes",
                "Currently tracked queue memory in bytes.",
                s.memory_usage as f64,
            ),
            (
                "memory_percent",
                "Percentage of the configured memory limit in use.",
                s.memory_percent,
            ),
            (
                "consumers",
                "Current active consumers.",
                s.consumer_count as f64,
            ),
            (
                "enqueue_latency_avg_seconds",
                "Average successful enqueue call latency in seconds.",
                s.avg_enqueue_latency.as_secs_f64(),
            ),
            (
                "enqueue_latency_p95_seconds",
                "95th percentile successful enqueue call latency in seconds.",
                s.p95_enqueue_latency.as_secs_f64(),
            ),
            (
                "dequeue_latency_avg_seconds",
                "Average successful dequeue call latency in seconds.",
                s.avg_dequeue_latency.as_secs_f64(),
            ),
            (
                "dequeue_latency_p95_seconds",
                "95th percentile successful dequeue call latency in seconds.",
                s.p95_dequeue_latency.as_secs_f64(),
            ),
            (
                "enqueue_rate",
                "Successfully enqueued items per second since reset.",
                s.enqueue_rate,
            ),
            (
                "dequeue_rate",
                "Consumed items per second since reset.",
                s.dequeue_rate,
            ),
        ];

        for (suffix, help, value) in gauges {
            let name = format!("mpmc_queue_{suffix}");
            text.push_str("# HELP ");
            text.push_str(&name);
            text.push(' ');
            text.push_str(help);
            text.push_str("\n# TYPE ");
            text.push_str(&name);
            text.push_str(" gauge\n");
            push_prometheus_sample(&mut text, &name, &s.queue_name, value);
        }

        let counters = [
            (
                "enqueue_attempts_total",
                "Lifetime enqueue calls.",
                lifetime.enqueue_attempts,
            ),
            (
                "enqueue_successes_total",
                "Lifetime successful enqueue calls.",
                lifetime.enqueue_successes,
            ),
            (
                "enqueued_items_total",
                "Lifetime successfully enqueued items.",
                lifetime.enqueued_items,
            ),
            (
                "enqueue_errors_total",
                "Lifetime failed enqueue calls.",
                lifetime.enqueue_errors,
            ),
            (
                "dequeue_attempts_total",
                "Lifetime dequeue calls.",
                lifetime.dequeue_attempts,
            ),
            (
                "dequeue_successes_total",
                "Lifetime successful dequeue calls.",
                lifetime.dequeue_successes,
            ),
            (
                "dequeued_items_total",
                "Lifetime consumed items, including filter skips.",
                lifetime.dequeued_items,
            ),
            (
                "dequeue_errors_total",
                "Lifetime failed dequeue calls.",
                lifetime.dequeue_errors,
            ),
            (
                "expired_total",
                "Lifetime expired items.",
                lifetime.total_expired,
            ),
            (
                "memory_limit_hits_total",
                "Lifetime memory limit rejections.",
                lifetime.memory_limit_hits,
            ),
        ];

        for (suffix, help, value) in counters {
            let name = format!("mpmc_queue_{suffix}");
            text.push_str("# HELP ");
            text.push_str(&name);
            text.push(' ');
            text.push_str(help);
            text.push_str("\n# TYPE ");
            text.push_str(&name);
            text.push_str(" counter\n");
            push_prometheus_sample(&mut text, &name, &s.queue_name, value as f64);
        }

        // Legacy compatibility counters matching Go's exposition.
        text.push_str(
            "# HELP mpmc_queue_enqueued_total Deprecated: Use mpmc_queue_enqueued_items_total.\n\
             # TYPE mpmc_queue_enqueued_total counter\n",
        );
        push_prometheus_sample(
            &mut text,
            "mpmc_queue_enqueued_total",
            &s.queue_name,
            lifetime.enqueued_items as f64,
        );
        text.push_str(
            "# HELP mpmc_queue_dequeued_total Deprecated: Use mpmc_queue_dequeued_items_total.\n\
             # TYPE mpmc_queue_dequeued_total counter\n",
        );
        push_prometheus_sample(
            &mut text,
            "mpmc_queue_dequeued_total",
            &s.queue_name,
            lifetime.dequeued_items as f64,
        );

        text
    }
}

impl DequeueMetricsSink for Metrics {
    fn record_dequeue(&self, duration: Duration, outcome: DequeueOutcome) {
        let w = self.window.load();
        if !w.is_initial {
            w.counts.record_dequeue(outcome);
        }
        self.lifetime.record_dequeue(outcome);
        if outcome.success {
            w.dequeue_latency.record(duration);
        }
    }
}

fn push_prometheus_sample(out: &mut String, name: &str, queue_name: &str, raw_value: f64) {
    let value = if raw_value.is_nan() || raw_value.is_infinite() {
        0.0
    } else {
        raw_value
    };
    out.push_str(name);
    out.push_str("{queue=\"");
    for ch in queue_name.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            other => out.push(other),
        }
    }
    out.push_str("\"} ");
    out.push_str(&format_prometheus_float(value));
    out.push('\n');
}

fn format_prometheus_float(value: f64) -> String {
    if value == 0.0 {
        return "0".to_owned();
    }
    format!("{value}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicBool;
    use std::thread;

    #[test]
    fn latency_ring_avg_and_nearest_rank_p95() {
        let ring = LatencyRing::new();
        for i in 1..=100u64 {
            ring.record(Duration::from_millis(i));
        }
        let (avg, p95, samples) = ring.stats();
        assert_eq!(samples, 100);
        // Sum(1..=100) = 5050 ms -> 50.5 ms exactly (50_500_000 ns).
        assert_eq!(avg, Duration::from_micros(50_500));
        // ceil(0.95 * 100) = 95 -> 95 ms.
        assert_eq!(p95, Duration::from_millis(95));
    }

    #[test]
    fn latency_ring_wraps_at_1000_and_handles_large_overflow_durations() {
        let ring = LatencyRing::new();
        for i in 1..=1500u64 {
            ring.record(Duration::from_nanos(i));
        }
        let mut buf = [Duration::ZERO; MAX_LATENCY_SAMPLES];
        let count = ring.fill_window(&mut buf);
        assert_eq!(count, MAX_LATENCY_SAMPLES);
        buf.sort_unstable();
        assert_eq!(buf[0], Duration::from_nanos(501));
        assert_eq!(buf[MAX_LATENCY_SAMPLES - 1], Duration::from_nanos(1500));

        // Large duration (> 1<<43 ns) goes to overflow table and is observed cleanly.
        let huge = Duration::from_secs(20_000);
        ring.record(huge);
        let (_, p95, samples) = ring.stats();
        assert_eq!(samples, MAX_LATENCY_SAMPLES);
        assert!(p95 >= Duration::from_nanos(1450));
        let count2 = ring.fill_window(&mut buf);
        assert_eq!(count2, MAX_LATENCY_SAMPLES);
        assert!(buf.contains(&huge));
    }

    #[test]
    fn metrics_reset_preserves_lifetime_prometheus_counters_and_escapes_labels() {
        let stats_called_without_locks = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&stats_called_without_locks);
        let metrics = Metrics::new(
            "q\"a\\b\nc".to_owned(),
            Arc::new(move || {
                assert_no_locks_held("test stats_provider");
                flag.store(true, Ordering::Release);
                QueueStats {
                    name: "q\"a\\b\nc".to_owned(),
                    total_items: 4,
                    memory_usage: 512,
                    memory_percent: f64::NAN, // must sanitize to 0
                    consumer_count: 2,
                    created_at: SystemTime::now(),
                    ttl: Duration::from_secs(60),
                }
            }),
        );

        metrics.record_enqueue(1, false, Duration::from_micros(250), false, false);
        metrics.record_enqueue(3, true, Duration::from_micros(500), false, false);
        metrics.record_enqueue(0, false, Duration::ZERO, true, true);
        metrics.record_dequeue(
            Duration::from_micros(100),
            DequeueOutcome::batch_read(2, false),
        );
        metrics.record_expired(5);

        let before = metrics.snapshot();
        assert!(stats_called_without_locks.load(Ordering::Acquire));
        assert_eq!(before.enqueue_attempts, 3);
        assert_eq!(before.enqueue_successes, 2);
        assert_eq!(before.enqueued_items, 4);
        assert_eq!(before.enqueue_errors, 1);
        assert_eq!(before.memory_limit_hits, 1);
        assert_eq!(before.dequeue_attempts, 1);
        assert_eq!(before.dequeue_successes, 1);
        assert_eq!(before.dequeued_items, 2);
        assert_eq!(before.total_expired, 5);

        metrics.reset();
        let after = metrics.snapshot();
        assert_eq!(after.enqueue_attempts, 0);
        assert_eq!(after.enqueued_items, 0);
        assert_eq!(after.dequeue_attempts, 0);
        assert_eq!(after.total_expired, 0);
        assert_eq!(after.avg_enqueue_latency, Duration::ZERO);
        // Live gauges preserved.
        assert_eq!(after.total_items, 4);
        assert_eq!(after.consumer_count, 2);

        let prom = metrics.get_prometheus_metrics();
        assert!(prom.contains("mpmc_queue_memory_percent{queue=\"q\\\"a\\\\b\\nc\"} 0\n"));
        assert!(prom.contains("mpmc_queue_enqueued_items_total{queue=\"q\\\"a\\\\b\\nc\"} 4\n"));
        assert!(prom.contains("mpmc_queue_enqueued_total{queue=\"q\\\"a\\\\b\\nc\"} 4\n"));
        assert!(prom.contains("mpmc_queue_dequeued_items_total{queue=\"q\\\"a\\\\b\\nc\"} 2\n"));
        assert!(prom.contains("mpmc_queue_dequeued_total{queue=\"q\\\"a\\\\b\\nc\"} 2\n"));
        assert!(prom.contains("mpmc_queue_expired_total{queue=\"q\\\"a\\\\b\\nc\"} 5\n"));
        assert!(prom.contains("mpmc_queue_memory_limit_hits_total{queue=\"q\\\"a\\\\b\\nc\"} 1\n"));
    }

    #[test]
    fn latency_ring_concurrent_writers_remain_consistent() {
        let ring = Arc::new(LatencyRing::new());
        let handles: Vec<_> = (0..4)
            .map(|t| {
                let r = Arc::clone(&ring);
                thread::spawn(move || {
                    for i in 1..=500u64 {
                        r.record(Duration::from_nanos((t as u64 + 1) * 1000 + i));
                    }
                })
            })
            .collect();
        for h in handles {
            h.join().unwrap();
        }
        let mut buf = [Duration::ZERO; MAX_LATENCY_SAMPLES];
        let count = ring.fill_window(&mut buf);
        assert_eq!(count, MAX_LATENCY_SAMPLES);
        let (avg, p95) = latency_stats(&mut buf[..count]);
        assert!(avg >= Duration::from_nanos(1000));
        assert!(p95 >= avg);
    }
}
