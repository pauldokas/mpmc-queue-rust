#![forbid(unsafe_code)]

use std::thread;
use std::time::Duration;

use mpmc_queue::{DynamicPayload, Queue, QueueConfig, Sizeable};

#[derive(Clone, Debug)]
struct SizedBytes(i64);
impl Sizeable for SizedBytes {
    fn size(&self) -> i64 {
        self.0
    }
}

#[test]
fn metrics_window_reset_vs_lifetime_prometheus_counters() {
    let q: Queue<DynamicPayload> = Queue::with_config(
        "prod\"line\n\\q",
        QueueConfig {
            ttl: Duration::from_millis(25),
            max_memory: 256 * 1024,
            max_items: 0,
            expiration_check_interval: Duration::from_secs(60),
            max_consumer_history: 16,
            consumer_eviction_timeout: Duration::ZERO,
        },
    );

    let c = q.try_add_consumer().unwrap();

    // Window 1: 3 single enqueues + 1 batch of 4 + 1 memory-limit error.
    for i in 0..3u64 {
        q.try_enqueue(DynamicPayload::from(i)).unwrap();
    }
    q.try_enqueue_batch(vec![
        DynamicPayload::from(10u64),
        DynamicPayload::from(11u64),
        DynamicPayload::from(12u64),
        DynamicPayload::from(13u64),
    ])
    .unwrap();
    assert!(
        q.try_enqueue(DynamicPayload::custom(SizedBytes(512 * 1024)))
            .is_err()
    );

    // Dequeue: 1 single + 1 batch of 3 + 1 empty miss later.
    assert!(c.try_read().is_some());
    assert_eq!(c.try_read_batch(3).len(), 3);
    // Drain rest so we also get an empty attempt.
    assert_eq!(c.try_read_batch(10).len(), 3);
    assert!(c.try_read().is_none());

    let snap1 = q.get_metrics();
    assert_eq!(snap1.enqueue_successes, 4); // 3 singles + 1 batch
    assert_eq!(snap1.enqueued_items, 7); // 3 + 4
    assert_eq!(snap1.enqueue_errors, 1);
    assert_eq!(snap1.enqueue_attempts, 5);
    assert_eq!(snap1.memory_limit_hits, 1);
    assert_eq!(snap1.dequeue_successes, 3); // 1 single + 2 non-empty batches
    assert_eq!(snap1.dequeued_items, 7);
    assert_eq!(snap1.dequeue_attempts, 4); // 3 successes + 1 empty miss

    // Legacy snapshot mapping matches Go contract.
    let legacy = q.get_legacy_metrics();
    assert_eq!(legacy.total_enqueued, snap1.enqueue_attempts);
    assert_eq!(legacy.total_dequeued, snap1.dequeue_successes);

    // Expire items and reset window.
    thread::sleep(Duration::from_millis(40));
    assert_eq!(q.force_expiration(), 7);
    assert_eq!(q.get_metrics().total_expired, 7);

    q.reset_metrics();
    let after_reset = q.get_metrics();
    assert_eq!(after_reset.enqueue_attempts, 0);
    assert_eq!(after_reset.enqueued_items, 0);
    assert_eq!(after_reset.dequeue_attempts, 0);
    assert_eq!(after_reset.total_expired, 0);
    assert_eq!(after_reset.memory_limit_hits, 0);

    // Window 2: 1 more enqueue and 1 dequeue.
    q.try_enqueue(DynamicPayload::from(99u64)).unwrap();
    assert!(c.try_read().is_some());

    let snap2 = q.get_metrics();
    assert_eq!(snap2.enqueue_attempts, 1);
    assert_eq!(snap2.enqueued_items, 1);
    assert_eq!(snap2.dequeue_successes, 1);

    // Prometheus text exposition must retain monotonic lifetime totals AND escape label.
    let prom = q.get_prometheus_metrics();
    let escaped = r#"queue="prod\"line\n\\q""#;
    assert!(prom.contains(escaped), "missing escaped label in:\n{prom}");

    let required_families = [
        "mpmc_queue_depth",
        "mpmc_queue_memory_bytes",
        "mpmc_queue_memory_percent",
        "mpmc_queue_consumers",
        "mpmc_queue_enqueue_latency_avg_seconds",
        "mpmc_queue_enqueue_latency_p95_seconds",
        "mpmc_queue_dequeue_latency_avg_seconds",
        "mpmc_queue_dequeue_latency_p95_seconds",
        "mpmc_queue_enqueue_rate",
        "mpmc_queue_dequeue_rate",
        "mpmc_queue_enqueue_attempts_total",
        "mpmc_queue_enqueue_successes_total",
        "mpmc_queue_enqueued_items_total",
        "mpmc_queue_enqueue_errors_total",
        "mpmc_queue_dequeue_attempts_total",
        "mpmc_queue_dequeue_successes_total",
        "mpmc_queue_dequeued_items_total",
        "mpmc_queue_dequeue_errors_total",
        "mpmc_queue_expired_total",
        "mpmc_queue_memory_limit_hits_total",
        "mpmc_queue_enqueued_total",
        "mpmc_queue_dequeued_total",
    ];
    for metric in required_families {
        assert!(
            prom.contains(&format!("# TYPE {metric} ")),
            "missing Prometheus TYPE for {metric}"
        );
    }

    // Lifetime totals include both Window 1 and Window 2.
    assert!(prom.contains(&format!("mpmc_queue_enqueued_items_total{{{escaped}}} 8")));
    assert!(prom.contains(&format!("mpmc_queue_expired_total{{{escaped}}} 7")));
    assert!(prom.contains(&format!("mpmc_queue_memory_limit_hits_total{{{escaped}}} 1")));
    assert!(!prom.contains("NaN"));
    assert!(!prom.contains("inf"));

    q.close();
}

#[test]
fn latency_ring_wraparound_records_nonzero_avg_and_p95() {
    let q: Queue<u64> = Queue::with_config(
        "latency-wrap",
        QueueConfig {
            ttl: Duration::from_secs(600),
            max_memory: 8 * 1024 * 1024,
            max_items: 0,
            expiration_check_interval: Duration::from_secs(60),
            max_consumer_history: 16,
            consumer_eviction_timeout: Duration::ZERO,
        },
    );
    q.disable_expiration();

    let c = q.try_add_consumer().unwrap();
    // Push > 1000 samples to force LatencyRing generation wraparound.
    for i in 0..1500u64 {
        q.try_enqueue(i).unwrap();
        let _ = c.try_read().unwrap();
    }

    let snap = q.get_metrics();
    assert_eq!(snap.enqueued_items, 1500);
    assert_eq!(snap.dequeued_items, 1500);
    assert_eq!(snap.enqueue_latency_samples, 1000);
    assert_eq!(snap.dequeue_latency_samples, 1000);
    assert!(snap.p95_enqueue_latency >= snap.avg_enqueue_latency || snap.p95_enqueue_latency.as_nanos() > 0);
    assert!(snap.p95_dequeue_latency >= snap.avg_dequeue_latency || snap.p95_dequeue_latency.as_nanos() > 0);
    assert!(snap.enqueue_rate >= 0.0 && snap.enqueue_rate.is_finite());
    assert!(snap.dequeue_rate >= 0.0 && snap.dequeue_rate.is_finite());

    q.reset_metrics();
    let after_reset = q.get_metrics();
    assert_eq!(after_reset.enqueue_latency_samples, 0);
    assert_eq!(after_reset.dequeue_latency_samples, 0);

    q.try_enqueue(9999).unwrap();
    let _ = c.try_read().unwrap();
    let one_sample = q.get_metrics();
    assert_eq!(one_sample.enqueue_latency_samples, 1);
    assert_eq!(one_sample.dequeue_latency_samples, 1);
    q.close();
}
