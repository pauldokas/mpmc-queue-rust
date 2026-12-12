#![forbid(unsafe_code)]

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use mpmc_queue::{
    CHUNK_SIZE, CancelContext, CancelSource, DEFAULT_EXPIRATION_CHECK_INTERVAL,
    DEFAULT_MAX_CONSUMER_HISTORY, DEFAULT_TTL, DynamicPayload, MAX_QUEUE_MEMORY, Queue,
    QueueConfig, QueueError, Sizeable,
};

#[derive(Clone, Debug)]
struct FixedSizePayload {
    reported_bytes: i64,
}

impl Sizeable for FixedSizePayload {
    fn size(&self) -> i64 {
        self.reported_bytes
    }
}

#[test]
fn queue_constructors_and_config_normalization() {
    let q_default: Queue<String> = Queue::new("default-q");
    assert_eq!(q_default.name(), "default-q");
    assert_eq!(q_default.get_ttl(), DEFAULT_TTL);
    assert!(!q_default.is_closed());
    assert_eq!(q_default.get_memory_usage(), 0);
    q_default.close();
    assert!(q_default.is_closed());

    let q_ttl: Queue<u64> = Queue::with_ttl("ttl-q", Duration::from_secs(42));
    assert_eq!(q_ttl.get_ttl(), Duration::from_secs(42));
    q_ttl.close();

    let norm = QueueConfig {
        ttl: Duration::ZERO,
        max_memory: -10,
        max_items: -5,
        expiration_check_interval: Duration::ZERO,
        max_consumer_history: -1,
        consumer_eviction_timeout: Duration::ZERO,
    }
    .normalize();
    assert_eq!(norm.max_memory, MAX_QUEUE_MEMORY);
    assert_eq!(norm.max_items, None);
    assert_eq!(
        norm.expiration_check_interval,
        DEFAULT_EXPIRATION_CHECK_INTERVAL
    );
    assert_eq!(norm.max_consumer_history, 0);
    assert!(!norm.expiration_enabled);

    let default_norm = QueueConfig::default().normalize();
    assert_eq!(
        default_norm.max_consumer_history,
        DEFAULT_MAX_CONSUMER_HISTORY
    );
    assert!(default_norm.expiration_enabled);
}

#[test]
fn single_and_multi_chunk_batch_fifo_and_envelope_isolation() {
    let q: Queue<String> = Queue::with_config(
        "fifo-batch",
        QueueConfig {
            ttl: Duration::from_secs(600),
            max_memory: 8 * 1024 * 1024,
            max_items: 0,
            expiration_check_interval: Duration::from_secs(60),
            max_consumer_history: 100,
            consumer_eviction_timeout: Duration::ZERO,
        },
    );
    q.disable_expiration();

    let c1 = q.try_add_consumer().expect("c1");
    let c2 = q.try_add_consumer().expect("c2");

    // Empty batch succeeds without mutating state.
    q.try_enqueue_batch(Vec::<String>::new()).unwrap();
    assert_eq!(q.get_queue_stats().total_items, 0);

    // Cross chunk boundary (CHUNK_SIZE + 250 items).
    let total = CHUNK_SIZE + 250;
    let batch: Vec<String> = (0..total).map(|i| format!("msg-{i}")).collect();
    q.try_enqueue_batch(batch).unwrap();
    assert_eq!(q.get_queue_stats().total_items, total as i64);

    // Mutate item envelope returned to c1; c2 must observe pristine metadata & payload.
    let mut first_c1 = c1.try_read().expect("first c1");
    let orig_id = first_c1.id;
    first_c1.id = 999_999_999;
    first_c1.enqueue_event.queue_name = "tampered".to_owned();
    first_c1.payload = "tampered-payload".to_owned();

    let first_c2 = c2.try_read().expect("first c2");
    assert_eq!(first_c2.id, orig_id);
    assert_eq!(first_c2.enqueue_event.queue_name, "fifo-batch");
    assert_eq!(first_c2.payload, "msg-0");

    // Verify full FIFO across both consumers.
    for i in 1..total {
        let a = c1.try_read().expect("c1 item");
        let b = c2.try_read().expect("c2 item");
        assert_eq!(a.id, b.id);
        assert_eq!(a.payload, format!("msg-{i}"));
        assert_eq!(b.payload, format!("msg-{i}"));
    }
    assert!(c1.try_read().is_none());
    assert!(c2.try_read().is_none());
    q.close();
}

#[test]
fn max_items_evaluated_ahead_of_max_memory_and_fail_fast_without_expiration() {
    let q: Queue<DynamicPayload> = Queue::with_config(
        "limits-q",
        QueueConfig {
            ttl: Duration::from_secs(300),
            max_memory: 256 * 1024,
            max_items: 2,
            expiration_check_interval: Duration::from_secs(60),
            max_consumer_history: 16,
            consumer_eviction_timeout: Duration::ZERO,
        },
    );
    q.disable_expiration();

    q.try_enqueue(DynamicPayload::from("a")).unwrap();
    q.try_enqueue(DynamicPayload::from("b")).unwrap();

    // Non-blocking try_enqueue: MaxItems is checked ahead of MaxMemory even for huge payloads.
    let huge = DynamicPayload::custom(FixedSizePayload {
        reported_bytes: 1024 * 1024,
    });
    let err = q.try_enqueue(huge.clone()).unwrap_err();
    assert!(err.is_queue_full(), "expected QueueFull, got {err:?}");

    // Blocking enqueue of an impossible-size payload (> max_memory) fails fast with MemoryLimit.
    let start = Instant::now();
    let err = q.enqueue(huge).unwrap_err();
    assert!(err.is_memory_limit(), "expected MemoryLimit for impossible item, got {err:?}");
    assert!(start.elapsed() < Duration::from_secs(1));

    // Blocking enqueue of an admissible payload when full & expiration disabled fails fast with QueueFull.
    let start = Instant::now();
    let err = q.enqueue(DynamicPayload::from("c")).unwrap_err();
    assert!(err.is_queue_full(), "expected QueueFull, got {err:?}");
    assert!(start.elapsed() < Duration::from_secs(1));

    // set_ttl must NOT override explicit disable_expiration().
    q.set_ttl(Duration::from_millis(25));
    let err = q.enqueue(DynamicPayload::from("c")).unwrap_err();
    assert!(err.is_queue_full(), "expected fail-fast QueueFull, got {err:?}");

    // Re-enable expiration with zero TTL still fails fast.
    q.set_ttl(Duration::ZERO);
    q.enable_expiration();
    let err = q.enqueue(DynamicPayload::from("c")).unwrap_err();
    assert!(err.is_queue_full(), "expected fail-fast QueueFull on ttl=0, got {err:?}");

    q.close();
}

#[test]
fn blocking_enqueue_wakes_on_ttl_reclamation_and_on_disable_expiration() {
    let q: Queue<u64> = Queue::with_config(
        "cap-wake",
        QueueConfig {
            ttl: Duration::from_millis(40),
            max_memory: 4 * 1024 * 1024,
            max_items: 2,
            expiration_check_interval: Duration::from_millis(15),
            max_consumer_history: 16,
            consumer_eviction_timeout: Duration::ZERO,
        },
    );
    q.try_enqueue(1).unwrap();
    q.try_enqueue(2).unwrap();

    // Blocking enqueue should succeed once TTL worker sweeps items 1 & 2.
    let ctx = CancelContext::with_timeout(Duration::from_secs(2));
    q.enqueue_with_context(&ctx, 3).expect("should succeed after TTL reclamation");
    assert!(q.get_queue_stats().total_items >= 1);

    // Fill again with long TTL, block a producer, then disable_expiration() to wake it fast.
    q.set_ttl(Duration::from_secs(300));
    let _ = q.try_enqueue(4);
    let _ = q.try_enqueue(5);

    let q_clone = q.clone();
    let started = Arc::new(AtomicUsize::new(0));
    let started_t = Arc::clone(&started);
    let handle = thread::spawn(move || {
        started_t.store(1, Ordering::Release);
        q_clone.enqueue(6)
    });

    while started.load(Ordering::Acquire) == 0 {
        thread::yield_now();
    }
    thread::sleep(Duration::from_millis(25));
    q.disable_expiration();

    let res = handle.join().unwrap();
    assert!(
        matches!(res, Err(QueueError::QueueFull { .. })),
        "expected QueueFull wakeup after disable_expiration, got {res:?}"
    );
    q.close();
}

#[test]
fn enqueue_cancellation_and_linearized_shutdown_contracts() {
    let q: Queue<u64> = Queue::with_config(
        "shutdown-q",
        QueueConfig {
            ttl: Duration::from_secs(300),
            max_memory: 4 * 1024 * 1024,
            max_items: 1,
            expiration_check_interval: Duration::from_secs(60),
            max_consumer_history: 16,
            consumer_eviction_timeout: Duration::ZERO,
        },
    );
    q.try_enqueue(1).unwrap();

    // Pre-cancelled context returns Cancelled immediately.
    let (src, tok) = CancelSource::new();
    src.cancel();
    let cancelled_ctx = CancelContext::with_token(tok);
    assert!(matches!(
        q.enqueue_with_context(&cancelled_ctx, 2),
        Err(QueueError::Cancelled)
    ));
    assert!(matches!(
        q.enqueue_batch_with_context(&cancelled_ctx, vec![2, 3]),
        Err(QueueError::Cancelled)
    ));

    // Done handle signals upon close(); close() is idempotent across concurrent callers.
    let done = q.done();
    assert!(!done.is_done());

    let q1 = q.clone();
    let q2 = q.clone();
    let t1 = thread::spawn(move || q1.close());
    let t2 = thread::spawn(move || q2.close_with_context(&CancelContext::with_timeout(Duration::from_secs(2))));
    t1.join().unwrap();
    t2.join().unwrap().expect("close_with_context");

    assert!(done.is_done());
    assert!(q.is_closed());
    assert_eq!(q.get_queue_stats().total_items, 0);
    assert_eq!(q.get_memory_usage(), 0);
    assert!(matches!(q.try_enqueue(9), Err(QueueError::QueueClosed { .. })));
    assert!(matches!(q.try_add_consumer(), Err(QueueError::QueueClosed { .. })));
    assert!(matches!(
        q.try_add_consumer_group("g"),
        Err(QueueError::QueueClosed { .. })
    ));
}

#[test]
fn drop_auto_closes_queue_and_joins_worker() {
    let done = {
        let q: Queue<u64> = Queue::with_config(
            "drop-q",
            QueueConfig {
                ttl: Duration::from_secs(60),
                max_memory: 1024 * 1024,
                max_items: 10,
                expiration_check_interval: Duration::from_millis(20),
                max_consumer_history: 10,
                consumer_eviction_timeout: Duration::ZERO,
            },
        );
        q.try_enqueue(1).unwrap();
        q.done()
    };
    assert!(done.is_done(), "Drop must close queue and signal done()");
}
