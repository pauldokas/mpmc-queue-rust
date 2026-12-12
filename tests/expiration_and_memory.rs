#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use mpmc_queue::{
    CHUNK_SIZE, DynamicPayload, MAX_PAYLOAD_DEPTH, MemoryTracker, Queue, QueueConfig, QueueData,
    QueueError, Sizeable,
};

#[derive(Clone, Debug)]
struct CustomBytes(i64);
impl Sizeable for CustomBytes {
    fn size(&self) -> i64 {
        self.0
    }
}

#[derive(Clone, Debug)]
struct PanickingSizeable;
impl Sizeable for PanickingSizeable {
    fn size(&self) -> i64 {
        panic!("hostile sizeable panic");
    }
}

#[test]
fn dynamic_payload_sizing_guards_and_memory_conservation() {
    let mt = MemoryTracker::new(512 * 1024);

    // Positive Sizeable trusted directly.
    let good = QueueData::new(
        DynamicPayload::custom(CustomBytes(4096)),
        "size-q",
    );
    let est = mt.estimate_queue_data_size_checked(&good).unwrap();
    assert!(est >= 4096);

    // Negative Sizeable rejected.
    let neg = QueueData::new(DynamicPayload::custom(CustomBytes(-1)), "size-q");
    assert!(matches!(
        mt.estimate_queue_data_size_checked(&neg),
        Err(QueueError::InvalidPayloadSize { .. })
    ));

    // Panicking Sizeable caught and rejected without unwinding caller.
    let panicker = QueueData::new(DynamicPayload::custom(PanickingSizeable), "size-q");
    assert!(matches!(
        mt.estimate_queue_data_size_checked(&panicker),
        Err(QueueError::InvalidPayloadSize { .. })
    ));

    // Overflow Sizeable rejected.
    let overflow = QueueData::new(
        DynamicPayload::custom(CustomBytes(i64::MAX)),
        "size-q",
    );
    assert!(matches!(
        mt.estimate_queue_data_size_checked(&overflow),
        Err(QueueError::InvalidPayloadSize { .. })
    ));

    // Unsupported variant rejected.
    let unsupported = QueueData::new(DynamicPayload::Unsupported("fn()"), "size-q");
    assert!(matches!(
        mt.estimate_queue_data_size_checked(&unsupported),
        Err(QueueError::InvalidPayloadSize { .. })
    ));

    // Shared Arc deduplication: referencing the same Arc<DynamicPayload> many times
    // only charges its heap payload once rather than exponentially.
    let shared_leaf = Arc::new(DynamicPayload::Bytes(vec![0u8; 4096]));
    let mut dag = shared_leaf.clone();
    for _ in 0..20 {
        dag = Arc::new(DynamicPayload::List(vec![
            DynamicPayload::Shared(dag.clone()),
            DynamicPayload::Shared(dag),
        ]));
    }
    let dag_qd = QueueData::new(DynamicPayload::Shared(dag), "size-q");
    let dag_size = mt
        .estimate_queue_data_size_checked(&dag_qd)
        .expect("DAG should deduplicate cleanly");
    assert!(dag_size < 100_000, "DAG was not deduplicated: {dag_size}");

    // Deep nesting beyond MAX_PAYLOAD_DEPTH rejected.
    let mut deep = DynamicPayload::Null;
    for _ in 0..=MAX_PAYLOAD_DEPTH + 5 {
        deep = DynamicPayload::List(vec![deep]);
    }
    let deep_qd = QueueData::new(deep, "size-q");
    assert!(matches!(
        mt.estimate_queue_data_size_checked(&deep_qd),
        Err(QueueError::InvalidPayloadSize { .. })
    ));

    // Map sizing succeeds cleanly.
    let mut map = BTreeMap::new();
    map.insert("alpha".to_owned(), DynamicPayload::from("value-1"));
    map.insert("beta".to_owned(), DynamicPayload::Bytes(vec![1; 128]));
    let map_qd = QueueData::new(DynamicPayload::Map(map), "size-q");
    assert!(mt.estimate_queue_data_size_checked(&map_qd).unwrap() > 128);
}

#[test]
fn staged_batch_rejection_leaves_queue_and_memory_untouched() {
    let q: Queue<DynamicPayload> = Queue::with_config(
        "atomic-batch",
        QueueConfig {
            ttl: Duration::from_secs(600),
            max_memory: 512 * 1024,
            max_items: 0,
            expiration_check_interval: Duration::from_secs(60),
            max_consumer_history: 16,
            consumer_eviction_timeout: Duration::ZERO,
        },
    );
    q.disable_expiration();

    q.try_enqueue(DynamicPayload::from("seed")).unwrap();
    let mem_before = q.get_memory_usage();
    let items_before = q.get_queue_stats().total_items;

    // Batch containing a hostile item at the end must reject atomically.
    let hostile_batch = vec![
        DynamicPayload::from("ok-1"),
        DynamicPayload::from("ok-2"),
        DynamicPayload::custom(PanickingSizeable),
    ];
    assert!(matches!(
        q.try_enqueue_batch(hostile_batch),
        Err(QueueError::InvalidPayloadSize { .. })
    ));
    assert_eq!(q.get_queue_stats().total_items, items_before);
    assert_eq!(q.get_memory_usage(), mem_before);

    // Batch exceeding MaxMemory must reject atomically.
    let oversize_batch: Vec<DynamicPayload> = (0..10)
        .map(|_| DynamicPayload::custom(CustomBytes(100 * 1024)))
        .collect();
    assert!(matches!(
        q.try_enqueue_batch(oversize_batch),
        Err(QueueError::MemoryLimit { .. })
    ));
    assert_eq!(q.get_queue_stats().total_items, items_before);
    assert_eq!(q.get_memory_usage(), mem_before);

    q.close();
    assert_eq!(q.get_memory_usage(), 0);
}

#[test]
fn two_phase_expiration_tombstone_healing_and_notifications() {
    let q: Queue<u64> = Queue::with_config(
        "exp-heal",
        QueueConfig {
            ttl: Duration::from_millis(25),
            max_memory: 8 * 1024 * 1024,
            max_items: 0,
            expiration_check_interval: Duration::from_secs(60),
            max_consumer_history: 16,
            consumer_eviction_timeout: Duration::ZERO,
        },
    );

    let lagging_consumer = q.try_add_consumer().unwrap();
    let group = q.try_add_consumer_group("lag-group").unwrap();
    let group_member = group.add_consumer().unwrap();
    let notif = lagging_consumer.notification_channel();

    // Enqueue > 1 chunk so expiration detaches an entire tombstoned chunk.
    let first_wave = CHUNK_SIZE + 50;
    q.try_enqueue_batch((0..first_wave as u64).collect())
        .unwrap();

    // Read 1 item on each so cursors sit inside chunk 0.
    assert_eq!(lagging_consumer.try_read().unwrap().payload, 0);
    assert_eq!(group_member.try_read().unwrap().payload, 0);

    // Wait for first wave to expire, then enqueue a fresh second wave.
    thread::sleep(Duration::from_millis(45));
    q.try_enqueue(999_001).unwrap();
    q.try_enqueue(999_002).unwrap();

    let expired = q.force_expiration();
    assert_eq!(expired, first_wave);
    assert_eq!(q.get_queue_stats().total_items, 2);

    // Non-blocking expiration notification received by lagging consumer.
    let missed = notif
        .recv_timeout(Duration::from_secs(1))
        .expect("recv notification")
        .expect("expiration notification");
    assert_eq!(missed, first_wave - 1);

    // Both independent consumer and competing group heal seamlessly to live items.
    assert_eq!(lagging_consumer.try_read().unwrap().payload, 999_001);
    assert_eq!(lagging_consumer.try_read().unwrap().payload, 999_002);
    assert!(lagging_consumer.try_read().is_none());

    assert_eq!(group_member.try_read().unwrap().payload, 999_001);
    assert_eq!(group_member.try_read().unwrap().payload, 999_002);
    assert!(group_member.try_read().is_none());

    // After full expiration, memory usage returns to 0.
    thread::sleep(Duration::from_millis(45));
    assert_eq!(q.force_expiration(), 2);
    assert_eq!(q.get_queue_stats().total_items, 0);
    assert_eq!(q.get_memory_usage(), 0);

    // After close, force_expiration returns 0.
    q.close();
    assert_eq!(q.force_expiration(), 0);
}

#[test]
fn inactive_consumer_eviction_closes_empty_groups() {
    let q: Queue<u64> = Queue::with_config(
        "evict-q",
        QueueConfig {
            ttl: Duration::from_secs(600),
            max_memory: 1024 * 1024,
            max_items: 0,
            expiration_check_interval: Duration::from_secs(60),
            max_consumer_history: 8,
            consumer_eviction_timeout: Duration::ZERO,
        },
    );

    let _idle_solo = q.try_add_consumer().unwrap();
    let g = q.try_add_consumer_group("idle-grp").unwrap();
    let _idle_member = g.add_consumer().unwrap();
    assert_eq!(q.get_queue_stats().consumer_count, 2);

    thread::sleep(Duration::from_millis(30));
    let removed = q.clean_inactive_consumers(Duration::from_millis(10));
    assert_eq!(removed, 2);
    assert_eq!(q.get_queue_stats().consumer_count, 0);
    // Group whose last member was evicted is also closed & removed.
    assert!(q.get_consumer_group("idle-grp").is_none());
    q.close();
}

#[test]
fn chunked_list_standalone_enqueue_and_enqueue_batch() {
    use mpmc_queue::{ChunkedList, MemoryTracker, QueueData, default_chunk_overhead_bytes};
    use std::sync::Arc;

    let overhead = default_chunk_overhead_bytes::<String>();
    let tracker = Arc::new(MemoryTracker::with_chunk_overhead(
        overhead + 1024,
        overhead,
    ));
    let mut list: ChunkedList<String> = ChunkedList::new(Arc::clone(&tracker));

    let single = QueueData::new("hello".to_owned(), "standalone");
    list.enqueue(single).unwrap();
    assert_eq!(list.total_items(), 1);
    assert!(list.memory_usage() > overhead);

    let batch = vec![
        QueueData::new("world".to_owned(), "standalone"),
        QueueData::new("rust".to_owned(), "standalone"),
    ];
    list.enqueue_batch(batch).unwrap();
    assert_eq!(list.total_items(), 3);

    // Oversized batch fails atomically without mutating total_items or memory.
    let mem_before = list.memory_usage();
    let oversized = vec![QueueData::new("x".repeat(4096), "standalone")];
    assert!(matches!(
        list.enqueue_batch(oversized),
        Err(QueueError::MemoryLimit { .. })
    ));
    assert_eq!(list.total_items(), 3);
    assert_eq!(list.memory_usage(), mem_before);

    list.clear();
    assert_eq!(list.total_items(), 0);
    assert_eq!(list.memory_usage(), 0);
}
