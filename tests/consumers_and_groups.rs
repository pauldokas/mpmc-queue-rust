#![forbid(unsafe_code)]

use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;
use std::time::Duration;

use mpmc_queue::{
    CancelContext, CancelSource, NativeTryRecvError, Queue, QueueConfig, QueueError,
};

fn test_queue(name: &str, max_history: i64) -> Queue<u64> {
    let q = Queue::with_config(
        name,
        QueueConfig {
            ttl: Duration::from_secs(600),
            max_memory: 4 * 1024 * 1024,
            max_items: 0,
            expiration_check_interval: Duration::from_secs(60),
            max_consumer_history: max_history,
            consumer_eviction_timeout: Duration::ZERO,
        },
    );
    q.disable_expiration();
    q
}

#[test]
fn independent_consumers_broadcast_and_bounded_history_ring() {
    let q = test_queue("broadcast-q", 3);
    let c1 = q.try_add_consumer().unwrap();
    let c2 = q.try_add_consumer().unwrap();
    assert_eq!(q.get_all_consumers().len(), 2);
    assert!(q.get_consumer(c1.id()).is_some());

    for i in 1..=5 {
        q.try_enqueue(i).unwrap();
    }
    assert_eq!(c1.unread_count(), 5);
    assert!(c1.has_more_data());

    let mut ids = Vec::new();
    for i in 1..=5 {
        let item = c1.try_read().unwrap();
        assert_eq!(item.payload, i);
        ids.push(item.id);
    }
    assert_eq!(c1.unread_count(), 0);
    assert!(!c1.has_more_data());
    assert_eq!(c1.stats().total_items_read, 5);

    // History bounded to 3 most recent records.
    let hist = c1.dequeue_history();
    assert_eq!(hist.len(), 3);
    let hist_ids: Vec<u64> = hist.iter().map(|r| r.data_id).collect();
    assert_eq!(hist_ids, ids[2..]);

    // Independent c2 still sees all 5 items.
    assert_eq!(c2.unread_count(), 5);
    let batch = c2.try_read_batch(10);
    assert_eq!(batch.len(), 5);

    // Removing c1 succeeds once; second removal returns false.
    assert!(q.remove_consumer(c1.id()));
    assert!(!q.remove_consumer(c1.id()));
    assert_eq!(q.get_all_consumers().len(), 1);
    q.close();
}

#[test]
fn competing_consumer_group_partitions_items_without_duplicates() {
    let q = test_queue("group-q", 16);
    let g = q.try_add_consumer_group("workers").unwrap();

    // Duplicate group name is rejected.
    assert!(q.try_add_consumer_group("workers").is_err());

    let w1 = g.add_consumer().unwrap();
    let w2 = g.add_consumer().unwrap();
    let w3 = g.add_consumer().unwrap();
    let solo = q.try_add_consumer().unwrap();

    const N: u64 = 300;
    for i in 0..N {
        q.try_enqueue(i).unwrap();
    }

    assert_eq!(g.unread_count(), N as usize);
    assert!(g.has_more_data());

    // Read 1 item directly via group, rest across 3 competing member threads.
    let direct = g.try_read().unwrap().payload;
    let handles: Vec<_> = [w1, w2, w3]
        .into_iter()
        .map(|w| {
            thread::spawn(move || {
                let mut got = Vec::new();
                while let Some(item) = w.try_read() {
                    got.push(item.payload);
                }
                got
            })
        })
        .collect();

    let mut seen = BTreeSet::new();
    seen.insert(direct);
    let mut total_count = 1usize;
    for h in handles {
        for v in h.join().unwrap() {
            assert!(seen.insert(v), "duplicate delivery of {v} in competing group");
            total_count += 1;
        }
    }
    assert_eq!(total_count, N as usize);
    assert_eq!(seen.len(), N as usize);
    assert_eq!(g.unread_count(), 0);

    // Independent consumer still receives all N items.
    assert_eq!(solo.unread_count(), N as usize);

    // Closing group marks it closed and removes it.
    g.close();
    assert!(g.try_read().is_none());
    q.close();
}

#[test]
fn filter_semantics_and_group_filter_rejection() {
    let q = test_queue("filter-q", 16);
    let c = q.try_add_consumer().unwrap();
    let g = q.try_add_consumer_group("g").unwrap();
    let gm = g.add_consumer().unwrap();

    for i in 1..=10 {
        q.try_enqueue(i).unwrap();
    }

    // Group & group member reject filters immediately, even with cancelled context.
    let (src, tok) = CancelSource::new();
    src.cancel();
    let cancelled = CancelContext::with_token(tok);

    assert!(matches!(
        g.try_read_where(|_| true),
        Err(QueueError::FilterNotSupported)
    ));
    assert!(matches!(
        gm.try_read_where(|_| true),
        Err(QueueError::FilterNotSupported)
    ));
    assert!(matches!(
        gm.read_where_with_context(&cancelled, |_| true),
        Err(QueueError::FilterNotSupported)
    ));

    // Independent consumer filter consumes non-matching items and advances cursor.
    let evens: Vec<u64> = std::iter::from_fn(|| {
        c.try_read_where(|item| item.payload.is_multiple_of(2))
            .unwrap()
            .map(|d| d.payload)
    })
    .collect();
    assert_eq!(evens, vec![2, 4, 6, 8, 10]);
    assert_eq!(c.unread_count(), 0);

    // Blocking read_where wakes when matching item arrives after non-matching items.
    let q_t = q.clone();
    let producer = thread::spawn(move || {
        thread::sleep(Duration::from_millis(20));
        q_t.try_enqueue(11).unwrap();
        q_t.try_enqueue(13).unwrap();
        q_t.try_enqueue(42).unwrap();
    });
    let matched = c
        .read_where_with_context(&CancelContext::with_timeout(Duration::from_secs(2)), |d| {
            d.payload == 42
        })
        .unwrap()
        .expect("matched item");
    assert_eq!(matched.payload, 42);
    producer.join().unwrap();
    q.close();
}

#[test]
fn cursor_checkpoints_replay_and_validation() {
    let q1 = test_queue("cursor-q1", 16);
    let q2 = test_queue("cursor-q2", 16);
    let c1 = q1.try_add_consumer().unwrap();
    let c2 = q1.try_add_consumer().unwrap();
    let g = q1.try_add_consumer_group("grp").unwrap();
    let gm = g.add_consumer().unwrap();

    for i in 1..=5 {
        q1.try_enqueue(i).unwrap();
    }

    assert_eq!(c1.try_read().unwrap().payload, 1);
    assert_eq!(c1.try_read().unwrap().payload, 2);
    let cp = c1.cursor().expect("checkpoint after 2");
    assert_eq!(c1.try_read().unwrap().payload, 3);
    assert_eq!(c1.try_read().unwrap().payload, 4);

    // Restore rewinds c1 back to item 3.
    c1.restore_cursor(&cp).expect("restore");
    assert_eq!(c1.try_read().unwrap().payload, 3);

    // Cross-consumer & cross-queue checkpoints rejected.
    assert!(matches!(
        c2.restore_cursor(&cp),
        Err(QueueError::InvalidPosition { .. })
    ));
    let other_c = q2.try_add_consumer().unwrap();
    assert!(matches!(
        other_c.restore_cursor(&cp),
        Err(QueueError::InvalidPosition { .. })
    ));

    // Grouped consumers cannot create or restore cursors.
    assert!(matches!(
        gm.cursor(),
        Err(QueueError::InvalidPosition { .. })
    ));
    assert!(matches!(
        gm.restore_cursor(&cp),
        Err(QueueError::InvalidPosition { .. })
    ));

    q1.close();
    q2.close();
}

#[test]
fn readiness_observational_isolation_and_batch_contracts() {
    let q = test_queue("ready-batch-q", 16);
    let c = q.try_add_consumer().unwrap();

    // Observational ready() does not block or starve a blocking reader.
    let sig_before = c.ready();
    assert!(!sig_before.is_ready());

    let c_reader = c.clone();
    let woken = Arc::new(AtomicUsize::new(0));
    let woken_t = Arc::clone(&woken);
    let reader = thread::spawn(move || {
        let item = c_reader
            .read_with_context(&CancelContext::with_timeout(Duration::from_secs(2)))
            .unwrap()
            .expect("item");
        woken_t.store(item.payload as usize, Ordering::Release);
    });

    thread::sleep(Duration::from_millis(20));
    q.try_enqueue(77).unwrap();
    assert!(sig_before.wait_timeout(Duration::from_secs(1)));
    reader.join().unwrap();
    assert_eq!(woken.load(Ordering::Acquire), 77);

    // Simultaneous cancellation vs readable data: readable data wins.
    q.try_enqueue(88).unwrap();
    let (src, tok) = CancelSource::new();
    src.cancel();
    let cancelled = CancelContext::with_token(tok);
    let got = c.read_with_context(&cancelled).unwrap().expect("data wins");
    assert_eq!(got.payload, 88);

    // Non-blocking partial drain when fewer than `limit` items are immediately available.
    q.try_enqueue(101).unwrap();
    q.try_enqueue(102).unwrap();
    let (_src2, tok2) = CancelSource::new();
    let ctx2 = CancelContext::with_token(tok2);
    let batch_res = c.read_batch_with_context(&ctx2, 5);
    let items = batch_res.items.expect("partial batch returned");
    assert_eq!(
        items.iter().map(|d| d.payload).collect::<Vec<_>>(),
        vec![101, 102]
    );
    assert!(batch_res.error.is_none());

    // Partial batch + cancellation error contract: first readable item wins over
    // simultaneous cancellation, then cancellation stops further collection.
    q.try_enqueue(103).unwrap();
    q.try_enqueue(104).unwrap();
    let batch_cancelled = c.read_batch_with_context(&cancelled, 5);
    let partial = batch_cancelled.items.expect("first item returned before cancel");
    assert_eq!(
        partial.iter().map(|d| d.payload).collect::<Vec<_>>(),
        vec![103]
    );
    assert!(matches!(batch_cancelled.error, Some(QueueError::Cancelled)));
    assert_eq!(c.try_read().unwrap().payload, 104);

    // Cancelled before 1st item on empty queue returns items: None, error: Some(Cancelled).
    let empty_cancelled = c.read_batch_with_context(&cancelled, 4);
    assert!(empty_cancelled.items.is_none());
    assert!(matches!(empty_cancelled.error, Some(QueueError::Cancelled)));

    // Empty try_read_batch returns empty vec.
    assert!(c.try_read_batch(4).is_empty());

    // Closing queue while blocked before 1st item returns None.
    let c_close = c.clone();
    let close_reader = thread::spawn(move || c_close.read_batch(4));
    thread::sleep(Duration::from_millis(20));
    q.close();
    assert!(close_reader.join().unwrap().is_none());
}

#[test]
fn native_receiver_streaming_and_cancellation() {
    let q = test_queue("native-rx-q", 16);
    let c = q.try_add_consumer().unwrap();
    let (src, tok) = CancelSource::new();
    let rx = c.native_channel(CancelContext::with_token(tok));

    assert_eq!(rx.try_recv().unwrap_err(), NativeTryRecvError::Empty);

    q.try_enqueue(10).unwrap();
    q.try_enqueue(20).unwrap();

    let a = rx
        .recv_timeout(Duration::from_secs(1))
        .expect("recv 10")
        .expect("item 10");
    let b = rx
        .recv_timeout(Duration::from_secs(1))
        .expect("recv 20")
        .expect("item 20");
    assert_eq!((a.payload, b.payload), (10, 20));

    // Cancel shuts down feeder cleanly.
    src.cancel();
    assert!(rx.recv_timeout(Duration::from_secs(1)).expect("closed").is_none());
    drop(rx);
    q.close();
}

#[test]
fn queue_get_all_groups_and_group_try_add_consumer() {
    let q: Queue<u64> = Queue::new("all-groups-q");
    assert!(q.get_all_groups().is_empty());

    let g1 = q.try_add_consumer_group("alpha").unwrap();
    let g2 = q.try_add_consumer_group("beta").unwrap();

    let mut names: Vec<String> = q
        .get_all_groups()
        .into_iter()
        .map(|g| g.name().to_owned())
        .collect();
    names.sort();
    assert_eq!(names, vec!["alpha".to_owned(), "beta".to_owned()]);

    let m1 = g1.try_add_consumer().unwrap();
    let m2 = g2.try_add_consumer().unwrap();
    q.try_enqueue(77).unwrap();
    assert_eq!(m1.try_read().unwrap().payload, 77);
    assert_eq!(m2.try_read().unwrap().payload, 77);

    g1.close();
    assert!(matches!(
        g1.try_add_consumer(),
        Err(QueueError::ConsumerNotFound { .. })
    ));
    let remaining: Vec<String> = q
        .get_all_groups()
        .into_iter()
        .map(|g| g.name().to_owned())
        .collect();
    assert_eq!(remaining, vec!["beta".to_owned()]);

    q.close();
    assert!(matches!(
        g2.try_add_consumer(),
        Err(QueueError::QueueClosed { .. })
    ));
    assert!(q.get_all_groups().is_empty());
}
