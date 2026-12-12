#![forbid(unsafe_code)]

use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, Mutex};
use std::thread;
use std::time::Duration;

use mpmc_queue::{CancelContext, Queue, QueueConfig};

#[test]
fn concurrent_mpmc_broadcast_and_competing_groups() {
    let q: Queue<u64> = Queue::with_config(
        "mpmc-concurrent",
        QueueConfig {
            ttl: Duration::from_secs(600),
            max_memory: 16 * 1024 * 1024,
            max_items: 0,
            expiration_check_interval: Duration::from_secs(60),
            max_consumer_history: 64,
            consumer_eviction_timeout: Duration::ZERO,
        },
    );
    q.disable_expiration();

    const PRODUCERS: usize = 4;
    const PER_PRODUCER: usize = 500;
    const TOTAL: usize = PRODUCERS * PER_PRODUCER;

    let solo1 = q.try_add_consumer().unwrap();
    let solo2 = q.try_add_consumer().unwrap();
    let group = q.try_add_consumer_group("workers").unwrap();
    let g_members: Vec<_> = (0..4).map(|_| group.add_consumer().unwrap()).collect();

    let start = Arc::new(Barrier::new(PRODUCERS + 2 + g_members.len()));

    // Producers
    let mut producers = Vec::new();
    for p in 0..PRODUCERS {
        let q_p = q.clone();
        let b = Arc::clone(&start);
        producers.push(thread::spawn(move || {
            b.wait();
            let base = (p * PER_PRODUCER) as u64;
            for i in 0..PER_PRODUCER as u64 {
                q_p.try_enqueue(base + i).unwrap();
            }
        }));
    }

    // Independent broadcast consumers must each observe ALL TOTAL items exactly once.
    let mut solo_handles = Vec::new();
    for c in [solo1, solo2] {
        let b = Arc::clone(&start);
        solo_handles.push(thread::spawn(move || {
            b.wait();
            let mut seen = HashSet::with_capacity(TOTAL);
            let ctx = CancelContext::with_timeout(Duration::from_secs(5));
            while seen.len() < TOTAL {
                match c.read_with_context(&ctx) {
                    Ok(Some(item)) => {
                        assert!(seen.insert(item.payload), "duplicate item in solo consumer");
                    }
                    other => panic!("unexpected solo read result: {other:?}"),
                }
            }
            seen.len()
        }));
    }

    // Competing group members collectively observe ALL TOTAL items with zero duplicates.
    let group_seen = Arc::new(Mutex::new(HashSet::with_capacity(TOTAL)));
    let group_count = Arc::new(AtomicUsize::new(0));
    let mut group_handles = Vec::new();
    for m in g_members {
        let b = Arc::clone(&start);
        let gs = Arc::clone(&group_seen);
        let gc = Arc::clone(&group_count);
        group_handles.push(thread::spawn(move || {
            b.wait();
            let ctx = CancelContext::with_timeout(Duration::from_secs(5));
            while gc.load(Ordering::Acquire) < TOTAL {
                match m.try_read() {
                    Some(item) => {
                        let inserted = gs.lock().unwrap().insert(item.payload);
                        assert!(inserted, "duplicate delivery in competing group");
                        gc.fetch_add(1, Ordering::AcqRel);
                    }
                    None => {
                        let short = CancelContext::with_timeout(Duration::from_millis(5));
                        if let Ok(Some(item)) = m.read_with_context(&short) {
                            let inserted = gs.lock().unwrap().insert(item.payload);
                            assert!(inserted, "duplicate delivery in competing group");
                            gc.fetch_add(1, Ordering::AcqRel);
                        }
                        if ctx.is_done() {
                            break;
                        }
                    }
                }
            }
        }));
    }

    for h in producers {
        h.join().unwrap();
    }
    for h in solo_handles {
        assert_eq!(h.join().unwrap(), TOTAL);
    }
    for h in group_handles {
        h.join().unwrap();
    }

    assert_eq!(group_count.load(Ordering::Acquire), TOTAL);
    assert_eq!(group_seen.lock().unwrap().len(), TOTAL);
    q.close();
}

#[test]
fn concurrent_expiration_churn_metrics_and_close_race() {
    let q: Queue<String> = Queue::with_config(
        "churn-race",
        QueueConfig {
            ttl: Duration::from_millis(20),
            max_memory: 8 * 1024 * 1024,
            max_items: 0,
            expiration_check_interval: Duration::from_millis(10),
            max_consumer_history: 32,
            consumer_eviction_timeout: Duration::ZERO,
        },
    );

    let stop = Arc::new(AtomicBool::new(false));
    let mut handles = Vec::new();

    // Producers
    for t in 0..3 {
        let q_t = q.clone();
        let s = Arc::clone(&stop);
        handles.push(thread::spawn(move || {
            let mut i = 0u64;
            while !s.load(Ordering::Relaxed) {
                let _ = q_t.try_enqueue(format!("p{t}-{i}"));
                i += 1;
            }
        }));
    }

    // Dynamic consumer & group churn
    for g_idx in 0..2 {
        let q_t = q.clone();
        let s = Arc::clone(&stop);
        handles.push(thread::spawn(move || {
            let mut round = 0u64;
            while !s.load(Ordering::Relaxed) {
                if let Ok(c) = q_t.try_add_consumer() {
                    let _ = c.try_read_batch(8);
                    let _ = q_t.remove_consumer(c.id());
                }
                let gname = format!("g{g_idx}-{round}");
                if let Ok(g) = q_t.try_add_consumer_group(&gname) {
                    if let Ok(m) = g.add_consumer() {
                        let _ = m.try_read();
                    }
                    let _ = q_t.remove_consumer_group(&gname);
                }
                round += 1;
            }
        }));
    }

    // Concurrent manual expiration + metrics polling + reset
    {
        let q_t = q.clone();
        let s = Arc::clone(&stop);
        handles.push(thread::spawn(move || {
            let mut i = 0u64;
            while !s.load(Ordering::Relaxed) {
                let _ = q_t.force_expiration();
                let _ = q_t.get_metrics();
                if i.is_multiple_of(10) {
                    let _ = q_t.get_prometheus_metrics();
                    q_t.reset_metrics();
                }
                i += 1;
                thread::yield_now();
            }
        }));
    }

    thread::sleep(Duration::from_millis(180));
    stop.store(true, Ordering::Release);
    q.close();

    for h in handles {
        h.join().unwrap();
    }

    assert!(q.is_closed());
    assert_eq!(q.get_queue_stats().total_items, 0);
    assert_eq!(q.get_memory_usage(), 0);
}

#[test]
#[ignore = "heavy soak stress test; run with `cargo test --release -- --ignored`"]
fn heavy_mpmc_soak_across_chunks_with_expiration_and_churn() {
    let q: Queue<u64> = Queue::with_config(
        "heavy-soak",
        QueueConfig {
            ttl: Duration::from_millis(50),
            max_memory: 32 * 1024 * 1024,
            max_items: 0,
            expiration_check_interval: Duration::from_millis(15),
            max_consumer_history: 128,
            consumer_eviction_timeout: Duration::ZERO,
        },
    );

    let stop = Arc::new(AtomicBool::new(false));
    let produced = Arc::new(AtomicUsize::new(0));
    let consumed = Arc::new(AtomicUsize::new(0));
    let mut handles = Vec::new();

    for p in 0..4usize {
        let q_p = q.clone();
        let s = Arc::clone(&stop);
        let prod = Arc::clone(&produced);
        handles.push(thread::spawn(move || {
            let mut seq = (p as u64) * 1_000_000;
            while !s.load(Ordering::Relaxed) {
                let batch: Vec<u64> = (seq..seq + 32).collect();
                seq += 32;
                if q_p.try_enqueue_batch(batch).is_ok() {
                    prod.fetch_add(32, Ordering::Relaxed);
                }
            }
        }));
    }

    let group = q.try_add_consumer_group("soak-workers").unwrap();
    for _ in 0..4 {
        let member = group.add_consumer().unwrap();
        let s = Arc::clone(&stop);
        let cons = Arc::clone(&consumed);
        handles.push(thread::spawn(move || {
            while !s.load(Ordering::Relaxed) {
                let batch = member.try_read_batch(64);
                if batch.is_empty() {
                    thread::yield_now();
                } else {
                    cons.fetch_add(batch.len(), Ordering::Relaxed);
                }
            }
        }));
    }

    for _ in 0..2 {
        let solo = q.try_add_consumer().unwrap();
        let s = Arc::clone(&stop);
        handles.push(thread::spawn(move || {
            while !s.load(Ordering::Relaxed) {
                let _ = solo.try_read_batch(64);
                thread::yield_now();
            }
        }));
    }

    // Metrics + eviction + expiration observer thread
    {
        let q_m = q.clone();
        let s = Arc::clone(&stop);
        handles.push(thread::spawn(move || {
            while !s.load(Ordering::Relaxed) {
                let snap = q_m.get_metrics();
                assert!(snap.memory_usage >= 0);
                let _ = q_m.force_expiration();
                thread::sleep(Duration::from_millis(10));
            }
        }));
    }

    thread::sleep(Duration::from_millis(600));
    stop.store(true, Ordering::Release);
    q.close();

    for h in handles {
        h.join().unwrap();
    }

    assert!(produced.load(Ordering::Relaxed) > 1000);
    assert!(consumed.load(Ordering::Relaxed) > 0);
    assert_eq!(q.get_queue_stats().total_items, 0);
    assert_eq!(q.get_memory_usage(), 0);
}
