#![forbid(unsafe_code)]

use std::hint::black_box;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use criterion::{BatchSize, Criterion, criterion_group, criterion_main};
use mpmc_queue::{Queue, QueueConfig};

/// Maximum items accumulated per queue before recycling outside timed sections.
const BENCH_WINDOW_ITEMS: u64 = 50_000;

fn bench_queue(name: &str, max_consumer_history: i64) -> Queue<u64> {
    let q: Queue<u64> = Queue::with_config(
        name,
        QueueConfig {
            ttl: Duration::from_secs(3600),
            max_memory: i64::MAX / 2,
            max_items: 0,
            expiration_check_interval: Duration::from_secs(3600),
            max_consumer_history,
            consumer_eviction_timeout: Duration::ZERO,
        },
    );
    q.disable_expiration();
    q
}

fn bench_ready_generation_rearm(c: &mut Criterion) {
    c.bench_function("ready_generation_rearm", |b| {
        b.iter_custom(|iters| {
            let mut remaining = iters;
            let mut total = Duration::ZERO;
            while remaining > 0 {
                let chunk = remaining.min(BENCH_WINDOW_ITEMS);
                let q = bench_queue("bench-ready-rearm", 64);
                let consumer = q.try_add_consumer().expect("consumer");

                let start = Instant::now();
                for i in 0..chunk {
                    let sig = consumer.ready();
                    q.try_enqueue(black_box(i)).expect("enqueue");
                    debug_assert!(sig.is_ready());
                    let item = consumer.try_read().expect("read");
                    black_box(item.id);
                }
                total += start.elapsed();

                q.close();
                remaining -= chunk;
            }
            total
        });
    });
}

fn bench_metrics_enqueue_serial(c: &mut Criterion) {
    c.bench_function("metrics_enqueue_serial", |b| {
        b.iter_custom(|iters| {
            let mut remaining = iters;
            let mut total = Duration::ZERO;
            while remaining > 0 {
                let chunk = remaining.min(BENCH_WINDOW_ITEMS);
                let q = bench_queue("bench-enqueue-serial", 0);

                let start = Instant::now();
                for i in 0..chunk {
                    q.try_enqueue(black_box(i)).expect("enqueue");
                }
                total += start.elapsed();

                q.close();
                remaining -= chunk;
            }
            total
        });
    });
}

fn bench_metrics_enqueue_parallel(c: &mut Criterion) {
    c.bench_function("metrics_enqueue_parallel", |b| {
        b.iter_custom(|iters| {
            let threads = 4u64;
            let mut remaining = iters;
            let mut total = Duration::ZERO;
            while remaining > 0 {
                let chunk = remaining.min(BENCH_WINDOW_ITEMS);
                let per_thread_base = chunk / threads;
                let extra = chunk % threads;
                let q = bench_queue("bench-enqueue-parallel", 0);

                let start = Instant::now();
                thread::scope(|s| {
                    for t in 0..threads {
                        let count = per_thread_base + u64::from(t < extra);
                        let q_ref = &q;
                        s.spawn(move || {
                            for i in 0..count {
                                q_ref
                                    .try_enqueue(black_box((t << 32) | i))
                                    .expect("enqueue");
                            }
                        });
                    }
                });
                total += start.elapsed();

                q.close();
                remaining -= chunk;
            }
            total
        });
    });
}

fn bench_metrics_read_serial(c: &mut Criterion) {
    c.bench_function("metrics_read_serial", |b| {
        b.iter_custom(|iters| {
            let mut remaining = iters;
            let mut total = Duration::ZERO;
            while remaining > 0 {
                let chunk = remaining.min(BENCH_WINDOW_ITEMS);
                let q = bench_queue("bench-read-serial", 64);
                let consumer = q.try_add_consumer().expect("consumer");
                let batch: Vec<u64> = (0..chunk).collect();
                q.try_enqueue_batch(batch).expect("prefill");

                let start = Instant::now();
                for _ in 0..chunk {
                    let item = consumer.try_read().expect("read");
                    black_box(item.payload);
                }
                total += start.elapsed();

                q.close();
                remaining -= chunk;
            }
            total
        });
    });
}

fn bench_metrics_read_parallel(c: &mut Criterion) {
    c.bench_function("metrics_read_parallel", |b| {
        b.iter_custom(|iters| {
            let threads = 4u64;
            let mut remaining = iters;
            let mut total = Duration::ZERO;
            while remaining > 0 {
                // `iters` total reads distributed across 4 independent consumers.
                let total_reads = remaining.min(BENCH_WINDOW_ITEMS);
                let per_consumer = (total_reads / threads).max(1);
                let executed = (per_consumer * threads).min(remaining);
                let q = bench_queue("bench-read-parallel", 64);
                let consumers: Vec<_> = (0..threads)
                    .map(|_| q.try_add_consumer().expect("consumer"))
                    .collect();
                let batch: Vec<u64> = (0..per_consumer).collect();
                q.try_enqueue_batch(batch).expect("prefill");

                let start = Instant::now();
                thread::scope(|s| {
                    for consumer in &consumers {
                        s.spawn(move || {
                            for _ in 0..per_consumer {
                                if let Some(item) = consumer.try_read() {
                                    black_box(item.payload);
                                }
                            }
                        });
                    }
                });
                total += start.elapsed();

                q.close();
                remaining = remaining.saturating_sub(executed);
            }
            total
        });
    });
}

fn bench_expiration_queue_lock_hold(c: &mut Criterion) {
    let q: Queue<u64> = Queue::with_config(
        "bench-expiration-lock-hold",
        QueueConfig {
            ttl: Duration::from_nanos(1),
            max_memory: i64::MAX / 2,
            max_items: 0,
            expiration_check_interval: Duration::from_secs(86_400),
            max_consumer_history: 0,
            consumer_eviction_timeout: Duration::ZERO,
        },
    );

    for i in 0..100 {
        let _ = q.try_add_consumer().expect("solo");
        let g = q.try_add_consumer_group(format!("g-{i}")).expect("group");
        let _ = g.add_consumer().expect("member");
    }

    c.bench_function("expiration_queue_lock_hold", |b| {
        b.iter_batched(
            || {
                q.try_enqueue(1).expect("seed");
                std::hint::spin_loop();
            },
            |()| {
                let expired = q.force_expiration();
                black_box(expired);
            },
            BatchSize::PerIteration,
        );
    });

    q.close();
}

fn bench_metrics_snapshot_steady_state(c: &mut Criterion) {
    let q: Queue<u64> = Queue::with_config(
        "bench-metrics-snapshot",
        QueueConfig {
            ttl: Duration::from_secs(3600),
            max_memory: 16 * 1024 * 1024,
            max_items: 0,
            expiration_check_interval: Duration::from_secs(3600),
            max_consumer_history: 16,
            consumer_eviction_timeout: Duration::ZERO,
        },
    );
    q.disable_expiration();
    let consumer = q.try_add_consumer().expect("consumer");
    for i in 0..1200u64 {
        q.try_enqueue(i).expect("enqueue");
        let _ = consumer.try_read();
    }

    let stop = Arc::new(AtomicBool::new(false));
    let stop_t = Arc::clone(&stop);
    let q_t = q.clone();
    let writer = thread::spawn(move || {
        let mut n = 0u64;
        while !stop_t.load(Ordering::Relaxed) {
            let _ = q_t.try_enqueue(n);
            n = n.wrapping_add(1);
            if n.is_multiple_of(256) {
                thread::yield_now();
            }
        }
    });

    c.bench_function("metrics_snapshot_steady_state", |b| {
        b.iter(|| {
            let snap = q.get_metrics();
            black_box(snap.p95_enqueue_latency);
        });
    });

    stop.store(true, Ordering::Release);
    writer.join().expect("join");
    q.close();
}

criterion_group!(
    benches,
    bench_ready_generation_rearm,
    bench_metrics_enqueue_serial,
    bench_metrics_enqueue_parallel,
    bench_metrics_read_serial,
    bench_metrics_read_parallel,
    bench_expiration_queue_lock_hold,
    bench_metrics_snapshot_steady_state
);
criterion_main!(benches);
