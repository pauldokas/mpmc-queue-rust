# Benchmarking Guide

`mpmc-queue` tracks its core hot paths using [Criterion.rs](https://github.com/bheisler/criterion.rs) in `benches/hot_paths.rs`, mirroring the hot-path coverage of `mpmc-queue-go`.

## Tracked Benchmarks (`benches/hot_paths.rs`)

| Benchmark | What It Measures |
| :--- | :--- |
| `ready_generation_rearm` | Level-triggered `ReadySignal` arm, publish, read, and rearm cycle overhead. |
| `metrics_enqueue_serial` | Single-threaded `try_enqueue` throughput including lock-free `LatencyRing` and counter recording. |
| `metrics_enqueue_parallel` | 4-thread concurrent `try_enqueue` scaling and `L1` + `LatencyRing` contention. |
| `metrics_read_serial` | Single-threaded `try_read` throughput including dequeue `LatencyRing` recording. |
| `metrics_read_parallel` | 4-thread independent-consumer `try_read` scaling and shared-chunk read contention. |
| `expiration_queue_lock_hold` | Two-phase expiration (`force_expiration()`) cost with 100 independent consumers + 100 consumer groups registered. |
| `metrics_snapshot_steady_state` | Zero-allocation `get_metrics()` snapshot latency under concurrent background producer writes. |

All throughput benchmarks recycle fresh queues outside timed windows (`BENCH_WINDOW_ITEMS = 50_000`) so measurements reflect steady-state hot paths rather than unbounded chunk growth.

## Running Benchmarks Locally

```bash
# Compile benchmarks without executing (fast CI sanity check)
cargo bench --bench hot_paths --no-run

# Run all 7 tracked Criterion benchmarks
cargo bench --bench hot_paths

# Filter to a specific benchmark or family
cargo bench --bench hot_paths -- metrics_enqueue
cargo bench --bench hot_paths -- expiration_queue_lock_hold
```

## Saving and Comparing Criterion Baselines

Use Criterion's built-in statistical comparison to evaluate performance changes on the same machine:

```bash
# 1. Capture baseline on main
git checkout main
cargo bench --bench hot_paths -- --save-baseline main

# 2. Switch to your feature branch and compare against main
git checkout my-feature-branch
cargo bench --bench hot_paths -- --baseline main
```

Criterion writes HTML reports and raw estimates under `target/criterion/` and reports statistically significant timing regressions or improvements (`p < 0.05`).

## Quick Smoke Verification (`scripts/check_benchmarks.sh`)

To verify that every benchmark compiles and passes its self-test iteration quickly (suitable for pre-PR checks and CI):

```bash
./scripts/check_benchmarks.sh
```

This script runs `cargo bench --bench hot_paths --no-run` followed by `cargo bench --bench hot_paths -- --test`.

## Environment Stability and `lock-check` Rules

- **Always benchmark in release mode without `lock-check`:** `cargo bench` compiles with `--release` by default and leaves `lock-check` disabled, compiling `OrderedMutex`/`OrderedRwLock` down to raw `std::sync::{Mutex, RwLock}` with zero thread-local overhead.
- **Never collect latency numbers with `--features lock-check`:** The `lock-check` feature enables per-acquisition thread-local lock-stack verification for correctness and soak testing, not performance measurement.
- **Keep the host quiet:** Close heavy background apps, keep laptops plugged into AC power, and compare baseline and candidate runs on the same CPU, OS, and `rustc` version.

## Interpreting Lock-Hold vs. Throughput Metrics

- **Throughput benchmarks (`metrics_enqueue_*`, `metrics_read_*`, `ready_generation_rearm`):** Report per-operation latency (`ns/iter`). Compare `serial` vs. `parallel` to diagnose `L1` write contention or cache-line bouncing on `CachePadded<T>` fields.
- **Lock-hold & fan-out (`expiration_queue_lock_hold`):** Measures full `force_expiration()` latency across 200 total consumers (100 solo + 100 grouped). Under ADR-0003 two-phase expiration, `L1` is held only during Phase 1 prefix trimming while Phase 2 cursor publication runs outside `L1`; regressions here usually indicate accidental heap allocation in `removal_buf` or extra locking during fan-out.
- **Observability overhead (`metrics_snapshot_steady_state`):** Measures `get_metrics()` while a writer thread enqueues continuously. Regressions typically point to unexpected allocations in `LatencyRing::fill_window` or lock contention in `Queue::get_queue_stats()`.

## See Also

- [Performance Guide](./PERFORMANCE.md)
- [Internals](./INTERNALS.md)
- [Developer Guide](./DEVELOPER_GUIDE.md)
- [Operations Guide](./OPERATIONS.md)
