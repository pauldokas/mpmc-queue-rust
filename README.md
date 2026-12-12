# Multi-Producer Multi-Consumer Queue (`mpmc-queue`)

A bounded, TTL-retained, in-memory multi-producer multi-consumer (MPMC) log queue in pure Rust (Edition 2024, `#![forbid(unsafe_code)]`) supporting independent broadcast consumers, competing consumer groups, time-based expiration, opaque cursor checkpoints, atomic batch admission, and built-in Prometheus metrics.

[![Rust Edition](https://img.shields.io/badge/Rust-Edition%202024-orange)](Cargo.toml)
[![Unsafe Code](https://img.shields.io/badge/unsafe-forbid-brightgreen)](src/lib.rs)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

## Quick Navigation

- **Documentation Hub**: [docs/README.md](docs/README.md) (audience-routed reading paths)
- **Users**: [Getting Started](docs/GETTING_STARTED.md) · [Usage Guide](docs/USAGE_GUIDE.md) · [API Reference](docs/API.md) · [Examples](examples/README.md) · [`qctl` CLI](docs/QCTL.md) · [Comparison](docs/COMPARISON.md)
- **Operators**: [Operations Guide](docs/OPERATIONS.md) · [Performance Guide](docs/PERFORMANCE.md) · [Benchmarking Guide](docs/BENCHMARKING.md) · [Troubleshooting](docs/TROUBLESHOOTING.md)
- **Developers & Maintainers**: [Developer Guide](docs/DEVELOPER_GUIDE.md) · [Architecture](docs/ARCHITECTURE.md) · [Internals](docs/INTERNALS.md) · [ADRs](docs/adr/0001-architecture-overview.md)

---

## Key Highlights

- **Zero `unsafe` Code (`#![forbid(unsafe_code)]`)**: Enforced crate-wide across library, CLI, and examples, with only two runtime dependencies (`uuid` with `v4`, and `arc-swap` for wait-free RCU snapshots).
- **Retained-Log MPMC Semantics**: Reading never pops items from the queue. Messages remain retained until TTL expiration, `force_expiration()`, or queue shutdown (`close()` / `Drop`).
  - **Independent `Consumer<T>` (Broadcast)**: Every independent consumer reads every retained item from its own cursor, with bounded `DequeueRecord` ring history, predicate filtering (`try_read_where`, `read_where*`), validated checkpoints (`cursor()` / `restore_cursor()`), level-triggered `ready()`, expiration notifications (`notification_channel()`), and cancellable streaming (`native_channel(ctx)`).
  - **Competing `ConsumerGroup<T>` (Work Queue)**: Members share a single group cursor so each item is delivered at most once per group, while still coexisting with independent broadcast consumers on the same queue.
- **Typed + Dynamic Payload Ergonomics**: `Queue<T: PayloadSize = DynamicPayload>` supports zero-boxing typed queues (`Queue<String>`, `Queue<MyEvent>`) as well as heterogeneous `DynamicPayload` values with bounded traversal (`MAX_PAYLOAD_DEPTH = 1_000`, `MAX_PAYLOAD_IDENTITIES = 10_000`, `MAX_PAYLOAD_VISITS = 1_000_000`) and `catch_unwind`-guarded custom `Sizeable` implementations.
- **Strict 6-Level Lock Hierarchy (`L0`–`L5` + `MetricsLeaf`)**: Mechanically verified in debug, test, and `--features lock-check` release builds via thread-local lock-order, callback-isolation, and wait-safety assertions (ADR-0003).
- **Bounded Memory & Atomic Batch Admission**: Default `1 MiB` tracked memory cap, structural overhead charged once per `1,000`-slot chunk, `max_items` enforced ahead of `max_memory`, staged all-or-nothing multi-chunk batch admission with full rollback on failure, and fail-fast blocking enqueue whenever expiration cannot reclaim capacity (ADR-0005).
- **Lock-Free Observability & CLI**: Zero-allocation `1,000`-slot `LatencyRing` (average + nearest-rank P95), resettable interval windows alongside monotonic lifetime Prometheus 0.0.4 counters, and the interactive `qctl` shell.

---

## Installation

`mpmc-queue` uses Rust Edition 2024 (`Cargo.toml`). Add it to your project as a local path or Git dependency:

```toml
[dependencies]
# Local workspace / sibling checkout
mpmc-queue = { path = "../mpmc-queue-rust" }

# Or from a Git repository
# mpmc-queue = { git = "https://github.com/<org>/mpmc-queue-rust.git" }
```

### Optional `lock-check` Feature

Runtime ADR-0003 lock-order, callback-isolation, and wait-safety assertions are enabled automatically in debug and test builds (`#[cfg(any(debug_assertions, test, feature = "lock-check"))]`). Enable `lock-check` in staging or release stress runs to verify lock discipline under full compiler optimizations:

```toml
[dependencies]
mpmc-queue = { path = "../mpmc-queue-rust", features = ["lock-check"] }
```

---

## Quick Start

### 1. Typed `Queue<String>` with Independent Broadcast Consumers

Every independent consumer receives its own cursor over the retained log:

```rust
use mpmc_queue::Queue;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let queue: Queue<String> = Queue::new("events");

    queue.try_enqueue("event-1".to_owned())?;
    queue.try_enqueue("event-2".to_owned())?;

    let audit = queue.try_add_consumer()?;
    let analytics = queue.try_add_consumer()?;

    // Both consumers independently read every retained item.
    assert_eq!(audit.try_read().unwrap().payload, "event-1");
    assert_eq!(analytics.try_read().unwrap().payload, "event-1");

    // Items stay retained in the log until TTL expiration or close().
    assert_eq!(queue.get_queue_stats().total_items, 2);

    queue.close();
    Ok(())
}
```

### 2. Competing Worker Pool (`ConsumerGroup<T>`)

Members of a `ConsumerGroup<T>` share one cursor so each job is processed once across the group:

```rust
use std::thread;
use mpmc_queue::Queue;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let jobs: Queue<String> = Queue::new("jobs");
    for i in 0..10 {
        jobs.try_enqueue(format!("job-{i}"))?;
    }

    let group = jobs.try_add_consumer_group("workers")?;
    let mut handles = Vec::new();

    for worker_id in 0..4 {
        let group_clone = group.clone();
        handles.push(thread::spawn(move || {
            let worker = group_clone.add_consumer().expect("open group");
            while let Some(item) = worker.try_read() {
                println!("worker {worker_id} handled id={} payload={}", item.id, item.payload);
            }
        }));
    }

    for handle in handles {
        handle.join().expect("worker thread");
    }

    jobs.close();
    Ok(())
}
```

### 3. Atomic Batches & Cooperative `CancelContext::with_timeout`

Use `enqueue_batch` / `try_enqueue_batch` for all-or-nothing admission and `CancelContext` to bound blocking waits:

```rust
use std::time::Duration;
use mpmc_queue::{CancelContext, Queue, QueueConfig, QueueError};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let config = QueueConfig::default()
        .with_ttl(Duration::from_secs(60))
        .with_max_memory(2 * 1024 * 1024)
        .with_max_items(10_000);

    let queue: Queue<String> = Queue::with_config("orders", config);
    let consumer = queue.try_add_consumer()?;

    // Atomic staged multi-item admission (all items commit or none commit).
    queue.enqueue_batch(vec![
        "order-1001".to_owned(),
        "order-1002".to_owned(),
        "order-1003".to_owned(),
    ])?;

    for item in consumer.try_read_batch(10) {
        println!("id={} payload={}", item.id, item.payload);
    }

    // Bounded blocking wait when the consumer has caught up.
    let ctx = CancelContext::with_timeout(Duration::from_millis(50));
    match consumer.read_with_context(&ctx) {
        Ok(Some(item)) => println!("received {}", item.payload),
        Ok(None) => println!("queue or consumer closed"),
        Err(QueueError::DeadlineExceeded) => println!("no new orders within 50ms"),
        Err(err) => return Err(err.into()),
    }

    queue.close();
    Ok(())
}
```

### 4. Built-in Metrics & Prometheus 0.0.4 Exposition

```rust
use mpmc_queue::Queue;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let queue: Queue<i64> = Queue::new("telemetry");
    let consumer = queue.try_add_consumer()?;

    for i in 0..100 {
        queue.try_enqueue(i)?;
    }
    let _ = consumer.try_read_batch(50);

    let snap = queue.get_metrics();
    println!(
        "enqueued={} dequeued={} retained={} p95_enq={:?} rate={:.1}/s",
        snap.enqueued_items,
        snap.dequeued_items,
        snap.total_items,
        snap.p95_enqueue_latency,
        snap.enqueue_rate,
    );

    // Ready to serve directly from a /metrics HTTP endpoint.
    let prom_text = queue.get_prometheus_metrics();
    assert!(prom_text.contains("mpmc_queue_enqueued_items_total{queue=\"telemetry\"}"));

    queue.close();
    Ok(())
}
```

---

## Configuration & Defaults

All fields on [`QueueConfig`](docs/API.md) are normalized deterministically at construction time:

| Field | Builder Method | Default Constant / Value | Normalization Rule |
| :--- | :--- | :--- | :--- |
| `ttl` | `.with_ttl(Duration)` | `DEFAULT_TTL` (`10 min`) | `Duration::ZERO` disables TTL expiration at startup (`expiration_enabled = false`); any positive duration enables expiration. |
| `max_memory` | `.with_max_memory(i64)` | `MAX_QUEUE_MEMORY` (`1 MiB` / `1_048_576` B) | Values `<= 0` normalize to `MAX_QUEUE_MEMORY` (`1 MiB`). |
| `max_items` | `.with_max_items(i64)` | `0` (unlimited) | Values `<= 0` disable the item-count cap (`None`). Checked before `max_memory`. |
| `expiration_check_interval` | `.with_expiration_check_interval(Duration)` | `DEFAULT_EXPIRATION_CHECK_INTERVAL` (`30 s`) | `Duration::ZERO` normalizes to `30 s`. |
| `consumer_eviction_timeout` | `.with_consumer_eviction_timeout(Duration)` | `Duration::ZERO` (disabled) | `Duration::ZERO` disables automatic inactivity eviction. |
| `max_consumer_history` | `.with_max_consumer_history(i64)` | `DEFAULT_MAX_CONSUMER_HISTORY` (`1000`) | Values `<= 0` normalize to `0` (disables per-consumer `DequeueRecord` ring). |

**Chunk geometry**: `CHUNK_SIZE = 1000` inline slots per `ChunkNode<T>`. Structural chunk bytes (`default_chunk_overhead_bytes::<T>()`) are charged once when a chunk is allocated and released when it is reclaimed or cleared.

### Fail-Fast Blocking Enqueue Contract

Blocking `enqueue`, `enqueue_with_context`, `enqueue_batch`, and `enqueue_batch_with_context` wait for capacity **only while** all of the following hold:

1. `expiration_enabled == true` and `ttl > 0`,
2. the background expiration worker is running with `expiration_check_interval > 0`, and
3. the request itself can fit within total configured `max_items` and `max_memory` caps.

If expiration is disabled, `ttl == 0`, or the single item / batch exceeds total queue capacity, blocking enqueue fails fast with `QueueError::QueueFull` or `QueueError::MemoryLimit` instead of deadlocking.

---

## Architecture Overview

```text
  Producers (M threads)
    │  1. Pre-lock PayloadSize / Sizeable estimation (zero locks held)
    │  2. Check max_items before max_memory
    ▼
┌─────────────────────────────────────────────────────────────────────────┐
│ Queue<T>  (Arc<QueueGuard<T>> -> Arc<QueueInner<T>> -> Arc<QueueCore>)  │
│                                                                         │
│  [L1 spine_lock]  ChunkedList<T> (1,000 slots/chunk, tombstones)        │
│    ┌───────────────┐    ┌───────────────┐    ┌───────────────┐          │
│    │ Chunk 0 [.. ] │───▶│ Chunk 1 [.. ] │───▶│ Chunk 2 [.. ] │          │
│    └───────────────┘    └───────────────┘    └───────────────┘          │
│           │  RCU Readiness Targets (arc-swap, lock-free on enqueue)     │
│           ├──────────────────────────────────────────┐                  │
│           ▼                                          ▼                  │
│  [L4] Independent Consumer<T>              [L3] ConsumerGroup<T>        │
│   • Own cursor + history ring               • Shared group cursor       │
│   • Predicate filter & checkpoints          • Mirrored member readiness │
│   • ReadySignal / NativeReceiver            • Member Consumer<T>s (L4)  │
│                                                                         │
│  [L0] Two-Phase Expiration Worker       [MetricsLeaf] Lock-Free Metrics │
│   • Phase 1: Reclaim under L1/L5         • CachePadded atomic counters  │
│   • Phase 2: Publish epoch under L0->L2  • 1,000-slot LatencyRing       │
│   • Inactivity consumer eviction         • Prometheus 0.0.4 text export │
└─────────────────────────────────────────────────────────────────────────┘
```

Lock order is strictly top-down (`L0 -> L1 -> L2 -> L3 -> L4 -> L5`, with orthogonal `MetricsLeaf`). Consumer reads copy cursor state under `L4`/`L3`, drop the lock, clone the slot under `L1 (R) -> L5 (R)`, and re-commit under `L4`/`L3` so caller callbacks and blocking waits never hold any queue lock. See [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) and [docs/INTERNALS.md](docs/INTERNALS.md).

---

## Runnable Examples & `qctl` CLI

All 6 examples live in [`examples/`](examples/README.md) and support `--smoke` for fast deterministic verification:

| Example | Standard Command | Smoke Command | What It Demonstrates |
| :--- | :--- | :--- | :--- |
| `basic` | `cargo run --example basic` | `cargo run --example basic -- --smoke` | Broadcast consumers reading independently from a retained log |
| `advanced` | `cargo run --example advanced` | `cargo run --example advanced -- --smoke` | Retained-log verification, `max_items` (`QueueFull`), and `CancelToken` cancellation |
| `data_pipeline` | `cargo run --example data_pipeline` | `cargo run --example data_pipeline -- --smoke` | Custom `PayloadSize` (`LogEntry`) across a 3-stage chained queue pipeline |
| `worker_pool` | `cargo run --example worker_pool` | `cargo run --example worker_pool -- --smoke` | Competing `ConsumerGroup` worker pool with exactly-once per-group delivery |
| `request_response` | `cargo run --example request_response` | `cargo run --example request_response -- --smoke` | Blocking `read()` + correlated per-request queues + `CancelContext::with_timeout` |
| `metrics_observability` | `cargo run --example metrics_observability` | `cargo run --example metrics_observability -- --smoke` | `get_metrics()`, `reset_metrics()`, and `get_prometheus_metrics()` |

Launch the interactive `qctl` queue shell with:

```bash
cargo run --bin qctl
```

See [examples/README.md](examples/README.md) and [docs/QCTL.md](docs/QCTL.md) for details.

---

## Build & Verification

Run the full verification suite locally before opening a pull request:

```bash
# Unit, integration, property, stress, doc, and qctl tests
cargo test --all-targets

# Release-mode tests with runtime ADR-0003 lock-hierarchy enforcement
cargo test --release --features lock-check

# Static lint with zero warnings allowed
cargo clippy --all-targets -- -D warnings

# Formatting check
cargo fmt --check

# Deterministic smoke suite across all 6 examples
./scripts/run_examples_smoke.sh

# Scripted qctl pipe smoke test
./scripts/qctl_smoke.sh

# Compile and self-test the Criterion benchmark suite
./scripts/check_benchmarks.sh
```

---

## How `mpmc-queue` Compares

| Capability | `std::sync::mpsc` | `crossbeam-channel` | `tokio::sync::broadcast` | `mpmc-queue` | External Brokers (Redis / Kafka) |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Broadcast + Competing Groups Together** | No | No (competing only) | No (broadcast only) | **Yes** | Yes |
| **Non-Destructive Retained Log + TTL** | No | No | Fixed ring (lag drops) | **Yes** | Yes |
| **Tracked Byte Cap + Item Cap** | Item count | Item count | Item count | **Yes** | RAM / Disk |
| **Atomic Batch Enqueue & Checkpoints** | No | No | No | **Yes** | Yes |
| **In-Process / Zero Network Hop** | Yes | Yes | Yes | **Yes** | No |
| **Persistence Across Restarts** | No | No | No | No | **Yes** |

For a full trade-off matrix and migration guidance, see [docs/COMPARISON.md](docs/COMPARISON.md) and [docs/USAGE_GUIDE.md](docs/USAGE_GUIDE.md#10-migration-guides).

---

## Documentation

Browse the audience-routed hub in [docs/README.md](docs/README.md), or jump directly to a guide:

### User Guides
- [Getting Started](docs/GETTING_STARTED.md) — progressive tutorial from first queue to production checklist
- [Usage Guide](docs/USAGE_GUIDE.md) — recipes for concurrency topologies, batching, filtering, cursors, sizing, shutdown, and testing
- [API Reference](docs/API.md) — complete Rust API contract and error taxonomy
- [Comparison Guide](docs/COMPARISON.md) — trade-offs vs Rust channels and external brokers
- [Examples Catalog](examples/README.md) — runnable sample programs
- [`qctl` CLI Guide](docs/QCTL.md) — interactive queue shell reference

### Operations & Performance
- [Operations Guide](docs/OPERATIONS.md) — memory sizing, Prometheus 0.0.4 catalog, alerts, and runbooks
- [Performance Guide](docs/PERFORMANCE.md) — hot-path architecture, cache-line padding, and tuning
- [Benchmarking Guide](docs/BENCHMARKING.md) — Criterion suites and reproducible measurements
- [Troubleshooting Guide](docs/TROUBLESHOOTING.md) — diagnosing errors, capacity rejections, and `lock-check` diagnostics

### Architecture & Internals
- [Architecture Overview](docs/ARCHITECTURE.md) · [Internals Reference](docs/INTERNALS.md)
- Deep Dives: [Memory Layout](docs/architecture/memory_layout.md) · [Lock Hierarchy](docs/architecture/lock_hierarchy.md) · [Expiration Workflow](docs/architecture/expiration_workflow.md) · [Consumer Tracking](docs/architecture/consumer_tracking.md)
- ADRs: [0001 Overview](docs/adr/0001-architecture-overview.md) · [0002 Chunked List](docs/adr/0002-chunked-list-data-structure.md) · [0003 Lock Hierarchy](docs/adr/0003-concurrency-and-lock-hierarchy.md) · [0004 Ownership](docs/adr/0004-queuedata-ownership-contract.md) · [0005 Memory Estimation](docs/adr/0005-memory-estimation-strategy.md) · [0006 RCU Snapshots](docs/adr/0006-consumer-registry-snapshots.md)

### Contributing & Project Info
- [Developer Guide](docs/DEVELOPER_GUIDE.md) · [Contributing](CONTRIBUTING.md) · [Roadmap](docs/ROADMAP.md) · [Changelog](CHANGELOG.md) · [Agent Guide](AGENTS.md)

---

## License

Licensed under the [MIT License](LICENSE).
