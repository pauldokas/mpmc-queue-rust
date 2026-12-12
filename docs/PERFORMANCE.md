# Performance Guide

Hot-path architecture, optimization strategies, bottleneck analysis, and profiling recipes for `mpmc-queue` (Rust).

## Table of Contents

- [Benchmarking](#benchmarking)
- [Hot-Path Architecture](#hot-path-architecture)
- [Optimization Strategies](#optimization-strategies)
- [Bottleneck Analysis and Remedies](#bottleneck-analysis-and-remedies)
- [Profiling in Rust](#profiling-in-rust)
- [Benchmarking Your Own Workload](#benchmarking-your-own-workload)
- [See Also](#see-also)

---

## Benchmarking

Always measure on your target CPU and payload shape before tuning. Run the repository's Criterion suite (see [BENCHMARKING.md](./BENCHMARKING.md)):

```bash
# Quick compile + self-test verification
./scripts/check_benchmarks.sh

# Full statistical Criterion run (release mode, without lock-check)
cargo bench --bench hot_paths
```

Observed throughput depends heavily on payload type (`Queue<u64>` vs. `Queue<Arc<[u8]>>` vs. `Queue<DynamicPayload>`), batch size, producer/consumer thread counts, and whether `--features lock-check` is enabled.

---

## Hot-Path Architecture

`mpmc-queue` is designed to keep critical sections short and predictable under concurrent load:

1. **Pre-Lock Payload Sizing ([ADR 0005](./adr/0005-memory-estimation-strategy.md)):** `PayloadSize::payload_size_bytes()` and `Sizeable::size()` execute strictly outside `L1` (`QueueCore::spine_lock`) so expensive payload graphs never stall other producers or readers.
2. **Cache-Line Padding (`CachePadded<T>`):** Contended locks and hot atomics (`L0`, `L1`, `total_items`, `reclamation_epoch`, `ChunkNode::size`/`head`/`reclaimed`, `MemoryTracker`, `ConsumerInner::state_lock`, `LatencyRing::write_seq`) are aligned to 64 bytes (`#[repr(align(64))]`) to eliminate false sharing across cores.
3. **Lock-Free RCU Consumer Fan-Out ([ADR 0006](./adr/0006-consumer-registry-snapshots.md)):** Enqueue loads `ArcSwapOption<ReadinessTargets<T>>` without acquiring `L2`. With zero consumers registered, fan-out is a single atomic load (`None`). When independent consumers are already readable or have no waiting readers, `try_publish_backlog_gain_lock_free()` completes with zero mutex acquisitions.
4. **Two-Phase Expiration:** `L1` is held only during Phase 1 prefix trimming. Phase 2 cursor publication and notification fan-out run under `L0 -> L2 -> L3 -> L4` outside `L1`, reusing an `L0`-owned `Vec<ChunkRemovalInfo<T>>` scratch buffer for zero steady-state allocations.
5. **Lock-Free `LatencyRing` & Single-Counter Fast Path:** Before the first `reset_metrics()` call, counters increment only the lifetime atomics. Latency samples use two atomics (`fetch_add` + `swap`) with zero locks, and `get_metrics()` snapshots sort up to 1,000 samples on the stack with zero heap allocations.

---

## Optimization Strategies

### 1. Use Concrete Typed `Queue<T>` and O(1) `PayloadSize` / `Sizeable`

**Impact:** Eliminates `DynamicPayload` enum dispatch, shrinks `default_chunk_overhead_bytes::<T>()` (`120,384` B for `u64` vs. `144,384` B for `DynamicPayload` on 64-bit), and avoids O(N) traversal of dynamic containers.

```rust,no_run
use mpmc_queue::{DynamicPayload, PayloadSize, Queue, Result, Sizeable, SizeableBox};
use std::collections::BTreeMap;

// Fast: concrete typed struct with O(1) PayloadSize
#[derive(Clone)]
struct OrderEvent {
    order_id: u64,
    sku: String,
    cents: i64,
}

impl PayloadSize for OrderEvent {
    #[inline]
    fn payload_size_bytes(&self) -> Result<i64> {
        // Static inline fields are already covered by chunk overhead;
        // report only dynamic heap bytes owned by this value.
        mpmc_queue::usize_to_i64(self.sku.capacity())
    }
}

fn fast_typed() -> Result<()> {
    let q: Queue<OrderEvent> = Queue::new("orders-typed");
    q.try_enqueue(OrderEvent {
        order_id: 42,
        sku: "WIDGET-9".into(),
        cents: 1999,
    })?;
    q.close();
    Ok(())
}

// Also fast when wrapping pre-computed sizes via SizeableBox<S>
#[derive(Clone, Debug)]
struct PreSizedBlob {
    bytes: Vec<u8>,
}

impl Sizeable for PreSizedBlob {
    fn size(&self) -> i64 {
        self.bytes.capacity() as i64
    }
}

fn fast_sizeable() -> Result<()> {
    let q: Queue<SizeableBox<PreSizedBlob>> = Queue::new("blobs");
    q.try_enqueue(SizeableBox::new(PreSizedBlob { bytes: vec![0; 512] }))?;
    q.close();
    Ok(())
}

// Slower: heterogeneous DynamicPayload::Map allocates keys/nodes and traverses the tree
fn slower_dynamic() -> Result<()> {
    let q: Queue<DynamicPayload> = Queue::new("orders-dynamic");
    let mut map = BTreeMap::new();
    map.insert("order_id".to_string(), DynamicPayload::Int(42));
    map.insert("sku".to_string(), DynamicPayload::String("WIDGET-9".into()));
    map.insert("cents".to_string(), DynamicPayload::Int(1999));
    q.try_enqueue(DynamicPayload::Map(map))?;
    q.close();
    Ok(())
}
```

### 2. Share Large Payloads with `Arc<T>` for Multi-Consumer Fan-Out

**Impact:** Under [ADR 0004](./adr/0004-queuedata-ownership-contract.md), each read value-clones the `QueueData<T>` envelope and clones `payload` via `T::clone`. With `N` independent consumers, `Queue<Vec<u8>>` deep-copies the buffer `N` times, whereas `Queue<Arc<[u8]>>` or `Queue<Arc<MyPayload>>` performs an O(1) atomic reference-count increment.

```rust,no_run
use std::sync::Arc;
use mpmc_queue::{Queue, Result};

// Fast: O(1) Arc::clone across 10 independent consumers, zero payload buffer copies
fn fast_fanout() -> Result<()> {
    let q: Queue<Arc<[u8]>> = Queue::new("broadcast-arc");
    let consumers: Vec<_> = (0..10)
        .map(|_| q.try_add_consumer())
        .collect::<Result<_>>()?;

    let payload: Arc<[u8]> = Arc::from(vec![0u8; 4096].into_boxed_slice());
    q.try_enqueue(payload)?;

    for c in &consumers {
        if let Some(item) = c.try_read() {
            let _len = item.payload.len(); // shared read-only view
        }
    }
    q.close();
    Ok(())
}

// Slower: each consumer.try_read() allocates and copies 4 KiB
fn slower_deep_clone() -> Result<()> {
    let q: Queue<Vec<u8>> = Queue::new("broadcast-vec");
    let consumers: Vec<_> = (0..10)
        .map(|_| q.try_add_consumer())
        .collect::<Result<_>>()?;

    q.try_enqueue(vec![0u8; 4096])?;

    for c in &consumers {
        if let Some(item) = c.try_read() {
            let _len = item.payload.len();
        }
    }
    q.close();
    Ok(())
}
```

### 3. Batch Enqueues and Reads

**Impact:** Amortizes `L1` write-lock acquisition, atomic memory reservation, readiness fan-out, and `L4` cursor commits across an entire batch.

```rust,no_run
use mpmc_queue::{Queue, Result};

// Fast: 1 staged L1 write lock + 1 atomic reservation for 256 items
fn fast_batched(q: &Queue<u64>, items: Vec<u64>) -> Result<()> {
    q.try_enqueue_batch(items)?;
    let consumer = q.try_add_consumer()?;
    let batch = consumer.try_read_batch(256);
    assert!(!batch.is_empty());
    Ok(())
}

// Slower: 256 separate L1 write locks, 256 reservations, 256 L4 commits
fn slower_single(q: &Queue<u64>, items: Vec<u64>) -> Result<()> {
    let consumer = q.try_add_consumer()?;
    for item in items {
        q.try_enqueue(item)?;
    }
    while let Some(_data) = consumer.try_read() {}
    Ok(())
}
```

### 4. Pre-Allocate `Vec::with_capacity` and Reuse `Consumer` Handles

**Impact:** Avoids repeated `Vec` reallocations on producer batch construction and avoids `L0 -> L1 -> L2` registration and `L0 -> L2` removal lock churn on consumer loops.

```rust,no_run
use mpmc_queue::{Queue, Result};

// Fast: pre-allocated batch buffer + single long-lived Consumer handle
fn fast_reuse(q: &Queue<u64>) -> Result<()> {
    let consumer = q.try_add_consumer()?;

    for round in 0..10u64 {
        let mut batch = Vec::with_capacity(128);
        for i in 0..128 {
            batch.push(round * 128 + i);
        }
        q.try_enqueue_batch(batch)?;

        let drained = consumer.try_read_batch(128);
        assert_eq!(drained.len(), 128);
    }

    q.remove_consumer(consumer.id());
    Ok(())
}

// Slower: growing Vec without capacity + re-registering consumer every iteration
fn slower_churn(q: &Queue<u64>) -> Result<()> {
    for round in 0..10u64 {
        let mut batch = Vec::new(); // multiple heap reallocations
        for i in 0..128 {
            batch.push(round * 128 + i);
        }
        q.try_enqueue_batch(batch)?;

        let consumer = q.try_add_consumer()?; // L0 + L1 + L2 churn
        let _ = consumer.try_read_batch(128);
        q.remove_consumer(consumer.id());
    }
    Ok(())
}
```

### 5. Disable Dequeue History When Unused

**Impact:** By default, each consumer retains up to `DEFAULT_MAX_CONSUMER_HISTORY` (`1,000`) `DequeueRecord` entries (`16+` bytes each plus `SystemTime::now()` per read). Setting `with_max_consumer_history(0)` removes the ring allocation and history writes entirely.

```rust,no_run
use mpmc_queue::{Queue, QueueConfig};

// Fast: zero per-consumer dequeue history overhead
let fast_q: Queue<u64> = Queue::with_config(
    "telemetry",
    QueueConfig::new()
        .with_max_memory(16 * 1024 * 1024)
        .with_max_consumer_history(0),
);

// Slower when history is never inspected: retains 1,000 DequeueRecords per consumer
let default_q: Queue<u64> = Queue::with_config(
    "telemetry-with-history",
    QueueConfig::new().with_max_memory(16 * 1024 * 1024),
);
fast_q.close();
default_q.close();
```

### 6. Tune Batch Size and Monitor Memory Headroom

**Impact:** Aligning batch size with latency vs. throughput goals and proactively reclaiming expired chunks prevents surprise `QueueError::MemoryLimit` spikes.

| Workload Profile | Suggested Batch Size | Notes |
| :--- | :---: | :--- |
| Low latency | `10`–`50` items | Keeps P95 enqueue/dequeue latency tight |
| Balanced | `50`–`200` items | Good amortization without stalling readers |
| High throughput | `500`–`1,000` items | Aligns with `CHUNK_SIZE = 1000` (consumer batch prealloc caps at `1024`) |

```rust,no_run
use mpmc_queue::{Queue, Result};

fn enqueue_with_headroom(q: &Queue<u64>, batch: Vec<u64>) -> Result<()> {
    let stats = q.get_queue_stats();
    if stats.memory_percent > 80.0 {
        let _reclaimed = q.force_expiration();
    }
    q.try_enqueue_batch(batch)
}
```

---

## Bottleneck Analysis and Remedies

### 1. Spine Write Contention (`L1` / `QueueCore::spine_lock`)

- **Symptom:** Multi-producer throughput plateaus or drops as producer thread count grows (`metrics_enqueue_parallel` diverges sharply from `metrics_enqueue_serial`), or `mpmc_queue_enqueue_latency_p95_seconds` climbs.
- **Cause:** Every enqueue and Phase 1 expiration sweep requires an exclusive write lock on `L1`.
- **Remedies:**
  1. Batch writes with `try_enqueue_batch` / `enqueue_batch` to cut `L1` write acquisitions by `10x`–`1000x`.
  2. Cap concurrent producer threads (e.g., funnel through a bounded number of batching producers) rather than spawning dozens of unbatched writers.
  3. Shard independent keys across `N` queues (`queues[key_hash % N]`), eliminating cross-key `L1` contention completely.

### 2. `PayloadSize` Collection Traversal Overhead

- **Symptom:** High CPU usage in producers before `L1` is even acquired; slow `try_enqueue` even with a single producer thread.
- **Cause:** `Vec<String>`, `HashMap<String, Vec<u8>>`, or deeply nested `DynamicPayload::List`/`Map` values walk every element to sum dynamic bytes (`Vec<u8>` and primitive arrays have an O(1) `is_zero_dynamic_primitive::<T>()` fast path, whereas nested heap-owning collections do not).
- **Remedies:**
  1. Prefer flat primitive buffers (`Arc<[u8]>`, `Vec<u8>`) or concrete structs implementing an O(1) `PayloadSize`.
  2. Wrap pre-sized domain objects in `SizeableBox<S>` or `DynamicPayload::custom(s)` so root `Sizeable::size()` runs in O(1).
  3. Avoid oversized `String`/`Vec` spare capacity (`.shrink_to_fit()` or `Box<str>`/`Arc<[u8]>`) so dynamic estimates stay accurate and compact.

### 3. Chunk Retention Under Slow Consumers or High Churn

- **Symptom:** `mpmc_queue_memory_percent` remains elevated even as consumers read, or drops in stair-steps rather than smoothly.
- **Cause:** `mpmc-queue` is a **TTL-retained log**, not a destructive pop queue: reading an item does **not** free it. Moreover, per-chunk structural overhead (`default_chunk_overhead_bytes::<T>()`) is only released when all `1,000` slots in a chunk have expired and the chunk is detached.
- **Remedies:**
  1. Right-size `ttl` and `expiration_check_interval` for your retention window and churn rate.
  2. Scale slow consumers horizontally with a `ConsumerGroup` (`try_add_consumer_group` + `group.add_consumer()`) and batch reads (`try_read_batch`).
  3. Evict abandoned consumers with `consumer_eviction_timeout` or `clean_inactive_consumers(timeout)` so lag telemetry stays accurate.
  4. Keep large binary blobs in external storage (object store / arena) and enqueue compact metadata handles.

---

## Profiling in Rust

### Release Mode vs. `--features lock-check`

- **Production / benchmark builds (`cargo bench`, `cargo build --release`):** `OrderedMutex` and `OrderedRwLock` compile away all thread-local validation with zero runtime overhead.
- **Soak / diagnostic builds (`cargo test --release --features lock-check`):** Enables full ADR-0003 lock-hierarchy and callback-isolation assertions under release optimizations. Never use `--features lock-check` when capturing performance baselines.

### CPU Profiling

```bash
# Linux (perf) or macOS (DTrace) flamegraph on a Criterion benchmark
cargo install flamegraph
cargo flamegraph --bench hot_paths -- --bench metrics_enqueue_parallel

# macOS Instruments Time Profiler (no sudo DTrace quirks)
cargo bench --bench hot_paths --no-run
xcrun xctrace record --template 'Time Profiler' --output hot_paths.trace \
  --launch -- ./target/release/deps/hot_paths-* --bench metrics_enqueue_parallel
```

Inspect hotspots for time spent in `payload_size_bytes`, `L1` spin/park contention, or `T::clone` on large payloads.

### Allocation Profiling

- **macOS Instruments Allocations:** Replace `--template 'Time Profiler'` with `--template 'Allocations'` on the compiled benchmark or example binary.
- **Linux (`heaptrack`):** Run `heaptrack ./target/release/deps/hot_paths-* --bench metrics_snapshot_steady_state` to verify zero steady-state allocations on snapshot and expiration paths.
- **In-process Rust (`dhat`):** For deterministic per-operation allocation counts in a custom test harness, wrap your workload with the `dhat` dev-dependency allocator and assert `stats.total_blocks` stays flat across steady-state iterations.

---

## Benchmarking Your Own Workload

Add a custom Criterion benchmark under `benches/` to measure your exact payload type, batch size, and concurrency:

```rust,no_run
use std::hint::black_box;
use std::sync::Arc;
use std::time::{Duration, Instant};

use criterion::{Criterion, criterion_group, criterion_main};
use mpmc_queue::{Queue, QueueConfig};

fn bench_my_workload(c: &mut Criterion) {
    c.bench_function("my_arc_payload_batch_64", |b| {
        b.iter_custom(|iters| {
            let q: Queue<Arc<[u8]>> = Queue::with_config(
                "my-bench",
                QueueConfig::new()
                    .with_max_memory(256 * 1024 * 1024)
                    .with_max_consumer_history(0),
            );
            q.disable_expiration();
            let consumer = q.try_add_consumer().expect("consumer");
            let payload: Arc<[u8]> = Arc::from(vec![0xABu8; 256].into_boxed_slice());

            let start = Instant::now();
            for _ in 0..iters {
                let mut batch = Vec::with_capacity(64);
                for _ in 0..64 {
                    batch.push(Arc::clone(&payload));
                }
                q.try_enqueue_batch(batch).expect("enqueue_batch");
                let read = consumer.try_read_batch(64);
                black_box(read.len());
            }
            let elapsed = start.elapsed();

            q.close();
            elapsed
        });
    });
}

criterion_group!(benches, bench_my_workload);
criterion_main!(benches);
```

Run it in release mode:

```bash
cargo bench --bench my_workload
```

---

## See Also

- [Benchmarking Guide](./BENCHMARKING.md)
- [Operations Guide](./OPERATIONS.md)
- [Internals](./INTERNALS.md)
- [Troubleshooting Guide](./TROUBLESHOOTING.md)
- [Architecture Overview](./ARCHITECTURE.md)
- [API Reference](./API.md)
