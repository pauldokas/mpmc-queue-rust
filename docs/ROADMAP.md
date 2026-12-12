# Roadmap

This document tracks the core capabilities already delivered in `mpmc-queue` (Rust) and outlines planned future enhancements and research areas.

## Delivered in Rust (`0.1.0`)

The Rust implementation launches with full architectural parity with `mpmc-queue-go` plus Rust-native safety and ergonomics:

- **Compile-Time Generic `Queue<T = DynamicPayload>`:** Zero-boxing concrete typed queues (`Queue<u64>`, `Queue<Arc<[u8]>>`, `Queue<MyEvent>`) alongside heterogeneous `DynamicPayload` support.
- **Static `PayloadSize` & Root `Sizeable` Traits:** Checked, overflow-safe dynamic memory accounting executed strictly outside all queue locks ([ADR 0005](./adr/0005-memory-estimation-strategy.md)).
- **Pure Safe Rust (`#![forbid(unsafe_code)]`):** Memory safety and data-race freedom guaranteed by the compiler with zero `unsafe` blocks across library, CLI, tests, and benchmarks.
- **Runtime `--features lock-check` Verifier:** Rank-tagged `OrderedMutex`/`OrderedRwLock` wrappers (`src/sync_order.rs`) enforcing the strict `L0`–`L5` + orthogonal `MetricsLeaf` hierarchy and callback/wait isolation in tests, debug builds, and release soak runs ([ADR 0003](./adr/0003-concurrency-and-lock-hierarchy.md)).
- **RAII `QueueGuard` Teardown:** Dropping the final `Queue<T>` handle triggers linearized shutdown and joins the background `expiration_worker` thread automatically.
- **Lock-Free Hot-Path Primitives:** Packed 64-bit `ReadinessAtomics` with Dekker clear-then-recheck, `ArcSwapOption` RCU consumer snapshots ([ADR 0006](./adr/0006-consumer-registry-snapshots.md)), zero-allocation two-phase expiration waves, and a 2-atomic lock-free `LatencyRing`.
- **First-Class Observability:** Built-in `ConsumerGroupStats`, `QueueMetricsSnapshot`, and stdlib-only Prometheus 0.0.4 exposition via `queue.get_prometheus_metrics()`.

## Planned Enhancements

### Advanced Flow-Control Policies

- **`DiscardOldest` Ring-Buffer Policy:** Optional admission policy that evicts the oldest retained prefix when `max_memory` or `max_items` is reached instead of blocking or rejecting producers. Well-suited for high-volume telemetry, metrics, and log tailing where freshest data takes priority.

### Optional Feature-Gated Async Adapter

- **`Future` / `Stream` Integration (`--features async`):** A thin, opt-in adapter exposing async `enqueue`, `read`, and `Stream` interfaces over the synchronous core without pulling an async runtime into default builds or compromising zero-lock-across-wait invariants.

### OpenTelemetry Observability

- **Tracing & Metrics Export:** Optional OpenTelemetry instrumentation emitting enqueue, dequeue, and expiration spans, standard OTel queue metrics, and context propagation helpers across producer-to-consumer boundaries.

### Optional Persistence (WAL)

- **Disk-Backed Write-Ahead Log (WAL):** Optional crash-recovery layer recording admitted envelopes and consumer checkpoints so queues can survive process restarts with configurable sync/fsync policies.

## Future Storage & Concurrency Research

- **Producer Contention Reduction:** Evaluate sharded or striped write staging to reduce `L1` (`QueueCore::spine_lock`) write contention under heavy multi-producer workloads without breaking strict global FIFO ordering guarantees where required.
- **Configurable or Adaptive Chunk Sizes:** Explore configurable chunk sizes (currently fixed at `CHUNK_SIZE = 1000`) so low-volume or memory-constrained queues can reduce per-chunk structural overhead (`default_chunk_overhead_bytes::<T>()`) while high-throughput queues retain dense cache locality.
- **Zero-Allocation Batch Consumer Views:** Investigate slice- or callback-based batch inspection APIs that reduce envelope cloning for high-rate single-consumer pipelines while preserving the strict zero-callback-under-lock invariant.

## Guiding Principles & Non-Goals

Every roadmap item is evaluated against four crate-wide constraints:

1. **Pure Safe Rust:** `#![forbid(unsafe_code)]` remains non-negotiable across default and optional features.
2. **Zero Forced Runtime Dependencies:** Async, OpenTelemetry, and persistence capabilities must be strictly opt-in behind Cargo features so default builds keep minimal compile times and dependency surface.
3. **Verifiable Lock Hierarchy:** New features must preserve the ADR-0003 partial order (`L0`–`L5` + orthogonal `MetricsLeaf`) and pass `cargo test --release --features lock-check`.
4. **In-Process Focus:** `mpmc-queue` is not intended to become a distributed network broker; cross-host clustering and replication remain explicit non-goals.

## See Also

- [Architecture Overview](./ARCHITECTURE.md)
- [Internals](./INTERNALS.md)
- [Changelog](../CHANGELOG.md)
- [Contributing Guide](../CONTRIBUTING.md)
