# ADR 0001: Architecture Overview

- **Status**: Accepted
- **Date**: 2026-04-07
- **Deciders**: Maintainers

## Context

We need an in-memory multi-producer multi-consumer (MPMC) queue in pure safe Rust (`#![forbid(unsafe_code)]`) capable of supporting:

1. **Retained-log semantics** where items remain available to independent broadcast consumers until TTL expiration or queue shutdown rather than disappearing on the first read.
2. **Simultaneous fan-out and work-sharing**: both independent broadcast consumers (each seeing every retained item) and competing consumer groups (each item delivered to at most one group member).
3. **Bounded memory and item caps** with deterministic backpressure and fail-fast behavior when reclamation is inactive.
4. **High concurrency without deadlocks, leaks, or runtime lock-in**: synchronous OS-thread synchronization with cooperative cancellation (`CancelContext`) and zero async runtime dependencies.
5. **Production observability**: low-overhead lock-free metrics, latency percentiles, and Prometheus 0.0.4 exposition.

## Decision

We adopt a modular, layered architecture built around seven core design pillars:

1. **Chunked Retained-Log Storage ([ADR 0002](0002-chunked-list-data-structure.md))**: Store retained items in heap-boxed 1,000-slot `ChunkNode<T>` arrays linked via `ArcSwapOption<ChunkNode<T>>` (`src/chunk.rs`), using atomic `head`-before-drop expiration and tombstone chain severing (`next = None`).
2. **Strict Six-Tier Lock Hierarchy + Orthogonal `MetricsLeaf` ([ADR 0003](0003-concurrency-and-lock-hierarchy.md))**: Enforce `L0CleanupPublication -> L1QueueSpine -> L2ConsumerManager -> L3ConsumerGroup -> L4Consumer -> L5ChunkNode` plus disjoint `MetricsLeaf` via typed wrappers in `src/sync_order.rs`, paired with snapshot-before-read, non-widening removal (`L0 -> L2` without `L1`), and zero locks across waits or callbacks.
3. **Shallow Envelope Ownership ([ADR 0004](0004-queuedata-ownership-contract.md))**: Value-clone `QueueData<T>` metadata envelopes (`id`, `enqueue_event`, `created`, trusted `size`) on admission and reads while cloning `payload: T` via `T::clone` (shallow reference-count bump for `Arc`-backed payloads).
4. **Pre-Lock Checked Memory Estimation ([ADR 0005](0005-memory-estimation-strategy.md))**: Size payloads outside all locks via `PayloadSize` / `Sizeable` / `DynamicPayload` with checked `i64` arithmetic and traversal caps (`src/payload.rs`), accounting for both item bytes and per-chunk structural overhead (`MemoryTracker` in `src/memory.rs`) with atomic batch reservation and rollback.
5. **RCU Consumer Registry Snapshots ([ADR 0006](0006-consumer-registry-snapshots.md))**: Maintain authoritative registry maps under `L2` while publishing immutable `ArcSwap` / `ArcSwapOption` snapshots (`src/consumer_manager.rs`) so enqueue readiness fan-out is lock-free.
6. **Strictly Acyclic Ownership Graph**: Wrap `QueueInner<T>` inside `Arc<QueueGuard<T>>` (`src/queue.rs`) for RAII auto-close on drop, and ensure `ConsumerInner`, `ConsumerGroupInner`, `ConsumerManager`, `Metrics`, and the expiration worker thread hold only `Weak` back-references so dropping the last `Queue<T>` cleanly shuts down and reclaims all resources.
7. **Zero-Allocation Steady-State Observability**: Record enqueue/dequeue/expiration counters and 1,000-slot bit-packed `LatencyRing` samples lock-free (`src/metrics.rs`), with resettable reporting windows isolated from monotonic lifetime Prometheus counters.

## Consequences

### Positive

- **Memory safety by construction**: `#![forbid(unsafe_code)]` eliminates undefined behavior and data races at compile time; acyclic `Arc`/`Weak` graphs prevent shutdown leaks.
- **Deadlock freedom**: Compile-time typed lock wrappers plus runtime `--features lock-check` validation make lock-order inversions fail immediately in CI and tests.
- **High MPMC scalability**: Cache-line padding (`CachePadded<T>`), chunked storage, RCU readiness snapshots, and phase-separated expiration minimize contention on `L1`.
- **Runtime portability**: No Tokio or async-std dependency; works cleanly in synchronous services, CLI tools (`qctl`), and wrapped blocking pools.

### Negative / Trade-Offs

- **In-memory bounded scope**: No persistence, replication, or per-message ACK/NACK semantics.
- **FIFO monotonic expiration**: Expiration scans oldest-first and stops at the first unexpired item; per-item variable TTLs are not supported.
- **Snapshot-before-read retry complexity**: Consumers release `L4`/`L3` before reading `L1` and re-verify cursor state on commit, adding a bounded retry loop under high concurrency.

## Verification

- Architecture and subsystem mapping: [Architecture Overview](../ARCHITECTURE.md), [Internals](../INTERNALS.md).
- Static safety and lock audit: `tests/lock_order_audit.rs::static_audit_forbids_unsafe_and_raw_core_locks`.
- End-to-end invariants: `tests/property_invariants.rs::sequential_state_machine_preserves_fifo_partition_and_memory_bounds`, `tests/concurrency_stress.rs::heavy_mpmc_soak_across_chunks_with_expiration_and_churn`.
