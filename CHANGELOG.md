# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added
- Expanded audience documentation suite covering Operations, Performance, Benchmarking, Troubleshooting, Developer Guide, Roadmap, Contributing guidelines, Changelog, and MIT License.

## [0.1.0] - 2026-12-12

### Added
- **Core MPMC Retained-Log Queue (`Queue<T = DynamicPayload>`)**:
  - Pure safe Rust Edition 2024 implementation (`#![forbid(unsafe_code)]`, `#![warn(missing_docs)]`) with only two direct runtime dependencies (`arc-swap`, `uuid`).
  - Blocking (`enqueue`, `enqueue_batch`, `enqueue_with_context`, `enqueue_batch_with_context`) and non-blocking (`try_enqueue`, `try_enqueue_batch`) admission APIs with staged atomic batch rollback and `MaxItems`-before-`MaxMemory` precedence.
  - Cooperative cancellation and deadlines via `CancelContext`, `CancelToken`, `CancelSource`, and `DoneHandle`.
  - Linearized single-owner shutdown (`close`, `close_with_context`) plus automatic RAII teardown via `QueueGuard::drop`.
- **Chunked Storage & Tombstone Reclamation (ADR 0002)**:
  - Cache-friendly `ChunkedList<T>` storing `1,000`-slot inline `ChunkNode<T>` arrays (`CHUNK_SIZE = 1000`).
  - Head-before-drop slot clearing, double-checked tombstones, and chain severing (`reclaimed = true`, `next = None`) so stale cursors cannot pin downstream chunks.
- **Strict 6-Level Lock Hierarchy & Runtime Verifier (ADR 0003)**:
  - Rank-tagged `OrderedMutex` / `OrderedRwLock` (`src/sync_order.rs`) enforcing `L0` (`cleanup_publication_mutex`) -> `L1` (`spine_lock`) -> `L2` (`registry_lock`) -> `L3` (`ConsumerGroup::state_lock`) -> `L4` (`Consumer::state_lock`) -> `L5` (`ChunkNode::slots_lock`) plus standalone orthogonal `MetricsLeaf`.
  - Optional `--features lock-check` enabling thread-local lock-order and callback/wait isolation assertions in release builds (compiled to zero overhead when disabled).
  - 64-byte `CachePadded<T>` alignment on contended locks and hot atomics.
- **Independent Broadcast Consumers & Competing Consumer Groups**:
  - Independent `Consumer<T>` handles (`try_add_consumer`, `try_read`, `read`, `read_with_context`, `try_read_batch`, `read_batch`, `read_batch_with_context`, predicate filtering `try_read_where`/`read_where*`, opaque validated checkpoints `cursor()`/`restore_cursor()`, bounded `DequeueRecord` history ring, `native_channel(ctx)` streaming, and `NotificationReceiver` expiration-gap alerts).
  - Competing `ConsumerGroup<T>` handles (`try_add_consumer_group`, `group.add_consumer()`, shared group cursor, `ConsumerGroupStats`, and automatic empty-group cleanup on eviction).
  - Lock-free RCU `ArcSwapOption` consumer snapshots (ADR 0006) and packed 64-bit `ReadinessAtomics` with decoupled observational (`ready()`) and eligibility generations plus Dekker clear-then-recheck.
- **Bounded Memory Estimation & Payload Sizing (ADR 0004 & ADR 0005)**:
  - Shallow `QueueData<T>` envelope ownership contract with monotonic IDs and monotonic `Instant` TTL stamps.
  - Compile-time `PayloadSize` trait for primitives, `String`, `Vec`, `Box`, `Arc`, `Option`, `BTreeMap`, `HashMap`, `SizeableBox<S>`, and heterogeneous `DynamicPayload` with iterative bounded traversal (`MAX_PAYLOAD_DEPTH = 1_000`, `MAX_PAYLOAD_IDENTITIES = 10_000`, `MAX_PAYLOAD_VISITS = 1_000_000`), `Arc` identity deduplication, and panic-safe root `Sizeable::size()`.
  - Once-per-chunk structural overhead accounting via `pub const fn default_chunk_overhead_bytes::<T>()`.
- **Two-Phase Epoch-Fenced TTL Expiration & Consumer Eviction**:
  - Background `mpmc-exp-<name>` expiration worker, `set_ttl`, `enable_expiration`, `disable_expiration`, `force_expiration` (zero-result no-op after shutdown initiation), and non-widening `clean_inactive_consumers` / `consumer_eviction_timeout`.
  - Phase 1 prefix reclamation under `L0 -> L1 -> L5` with reusable `L0` scratch buffer, followed by out-of-`L1` Phase 2 cursor publication under `L0 -> L2 -> L3 -> L4`.
- **Lock-Free Metrics & Prometheus 0.0.4 Exposition**:
  - Built-in singleton `Metrics` with 2-atomic lock-free `LatencyRing` (1,000 samples, 4-way overflow table, zero-allocation stack snapshots for exact avg and nearest-rank P95).
  - `get_metrics()` (`QueueMetricsSnapshot`), `get_legacy_metrics()` (`MetricsSnapshot`), `reset_metrics()` (window reset preserving live gauges and lifetime totals), and `get_prometheus_metrics()` exporting all 22 Prometheus 0.0.4 metric families with label escaping and `NaN`/`Inf` sanitization.
- **Interactive CLI, Examples, Benchmarks, Fuzzing, & Tests**:
  - `qctl` interactive shell (`src/bin/qctl.rs`) and `./scripts/qctl_smoke.sh`.
  - Six runnable examples (`basic`, `advanced`, `data_pipeline`, `worker_pool`, `request_response`, `metrics_observability`) with `--smoke` mode and `./scripts/run_examples_smoke.sh`.
  - Seven Criterion hot-path benchmarks (`benches/hot_paths.rs`) and `./scripts/check_benchmarks.sh`.
  - Two `cargo-fuzz` targets (`fuzz_payload_sizing`, `fuzz_batch_admission`).
  - Comprehensive unit, integration, concurrency stress, `proptest` property invariant, lock-order audit, metrics/Prometheus, and CLI test suites.
  - Architecture Decision Records (`docs/adr/0001`–`0006`) and full documentation suite (`docs/`).
