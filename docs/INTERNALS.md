# Maintainer Internals Guide

This guide maps all eight internal subsystems of `mpmc-queue` directly to their Rust source modules, core symbols, invariants, and verification tests. It is written for contributors modifying or auditing the codebase.

For higher-level architecture and Mermaid diagrams, start with [Architecture Overview](ARCHITECTURE.md). For contributor workflows, see [Developer Guide](DEVELOPER_GUIDE.md) and [`CONTRIBUTING.md`](../CONTRIBUTING.md).

---

## Module Map

| Module | Primary Responsibility | Lock Rank(s) Owned |
|---|---|---|
| `src/lib.rs` | Crate root, `#![forbid(unsafe_code)]`, `#![warn(missing_docs)]`, public re-exports | None |
| `src/sync_order.rs` | `CachePadded<T>`, typed lock wrappers (`L0Mutex`..`L5RwLock`, `MetricsMutex`), thread-local hierarchy checker | Defines `L0`–`L5`, `MetricsLeaf` |
| `src/config.rs` | `QueueConfig`, `NormalizedQueueConfig`, constants (`CHUNK_SIZE = 1000`, `DEFAULT_TTL = 10m`, `MAX_QUEUE_MEMORY = 1 MiB`) | None |
| `src/error.rs` | `QueueError`, `Result<T>` | None |
| `src/cancel.rs` | `CancelContext`, `CancelToken`, wake registration for OS-thread cancellation | Internal wake mutex (leaf) |
| `src/data.rs` | `QueueData<T>`, `QueueEvent`, `EventType`, monotonic sequence IDs, shallow envelope cloning | None |
| `src/payload.rs` | `PayloadSize`, `Sizeable`, `SizeablePayload<S>`, `DynamicPayload`, checked arithmetic & traversal caps | None |
| `src/memory.rs` | `MemoryTracker`, `default_chunk_overhead_bytes::<T>()`, CAS `reserve`/`rollback`/`release_bytes` | Lock-free atomics |
| `src/chunk.rs` | `ChunkNode<T>`, `ChunkedList<T>`, tombstone reclamation, staged batch admission, cursor offset math | `L5ChunkNode` (`ChunkNode::slots`) |
| `src/readiness.rs` | `ReadinessAtomics`, `ReadinessState`, `ReadySignal`, `CapacityState`, `DoneHandle`, `NotificationReceiver`, test barriers | Internal condvar hubs (leaf) |
| `src/consumer.rs` | `Consumer<T>`, `ConsumerInner<T>`, `ConsumerCursor`, `DequeueRecord`, `NativeReceiver<T>` | `L4Consumer` (`ConsumerInner::state`) |
| `src/consumer_group.rs` | `ConsumerGroup<T>`, `ConsumerGroupInner<T>`, shared cursor, `L3 -> L4` mirroring | `L3ConsumerGroup` (`ConsumerGroupInner::state`) |
| `src/consumer_manager.rs` | `QueueCore<T>`, `QueueSpine<T>`, `ConsumerManager<T>`, RCU snapshots, non-widening removal/eviction | `L0`, `L1`, `L2` |
| `src/queue.rs` | `Queue<T>`, `QueueGuard<T>`, `QueueInner<T>`, blocking enqueue/capacity wait, two-phase expiration, shutdown | Coordinates `L0`, `L1`, worker |
| `src/metrics.rs` | `Metrics`, `LatencyRing`, resettable `MetricsWindow`, Prometheus 0.0.4 formatter | `MetricsLeaf` (`Metrics::reset_lock`) |

---

## Subsystem 1: Lock Model & Compile/Runtime Guardrails

- **Source**: `src/sync_order.rs`, `src/lib.rs`
- **Core Symbols**: `LockLevel` (`L0CleanupPublication=0`, `L1QueueSpine=1`, `L2ConsumerManager=2`, `L3ConsumerGroup=3`, `L4Consumer=4`, `L5ChunkNode=5`, `MetricsLeaf=100`), `CachePadded<T>` (`#[repr(align(64))]`), `L0Mutex`, `L1RwLock`, `L2RwLock`, `L3Mutex`, `L4Mutex`, `L5RwLock`, `MetricsMutex`, `assert_no_locks_held`, `assert_lock_held`, `assert_lock_not_held`, `held_locks`.
- **Invariants**:
  - Strict monotonic rank order (`next.rank() > top.rank()`). No same-rank re-entry.
  - `MetricsLeaf` is strictly orthogonal to `L0`–`L5`: never acquired under `L0`–`L5` and never held across any `L0`–`L5` acquisition.
  - Under `cfg(any(test, debug_assertions, feature = "lock-check"))`, thread-local `HELD_LOCKS` validates every acquisition and callback/wait boundary; release builds without `lock-check` strip all thread-local overhead.
  - `#![forbid(unsafe_code)]` is required in `src/lib.rs` and every integration test.
- **Verification**:
  - `tests/lock_order_audit.rs::static_audit_forbids_unsafe_and_raw_core_locks`
  - `tests/lock_order_audit.rs::runtime_callbacks_and_metrics_execute_with_zero_locks_held`
  - Unit tests in `src/sync_order.rs` (`mod tests`) and `cargo test --release --features lock-check`.

---

## Subsystem 2: Packed 64-Bit Readiness & Dekker Protocol

- **Source**: `src/readiness.rs`, `src/consumer.rs`, `src/consumer_group.rs`
- **Core Symbols**: `ReadinessAtomics`, `ReadinessState`, `ReadySignal`, `GenerationInner`, `FLAG_READABLE` (`1 << 0`), `FLAG_HAS_WAITERS` (`1 << 1`), `FLAG_TERMINAL` (`1 << 2`), `GAIN_SEQ_STEP` (`1 << 3`), `NOTIFICATION_CHANNEL_CAPACITY` (`100`).
- **Invariants**:
  - Observational readiness (`obs_gen`, returned by `Consumer::ready()`) and blocking read eligibility (`elig_gen`, used by `read*`) are separate generations so observing `ready()` never steals or disrupts blocking readers.
  - Producer fast path (`try_publish_backlog_gain_lock_free`) issues `fence(Ordering::SeqCst)` + atomic CAS and only enters `L4` (or `L3 -> L4`) if `FLAG_HAS_WAITERS` was set on the winning transition.
  - Consumer empty transition clears `FLAG_READABLE`, issues `ReadinessAtomics::dekker_fence()` (`SeqCst`), and rechecks lock-free `QueueCore::has_data_from` to eliminate missed wakeups on weakly ordered CPUs (ARM64).
  - Group state changes mirror down `L3 -> L4` via `ConsumerGroupInner::mirror_members_locked`.
- **Verification**:
  - `tests/consumers_and_groups.rs::readiness_observational_isolation_and_batch_contracts`
  - `tests/consumers_and_groups.rs::native_receiver_streaming_and_cancellation`
  - Unit tests in `src/readiness.rs` and `src/consumer_manager.rs` (including deterministic barrier races via `install_read_barrier` / `install_ready_barrier`).

---

## Subsystem 3: Chunked Storage & Tombstone Reclamation

- **Source**: `src/chunk.rs`, `src/data.rs`
- **Core Symbols**: `ChunkNode<T>`, `ChunkedList<T>`, `ChunkExpiredSummary`, `ChunkRemovalInfo<T>`, `CHUNK_SIZE` (`1000`), `RECLAIMED_DIRECT_PRUNE_LIMIT` (`4`), `RECLAIMED_SHRINK_THRESHOLD` (`4096`), `alloc_empty_slots`, `has_backlog_from`, `ChunkedList::iterate_from`.
- **Invariants**:
  - Slots live in a heap-boxed array (`Box<[Option<QueueData<T>>; CHUNK_SIZE]>`) under `L5RwLock`. Hot atomics (`size`, `head`, `reclaimed`) are `CachePadded`.
  - **Head-before-drop**: `ChunkNode::remove_expired_summary` publishes `head.store(new_head, Ordering::Release)` before setting `slots[i] = None`.
  - **Chain severing**: Detached chunks call `mark_reclaimed()` and `set_next(None)` so stale consumer `Arc<ChunkNode<T>>` references can never pin downstream chunks.
  - `ChunkedList::iterate_from` clones each chunk's live entries into a local batch before invoking the caller callback with zero locks held.
- **Verification**:
  - `tests/expiration_and_memory.rs::chunked_list_standalone_enqueue_and_enqueue_batch`
  - `tests/queue_core.rs::single_and_multi_chunk_batch_fifo_and_envelope_isolation`
  - `tests/consumers_and_groups.rs::cursor_checkpoints_replay_and_validation`
  - Unit tests in `src/chunk.rs` and `src/data.rs`.

---

## Subsystem 4: Admission, Sizing, Staged Rollback & `CapacityState`

- **Source**: `src/payload.rs`, `src/memory.rs`, `src/queue.rs`, `src/readiness.rs`
- **Core Symbols**: `PayloadSize`, `Sizeable`, `SizeablePayload<S>`, `DynamicPayload`, `MAX_PAYLOAD_DEPTH` (`1_000`), `MAX_PAYLOAD_IDENTITIES` (`10_000`), `MAX_PAYLOAD_VISITS` (`1_000_000`), `MemoryTracker`, `default_chunk_overhead_bytes::<T>()`, `CapacityState`, `QueueInner::try_enqueue_raw`, `QueueInner::try_enqueue_batch_raw`, `QueueInner::await_capacity`, `QueueInner::reclamation_effective`.
- **Invariants**:
  - All `PayloadSize` / `Sizeable::size()` computations run **before** acquiring `L1`; panicking, negative, overflowed, or over-depth payloads return `QueueError::InvalidPayloadSize` with zero locks acquired and zero state mutation.
  - Admission checks `max_items` **before** `max_memory`.
  - Batch admission reserves `dynamic_bytes + new_chunks * chunk_overhead_bytes` via CAS (`MemoryTracker::reserve`) and rolls back reserved bytes + marks staged chunks reclaimed on any pre-publication failure.
  - Blocking `enqueue*` waits on `CapacityState` **only** when `reclamation_effective` (`expiration_enabled && ttl > 0 && worker_running && expiration_check_interval > 0`) and the request is not impossible against total caps; otherwise it fails fast.
  - `L1` is dropped **before** `core.notify_consumers_of_new_data()` and **before** `CapacityState` waits.
- **Verification**:
  - `tests/queue_core.rs::max_items_evaluated_ahead_of_max_memory_and_fail_fast_without_expiration`
  - `tests/queue_core.rs::blocking_enqueue_wakes_on_ttl_reclamation_and_on_disable_expiration`
  - `tests/expiration_and_memory.rs::dynamic_payload_sizing_guards_and_memory_conservation`
  - `tests/expiration_and_memory.rs::staged_batch_rejection_leaves_queue_and_memory_untouched`
  - `tests/property_invariants.rs::dynamic_payload_sizing_and_admission_never_panic_or_exceed_bounds`

---

## Subsystem 5: Two-Phase Expiration, Scratch Reuse & Epoch Fencing

- **Source**: `src/queue.rs`, `src/consumer_manager.rs`, `src/consumer.rs`, `src/consumer_group.rs`
- **Core Symbols**: `QueueInner::run_expiration_wave`, `QueueInner::expiration_worker_loop`, `QueueInner::force_expiration`, `QueueCore::cleanup_publication_mutex`, `QueueCore::reclamation_epoch`, `QueueCore::publish_expiration_under_l0`, `ExpirationPublication`, `ConsumerInner::on_items_expired`, `ConsumerGroupInner::on_items_expired`.
- **Invariants**:
  - `L0` serializes expiration waves, shutdown, and consumer/group mutations, and owns the reusable `Vec<ChunkRemovalInfo<T>>` scratch buffer (zero steady-state allocations per wave).
  - Phase 1 (`L0 -> L1 (W) -> L5 (W)`) removes expired items, releases memory, increments `reclamation_epoch`, rotates `CapacityState`, and **drops `L1`** before Phase 2.
  - Phase 2 (`L0 -> L2 (R)`, drops `L2`, then `L3`/`L4`) delivers `ExpirationPublication` with epoch fencing (`epoch <= last_applied_epoch` ignored; live forward progress preserved) and non-blocking `notification_channel()` pushes.
  - `force_expiration()` returns `0` once `shutdown_initiated` is set (checked pre- and post-`L0`).
- **Verification**:
  - `tests/expiration_and_memory.rs::two_phase_expiration_tombstone_healing_and_notifications`
  - `tests/expiration_and_memory.rs::inactive_consumer_eviction_closes_empty_groups`
  - `tests/concurrency_stress.rs::concurrent_expiration_churn_metrics_and_close_race`

---

## Subsystem 6: Lock-Free `Metrics`, `LatencyRing` & `MetricsLeaf`

- **Source**: `src/metrics.rs`
- **Core Symbols**: `Metrics`, `MetricsWindow`, `MetricsCounters`, `LatencyRing`, `LatencyOverflow`, `QueueMetricsSnapshot`, `MetricsSnapshot`, `MAX_LATENCY_SAMPLES` (`1000`), `LATENCY_GEN_SHIFT` (`44`), `LATENCY_DURATION_MASK` (`(1 << 44) - 1`), `LATENCY_MAX_INLINE_NS` (`(1 << 43) - 1`, ~2.44 hours), `LATENCY_MAX_INLINE_GEN` (`(1 << 20) - 1`, ~1B samples), `LATENCY_OVERFLOW_WAYS` (`4`), `Metrics::reset_lock` (`MetricsLeaf`).
- **Invariants**:
  - Hot-path recording (`record_enqueue`, `record_dequeue`, `record_expired`) is completely lock-free: loads `ArcSwap<MetricsWindow>`, updates atomic counters (`lifetime` always; `window.counts` once `!is_initial`), and writes the 1,000-slot `LatencyRing` via 2 atomics (`write_seq.fetch_add` + `slots[idx].swap` with stale-writer rollback CAS).
  - Durations `> LATENCY_MAX_INLINE_NS` or generations `> LATENCY_MAX_INLINE_GEN` lazily initialize a 4-way `OnceLock<Box<LatencyOverflow>>` side table.
  - `Metrics::snapshot()` reads `LatencyRing` into a stack `[Duration; 1000]` buffer (zero heap allocation), computes exact average and P95, and calls `stats_provider` (`Weak<QueueInner<T>>` -> `get_queue_stats()`) with zero locks held.
  - `Metrics::reset()` acquires `MetricsLeaf`, swaps in a fresh `MetricsWindow(is_initial = false)`, and leaves lifetime Prometheus `*_total` counters monotonic.
- **Verification**:
  - `tests/metrics_and_prometheus.rs::metrics_window_reset_vs_lifetime_prometheus_counters`
  - `tests/metrics_and_prometheus.rs::latency_ring_wraparound_records_nonzero_avg_and_p95`
  - `tests/lock_order_audit.rs::runtime_callbacks_and_metrics_execute_with_zero_locks_held`

---

## Subsystem 7: RCU `ConsumerManager` Snapshots & Non-Widening Lifecycle

- **Source**: `src/consumer_manager.rs`
- **Core Symbols**: `ConsumerManager<T>`, `RegistryState<T>`, `ReadinessTarget<T>`, `active_consumers: ArcSwap<Vec<Arc<ConsumerInner<T>>>>`, `readiness_targets: ArcSwapOption<Vec<ReadinessTarget<T>>>`, `publish_snapshots_locked`, `publish_backlog_gain`.
- **Invariants**:
  - Authoritative maps (`consumers`, `groups`, `group_identities` keyed by `Arc::as_ptr as usize`) mutate only under `L0 -> L2 (W)` and immediately publish immutable RCU snapshots.
  - Enqueue readiness fan-out (`publish_backlog_gain`) never acquires `L2`; when zero consumers/groups exist, `readiness_targets` is `None` (single atomic load fast path).
  - Removal and idle eviction (`remove_consumer_under_l0`, `remove_group_under_l0`, `close_group_under_l0`, `clean_inactive_under_l0`) acquire `L0 -> L2 (W) -> L3 / L4` and assert `L1` is **not** held.
  - `QueueInner::finish_shutdown` joins the expiration thread with zero locks held, acquires `L0 -> L1 (W)` to clear `spine.data` and rotate `spine.capacity`, releases `L1`, and calls `close_all_consumers_under_l0()` (`L0 -> L2 (W) -> L3 -> L4`).
- **Verification**:
  - `tests/consumers_and_groups.rs::competing_consumer_group_partitions_items_without_duplicates`
  - `tests/consumers_and_groups.rs::queue_get_all_groups_and_group_try_add_consumer`
  - `tests/queue_core.rs::enqueue_cancellation_and_linearized_shutdown_contracts`
  - `tests/queue_core.rs::drop_auto_closes_queue_and_joins_worker`

---

## Subsystem 8: End-to-End State Machine & Stress Verification

- **Source**: `tests/property_invariants.rs`, `tests/concurrency_stress.rs`, `tests/qctl_cli.rs`
- **Core Tests**:
  - `tests/property_invariants.rs::sequential_state_machine_preserves_fifo_partition_and_memory_bounds`
  - `tests/concurrency_stress.rs::concurrent_mpmc_broadcast_and_competing_groups`
  - `tests/concurrency_stress.rs::heavy_mpmc_soak_across_chunks_with_expiration_and_churn`
  - `tests/qctl_cli.rs::qctl_full_command_protocol_and_exit`

---

## Verification & Release Gate Commands

Run every gate below before opening a PR or cutting a release:

| Gate | Command | What It Verifies |
|---|---|---|
| Full debug test suite | `cargo test --all-targets` | Unit tests, all 8 integration suites, doc tests, and debug ADR-0003 lock checks |
| Release lock-hierarchy audit | `cargo test --release --features lock-check` | Runtime `L0`–`L5` & `MetricsLeaf` ordering + callback isolation under optimizations |
| Lint & zero-warning policy | `cargo clippy --all-targets -- -D warnings` | Clippy lints, `#![warn(missing_docs)]`, `#![forbid(unsafe_code)]` |
| Formatting check | `cargo fmt --check` | Standard Rust formatting across crate, examples, benches, and tests |
| Examples smoke suite | `./scripts/run_examples_smoke.sh` | All example binaries complete within 20s watchdog deadline |
| `qctl` CLI smoke suite | `./scripts/qctl_smoke.sh` | Interactive CLI protocol (`enqueue`, `consume`, `group`, `metrics`, `quit`/EOF) |
| Benchmark build & self-test | `./scripts/check_benchmarks.sh` | Criterion `hot_paths` suite compiles and passes `--test` sanity pass |

---

## Related Documentation

- [Architecture Overview](ARCHITECTURE.md)
- [Lock Hierarchy](architecture/lock_hierarchy.md)
- [ADR 0003: Concurrency and Lock Hierarchy](adr/0003-concurrency-and-lock-hierarchy.md)
- [Benchmarking](BENCHMARKING.md)
- [Developer Guide](DEVELOPER_GUIDE.md)
