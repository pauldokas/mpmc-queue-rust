# Developer Guide

This guide walks contributors through setting up `mpmc-queue` (Rust), navigating the repository, running daily verification commands, and honoring the crate's safety and concurrency guardrails.

For submission etiquette, commit conventions, and issue templates, see [CONTRIBUTING.md](../CONTRIBUTING.md). For deep concurrency and storage internals, see [INTERNALS.md](./INTERNALS.md). For AI-agent mandates, see [AGENTS.md](../AGENTS.md).

## Prerequisites

- **Rust Toolchain (Edition 2024):** Install via [rustup](https://rustup.rs/) with `clippy` and `rustfmt` components:
  ```bash
  rustup component add clippy rustfmt
  ```
- **Optional — `cargo-fuzz` + `nightly` toolchain** (for running libFuzzer targets under `fuzz/`):
  ```bash
  rustup toolchain install nightly
  cargo install cargo-fuzz
  ```

## Repository Layout

| Path | Purpose |
| :--- | :--- |
| `src/` | Core library implementation (`queue`, `chunk`, `consumer`, `consumer_group`, `consumer_manager`, `memory`, `payload`, `metrics`, `readiness`, `cancel`, `config`, `data`, `error`, `sync_order`). |
| `src/bin/qctl.rs` | Interactive `qctl` CLI binary for exercising queue operations (see [QCTL.md](./QCTL.md)). |
| `tests/` | Black-box integration, concurrency stress, property (`proptest`), lock-order audit, Prometheus metrics, CLI, and documentation audit (`docs_audit.rs`) test suites. |
| `benches/` | Criterion hot-path benchmark suite (`benches/hot_paths.rs`, see [BENCHMARKING.md](./BENCHMARKING.md)). |
| `examples/` | Six runnable example programs (`basic`, `advanced`, `data_pipeline`, `worker_pool`, `request_response`, `metrics_observability`), each supporting `--smoke` (see [examples/README.md](../examples/README.md)). |
| `fuzz/` | `cargo-fuzz` crate with two libFuzzer targets: `fuzz_payload_sizing` and `fuzz_batch_admission`. |
| `scripts/` | Verification harnesses: `run_examples_smoke.sh`, `qctl_smoke.sh`, and `check_benchmarks.sh`. |
| `docs/` | Audience documentation ([README.md](./README.md)), `architecture/` deep dives, and `adr/` Architecture Decision Records (`0001`–`0006`). |

## Daily Command and Verification Reference

| Check | Command | Purpose |
| :--- | :--- | :--- |
| Unit & integration tests | `cargo test --all-targets` | Runs all library unit tests, integration tests, CLI tests, and builds examples/benches. |
| Release lock-hierarchy soak | `cargo test --release --features lock-check` | Runs the full suite optimized with ADR-0003 runtime lock-order & callback-isolation assertions enabled. |
| Rustdoc doctests | `cargo test --doc` | Verifies every compilable doc example in `src/`. |
| Docs audit test | `cargo test --test docs_audit` | Mechanically checks internal links, Prometheus catalog parity, and documentation invariants. |
| Rustdoc lint | `RUSTDOCFLAGS="-D warnings" cargo doc --no-deps` | Ensures zero broken intra-doc links and zero `missing_docs` warnings. |
| Clippy lint | `cargo clippy --all-targets -- -D warnings` | Enforces strict Clippy cleanliness across lib, bin, tests, examples, and benches. |
| Formatting check | `cargo fmt --check` | Fails if any Rust file diverges from `rustfmt`. |
| Example smoke harness | `./scripts/run_examples_smoke.sh` | Builds and runs all 6 examples with `--smoke` under a 20s per-example watchdog. |
| `qctl` CLI smoke harness | `./scripts/qctl_smoke.sh` | Drives `qctl` end-to-end (`create`, `pub`, `sub`, `exit`) over FIFOs under a 20s watchdog. |
| Benchmark smoke check | `./scripts/check_benchmarks.sh` | Compiles `benches/hot_paths.rs` and runs Criterion's `--test` self-check pass. |
| Bounded fuzzing (`payload`) | `cargo +nightly fuzz run fuzz_payload_sizing --fuzz-dir fuzz -- -max_total_time=10` | Fuzzes `DynamicPayload` sizing, depth/visit/identity budgets, and checked arithmetic. |
| Bounded fuzzing (`batch`) | `cargo +nightly fuzz run fuzz_batch_admission --fuzz-dir fuzz -- -max_total_time=10` | Fuzzes staged batch admission, reservation rollback, and memory invariants. |

### Running Targeted Tests

```bash
# Single integration test file
cargo test --test concurrency_stress

# Single test function with stdout
cargo test --test lock_order_audit -- --nocapture

# Property-based invariant suite (proptest)
cargo test --test property_invariants

# Prometheus 0.0.4 exposition & metrics suite
cargo test --test metrics_and_prometheus

# Stress test with lock-check under release optimizations
cargo test --release --features lock-check --test concurrency_stress
```

## Module Map (`src/`)

Understanding how responsibilities are partitioned makes navigating changes faster and preserves ADR-0003 boundaries:

- **`src/queue.rs`:** Top-level `Queue<T>` / `QueueGuard<T>` / `QueueInner<T>` coordinator, blocking/non-blocking admission, two-phase expiration driver, and linearized shutdown.
- **`src/chunk.rs`:** `ChunkedList<T>` and `ChunkNode<T>` (`CHUNK_SIZE = 1000`), head-before-drop slot reclamation, tombstones, and chain severing.
- **`src/consumer.rs` & `src/consumer_group.rs`:** Independent broadcast `Consumer<T>`, competing `ConsumerGroup<T>`, snapshot-before-read loops, bounded `DequeueRecord` history, opaque `ConsumerCursor` checkpoints, and `native_channel(ctx)`.
- **`src/consumer_manager.rs`:** `L2` registry (`ConsumerManager`), lock-free `ArcSwapOption` RCU readiness snapshot publication, and non-widening removal/eviction.
- **`src/memory.rs` & `src/payload.rs`:** `MemoryTracker`, `default_chunk_overhead_bytes::<T>()`, `PayloadSize`, root `Sizeable` / `SizeableBox`, and bounded iterative `DynamicPayload` sizing.
- **`src/readiness.rs` & `src/cancel.rs`:** Packed 64-bit `ReadinessAtomics` (Dekker clear-then-recheck), `ReadySignal`, `CapacityState`, `DoneHandle`, `NotificationReceiver`, and cooperative `CancelContext`/`CancelToken`.
- **`src/metrics.rs`:** Lock-free 2-atomic `LatencyRing`, window vs. lifetime counters, `QueueMetricsSnapshot`, and stdlib-only Prometheus 0.0.4 exposition.
- **`src/sync_order.rs`:** `CachePadded<T>` and rank-tagged `OrderedMutex` / `OrderedRwLock` wrappers backing `--features lock-check`.

## Adding Examples and Editing Docs

### Adding a New Example

1. Place the standalone example in `examples/<name>.rs`.
2. Support a `--smoke` CLI flag that bounds iterations/timeouts so the example finishes cleanly in a few seconds with zero manual input.
3. Add `"<name>"` to the `examples=(...)` array in `scripts/run_examples_smoke.sh` and document it in [examples/README.md](../examples/README.md).
4. Verify with `./scripts/run_examples_smoke.sh`.

### Writing ADRs and Auditing Documentation

Significant architectural or concurrency decisions belong in a new numbered record under `docs/adr/` (following [ADR 0001](./adr/0001-architecture-overview.md) through [ADR 0006](./adr/0006-consumer-registry-snapshots.md)). After editing any Markdown file under `docs/` or the repository root, run both the documentation audit and rustdoc checks:

```bash
cargo test --test docs_audit
RUSTDOCFLAGS="-D warnings" cargo doc --no-deps
```

Also ensure every Prometheus metric name documented in [OPERATIONS.md](./OPERATIONS.md) matches the exact 22 families emitted by `Queue::get_prometheus_metrics()`.

## Six Non-Negotiable Coding Guardrails

1. **`#![forbid(unsafe_code)]` Everywhere:** Zero `unsafe` code is permitted across the library, `qctl` binary, tests, examples, or benchmarks. Memory safety and data-race freedom rely purely on safe Rust and sound synchronization.
2. **Strict ADR-0003 Lock Hierarchy:** Every queue lock must use its rank-tagged wrapper from `src/sync_order.rs` and strictly ascend:
   `L0CleanupPublication` -> `L1QueueSpine` -> `L2ConsumerManager` -> `L3ConsumerGroup` -> `L4Consumer` -> `L5ChunkNode` (leaf), plus standalone orthogonal `MetricsLeaf` (never mixed with `L0`–`L5`). Removal and eviction paths (`remove_consumer`, `remove_consumer_group`, `close_group`, `clean_inactive_consumers`) must stay non-widening (`L0 -> L2` without `L1`). Consumer reads must follow snapshot-before-read (`L4`/`L3` dropped before `L1 -> L5`). See [ADR 0003](./adr/0003-concurrency-and-lock-hierarchy.md).
3. **Zero Locks Across Blocking Waits or Caller Callbacks:** Drop all guards before waiting on `CancelContext`, `ReadySignal`, `CapacityState`, `DoneHandle`, or `Condvar`, and before invoking `PayloadSize::payload_size_bytes()`, `Sizeable::size()`, filter predicates, `iterate_from` callbacks, or `Queue::get_queue_stats()` from `Metrics`. Guard these boundaries with `assert_no_locks_held(...)`.
4. **`#![warn(missing_docs)]` & Clean Rustdoc:** Every public module, struct, enum, trait, method, and constant must carry accurate doc comments describing behavior, errors, and blocking semantics, passing `RUSTDOCFLAGS="-D warnings" cargo doc --no-deps`.
5. **Preserve `CachePadded<T>` on Hot Fields:** Keep 64-byte `CachePadded<T>` alignment on contended mutexes/rwlocks and hot atomics (`QueueCore`, `ConsumerInner`, `ChunkNode`, `MemoryTracker`, `LatencyRing::write_seq`) so changes do not regress multi-core scaling.
6. **Acyclic Ownership Graph (Zero Reference Cycles):** Strong ownership flows strictly top-down: `Queue<T>` -> `Arc<QueueGuard<T>>` -> `Arc<QueueInner<T>>` -> `Arc<QueueCore<T>>` -> `ConsumerManager` -> `ConsumerInner`/`ConsumerGroupInner`. Back-references (`ConsumerInner::queue`, `ConsumerGroupInner::queue`, `ConsumerManager::queue`, `Metrics` stats hooks, and `ConsumerGroupInner::members`) must remain `Weak<...>`, and `ConsumerCursor` must never hold strong chunk pointers.

## Debugging and Local Verification Workflow

### Diagnosing Lock-Order Failures

Whenever a change touches mutexes, `RwLock`s, consumer registration, expiration, or metrics, validate with the runtime ADR-0003 checker under release optimizations (which exposes timing windows hidden by debug builds):

```bash
RUST_BACKTRACE=1 cargo test --release --features lock-check
```

If a test panics with `ADR-0003 lock-order violation`, `ADR-0003 lock isolation violation`, or `ADR-0003 invariant violation`, read the printed `(stack=[...])` trace and consult [TROUBLESHOOTING.md](./TROUBLESHOOTING.md#--features-lock-check-panic-diagnostics-adr-0003) and [docs/architecture/lock_hierarchy.md](./architecture/lock_hierarchy.md).

### Inspecting Fuzz Corpora and Crashes

LibFuzzer saves corpus inputs under `fuzz/corpus/<target>/` and minimal failing artifacts under `fuzz/artifacts/<target>/`. Reproduce any crash deterministically with:

```bash
cargo +nightly fuzz run fuzz_payload_sizing fuzz/artifacts/fuzz_payload_sizing/<crash-file> --fuzz-dir fuzz
```

Convert confirmed fuzz crashes into permanent regression unit tests in `src/` or `tests/` before closing the issue.

### Pre-PR Full Gate Sequence

Before pushing a pull request, run the complete verification gate in one shot:

```bash
cargo fmt --check \
  && cargo clippy --all-targets -- -D warnings \
  && RUSTDOCFLAGS="-D warnings" cargo doc --no-deps \
  && cargo test --all-targets \
  && cargo test --doc \
  && cargo test --release --features lock-check \
  && cargo test --test docs_audit \
  && ./scripts/run_examples_smoke.sh \
  && ./scripts/qctl_smoke.sh \
  && ./scripts/check_benchmarks.sh
```

## See Also

- [Contributing Guide](../CONTRIBUTING.md)
- [Agent Guide](../AGENTS.md)
- [Internals](./INTERNALS.md)
- [Benchmarking Guide](./BENCHMARKING.md)
- [Architecture Decision Records](./adr/0001-architecture-overview.md)
