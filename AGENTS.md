# Agent Guide: mpmc-queue (Rust)

**Context**: High-performance, concurrent, in-memory MPMC retained-log queue in pure Rust (Edition 2024, `#![forbid(unsafe_code)]`).
**Runtime Dependencies**: `uuid` (`features = ["v4"]`), `arc-swap`.
**Dev Dependencies**: `criterion`, `proptest`.

## Critical Mandates

### 1. Concurrency Safety & Lock Hierarchy (ADR 0003)
- Enforce the strict top-down partial order across all code paths (`src/sync_order.rs`):
  `L0CleanupPublication` (`QueueCore::cleanup_publication_mutex`) ->
  `L1QueueSpine` (`QueueCore::spine_lock`) ->
  `L2ConsumerManager` (`ConsumerManager::registry_lock`) ->
  `L3ConsumerGroup` (`ConsumerGroupInner::state_lock`) ->
  `L4Consumer` (`ConsumerInner::state_lock`) ->
  `L5ChunkNode` (`ChunkNode::slots_lock`, leaf).
- Standalone orthogonal leaf: `MetricsLeaf` (`Metrics::reset_lock`). Never acquire `MetricsLeaf` while holding any `L0`–`L5` lock, and never acquire any `L0`–`L5` lock while holding `MetricsLeaf`. Always release `MetricsLeaf` before invoking `Queue::stats()`.
- **Non-widening removal/eviction**: `remove_consumer`, `remove_consumer_group`, `close_group`, and `clean_inactive_consumers` MUST acquire `L0 -> L2` (and `L3`/`L4`) **without** acquiring `L1`.
- **Snapshot-before-read**: Consumers and consumer groups copy cursor state under `L4`/`L3`, drop the guard, acquire `L1` read lock (and `L5` read lock to value-clone the slot), drop `L1`, then re-acquire `L4`/`L3` to verify invariants and commit cursor progress.
- **Zero locks across blocking waits**: Always drop every lock before waiting on `CancelContext`, `ReadySignal`, `CapacityState`, `DoneHandle`, or `Condvar` (enforced by `assert_no_locks_held()`).
- **Zero caller callbacks under locks**: Never run `PayloadSize` / `Sizeable::size()`, filter predicates, `iterate_from` callbacks, or stats observers while holding any `L0`–`L5` or `MetricsLeaf` lock.
- **Epoch-fenced expiration**: Record `reclamation_epoch` during registration, cursor initialization, and tombstone healing. Under the owner lock (`L3`/`L4`), ignore expiration waves with `epoch <= last_applied_epoch`, and preserve forward progress on live chunks. `force_expiration()` after `shutdown_initiated` returns `0` (checked before and after `L0`).
- **False-sharing mitigation**: Keep `CachePadded<T>` (`#[repr(align(64))]`) on contended mutexes and hot atomics (`QueueCore`, `ConsumerInner`, `ChunkNode`, `MemoryTracker`, `LatencyRing::write_seq`).

### 2. Memory & Ownership Safety (ADR 0002, ADR 0004, ADR 0005)
- `#![forbid(unsafe_code)]` is non-negotiable across the crate.
- **No reference cycles**: `Queue` wraps `Arc<QueueGuard<T>>` (RAII close on drop) -> `Arc<QueueInner<T>>` -> `Arc<QueueCore<T>>`. `ConsumerInner`, `ConsumerGroupInner`, `ConsumerManager`, and `Metrics` stats hooks hold `Weak<QueueCore<T>>` (or `Weak<QueueInner<T>>`). `ConsumerGroupInner::members` holds `Vec<Weak<ConsumerInner<T>>>`. `ConsumerCursor` never holds strong chunk pointers.
- **Tombstone & chain severing**: Expiration advances `chunk.head` (`Release`) *before* dropping slot values under `L5` write lock. Detached chunks set `reclaimed = true` and clear `chunk.next` to `None` so stale cursors cannot pin downstream chunks.
- **Shallow envelope contract**: `QueueData<T>` metadata (`id`, `enqueue_event`, `created`, internal `size`) is value-cloned on admission and read; `payload: T` is cloned via `T::clone` (shallow for `Arc`-backed payloads).
- **Pre-lock sizing**: Compute trusted payload sizes before acquiring `L1`. Check `MaxItems` before `MaxMemory`. Staged batch admission must roll back reserved bytes and mark staged chunks reclaimed on any pre-publication failure.

### 3. Blocking Semantics
- Blocking `enqueue*` waits on capacity **only** while `expiration_enabled && ttl > 0 && expiration_worker_running && expiration_check_interval > 0` (and request is not impossible against total caps); otherwise it fails fast with `QueueFull` or `MemoryLimit`.
- In unit tests, prefer `try_enqueue` / `try_read` or short `CancelContext::with_timeout(...)` to prevent test hangs.

## Build & Verification Commands

```bash
cargo test --all-targets
cargo test --release --features lock-check
cargo clippy --all-targets -- -D warnings
cargo fmt --check
./scripts/run_examples_smoke.sh
./scripts/qctl_smoke.sh
```

## Key Reference Docs
- [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) — High-level components and data flow.
- [`docs/INTERNALS.md`](docs/INTERNALS.md) — Lock hierarchy, Dekker readiness, two-phase expiration, and `LatencyRing`.
- [`docs/API.md`](docs/API.md) — Public Rust API contract and error semantics.
- [`docs/OPERATIONS.md`](docs/OPERATIONS.md) — Memory sizing, Prometheus catalog, and runbooks.
- [`docs/adr/`](docs/adr/0001-architecture-overview.md) — Architecture Decision Records `0001`–`0006`.
