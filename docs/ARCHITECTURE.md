# Architecture Overview

`mpmc-queue` is a high-performance, bounded, TTL-retained, in-memory multi-producer multi-consumer (MPMC) log queue written in pure safe Rust (Edition 2024, `#![forbid(unsafe_code)]`).

This document explains the system architecture, non-cyclic ownership graph, core components, concurrency and locking model, capacity-wait state machine, memory accounting, two-phase expiration, performance characteristics, and explicit design boundaries.

For visual Mermaid diagrams of individual subsystems, see:

- [Memory Layout & Chunked Storage](architecture/memory_layout.md)
- [Two-Phase Expiration Workflow](architecture/expiration_workflow.md)
- [Lock Hierarchy & Deadlock Prevention](architecture/lock_hierarchy.md)
- [Consumer & Group Tracking](architecture/consumer_tracking.md)

For code-level maintainer references and Architectural Decision Records, see [Internals](INTERNALS.md) and the ADRs in [`docs/adr/`](adr/0001-architecture-overview.md).

---

## Core Architectural Philosophy

`mpmc-queue` implements **bounded retained-log MPMC semantics** rather than a destructive FIFO buffer:

1. **Retained log**: Reading an item advances the reader's cursor without deleting the entry. Items leave memory only via TTL expiration, tombstone chunk reclamation, or `Queue::close` / `Drop` (which drains `ChunkedList::clear`).
2. **Simultaneous broadcast and work-sharing**:
   - **Independent consumers** (`Queue::try_add_consumer`) each maintain their own cursor starting at the oldest currently retained item and observe every subsequent retained item.
   - **Competing consumer groups** (`Queue::try_add_consumer_group`) maintain one shared cursor across all group members so each retained item is delivered to at most one member of that group.
3. **Strict memory safety without `unsafe`**: `#![forbid(unsafe_code)]` is enforced crate-wide (`src/lib.rs`) and verified by automated source audit (`tests/lock_order_audit.rs`).
4. **Deterministic concurrency**: A strict 6-tier lock hierarchy (`L0`–`L5`) plus an orthogonal `MetricsLeaf` eliminates deadlocks, checked at runtime under tests, debug builds, and `--features lock-check`.
5. **Zero-allocation steady-state hot paths**: Fixed 1,000-slot heap-boxed chunks, lock-free RCU readiness snapshots (`arc-swap`), packed 64-bit readiness atomics, cache-line padding (`CachePadded<T>`), and a reusable `L0` expiration scratch buffer keep allocation pressure minimal under sustained load.

---

## High-Level System Architecture

```text
+------------------------------------------------------------------------------+
|                            Producers (M OS threads)                          |
|  enqueue / try_enqueue / enqueue_with_context / enqueue_batch*               |
+--------------------------------------+---------------------------------------+
                                       |
                                       | 1. Pre-lock PayloadSize sizing
                                       | 2. L1 (W) admission + L5 (W) append
                                       | 3. Drop L1 -> RCU lock-free notify
                                       v
+------------------------------------------------------------------------------+
|                           Queue<T>  (src/queue.rs)                           |
|  Arc<QueueGuard<T>> (RAII Drop -> close) -> Arc<QueueInner<T>>               |
|                                                                              |
|  +------------------------------------------------------------------------+  |
|  |                    QueueCore<T> (src/consumer_manager.rs)              |  |
|  |                                                                        |  |
|  |  L0: cleanup_publication_mutex (Vec<ChunkRemovalInfo<T>> scratch)      |  |
|  |  L1: spine (QueueSpine<T>)                                             |  |
|  |      |-- data: ChunkedList<T>  (src/chunk.rs)                          |  |
|  |      |     head -> [ChunkNode<T> (1000 slots, L5)] -> ... -> tail      |  |
|  |      |-- ttl / expiration_enabled                                      |  |
|  |      +-- capacity: CapacityState (generation-rotated waiter hub)       |  |
|  |                                                                        |  |
|  |  L2: consumer_manager: ConsumerManager<T>                              |  |
|  |      |-- registry (L2RwLock): consumers, groups, group_identities      |  |
|  |      |-- active_consumers: ArcSwap<Vec<Arc<ConsumerInner<T>>>>         |  |
|  |      +-- readiness_targets: ArcSwapOption<Vec<ReadinessTarget<T>>>     |  |
|  +------------------------------------------------------------------------+  |
|                                                                              |
|  +-------------------------+  +--------------------+  +-------------------+  |
|  | MemoryTracker           |  | Metrics            |  | Expiration Worker |  |
|  | (src/memory.rs)         |  | (src/metrics.rs)   |  | (OS thread)       |  |
|  | AtomicI64 CAS budget    |  | Lock-free counters |  | Periodic TTL scan |  |
|  | chunk_overhead_bytes    |  | 1000-slot rings    |  | + idle eviction   |  |
|  |                         |  | MetricsLeaf reset  |  |                   |  |
|  +-------------------------+  +--------------------+  +-------------------+  |
+-------------------------+----------------------------------+-----------------+
                          |                                  |
         Broadcast cursor |                                  | Shared group cursor
         (L4 state lock)  |                                  | (L3 -> L4 mirror)
                          v                                  v
+----------------------------------+      +------------------------------------+
| Independent Consumers (N)        |      | Competing Consumer Groups (G)      |
| Consumer<T> -> ConsumerInner<T>  |      | ConsumerGroup<T> -> GroupInner<T>  |
| - Independent (chunk, idx)       |      | - Shared (chunk, idx) under L3     |
| - Bounded DequeueRecord ring     |      | - Members hold Weak back-refs      |
| - Packed 64-bit ReadinessAtomics |      | - Member L4 mirrors L3 readiness   |
| - Non-blocking notif channel     |      | - NativeReceiver<T> streaming      |
+----------------------------------+      +------------------------------------+
```

---

## Non-Cyclic Ownership Graph (`Arc` / `Weak`)

Because Rust relies on deterministic reference counting rather than tracing garbage collection, any strong reference cycle would leak the entire queue and its background worker. `mpmc-queue` enforces a strictly acyclic ownership hierarchy:

```text
Queue<T> (Clone)
  └── Arc<QueueGuard<T>>                  (Drop calls inner.close() when last Queue<T> drops)
        └── Arc<QueueInner<T>>
              ├── Arc<QueueCore<T>>
              │     ├── ConsumerManager<T>
              │     │     ├── Weak<QueueCore<T>>                 (non-owning back-ref)
              │     │     ├── HashMap<String, Arc<ConsumerInner<T>>>
              │     │     ├── HashMap<String, Arc<ConsumerGroupInner<T>>>
              │     │     ├── ArcSwap<Vec<Arc<ConsumerInner<T>>>>
              │     │     └── ArcSwapOption<Vec<ReadinessTarget<T>>>
              │     ├── ChunkedList<T> -> Arc<ChunkNode<T>> -> ArcSwapOption<ChunkNode<T>>
              │     └── Arc<dyn DequeueMetricsSink> -> Arc<Metrics>
              ├── Arc<MemoryTracker>
              ├── Arc<Metrics>
              │     └── stats_provider closure -> Weak<QueueInner<T>>  (created via Arc::new_cyclic)
              └── Mutex<Option<JoinHandle<()>>> (expiration worker holds Weak<QueueInner<T>>)

Consumer<T> (Clone) ──> Arc<ConsumerInner<T>>
                          ├── Weak<QueueCore<T>>                 (non-owning)
                          ├── Option<Arc<ConsumerGroupInner<T>>> (grouped members only)
                          └── Option<Arc<ChunkNode<T>>>          (current cursor chunk; next severed on reclaim)

ConsumerGroup<T> (Clone) ──> Arc<ConsumerGroupInner<T>>
                               ├── Weak<QueueCore<T>>            (non-owning)
                               ├── Vec<Weak<ConsumerInner<T>>>   (non-owning member list)
                               └── Option<Arc<ChunkNode<T>>>     (shared cursor chunk)

ConsumerCursor (Copy/Clone) ──> (queue_id, consumer_id, offset, clear_generation)
                                (pure value; zero Arc references)
```

Key ownership invariants:

- Dropping the last `Queue<T>` handle triggers `QueueGuard::drop`, which initiates linearized shutdown, joins the expiration thread, clears retained chunks, and closes all consumers/groups (`tests/queue_core.rs::drop_auto_closes_queue_and_joins_worker`).
- Detached `Consumer<T>` or `ConsumerGroup<T>` handles retain only `Weak<QueueCore<T>>`, so they can never keep a closed queue alive.
- `ConsumerCursor` stores only scalar identifiers (`queue_id: u64`, `consumer_id: Uuid`, `offset: u64`, `clear_generation: u64`) and never pins chunk memory.

---

## Core Components and Responsibilities

### 1. `Queue<T>`, `QueueInner<T>`, and `QueueCore<T>` (`src/queue.rs`, `src/consumer_manager.rs`)

- **`Queue<T>`**: Cloneable public handle wrapping `Arc<QueueGuard<T>>`. Provides blocking/non-blocking single and batch enqueue, runtime TTL/expiration controls, consumer/group lifecycle management, `close()`, `close_with_context()`, `get_queue_stats()`, and `metrics()`.
- **`QueueInner<T>`**: Owns the `QueueCore<T>`, `MemoryTracker`, `Metrics`, normalized bounds (`max_items`, `expiration_check_interval`, `consumer_eviction_timeout`), expiration worker lifecycle (`worker_running`, `worker_wake`, `worker_handle`), and `close_done: DoneHandle`.
- **`QueueCore<T>`**: Holds `L0` (`cleanup_publication_mutex`), `L1` (`spine: CachePadded<L1RwLock<QueueSpine<T>>>`), `L2` (`consumer_manager`), `total_items`, `reclamation_epoch`, `shutdown_initiated`, `closed`, `done`, and the dequeue metrics sink.

### 2. `ChunkedList<T>` and `ChunkNode<T>` (`src/chunk.rs`)

- **`ChunkNode<T>`**: Heap-boxed fixed-capacity array (`Box<[Option<QueueData<T>>; CHUNK_SIZE]>`, `CHUNK_SIZE = 1000`) guarded by `L5RwLock`. Tracks `head` (oldest unexpired slot), `size` (next write slot), `reclaimed` (tombstone flag), and `next: ArcSwapOption<ChunkNode<T>>` with 64-byte `CachePadded<T>` isolation on hot atomics.
- **`ChunkedList<T>`**: Manages `head`/`tail` pointers, `chunk_count`, `total_items`, monotonic `base_offset`/`next_offset` and `clear_generation` counters, a live `chunk_map` (`id -> Weak<ChunkNode<T>>`), and a bounded `reclaimed_chunks` set (`RECLAIMED_DIRECT_PRUNE_LIMIT = 4`, `RECLAIMED_SHRINK_THRESHOLD = 4096`) for O(1) tombstone detection.

See [Memory Layout](architecture/memory_layout.md) and [ADR 0002](adr/0002-chunked-list-data-structure.md).

### 3. `QueueData<T>` Envelope (`src/data.rs`)

Wraps each retained item with a globally monotonic `id: u64`, `payload: T`, `enqueue_event: QueueEvent`, monotonic `created: Instant`, and internal `size: i64`. Admission and reads value-clone the envelope while sharing `Arc`-backed payloads via `T::clone`. See [ADR 0004](adr/0004-queuedata-ownership-contract.md).

### 4. `Consumer<T>`, `ConsumerGroup<T>`, and `ConsumerManager<T>` (`src/consumer.rs`, `src/consumer_group.rs`, `src/consumer_manager.rs`)

- **`ConsumerManager<T>`**: Owns authoritative `consumers`, `groups`, and pointer-identity `group_identities` maps under `L2`, and publishes lock-free `ArcSwap` / `ArcSwapOption` RCU snapshots on every registration, removal, eviction, or close ([ADR 0006](adr/0006-consumer-registry-snapshots.md)).
- **`Consumer<T>`**: Supports independent broadcast reads, batch reads, filtered reads (`read_where*` / `try_read_where`), bounded dequeue history (`max_consumer_history`, default 1,000), `ready()` / `ReadySignal`, `notification_channel()` (capacity `NOTIFICATION_CHANNEL_CAPACITY = 100`), opaque checkpoints (`cursor()` / `restore_cursor()`), and cancellable streaming via `native_channel(CancelContext) -> NativeReceiver<T>`.
- **`ConsumerGroup<T>`**: Coordinates competing members under `L3` with a single shared cursor and mirrors readiness transitions down to each member's `L4` state.

See [Consumer & Group Tracking](architecture/consumer_tracking.md).

### 5. `MemoryTracker` and `PayloadSize` (`src/memory.rs`, `src/payload.rs`)

- **`PayloadSize` / `Sizeable` / `DynamicPayload`**: Computes exact or estimated payload byte footprints outside all locks with checked `i64` arithmetic and traversal caps (`MAX_PAYLOAD_DEPTH = 1_000`, `MAX_PAYLOAD_IDENTITIES = 10_000`, `MAX_PAYLOAD_VISITS = 1_000_000`).
- **`MemoryTracker`**: Tracks live admitted bytes (`current_memory`) plus per-chunk structural overhead (`default_chunk_overhead_bytes::<T>() = size_of::<[Option<QueueData<T>>; CHUNK_SIZE]>() + 384`) using a CAS budget loop (`reserve` / `rollback` / `release_bytes`).

See [ADR 0005](adr/0005-memory-estimation-strategy.md).

### 6. `Metrics` and `LatencyRing` (`src/metrics.rs`)

Provides lock-free atomic counters for both lifetime Prometheus totals and resettable reporting windows (`ArcSwap<MetricsWindow>`), paired with two 1,000-slot lock-free bit-packed `LatencyRing` buffers (`enqueue_latency`, `dequeue_latency`) and a standalone `MetricsLeaf` mutex solely for serializing `reset()`.

---

## Threading Model

`mpmc-queue` is synchronous, OS-thread-based, and runtime-agnostic (zero async runtime dependency):

- **Caller threads**: Producers and consumers execute directly on caller threads, blocking on `Condvar` wait hubs wired to `CancelContext` wake callbacks when waiting for data or capacity.
- **Expiration worker thread**: When a queue is created with `ttl > Duration::ZERO` and `expiration_check_interval > Duration::ZERO`, `Queue::with_config` spawns one background OS thread (`mpmc-exp-<name>`) holding `Weak<QueueInner<T>>`. It wakes on the check interval or immediately via `worker_wake` when `enable_expiration`, `set_ttl`, or `close` fires, running both TTL reclamation and optional inactive-consumer eviction (`consumer_eviction_timeout > Duration::ZERO`).
- **Native stream feeder thread**: Calling `Consumer::native_channel(ctx)` spawns a scoped feeder thread that bridges `read_with_context` into a 1-slot `RendezvousSlot<T>` owned by `NativeReceiver<T>` and exits cleanly on cancellation, consumer close, or receiver drop.
- **Bounded teardown helper thread**: Calling `Queue::close_with_context(&ctx)` with a deadline or cancellation token spawns a short-lived helper thread (`mpmc-close-<name>`) so the caller can return promptly on timeout while single-shot teardown finishes once in the background.

---

## Concurrency Model & Lock Hierarchy Summary

Every core mutex and `RwLock` in `src/` uses a typed wrapper from `src/sync_order.rs` enforcing one strict top-down partial order:

| Rank | Level | Field | Lock Type | Protects |
|---:|---|---|---|---|
| 0 | `L0CleanupPublication` | `QueueCore::cleanup_publication_mutex` | `L0Mutex<Vec<ChunkRemovalInfo<T>>>` | Serializes registration, removal, inactivity eviction, shutdown, and two-phase expiration; owns reusable scratch buffer |
| 1 | `L1QueueSpine` | `QueueCore::spine` | `L1RwLock<QueueSpine<T>>` | `ChunkedList<T>` links/offsets, TTL flags, `CapacityState` |
| 2 | `L2ConsumerManager` | `ConsumerManager::registry` | `L2RwLock<RegistryState<T>>` | Authoritative consumer/group maps and RCU snapshot publication |
| 3 | `L3ConsumerGroup` | `ConsumerGroupInner::state` | `L3Mutex<GroupState<T>>` | Shared group cursor, member `Weak` list, group readiness generations |
| 4 | `L4Consumer` | `ConsumerInner::state` | `L4Mutex<ConsumerState<T>>` | Independent cursor, dequeue history ring, consumer readiness generations |
| 5 | `L5ChunkNode` | `ChunkNode::slots` | `L5RwLock<Box<[Option<QueueData<T>>; CHUNK_SIZE]>>` | Inline 1,000-slot array inside a single chunk (strict leaf) |
| 100 | `MetricsLeaf` | `Metrics::reset_lock` | `MetricsMutex<()>` | Serializes `Metrics::reset()` window swaps; strictly orthogonal to `L0`–`L5` |

Core concurrency protocols:

- **Non-widening removal/eviction**: `remove_consumer`, `remove_consumer_group`, `close_consumer_group`, and `clean_inactive_consumers` acquire `L0 -> L2 (-> L3 / L4)` and **never** acquire `L1`.
- **Snapshot-before-read**: Consumers and groups never hold `L4` or `L3` while acquiring `L1`. They snapshot `(chunk, index)` under `L4`/`L3`, drop the guard, probe/value-clone the slot under `L1 (R) -> L5 (R)`, drop `L1`, and re-acquire `L4`/`L3` to verify cursor identity and commit advancement.
- **Zero locks across blocking waits or callbacks**: `assert_no_locks_held` validates that no lock is held during `Condvar` waits, `PayloadSize` / `Sizeable::size()` calls, `read_where` predicates, `ChunkedList::iterate_from` callbacks, or `Metrics` stats hooks (`Queue::get_queue_stats()`).

See [Lock Hierarchy](architecture/lock_hierarchy.md) and [ADR 0003](adr/0003-concurrency-and-lock-hierarchy.md) for the complete nested-lock inventory.

---

## Capacity-Wait State Machine

Blocking enqueue calls (`enqueue`, `enqueue_with_context`, `enqueue_batch`, `enqueue_batch_with_context`) obey deterministic backpressure rules (`src/queue.rs::await_capacity`):

1. **Pre-lock sizing**: Compute dynamic payload bytes and check `PayloadSize` validity before acquiring `L1`.
2. **Admission check order under `L1 (W)`**:
   - Check queue closed/shutdown -> `QueueError::QueueClosed`.
   - Check `max_items` **before** `max_memory`: if `total_items + batch_len > max_items`, return `QueueError::QueueFull`.
   - Compute required chunk allocations (`required_new_chunks_for_batch`) and reserve `dynamic_bytes + new_chunks * chunk_overhead_bytes` via `MemoryTracker::reserve`. On budget failure, return `QueueError::MemoryLimit`.
3. **Fail-fast vs. wait decision**:
   - **Impossible request** (`batch_len > max_items` or `single_req_bytes > max_memory`) -> **fail fast** immediately (never waits forever).
   - **Reclamation inactive** (`!expiration_enabled || ttl == 0 || !worker_running || expiration_check_interval == 0`) -> **fail fast** with `QueueFull` or `MemoryLimit`.
   - **Reclamation active** -> capture the current `CapacityState` generation token under `L1`, **drop `L1`**, and wait on `generation.wait_with_context(ctx)`.
4. **Wake transitions**: `CapacityState::rotate()` closes the current generation and installs a fresh one whenever:
   - Phase 1 expiration removes at least one item,
   - `disable_expiration()` or `set_ttl(Duration::ZERO)` disables reclamation (waking waiters so they immediately re-check and fail fast),
   - `enable_expiration()` or `set_ttl(positive)` updates TTL policy, or
   - `Queue::close()` initiates shutdown and `finish_shutdown` drains `ChunkedList::clear()` (waking waiters to return `QueueError::QueueClosed`).

---

## Memory Accounting Formula

Tracked memory is conserved across admission, rollback, partial expiration, chunk detachment, clear, and shutdown:

```text
item_bytes      = payload.payload_size_bytes()
                  + size_of::<QueueData<T>>()
                  + queue_name.len()        // enqueue_event metadata
chunk_overhead  = size_of::<[Option<QueueData<T>>; 1000]>() + 384
total_tracked   = sum(admitted item_bytes) + live_chunk_count * chunk_overhead
```

- Batch admission computes total `dynamic_bytes` and exact `new_chunks` before staging any chunk, reserves the combined total atomically via `MemoryTracker::reserve`, and rolls back the entire reservation (marking any staged chunks reclaimed) if publication cannot proceed.
- Expiration releases `removed_bytes` for expired slots and `chunk_overhead` for every fully drained chunk detached from `ChunkedList`.

---

## Two-Phase Expiration Overview

TTL reclamation (`QueueInner::run_expiration_wave`) is split into two phases serialized by `L0` (`cleanup_publication_mutex`) so producers and consumers are never blocked by consumer notification fan-out:

1. **Phase 1 — Structural Reclamation (`L0 -> L1 (W) -> L5 (W)`)**:
   - Acquires `L0` (yielding its reusable `Vec<ChunkRemovalInfo<T>>` scratch buffer) and `L1 (W)`.
   - Scans from the oldest chunk forward; stops at the first unexpired slot (monotonic FIFO timestamps).
   - Inside each affected chunk (`L5 (W)`), advances `chunk.head` with `Release` ordering **before** clearing `Option<QueueData<T>>` slots so lock-free readers never observe `None` at a live index.
   - Fully drained chunks are unlinked, marked `reclaimed = true`, severed (`chunk.next = None`), and recorded in `reclaimed_chunks`.
   - Increments `reclamation_epoch` (`AcqRel`), rotates `CapacityState` to wake blocked producers, and **drops `L1`**.
2. **Phase 2 — Consumer Cursor Healing & Notification (`L0 -> L2 (R)` then `L3` / `L4`)**:
   - Outside `L1`, snapshots independent consumers and groups under `L2 (R)`, drops `L2`, and dispatches `on_items_expired` with the wave's `epoch`.
   - Each consumer/group ignores waves with `epoch <= last_applied_epoch`, clamps or advances stale cursors without rolling back forward progress on live chunks, recomputes readiness via Dekker clear-then-recheck, and attempts a non-blocking push to its bounded `notification_channel()`.

See [Two-Phase Expiration Workflow](architecture/expiration_workflow.md).

---

## Complexity Characteristics

| Operation | Time Complexity | Space / Allocation | Locks Acquired |
|---|---|---|---|
| `try_enqueue` (steady state) | O(1) amortized | 0 heap allocs (within chunk) | `L1 (W) -> L5 (W)`, then lock-free RCU notify |
| `try_enqueue_batch(k)` | O(k) | O(k / 1000) chunks | `L1 (W) -> L5 (W)`, then lock-free RCU notify |
| `try_read` (independent) | O(1) amortized | 0 heap allocs (shallow clone) | `L4`, then `L1 (R) -> L5 (R)`, then `L4` |
| `try_read` (group member) | O(1) amortized | 0 heap allocs (shallow clone) | `L3`, then `L1 (R) -> L5 (R)`, then `L3` (+ `L4` on readiness transition) |
| `try_read_batch(n)` | O(n) | `Vec` of `n` envelopes | Same snapshot-before-read pattern per chunk span |
| `try_read_where` | O(scanned) | 0 heap allocs | Predicate runs with **zero locks held** |
| `try_add_consumer` / `group` | O(C + G) (RCU copy) | New RCU snapshot `Vec` | `L0 -> L1 (R) -> L2 (W)` |
| `remove_consumer` / `group` | O(C + G) (RCU copy) | New RCU snapshot `Vec` | `L0 -> L2 (W) -> L3 / L4` (never `L1`) |
| `cursor()` / `restore_cursor()` | O(chunks) | 0 heap allocs | `L1 (R) -> L2 (R) -> L4` |
| `force_expiration()` | O(expired + C + G) | 0 steady-state allocs (reused `L0` buffer) | Phase 1: `L0 -> L1 (W) -> L5 (W)`; Phase 2: `L0 -> L2 (R)`, then `L3`/`L4` |
| `metrics().snapshot()` | O(1) (<= 1,000 samples) | Stack `[Duration; 1000]` | Lock-free (`Queue::get_queue_stats` acquires `L1 (R)`) |

---

## Explicit Limitations and Design Boundaries

1. **In-memory only**: No disk persistence, WAL, or network replication. Crash recovery must be handled upstream or downstream.
2. **FIFO monotonic expiration**: Expiration scans from the oldest chunk and stops at the first unexpired item (`Instant` creation order). Out-of-order per-item TTLs are not supported.
3. **No per-message ACK/NACK**: Competing consumer groups commit cursor advancement upon delivery (`read*`). Redelivery or dead-letter handling is the responsibility of the consumer application.
4. **Estimated memory accounting**: `MemoryTracker` enforces deterministic checked payload estimates plus chunk structural overhead, not exact OS RSS or allocator fragmentation.
5. **No consumer-group checkpoints**: `Consumer::cursor()` and `Consumer::restore_cursor()` are restricted to independent broadcast consumers; calling them on a group member returns `QueueError::InvalidPosition`.
6. **No consumer-group filter reads**: `read_where*` / `try_read_where` are restricted to independent broadcast consumers so one member's predicate cannot silently skip items for competing peers.

---

## Related Documentation

- [Internals](INTERNALS.md) — Subsystem-to-source mapping and verification gates
- [API Reference](API.md) — Public Rust types, methods, and error semantics
- [Operations](OPERATIONS.md) — Sizing, Prometheus metrics catalog, and runbooks
- [Performance](PERFORMANCE.md) — Throughput, latency, and tuning analysis
- [ADR 0001: Architecture Overview](adr/0001-architecture-overview.md)
- [ADR 0002: Chunked List Data Structure](adr/0002-chunked-list-data-structure.md)
- [ADR 0003: Concurrency and Lock Hierarchy](adr/0003-concurrency-and-lock-hierarchy.md)
- [ADR 0004: QueueData Ownership Contract](adr/0004-queuedata-ownership-contract.md)
- [ADR 0005: Memory Estimation Strategy](adr/0005-memory-estimation-strategy.md)
- [ADR 0006: Consumer Registry Snapshots](adr/0006-consumer-registry-snapshots.md)
