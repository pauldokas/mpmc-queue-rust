# ADR 0005: Memory Estimation Strategy

- **Status**: Accepted
- **Date**: 2026-04-07
- **Deciders**: Maintainers

## Context

`mpmc-queue` enforces a configurable tracked memory bound (`max_memory`, defaulting to `MAX_QUEUE_MEMORY = 1 MiB`) so an in-memory retained log cannot exhaust process memory under bursty producers or stalled TTL windows. Enforcing this bound safely in concurrent Rust requires solving five challenges:

1. **Zero locks during user sizing code**: Custom `Sizeable::size()` implementations might panic, return negative numbers, overflow `i64`, or attempt re-entrant queue calls.
2. **Graph and depth safety**: Dynamic nested payloads (`DynamicPayload::List`, `Map`, `Shared`) can contain deep nesting or shared DAG/cycle references that would cause stack overflow, infinite recursion, or quadratic double-counting.
3. **Structural chunk overhead**: Fixed 1,000-slot `ChunkNode<T>` allocations consume substantial memory even when a chunk holds only one item.
4. **Atomic batch admission**: Multi-item `enqueue_batch*` must either admit the entire batch within `max_items` and `max_memory` or roll back cleanly with zero leaked bytes or partial chunks.
5. **Deterministic error precedence**: When both `max_items` and `max_memory` are configured, callers need predictable `QueueError::QueueFull` vs. `QueueError::MemoryLimit` errors.

## Decision

We split memory estimation and enforcement across two cooperating modules: **`src/payload.rs`** (pre-lock checked sizing) and **`src/memory.rs`** (atomic CAS budget tracking).

### 1. Pre-Lock `PayloadSize`, `Sizeable`, and `DynamicPayload` (`src/payload.rs`)

- **`PayloadSize` trait**: Implemented automatically for standard Rust primitives, `String`, `Vec<T>`, `Box<[T]>`, `Option<T>`, `Arc<T>`, `BTreeMap`, `HashMap`, tuples, and user types. Returns `Result<i64>` using checked overflow-safe helpers (`add_i64`, `mul_i64`, `usize_to_i64`).
- **`Sizeable` & `SizeablePayload<S>`**: Allows domain types with custom sizing logic to report their byte footprint via `fn size(&self) -> i64`. `checked_sizeable_bytes` wraps `Sizeable::size()` in `std::panic::catch_unwind`, rejecting panics, negative values, and `i64` overflows with `QueueError::InvalidPayloadSize`.
- **`DynamicPayload` traversal guards**: Supports structured dynamic payloads (`Null`, `Bool`, `I64`, `U64`, `F64`, `String`, `Bytes`, `List`, `Map`, `Shared(Arc<DynamicPayload>)`, `Custom(Arc<dyn Sizeable>)`, `Unsupported`) with strict safety caps:
  - `MAX_PAYLOAD_DEPTH = 1_000` (prevents deep recursion / stack exhaustion),
  - `MAX_PAYLOAD_IDENTITIES = 10_000` (tracks visited `Arc` pointer identities to deduplicate shared subgraphs and break cycles),
  - `MAX_PAYLOAD_VISITS = 1_000_000` (bounds worst-case CPU work per enqueue).
- **Zero-lock enforcement**: All sizing executes **before** acquiring `L1` (`assert_no_locks_held` verified by `tests/lock_order_audit.rs`).

### 2. Chunk Overhead & Item Accounting Formula (`src/memory.rs`)

`MemoryTracker` accounts for both item payloads and chunk backing storage:

```text
default_chunk_overhead_bytes::<T>() = size_of::<[Option<QueueData<T>>; CHUNK_SIZE]>() + 384
                                      (CHUNK_SIZE = 1000)

item_bytes(data)                    = payload.payload_size_bytes()
                                      + size_of::<QueueData<T>>()
                                      + enqueue_event.queue_name.len()

reservation_bytes(dynamic, chunks)  = checked_add(dynamic, checked_mul(chunks, chunk_overhead_bytes))
```

### 3. Admission Precedence & Atomic CAS Reservation

Inside `QueueInner::try_enqueue_raw` and `try_enqueue_batch_raw` (`src/queue.rs`):

1. **Pre-lock sizing**: Compute and validate `item_bytes` for every item in the single/batch request; overwrite `item.set_trusted_size(bytes)`. Any invalid payload fails immediately with `QueueError::InvalidPayloadSize` before touching `L1`.
2. **`max_items` before `max_memory`**: Under `L1 (W)`, verify `total_items + batch_len <= max_items` first; violations return `QueueError::QueueFull` regardless of memory headroom.
3. **Atomic reservation (`MemoryTracker::reserve`)**: Compute `new_chunks = spine.data.required_new_chunks_for_batch(batch_len)` and reserve `dynamic_bytes + new_chunks * chunk_overhead_bytes` in a single `AtomicI64` CAS loop (`CachePadded<AtomicI64>`). Violations return `QueueError::MemoryLimit`.
4. **Staged rollback**: If a staged multi-chunk batch fails before publication, `MemoryTracker::rollback(reserved)` refunds the exact reservation and staged chunks are marked `reclaimed = true` with `next = None`.
5. **Exact reclamation**: Phase 1 expiration calls `release_bytes(removed_bytes)` for expired slots and `remove_chunk()` (`release_bytes(chunk_overhead_bytes)`) for each detached chunk. `ChunkedList::clear()` during shutdown resets `current_memory` back to `0`.

## Consequences

### Positive

- **Zero allocator or OS RSS syscalls on hot path**: Sizing is deterministic, fast, and pure safe Rust.
- **Crash-proof against hostile or buggy `Sizeable` payloads**: Panicking, negative, overflowed, cyclic, or excessively deep payloads are cleanly rejected without poisoning locks or leaking memory budget.
- **Exact accounting conservation**: Under arbitrary enqueue/batch/rollback/expiration/shutdown sequences, `get_memory_usage()` stays within `[0, max_memory]` and returns to `0` on empty/closed queues.

### Negative / Trade-Offs

- **Estimated, not exact OS RSS**: Allocator metadata, jemalloc/system malloc slab rounding, and `HashMap` load factors are approximated rather than measured via OS counters.
- **Small `max_memory` floors**: Because the first admitted item allocates a 1,000-slot `ChunkNode<T>`, `max_memory` must exceed `default_chunk_overhead_bytes::<T>() + item_bytes` to admit any item (see [Operations](../OPERATIONS.md) for sizing guidance).

## Verification

- Visual diagram: [Memory Layout & Chunked Storage](../architecture/memory_layout.md).
- Tests:
  - `tests/expiration_and_memory.rs::dynamic_payload_sizing_guards_and_memory_conservation`
  - `tests/expiration_and_memory.rs::staged_batch_rejection_leaves_queue_and_memory_untouched`
  - `tests/queue_core.rs::max_items_evaluated_ahead_of_max_memory_and_fail_fast_without_expiration`
  - `tests/property_invariants.rs::dynamic_payload_sizing_and_admission_never_panic_or_exceed_bounds`
  - `tests/lock_order_audit.rs::runtime_callbacks_and_metrics_execute_with_zero_locks_held`
  - Unit tests in `src/payload.rs` and `src/memory.rs`.
