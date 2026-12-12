# ADR 0004: QueueData Ownership Contract

- **Status**: Accepted
- **Date**: 2026-04-07
- **Deciders**: Maintainers

## Context

In a retained-log MPMC queue, a single enqueued item is stored in a `ChunkNode<T>` slot and may be read concurrently by:

- multiple independent broadcast consumers (each receiving its own delivery of the item),
- one member of each competing consumer group, and
- `ChunkedList::iterate_from` or expiration scans inspecting slot timestamps.

If consumers received mutable shared references to stored envelopes or could tamper with internal accounting fields (such as tracked byte sizes or creation timestamps), one caller could corrupt `MemoryTracker` conservation, poison TTL ordering, or race on envelope metadata with concurrent consumers. Conversely, deep-copying large immutable payloads on every broadcast fan-out read would burn CPU and memory bandwidth unnecessarily.

## Decision

We adopt a **shallow-payload, value-cloned envelope ownership contract** for `QueueData<T>` (`src/data.rs`):

```rust
#[derive(Debug, Clone)]
pub struct QueueData<T> {
    pub id: u64,
    pub payload: T,
    enqueue_event: QueueEvent,
    created: Instant,
    size: i64,
}
```

### 1. Value-Cloned Envelope Metadata

On admission (`Queue::enqueue*` / `try_enqueue*`) and on every consumer read (`ChunkNode::get_slot_value` under `L5 (R)`), `QueueData<T>` is returned by value via `Clone`:

- `id: u64` (globally monotonic sequence from `NEXT_DATA_ID`),
- `enqueue_event: QueueEvent` (`event_type`, `timestamp: SystemTime`, `queue_name: String`),
- `created: Instant` (monotonic creation instant used for FIFO TTL expiration), and
- `size: i64` (trusted internal byte accounting snapshot).

Mutating a delivered `QueueData<T>` envelope (for example, changing `item.id` or calling `item.backdate(...)`) affects **only** the caller's owned copy and never mutates the retained slot in `ChunkNode<T>` or any other consumer's copy.

### 2. Shallow Payload Cloning via `T::clone`

The payload field `payload: T` is cloned via `T::clone` on each read:

- Callers storing large read-only payloads (e.g., byte buffers, parsed structs, `DynamicPayload::Shared`) wrap them in `Arc<P>` (`Queue<Arc<MyPayload>>` or `Queue<Arc<[u8]>>`).
- `Arc::clone` performs a single atomic reference-count bump (shallow copy), sharing payload memory safely across N broadcast consumers with zero data races and zero deep copies.
- Callers storing small `Copy` types (`u64`, fixed headers) or owned `String`/`Vec<u8>` pay only the idiomatic Rust `Clone` cost of `T`.
- Callers using interior mutability (`Arc<Mutex<...>>`) remain responsible for their own synchronization and must preserve immutable sizing semantics after admission.

### 3. Trusted Internal Size vs. Deprecated `QueueData::set_size`

`QueueData::size` is private (`size: i64`) so external code cannot tamper with `MemoryTracker` accounting:

- `QueueData::set_size(&mut self, size: i64)` is marked `#[deprecated]` for backward compatibility with standalone `QueueData` construction.
- On every checked queue admission (`QueueInner::try_enqueue_raw`, `QueueInner::try_enqueue_batch_raw`), the queue computes the trusted byte footprint via `MemoryTracker::estimate_queue_data_size_checked` **outside `L1`** and overwrites `item.set_trusted_size(bytes)` (`pub(crate)`) before admitting the item.
- Consequently, any untrusted or forged value passed to `set_size` is unconditionally discarded on checked queue admission, ensuring `MemoryTracker::release_bytes` during expiration always matches the exact bytes originally reserved.

### 4. Read-Time Dequeue History Isolation

Dequeue metadata (`DequeueRecord { data_id, queue_name, timestamp }`) is recorded separately inside each consumer's bounded ring buffer (`ConsumerState::history`, `max_consumer_history`) rather than mutating the shared `QueueData<T>` slot.

## Consequences

### Positive

- **Zero cross-consumer envelope corruption**: Mutating a read `QueueData<T>` never affects the retained log, TTL monotonicity, or peer consumers.
- **O(1) fan-out for shared payloads**: `Queue<Arc<T>>` achieves zero-copy broadcast delivery across arbitrary numbers of independent consumers while staying 100% `#![forbid(unsafe_code)]`.
- **Tamper-proof memory accounting**: Overwriting `size` via `set_trusted_size` guarantees `MemoryTracker` conservation (`current_memory == 0` after all items expire or queue closes).

### Negative / Trade-Offs

- **Requires `T: Clone + Send + Sync + 'static`**: Non-`Clone` payloads must be wrapped in `Arc<T>` before enqueuing.
- **Envelope metadata clone per read**: Each read clones `QueueEvent::queue_name` (`String`); keeping queue names short minimizes per-read allocation overhead.

## Verification

- `src/data.rs::tests::sequence_ids_are_strictly_increasing_and_nonzero`
- `src/data.rs::tests::shallow_ownership_isolates_envelope_while_sharing_arc_payload`
- `src/data.rs::tests::monotonic_expiration_checks_and_backdate`
- `tests/queue_core.rs::single_and_multi_chunk_batch_fifo_and_envelope_isolation`
- `tests/expiration_and_memory.rs::dynamic_payload_sizing_guards_and_memory_conservation`
