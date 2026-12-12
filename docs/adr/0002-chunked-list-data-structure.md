# ADR 0002: Chunked List Data Structure

- **Status**: Accepted
- **Date**: 2026-04-07
- **Deciders**: Maintainers

## Context

An in-memory retained-log MPMC queue must simultaneously satisfy four competing storage requirements:

1. **O(1) amortized producer append** without relocating existing items (which would invalidate concurrent consumer cursors).
2. **Stable consumer cursors** across many independent broadcast consumers and competing groups reading at different positions in the log.
3. **Efficient head-side TTL expiration** that drops expired payloads promptly and reclaims backing storage without shifting remaining elements.
4. **High CPU cache locality and low allocator pressure** under multi-million-op/sec throughput in `#![forbid(unsafe_code)]` Rust.

### Alternatives Considered

- **`VecDeque<QueueData<T>>`**: Resizing reallocates and moves the backing buffer, invalidating direct cursor references and requiring index rebasing; shrinking after bursts is coarse-grained.
- **Per-item linked list (`LinkedList` / `Arc<Node<T>>` per item)**: Allocates one heap block per item, destroys spatial cache locality, and creates heavy `Arc` atomic traffic during traversal and expiration.
- **Fixed ring buffer**: Cannot grow dynamically up to `max_memory` without pre-allocating maximum capacity, and overwriting head slots races with stalled consumers.

## Decision

Implement `ChunkedList<T>` (`src/chunk.rs`) as a singly linked chain of fixed-capacity `ChunkNode<T>` blocks (`CHUNK_SIZE = 1000`):

```rust
pub struct ChunkNode<T> {
    id: u64,
    slots: L5RwLock<Box<[Option<QueueData<T>>; CHUNK_SIZE]>>,
    size: CachePadded<AtomicUsize>,
    head: CachePadded<AtomicUsize>,
    next: ArcSwapOption<ChunkNode<T>>,
    reclaimed: CachePadded<AtomicBool>,
}
```

### Key Design Rules

1. **Heap-boxed fixed slot array (`alloc_empty_slots`)**: Allocate `Vec::with_capacity(CHUNK_SIZE)` -> `Box<[Option<QueueData<T>>; CHUNK_SIZE]>` directly on the heap so large `T` payloads never overflow thread stacks, while amortizing allocations to 1 per 1,000 items.
2. **Cache-line isolation**: Wrap `size`, `head`, and `reclaimed` in `CachePadded<T>` (`#[repr(align(64))]`) so producer writes to `size`, expiration updates to `head`, and reader probes never false-share cache lines.
3. **Atomic `head`-before-drop expiration (`ChunkNode::remove_expired_summary`)**: Under `L5 (W)`, advance `chunk.head.store(new_head, Ordering::Release)` **before** setting `slots[old_head..new_head] = None`. Lock-free `has_backlog_from` and concurrent `L5 (R)` slot readers therefore never observe `None` at a live slot index.
4. **Tombstone detachment & chain severing**: When a chunk is fully drained (`head == size`) or cleared via `ChunkedList::clear()`:
   - Unlink the chunk from `ChunkedList::head` under `L1 (W)`.
   - Set `chunk.mark_reclaimed()` (`Release`) and **`chunk.set_next(None)`**.
   - Record the chunk `id` in `reclaimed_chunks` (pruned via `RECLAIMED_DIRECT_PRUNE_LIMIT = 4` and shrunk above `RECLAIMED_SHRINK_THRESHOLD = 4096`) and remove it from `chunk_map`.
   - Severing `next = None` guarantees that a slow consumer holding `Arc<ChunkNode<T>>` to a reclaimed chunk can pin at most that single empty shell, never downstream live chunks.
5. **Absolute monotonic stream offsets & `clear_generation`**: `ChunkedList<T>` maintains `base_offset`, `next_offset`, and `clear_generation` so `ConsumerCursor` checkpoints remain pure scalar values with zero chunk `Arc` references.
6. **Staged atomic batch admission**: `ChunkedList::enqueue_batch_validated` pre-builds any newly required chunks off-list and rolls back `MemoryTracker` reservations (marking staged chunks reclaimed with `next = None`) if any pre-publication step fails.

## Consequences

### Positive

- **1,000x fewer heap allocations** than per-item nodes, with contiguous slot scanning for batch reads and TTL sweeps.
- **Bounded memory retention**: Detached chunks drop expired payloads immediately and sever `next` chains, preventing memory leaks from stalled consumers.
- **Lock-free backlog probing**: `has_backlog_from` reads `chunk.size`, `chunk.reclaimed`, and `chunk.next` via atomics/`ArcSwapOption` without acquiring `L1` or `L5`.

### Negative / Trade-Offs

- **Fixed per-chunk baseline footprint**: Even a queue with 1 item allocates one 1,000-slot `ChunkNode<T>` (`size_of::<[Option<QueueData<T>>; 1000]>() + 384` bytes tracked in `MemoryTracker`).
- **Chunk-level offset walks**: `position_at_offset` and `count_items_from` walk chunk links in O(chunks), which is fast for typical retained windows (tens to thousands of chunks) but not O(1) for millions of chunks.

## Verification

- Visual diagram: [Memory Layout & Chunked Storage](../architecture/memory_layout.md).
- Tests:
  - `tests/expiration_and_memory.rs::chunked_list_standalone_enqueue_and_enqueue_batch`
  - `tests/expiration_and_memory.rs::staged_batch_rejection_leaves_queue_and_memory_untouched`
  - `tests/expiration_and_memory.rs::two_phase_expiration_tombstone_healing_and_notifications`
  - `tests/queue_core.rs::single_and_multi_chunk_batch_fifo_and_envelope_isolation`
  - Unit tests in `src/chunk.rs`.
