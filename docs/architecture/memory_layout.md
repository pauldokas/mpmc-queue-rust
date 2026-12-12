# Memory Layout & Chunked Storage

This guide illustrates how `mpmc-queue` lays out retained log data in memory using fixed-capacity `ChunkNode<T>` arrays, how `MemoryTracker` accounts for chunk and item bytes, and how tombstone detachment prevents memory retention by stale consumer cursors.

See also: [Architecture Overview](../ARCHITECTURE.md), [ADR 0002: Chunked List Data Structure](../adr/0002-chunked-list-data-structure.md), [ADR 0005: Memory Estimation Strategy](../adr/0005-memory-estimation-strategy.md).

---

## Structural Class Diagram

```mermaid
classDiagram
    class QueueCore~T~ {
        +u64 id
        +String name
        +CachePadded~L0Mutex~Vec~ChunkRemovalInfo~T~~~~ cleanup_publication_mutex
        +CachePadded~L1RwLock~QueueSpine~T~~~ spine
        +ConsumerManager~T~ consumer_manager
        +Arc~CachePadded~AtomicI64~~ total_items
        +CachePadded~AtomicU64~ reclamation_epoch
    }

    class QueueSpine~T~ {
        +ChunkedList~T~ data
        +Duration ttl
        +bool expiration_enabled
        +CapacityState capacity
    }

    class ChunkedList~T~ {
        -Option~Arc~ChunkNode~T~~~ head
        -Option~Arc~ChunkNode~T~~~ tail
        -usize chunk_count
        -Arc~CachePadded~AtomicI64~~ total_items
        -u64 base_offset
        -u64 next_offset
        -u64 clear_generation
        -HashMap~u64, Weak~ChunkNode~T~~~ chunk_map
        -HashSet~u64~ reclaimed_chunks
        -Arc~MemoryTracker~ memory_tracker
    }

    class ChunkNode~T~ {
        -u64 id
        -L5RwLock~Box~[Option~QueueData~T~~; 1000]~~ slots
        -CachePadded~AtomicUsize~ size
        -CachePadded~AtomicUsize~ head
        -ArcSwapOption~ChunkNode~T~~ next
        -CachePadded~AtomicBool~ reclaimed
    }

    class QueueData~T~ {
        +u64 id
        +T payload
        -QueueEvent enqueue_event
        -Instant created
        -i64 size
    }

    class MemoryTracker {
        -i64 max_memory
        -i64 chunk_overhead_bytes
        -CachePadded~AtomicI64~ current_memory
    }

    QueueCore~T~ *-- QueueSpine~T~ : L1 RwLock
    QueueSpine~T~ *-- ChunkedList~T~
    ChunkedList~T~ o-- MemoryTracker : Arc
    ChunkedList~T~ --> ChunkNode~T~ : head / tail (Arc)
    ChunkNode~T~ --> ChunkNode~T~ : next (ArcSwapOption)
    ChunkNode~T~ *-- QueueData~T~ : 1000 inline slots (L5 RwLock)
```

---

## Chunk Overhead and Memory Accounting Formula

Each `ChunkNode<T>` allocates its fixed 1,000-slot array directly on the heap via `alloc_empty_slots::<T>()` (`src/chunk.rs`), avoiding stack overflow for large `T` types and amortizing heap allocations to one chunk per 1,000 items.

`MemoryTracker` (`src/memory.rs`) computes total tracked bytes using:

```text
default_chunk_overhead_bytes::<T>() = size_of::<[Option<QueueData<T>>; CHUNK_SIZE]>() + 384
                                      (where CHUNK_SIZE = 1000)

item_bytes(data)                    = data.payload.payload_size_bytes()
                                      + size_of::<QueueData<T>>()
                                      + data.enqueue_event.queue_name.len()

total_tracked_bytes                 = sum(live item_bytes)
                                      + live_chunk_count * chunk_overhead_bytes
```

| Field / Component | Purpose | Cache-Line Isolation |
|---|---|---|
| `ChunkNode::slots` | `L5RwLock<Box<[Option<QueueData<T>>; 1000]>>` | Leaf lock; never acquires another lock |
| `ChunkNode::size` | High-water write index (`0..=1000`) | `CachePadded<AtomicUsize>` (64-byte aligned) |
| `ChunkNode::head` | Oldest unexpired slot index (`0..=size`) | `CachePadded<AtomicUsize>` (64-byte aligned) |
| `ChunkNode::next` | Lock-free forward link to next chunk | `ArcSwapOption<ChunkNode<T>>` |
| `ChunkNode::reclaimed` | Tombstone flag set on detachment/clear | `CachePadded<AtomicBool>` (64-byte aligned) |
| `MemoryTracker::current_memory` | Atomic CAS-managed byte budget | `CachePadded<AtomicI64>` (64-byte aligned) |

---

## Slot Layout & Tombstone Detachment Lifecycle

Within a live chunk, indices partition into three contiguous regions:

```text
Index:   0            head                  size               999
        +------------+---------------------+-------------------+
Slots:  |   None     |  Some(QueueData<T>) |       None        |
        | (expired)  |   (live retained)   |   (unwritten)     |
        +------------+---------------------+-------------------+
```

### Head-Before-Drop Clearing Invariant

When `ChunkNode::remove_expired_summary` (`src/chunk.rs`) expires slots `old_head..new_head` under `L5 (W)`:

1. It stores `self.head.store(new_head, Ordering::Release)` **first**.
2. Only **after** publishing the new `head` does it replace `slots[i] = None` for `old_head <= i < new_head`, dropping expired `QueueData<T>` values.

This guarantees that lock-free `has_backlog_from` checks and concurrent `L5 (R)` slot readers never observe `None` at an index `>= head` and `< size`.

### Chunk Detachment & Chain Severing

When all written slots in the head chunk expire (`new_head == size`) and either the chunk is full or has a successor (or the entire list becomes empty):

```mermaid
flowchart LR
    A["Chunk fully drained<br/>(head == size)"] --> B["Unlink from ChunkedList.head<br/>(under L1 W)"]
    B --> C["chunk.mark_reclaimed()<br/>reclaimed = true (Release)"]
    C --> D["chunk.set_next(None)<br/>sever downstream Arc chain"]
    D --> E["Insert id into reclaimed_chunks<br/>remove from chunk_map"]
    E --> F["memory_tracker.remove_chunk()<br/>release chunk_overhead_bytes"]
    F --> G["Any stale consumer holding Arc&lt;ChunkNode&gt;<br/>sees is_reclaimed() == true and heals to current head"]
```

Severing `chunk.next = None` is critical: even if an inactive consumer still holds an `Arc<ChunkNode<T>>` to a reclaimed chunk in its `L4` state, that single tombstone chunk cannot pin any downstream chunks in memory.

### Bounded Tombstone Registry Pruning

`ChunkedList::reclaimed_chunks` (`HashSet<u64>`) enables O(1) validation for tombstone lookups without unbounded growth:

- `RECLAIMED_DIRECT_PRUNE_LIMIT = 4`: When `reclaimed_chunks.len() > chunk_count + 4` (or during `clear()`), entries are pruned.
- `RECLAIMED_SHRINK_THRESHOLD = 4096`: After clearing or pruning large bursts, the set shrinks capacity to avoid retaining peak hash-table memory.

---

## Staged Batch Admission and Rollback

For `enqueue_batch*`, `ChunkedList::enqueue_batch_validated` (`src/chunk.rs`) stages newly allocated chunks before mutating `self.tail`:

1. Pre-lock sizing validates every item and computes total `dynamic_bytes`.
2. Under `L1 (W)`, `required_new_chunks_for_batch(count)` calculates exact new chunks needed.
3. `MemoryTracker::reserve(dynamic_bytes + new_chunks * chunk_overhead)` runs atomically.
4. If any pre-publication check fails, `MemoryTracker::rollback` restores the exact byte count and any staged `ChunkNode` is marked `reclaimed = true` with `next = None` so no partial batch or leaked budget is ever visible.

Verified by `tests/expiration_and_memory.rs::staged_batch_rejection_leaves_queue_and_memory_untouched` and `tests/expiration_and_memory.rs::two_phase_expiration_tombstone_healing_and_notifications`.
