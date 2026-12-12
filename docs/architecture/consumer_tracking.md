# Consumer & Group Tracking

`mpmc-queue` supports independent broadcast consumers and competing consumer groups concurrently over the same retained chunked log. This guide shows how cursors map onto chunks, how `ConsumerGroup` mirrors readiness down to members (`L3 -> L4`), how checkpoints validate against `clear_generation` and offsets, and how tombstones sever stale references.

See also: [Architecture Overview](../ARCHITECTURE.md), [Memory Layout](memory_layout.md), [ADR 0006: Consumer Registry Snapshots](../adr/0006-consumer-registry-snapshots.md).

---

## Cursor & Readiness Topology

```mermaid
graph TD
    subgraph RCU["ConsumerManager RCU Hot Path (src/consumer_manager.rs)"]
        RT["readiness_targets: ArcSwapOption&lt;Vec&lt;ReadinessTarget&gt;&gt;<br/>(None fast path when 0 consumers/groups)"]
    end

    subgraph Log["Retained ChunkedList&lt;T&gt; (L1)"]
        T["Tombstone Chunk #1<br/>reclaimed = true<br/>next = None (severed)"]
        C2["Live Chunk #2 (head)<br/>head = 42, size = 1000<br/>offsets 1042..2000"]
        C3["Live Chunk #3 (tail)<br/>head = 0, size = 350<br/>offsets 2000..2350"]
        C2 -->|"next (ArcSwapOption)"| C3
    end

    subgraph Broadcast["Independent Broadcast Consumers (L4)"]
        IC1["Consumer A (L4)<br/>cursor: (Chunk #2, idx 50)<br/>ReadinessAtomics (64-bit)<br/>DequeueRecord ring"]
        IC2["Consumer B (L4, stalled)<br/>cursor: (Tombstone #1, idx 10)<br/>heals to Chunk #2 head on read or Phase 2"]
    end

    subgraph Group["Competing Consumer Group (L3 -> L4)"]
        CG["ConsumerGroup 'workers' (L3)<br/>shared cursor: (Chunk #3, idx 120)<br/>Group ReadinessAtomics<br/>members: Vec&lt;Weak&lt;ConsumerInner&gt;&gt;"]
        M1["Member 1 (L4)<br/>delegates reads to L3<br/>mirrored ReadinessAtomics"]
        M2["Member 2 (L4)<br/>delegates reads to L3<br/>mirrored ReadinessAtomics"]
        CG -->|"L3 -> L4 mirror_readiness"| M1
        CG -->|"L3 -> L4 mirror_readiness"| M2
    end

    RT -->|"lock-free publish_backlog_gain()"| IC1
    RT -->|"lock-free publish_backlog_gain()"| IC2
    RT -->|"lock-free publish_backlog_gain()"| CG

    IC1 --> C2
    IC2 -.->|"Arc&lt;ChunkNode&gt; cannot pin #2 or #3"| T
    CG --> C3

    style T fill:#fee2e2,stroke:#b91c1c,stroke-dasharray: 5 5
    style C2 fill:#dcfce7,stroke:#15803d
    style C3 fill:#dcfce7,stroke:#15803d
    style CG fill:#e0e7ff,stroke:#4338ca
```

---

## Independent Broadcast vs. Competing Group Semantics

| Aspect | Independent `Consumer<T>` | Competing `ConsumerGroup<T>` |
|---|---|---|
| Registration | `queue.try_add_consumer()` (`L0 -> L1 (R) -> L2 (W)`) | `queue.try_add_consumer_group(name)` + `group.add_consumer()` (`L0 -> L2 (W) -> L3`) |
| Initial cursor | Current `head` chunk at index `0` (oldest retained item) | Shared group cursor at current `head` chunk index `0`; members join existing group position |
| Delivery guarantee | Every independent consumer receives every retained item in FIFO order | Each retained item is delivered to **at most one** member of the group |
| Readiness publication | Producer updates `ConsumerInner::readiness_atomics` directly (lock-free CAS unless `FLAG_HAS_WAITERS`) | Producer calls `ConsumerGroupInner::publish_backlog_gain()`, which updates group atomics and mirrors to members (`L3 -> L4`) |
| Filter reads (`read_where*`) | Supported; predicate executes with zero locks held | Rejected with `QueueError::InvalidPosition` so one member cannot skip items for peers |
| Checkpoints (`cursor()` / `restore_cursor()`) | Supported with strict 5-way validation | Rejected with `QueueError::InvalidPosition` |
| Group auto-close on idle eviction | N/A | `clean_inactive_consumers` closes any group whose member count drops to zero |

---

## Packed 64-Bit Readiness Atomics & Dekker Protocol

Every `ConsumerInner` and `ConsumerGroupInner` owns a `CachePadded<AtomicU64>` (`ReadinessAtomics` in `src/readiness.rs`):

```text
Bit 63                                                        Bit 3  Bit 2          Bit 1           Bit 0
+-------------------------------------------------------------+------+--------------+---------------+--------------+
|                 61-bit monotonic gain_seq                   | ...  | FLAG_TERMINAL| FLAG_HAS_WAITERS| FLAG_READABLE|
+-------------------------------------------------------------+------+--------------+---------------+--------------+
```

Two distinct waiter generations are tracked under the owner lock (`L3` or `L4`) in `ReadinessState`:

1. **`obs_gen` (observational)**: Returned by `Consumer::ready() -> ReadySignal`. Watching `ready()` never disrupts blocking `read*` waiters, and closing `obs_gen` fires on backlog gain or terminal state (`tests/consumers_and_groups.rs::readiness_observational_isolation_and_batch_contracts`).
2. **`elig_gen` (eligibility)**: Used internally by blocking `read()` / `read_with_context()` / `read_batch*()` / `read_where*()`.

### Dekker Clear-Then-Recheck (Preventing Missed Wakeups)

When a consumer reaches the tail of the log (`AtTail`), it must clear `FLAG_READABLE` without racing against a concurrent producer appending an item:

1. **Producer side** (`QueueInner::try_enqueue*` -> `ReadinessAtomics::try_publish_backlog_gain_lock_free`):
   - Publishes new `chunk.size` (`Release`) under `L1 (W)` and drops `L1`.
   - Executes `fence(Ordering::SeqCst)` and atomically sets `FLAG_READABLE` + increments `gain_seq` via CAS.
   - Only acquires `L4` (or `L3 -> L4` for groups) if `FLAG_HAS_WAITERS` was set on the winning CAS.
2. **Consumer side** (`ConsumerInner::reconcile_empty_readiness` under `L4`):
   - Clears `FLAG_READABLE` (`AcqRel`).
   - Executes `ReadinessAtomics::dekker_fence()` (`fence(Ordering::SeqCst)`).
   - Calls lock-free `core.has_data_from(chunk, index)` (reading `chunk.size` and `chunk.next` with `Acquire`).
   - If data appeared in the race window, immediately republishes `FLAG_READABLE` and wakes waiters.

### Group Readiness Mirroring (`L3 -> L4`)

When a competing group transitions between readable/empty or closes, `ConsumerGroupInner` mirrors the transition to every live member (`Weak::upgrade`) while holding `L3`, acquiring each member's `L4` briefly (`L3 -> L4` obeys ADR 0003). This ensures both `group.try_read()` / member `read_with_context()` and member `ready()` observe consistent wakeups without ever taking `L4 -> L3`.

---

## Checkpoint Validation (`ConsumerCursor`)

`Consumer::cursor()` captures an opaque value struct under `L1 (R) -> L2 (R) -> L4`:

```rust
pub struct ConsumerCursor {
    queue_id: u64,          // Per-process monotonic QueueCore::id
    consumer_id: Uuid,      // Owning independent consumer UUID
    offset: u64,            // Absolute retained stream offset
    clear_generation: u64,  // ChunkedList::clear_generation at capture time
    issued: bool,           // Guards against unissued/default values
}
```

`Consumer::restore_cursor(&cursor)` validates all 5 invariants under `L1 (R) -> L2 (R) -> L4` before repositioning:

1. **Consumer kind & ownership**: Rejects group members (`InvalidPosition`) and closed/unregistered consumers (`QueueClosed`).
2. **Issuance & identity**: Verifies `cursor.issued`, `cursor.queue_id == core.id`, and `cursor.consumer_id == self.uuid`.
3. **Clear epoch**: Verifies `cursor.clear_generation == spine.data.clear_generation()`; any intervening `ChunkedList::clear()` invalidates older checkpoints.
4. **Retained window bounds**: Verifies `base_offset <= cursor.offset <= next_offset`; offsets expired past `base_offset` or beyond `next_offset` return `QueueError::InvalidPosition`.
5. **Reconciliation**: Maps `offset` via `ChunkedList::position_at_offset`, updates `state.chunk`, `state.index_in_chunk`, and `last_applied_epoch`, and publishes accurate `has_backlog` readiness.

Verified by `tests/consumers_and_groups.rs::cursor_checkpoints_replay_and_validation`.
