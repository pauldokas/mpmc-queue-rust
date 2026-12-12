# Lock Hierarchy & Deadlock Prevention

`mpmc-queue` enforces a single, strict, top-down lock partial order across every mutex and `RwLock` in the crate (`src/sync_order.rs`). Combined with snapshot-before-read, non-widening removal, and zero-lock callback/wait discipline, this makes deadlocks structurally impossible.

See also: [Architecture Overview](../ARCHITECTURE.md), [ADR 0003: Concurrency and Lock Hierarchy](../adr/0003-concurrency-and-lock-hierarchy.md), [Internals](../INTERNALS.md).

---

## Lock Partial Order Graph

```mermaid
graph TD
    subgraph Core["Strict Top-Down Core Hierarchy (src/sync_order.rs)"]
        L0["<b>L0: L0CleanupPublication (rank 0)</b><br/>QueueCore::cleanup_publication_mutex (L0Mutex)<br/>Registration, removal, eviction, shutdown, expiration"]
        L1["<b>L1: L1QueueSpine (rank 1)</b><br/>QueueCore::spine (L1RwLock)<br/>ChunkedList links, TTL flags, CapacityState"]
        L2["<b>L2: L2ConsumerManager (rank 2)</b><br/>ConsumerManager::registry (L2RwLock)<br/>Authoritative consumers, groups, RCU snapshot publish"]
        L3["<b>L3: L3ConsumerGroup (rank 3)</b><br/>ConsumerGroupInner::state (L3Mutex)<br/>Shared group cursor, Weak member list, group readiness"]
        L4["<b>L4: L4Consumer (rank 4)</b><br/>ConsumerInner::state (L4Mutex)<br/>Independent cursor, dequeue history, consumer readiness"]
        L5["<b>L5: L5ChunkNode (rank 5, Leaf)</b><br/>ChunkNode::slots (L5RwLock)<br/>1,000-slot inline array"]

        L0 -->|"Registration, Phase 1 Exp, Shutdown"| L1
        L1 -->|"Registration, Checkpoints"| L2
        L1 -->|"Enqueue, Read Probe, Phase 1 Exp"| L5
        L2 -->|"Group Member Add/Remove/Close"| L3
        L2 -->|"Remove/Evict/Close/Checkpoints"| L4
        L3 -->|"Mirror Readiness / Close Members"| L4
        L0 -.->|"Non-Widening Removal, Eviction, Phase 2 Exp<br/>(NEVER acquires L1)"| L2
    end

    subgraph Orthogonal["Standalone Orthogonal Leaf"]
        ML["<b>MetricsLeaf (rank 100)</b><br/>Metrics::reset_lock (MetricsMutex)<br/>Serializes Metrics::reset() window swap ONLY"]
    end

    L0 -. "FORBIDDEN" .-x ML
    ML -. "FORBIDDEN" .-x L0

    style L0 fill:#fde8e8,stroke:#b91c1c,stroke-width:2px
    style L1 fill:#fef3c7,stroke:#b45309,stroke-width:2px
    style L2 fill:#e0f2fe,stroke:#0369a1,stroke-width:2px
    style L3 fill:#e0e7ff,stroke:#4338ca,stroke-width:2px
    style L4 fill:#dcfce7,stroke:#15803d,stroke-width:2px
    style L5 fill:#f3e8ff,stroke:#7e22ce,stroke-width:2px
    style ML fill:#f1f5f9,stroke:#334155,stroke-width:2px,stroke-dasharray: 5 5
```

---

## Core Concurrency Rules

### 1. Strict Monotonic Rank Order (`next.rank() > top.rank()`)

Every lock acquisition inside `src/` passes through typed wrappers (`L0Mutex`, `L1RwLock`, `L2RwLock`, `L3Mutex`, `L4Mutex`, `L5RwLock`, `MetricsMutex`). Re-entering the same lock level (e.g., acquiring `L4` while holding `L4`) or acquiring a lower rank (e.g., `L1` while holding `L3` or `L4`) is illegal.

### 2. Orthogonal `MetricsLeaf` Isolation

`MetricsLeaf` (`Metrics::reset_lock`) is completely disjoint from `L0`–`L5`:

- Acquiring `MetricsLeaf` while holding **any** `L0`–`L5` lock is forbidden.
- Acquiring **any** `L0`–`L5` lock while holding `MetricsLeaf` is forbidden.
- `Metrics::snapshot()` never acquires `MetricsLeaf` (it loads `ArcSwap<MetricsWindow>` lock-free) and invokes `Queue::get_queue_stats()` with zero locks held.

### 3. Non-Widening Removal & Eviction (`L0 -> L2` Without `L1`)

`remove_consumer`, `remove_consumer_group`, `close_consumer_group`, and `clean_inactive_consumers` (`src/consumer_manager.rs`) acquire `L0 -> L2 (W) -> L3 / L4` and **explicitly assert `assert_lock_not_held(LockLevel::L1QueueSpine)`**. Because they never contend with `L1`, consumer churn and idle eviction cannot stall concurrent producers or readers.

### 4. Snapshot-Before-Read Protocol

Because `L1` ranks above `L3` and `L4`, a consumer **cannot** hold `L4` (or `L3`) while reading from `QueueCore::spine` (`L1`). Instead, `ConsumerInner::try_read_raw` and `ConsumerGroupInner::try_read_shared_for_member` use a lock-free retry loop:

```mermaid
sequenceDiagram
    participant C as Consumer Thread
    participant L4 as ConsumerInner::state (L4)
    participant L1 as QueueCore::spine (L1 R)
    participant L5 as ChunkNode::slots (L5 R)

    C->>L4: lock() -> snapshot (chunk, index_in_chunk)
    C-->>L4: drop(state)  [0 locks held]

    C->>L1: spine.read()
    alt chunk.is_reclaimed()
        Note over L1: Capture live head + reclamation_epoch
    else chunk is live
        L1->>L5: chunk.get_slot_value(index) [L5 R]
        L5-->>L1: Value-clone QueueData<T>
    end
    C-->>L1: drop(spine)  [0 locks held]

    C->>L4: lock() -> verify cursor unchanged & !closed
    alt Cursor still matches snapshot
        Note over L4: Advance (chunk, index), record DequeueRecord,<br/>recompute readiness if at tail
    else Cursor moved concurrently (expiration / restore_cursor / peer)
        Note over L4: Retry loop from Step 1
    end
    C-->>L4: drop(state)
```

### 5. Zero Locks Across Blocking Waits and Callbacks

`assert_no_locks_held(context)` is enforced before every:

- `Condvar` / `CancelContext` wait (`CapacityState`, `ReadySignal`, `DoneHandle`, `RendezvousSlot`),
- `PayloadSize::payload_size_bytes()` and `Sizeable::size()` invocation,
- `read_where*` / `try_read_where` user filter predicate,
- `ChunkedList::iterate_from` user callback,
- `Metrics` recording and `Queue::get_queue_stats()` observation hook.

---

## Runtime Verification (`--features lock-check`)

Under `cfg(any(test, debug_assertions, feature = "lock-check"))`, `src/sync_order.rs` maintains a thread-local lock stack (`HELD_LOCKS: RefCell<Vec<LockLevel>>`):

- Every lock acquisition calls `validate_acquire(level)` **before** blocking on the underlying `std::sync` lock and pushes a RAII `LockToken` popped on guard `Drop`.
- Any rank violation, same-level re-entry, leaf violation, or `MetricsLeaf` crossing immediately panics with the exact thread-local lock stack.
- In standard release builds (without `--features lock-check`), the wrappers compile down to zero-overhead `std::sync::{Mutex, RwLock}` with no thread-local access.

Verify lock ordering in optimized release builds:

```bash
cargo test --release --features lock-check
```

Static compliance (`#![forbid(unsafe_code)]` and banning raw `std::sync::{Mutex, RwLock}` in core lock modules) is enforced by `tests/lock_order_audit.rs::static_audit_forbids_unsafe_and_raw_core_locks` and `tests/lock_order_audit.rs::runtime_callbacks_and_metrics_execute_with_zero_locks_held`.
