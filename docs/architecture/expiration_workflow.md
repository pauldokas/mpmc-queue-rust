# Two-Phase Expiration Workflow

`mpmc-queue` separates structural TTL reclamation from consumer cursor healing into two strict phases serialized by `L0` (`QueueCore::cleanup_publication_mutex`). This design keeps `L1` (`QueueCore::spine`) hold times short, prevents lock-order inversions between `L1` and `L2`/`L3`/`L4`, and avoids steady-state heap allocations by reusing the scratch buffer owned by `L0`.

See also: [Architecture Overview](../ARCHITECTURE.md), [Lock Hierarchy](lock_hierarchy.md), [ADR 0003: Concurrency and Lock Hierarchy](../adr/0003-concurrency-and-lock-hierarchy.md).

---

## Sequence Diagram: Phase 1 and Phase 2

```mermaid
sequenceDiagram
    autonumber
    participant Caller as Expiration Worker / force_expiration()
    participant L0 as QueueCore::cleanup_publication_mutex (L0)
    participant L1 as QueueCore::spine (L1 W)
    participant L5 as ChunkNode::slots (L5 W)
    participant MT as MemoryTracker (Atomic)
    participant L2 as ConsumerManager::registry (L2 R)
    participant Target as Consumer (L4) / ConsumerGroup (L3 -> L4)

    Note over Caller: Pre-check: if shutdown_initiated -> return 0

    Caller->>L0: lock() -> mut removal_buf: Vec<ChunkRemovalInfo<T>>
    Note over Caller: Post-L0 re-check: if shutdown_initiated || closed -> return 0
    Note over Caller: removal_buf.clear() (reuses capacity; 0 steady-state allocs)

    rect rgb(235, 245, 255)
        Note over Caller,MT: Phase 1 — Structural Reclamation (L0 -> L1 W -> L5 W)
        Caller->>L1: spine.write()
        Caller->>L1: spine.data.remove_expired_summary_into(ttl, now, &mut removal_buf)
        loop From head chunk forward while oldest slot is expired
            L1->>L5: chunk.remove_expired_summary(ttl, now) [L5 W]
            Note over L5: 1. chunk.head.store(new_head, Release)<br/>2. Clear slots[old_head..new_head] = None
            L5-->>L1: ChunkExpiredSummary { removed, removed_bytes, old_head, new_head, is_empty }
            alt Chunk fully drained
                L1->>L1: Unlink head, chunk.mark_reclaimed(), chunk.set_next(None)
                L1->>MT: release_bytes(removed_bytes) + remove_chunk()
            else Partial expiration in chunk
                L1->>MT: release_bytes(removed_bytes)
            end
            L1->>L1: Push ChunkRemovalInfo into removal_buf
        end
        alt total_removed > 0
            Caller->>L1: epoch = core.reclamation_epoch.fetch_add(1, AcqRel) + 1
            Caller->>L1: spine.capacity.rotate() (wake blocked producers)
            Caller->>L1: new_first = spine.data.first_chunk()
        end
        Caller-->>L1: drop(spine)  [L1 RELEASED BEFORE PHASE 2]
    end

    rect rgb(240, 252, 240)
        Note over Caller,Target: Phase 2 — Epoch-Fenced Consumer Fan-Out (L0 -> L2 R, then L3 / L4)
        Note over Caller: assert_lock_held(L0), assert_lock_not_held(L1)
        Caller->>L2: registry.read() -> snapshot independent consumers + groups
        Caller-->>L2: drop(reg)
        loop For each target in snapshot
            Caller->>Target: target.on_items_expired(&ExpirationPublication { epoch, expired_count, removal_info, new_first_chunk })
            Note over Target: Acquire L4 (or L3):<br/>if epoch <= last_applied_epoch -> ignore stale wave<br/>else update cursor if chunk reclaimed or idx < new_head<br/>preserve forward progress on live chunks<br/>Dekker clear-then-recheck readiness<br/>non-blocking try_send expiration notification
        end
    end

    Caller-->>L0: drop(removal_buf)  [L0 RELEASED]
    Note over Caller: Outside all locks: metrics.record_expired(total_removed)
```

---

## Key Correctness Guarantees

### 1. Shutdown Fencing (`force_expiration` Race Prevention)

`QueueInner::run_expiration_wave` (`src/queue.rs`) checks `core.is_shutdown_initiated() || core.is_closed()` both **before** acquiring `L0` and again **after** acquiring `L0`. Because `QueueInner::finish_shutdown` sets `shutdown_initiated = true` and acquires `L0` to drain the queue and close all consumers, any concurrent `force_expiration()` call that arrives after shutdown begins cleanly returns `0` without racing with teardown.

### 2. Zero Lock Nesting Between `L1` and `L2`/`L3`/`L4` During Expiration

Phase 1 releases `L1` before Phase 2 touches `L2`, `L3`, or `L4`. Consequently:

- Producers and fast-path readers can immediately resume acquiring `L1` while Phase 2 notifies hundreds of consumers.
- Phase 2 satisfies ADR 0003's phase-separation invariant (`assert_lock_held(L0)` and `assert_lock_not_held(L1)` inside `QueueCore::publish_expiration_under_l0`).

### 3. Epoch Fencing Prevents Stale Wave Regressions

Consumers and consumer groups can concurrently heal themselves onto the live `head` chunk during `try_read_raw` (recording the current `reclamation_epoch` into `last_applied_epoch`) while Phase 2 of an earlier wave is in flight.

When Phase 2 delivers `ExpirationPublication { epoch, .. }` under `L3` or `L4`:

- If `pub_.epoch <= state.last_applied_epoch`, the wave is strictly older than or equal to state already observed by the consumer and is ignored.
- If the consumer's cursor chunk is still live (not reclaimed) and its `index_in_chunk >= info.new_head`, forward read progress is preserved untouched.
- Only if the consumer's chunk was reclaimed (or `index_in_chunk < info.new_head` on a partially expired chunk) does the cursor jump to `new_first_chunk` index `0` (or `info.new_head`).

### 4. Non-Blocking Expiration Notifications

Each consumer exposes a bounded `notification_channel()` (`NOTIFICATION_CHANNEL_CAPACITY = 100`, `src/readiness.rs`). During Phase 2, `try_send` inserts an `ExpirationNotification` only if capacity remains; if a slow consumer is not draining its notification channel, excess notifications are dropped rather than stalling the expiration worker or holding `L0`/`L4`.

### 5. Reusable Scratch Buffer Under `L0`

`QueueCore::cleanup_publication_mutex` wraps `L0Mutex<Vec<ChunkRemovalInfo<T>>>` directly. Every wave clears and reuses this `Vec` in place, and drops its `ChunkRemovalInfo` entries before releasing `L0`, keeping steady-state per-wave heap allocations at zero.

### 6. Background Worker Cadence and Inactive Consumer Eviction

The background worker thread (`QueueInner::expiration_worker_loop` in `src/queue.rs`) wakes on `expiration_check_interval` (default 30s) or on explicit wakeups from `enable_expiration`, `set_ttl`, or `close`:

1. If `expiration_enabled && ttl > Duration::ZERO`, runs `run_expiration_wave(ttl)`.
2. If `consumer_eviction_timeout > Duration::ZERO`, invokes `core.clean_inactive_consumers(timeout)` (`L0 -> L2 (W) -> L3 -> L4`, never acquiring `L1`), evicting stale consumers and closing any groups left with zero members.

Verified by `tests/expiration_and_memory.rs::two_phase_expiration_tombstone_healing_and_notifications`, `tests/expiration_and_memory.rs::inactive_consumer_eviction_closes_empty_groups`, and `tests/concurrency_stress.rs::concurrent_expiration_churn_metrics_and_close_race`.
