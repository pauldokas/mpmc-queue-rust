# ADR 0003: Concurrency and Lock Hierarchy

- **Status**: Accepted
- **Date**: 2026-04-07
- **Deciders**: Maintainers

## Context

`mpmc-queue` coordinates concurrent producers, independent broadcast consumers, competing consumer groups, background TTL expiration, idle-consumer eviction, checkpoints, live stats, metrics resets, and linearized shutdown across OS threads. Without a single global lock discipline, common interactions — such as a consumer holding its cursor lock while reading the queue spine, an expiration sweep notifying consumers while holding the spine write lock, or `Metrics::reset()` calling back into `Queue::get_queue_stats()` — create classic AB/BA deadlocks.

## Decision

We enforce a strict, globally validated six-tier core lock hierarchy (`L0`–`L5`) plus one standalone orthogonal leaf (`MetricsLeaf`) implemented via typed wrappers in `src/sync_order.rs`.

### 1. Strict Partial Order

```text
L0CleanupPublication (rank 0) : QueueCore::cleanup_publication_mutex (L0Mutex<Vec<ChunkRemovalInfo<T>>>)
  -> L1QueueSpine (rank 1)    : QueueCore::spine                     (L1RwLock<QueueSpine<T>>)
    -> L2ConsumerManager (2)  : ConsumerManager::registry            (L2RwLock<RegistryState<T>>)
      -> L3ConsumerGroup (3)  : ConsumerGroupInner::state            (L3Mutex<GroupState<T>>)
        -> L4Consumer (4)     : ConsumerInner::state                 (L4Mutex<ConsumerState<T>>)
          -> L5ChunkNode (5)  : ChunkNode::slots                     (L5RwLock<Box<[Option<QueueData<T>>; 1000]>>, LEAF)

Standalone Orthogonal Leaf:
MetricsLeaf (rank 100)        : Metrics::reset_lock                  (MetricsMutex<()>)
```

Rules enforced by `src/sync_order.rs`:

1. **Strictly increasing rank**: Acquiring lock `B` while holding `A` requires `B.rank() > A.rank()`. Same-rank re-entry (e.g., `L4 -> L4`) is forbidden.
2. **Leaf locks never nest**: Nothing may be acquired while holding `L5ChunkNode` or `MetricsLeaf`.
3. **Orthogonal `MetricsLeaf`**: `MetricsLeaf` may never be acquired while holding any `L0`–`L5` lock, and no `L0`–`L5` lock may be acquired while holding `MetricsLeaf`.

### 2. Phase-Separated Boundary Rules

- **Non-widening removal & eviction**: `remove_consumer`, `remove_consumer_group`, `close_consumer_group`, and `clean_inactive_consumers` acquire `L0 -> L2 (W) (-> L3 / L4)` and **never** acquire `L1` (guarded by `assert_lock_not_held(LockLevel::L1QueueSpine)`).
- **Two-phase expiration**: Phase 1 (`L0 -> L1 (W) -> L5 (W)`) reclaims expired slots/chunks, increments `reclamation_epoch`, rotates `CapacityState`, and **drops `L1`** before Phase 2 (`L0 -> L2 (R)`, drop `L2`, then `L3` / `L4`).
- **Two-phase shutdown**: `QueueInner::finish_shutdown` joins the expiration thread with **zero locks held**, acquires `L0 -> L1 (W)` to clear `spine.data` and rotate `spine.capacity`, **drops `L1`**, and invokes `close_all_consumers_under_l0()` (`L0 -> L2 (W) -> L3 -> L4`).
- **Snapshot-before-read**: Consumers and groups snapshot cursor state under `L4` / `L3`, **drop the guard**, read/value-clone from `L1 (R) -> L5 (R)`, **drop `L1`**, and re-acquire `L4` / `L3` to verify cursor identity and commit progress.
- **Post-`L1` readiness publication**: Enqueue paths (`try_enqueue_raw`, `try_enqueue_batch_raw`) **drop `L1`** before calling `core.notify_consumers_of_new_data()` so `L4` or `L3 -> L4` waiter wakeups never nest under `L1`.
- **Zero locks across blocking waits or callbacks**: `assert_no_locks_held` guards every `Condvar` wait (`CapacityState`, `ReadySignal`, `DoneHandle`, `RendezvousSlot`), every `PayloadSize` / `Sizeable::size()` call, every `read_where*` predicate, every `ChunkedList::iterate_from` callback, and every `Metrics` / `Queue::get_queue_stats()` call.

### 3. Nested Lock Site Inventory

Every nested lock acquisition path across `src/*.rs` is accounted for below:

| File | Symbol / Entry Point | Lock Acquisition Chain | Justification |
|---|---|---|---|
| `src/queue.rs` | `QueueInner::try_enqueue_raw` | `L1 (W)` -> `L5 (W)` (`ChunkNode::append_one`) | Appends one validated item to tail chunk; drops `L1` before lock-free RCU readiness notification |
| `src/queue.rs` | `QueueInner::try_enqueue_batch_raw` | `L1 (W)` -> `L5 (W)` (`ChunkNode::append_items`) | Atomically appends batch across 1+ chunks; drops `L1` before RCU readiness notification |
| `src/queue.rs` | `QueueInner::run_expiration_wave` (Phase 1) | `L0` -> `L1 (W)` -> `L5 (W)` (`ChunkNode::remove_expired_summary`) | Reclaims expired slots/chunks into reusable `L0` scratch buffer, rotates `CapacityState`, drops `L1` |
| `src/queue.rs` | `QueueInner::run_expiration_wave` (Phase 2) | `L0` -> `L2 (R)` (dropped), then `L0` -> `L3` (-> `L4`) or `L0` -> `L4` | Epoch-fenced cursor healing and notification fan-out outside `L1` |
| `src/queue.rs` | `QueueInner::finish_shutdown` | `L0` -> `L1 (W)` (dropped), then `L0` -> `L2 (W)` -> `L3` -> `L4` | Clears spine & rotates capacity, then closes all groups and consumers |
| `src/queue.rs` | `Queue::backdate_all_items` (`#[cfg(test)]`) | `L1 (W)` -> `L5 (W)` (`ChunkNode::backdate_slots`) | Deterministic test helper adjusting item creation timestamps |
| `src/consumer_manager.rs` | `QueueCore::add_consumer` | `L0` -> `L1 (R)` -> `L2 (W)` | Linearizes initial cursor + `reclamation_epoch` snapshot with consumer registration |
| `src/consumer_manager.rs` | `QueueCore::add_consumer_group` | `L0` -> `L1 (R)` -> `L2 (W)` | Linearizes initial shared cursor + `reclamation_epoch` with group registration |
| `src/consumer_manager.rs` | `QueueCore::add_group_member` | `L0` -> `L2 (W)` -> `L3` | Attaches member to existing identity-verified group without needing `L1` |
| `src/consumer_manager.rs` | `QueueCore::remove_consumer` | `L0` -> `L2 (W)` -> `L3` (if grouped), then `L0` -> `L2 (W)` -> `L4` | Non-widening consumer removal (`L1` asserted not held) |
| `src/consumer_manager.rs` | `QueueCore::remove_consumer_group` / `close_consumer_group` | `L0` -> `L2 (W)` -> `L3` -> `L4` | Non-widening group teardown (`L1` asserted not held) |
| `src/consumer_manager.rs` | `QueueCore::clean_inactive_consumers` | `L0` -> `L2 (W)` -> `L4` / `L3` -> `L4` | Non-widening idle eviction and empty-group closure (`L1` asserted not held) |
| `src/consumer_manager.rs` | `ConsumerManager::close_all_under_l0` | `L0` -> `L2 (W)` -> `L3` -> `L4` | Shutdown closure of all registered groups and consumers |
| `src/consumer_group.rs` | `ConsumerGroupInner::publish_backlog_gain` | `L3` -> `L4` (`mirror_members_locked`) | Mirrors group readable transition to live member `ReadinessAtomics` and waiters |
| `src/consumer_group.rs` | `ConsumerGroupInner::try_read_shared_for_member` (probe) | `L1 (R)` -> `L5 (R)` (`ChunkNode::get_slot_value`) | Snapshot-before-read slot probe (`L3` dropped before acquiring `L1`) |
| `src/consumer_group.rs` | `ConsumerGroupInner::try_read_shared_for_member` (commit) | `L3` -> `L4` (`mirror_members_locked` / `record_member_dequeue`) | Mirrors empty transition and records member dequeue history strictly top-down |
| `src/consumer_group.rs` | `ConsumerGroupInner::on_items_expired` | `L0` (held by caller) -> `L3` -> `L4` (`mirror_members_locked`, notifications) | Epoch-fenced group expiration update + member notification fan-out |
| `src/consumer_group.rs` | `ConsumerGroupInner::close_local` | `L3` (returns `Vec<Arc<ConsumerInner>>`, caller closes `L4` after `L3` or under `L2`) | Marks group terminal and detaches member list |
| `src/consumer.rs` | `ConsumerInner::try_read_raw` (probe) | `L1 (R)` -> `L5 (R)` (`ChunkNode::get_slot_value`) | Snapshot-before-read slot probe (`L4` dropped before acquiring `L1`) |
| `src/consumer.rs` | `ConsumerInner::cursor` | `L1 (R)` -> `L2 (R)` (`owns_independent_consumer`) -> `L4` | Captures consistent `(offset, clear_generation)` for verified live independent consumer |
| `src/consumer.rs` | `ConsumerInner::restore_cursor` | `L1 (R)` -> `L2 (R)` (`owns_independent_consumer`) -> `L4` | Validates ownership, `clear_generation`, and `[base..=next]` before repositioning cursor |
| `src/metrics.rs` | `Metrics::reset` | `MetricsLeaf` only (strict leaf) | Swaps `ArcSwap<MetricsWindow>`; never calls `Queue::get_queue_stats()` or any `L0`–`L5` lock |

*Note*: Standalone single-level acquisitions (e.g., `Queue::set_ttl` taking `L1 (W)`, `ChunkedList::count_items_from` taking `L1 (R)`, `ConsumerInner::dequeue_history` taking `L4`, `ChunkNode::get_slot_value` taking `L5 (R)`) never nest and trivially obey the hierarchy. Internal `Condvar` helper mutexes in `src/readiness.rs` and `src/consumer.rs` (`RendezvousSlot`) are strictly leaf locks acquired only with zero `L0`–`L5` locks held.

### 4. Runtime Enforcement (`--features lock-check`)

Under `cfg(any(test, debug_assertions, feature = "lock-check"))`, `src/sync_order.rs` tracks a thread-local stack (`HELD_LOCKS`) and panics immediately on any partial-order violation, leaf violation, `MetricsLeaf` crossing, or lock held across waits/callbacks. Standard release builds compile the wrappers down to raw `std::sync::{Mutex, RwLock}` with zero runtime overhead.

Run release verification with:

```bash
cargo test --release --features lock-check
```

### 5. 12-Item Concurrency Code-Review Checklist

Before merging any PR touching `src/`, verify all 12 items:

1. **No raw `std::sync::{Mutex, RwLock}` in core queue modules**: All `L0`–`L5` and `MetricsLeaf` locks use typed wrappers from `src/sync_order.rs` (checked by `tests/lock_order_audit.rs`).
2. **Strictly increasing lock rank**: Every nested lock acquisition moves strictly downward (`L0 < L1 < L2 < L3 < L4 < L5`) with zero same-rank re-entry.
3. **`L5` remains a strict leaf**: No lock, callback, or blocking operation runs inside `ChunkNode::slots`.
4. **`MetricsLeaf` remains orthogonal**: Never acquired under `L0`–`L5`; never held while invoking `Queue::get_queue_stats()` or `L0`–`L5`.
5. **Non-widening removal/eviction**: `remove_*`, `close_group`, and `clean_inactive_*` never acquire `L1`.
6. **Snapshot-before-read preserved**: Neither `L3` nor `L4` is ever held while acquiring `L1`.
7. **Post-`L1` enqueue notification**: `L1` is dropped before `notify_consumers_of_new_data()`.
8. **Phase-separated expiration & shutdown**: `L1` is dropped before Phase-2 consumer/group fan-out or closure.
9. **Zero locks across waits**: Every `Condvar` / `CancelContext` wait calls `assert_no_locks_held` first.
10. **Zero locks across user callbacks**: `PayloadSize`, `Sizeable::size()`, `read_where*` predicates, `ChunkedList::iterate_from` callbacks, and `Metrics` hooks run with zero locks held.
11. **Epoch fencing intact**: Expiration updates under `L3`/`L4` ignore `epoch <= last_applied_epoch` and preserve forward progress on live chunks.
12. **Release lock-check gate passes**: `cargo test --release --features lock-check` and `tests/concurrency_stress.rs` pass cleanly.

## Consequences

### Positive

- **Zero deadlocks**: Every multi-lock path conforms to one total partial order verifiable in both debug and release builds.
- **High concurrency**: Separating `L1` from Phase-2 expiration, removal/eviction, and readiness fan-out keeps `L1` hold times short.
- **Safe extensibility**: Any accidental inversion during future refactoring triggers an immediate deterministic panic with the exact held lock stack.

### Negative / Trade-Offs

- **Additional discipline on readers**: Snapshot-before-read requires re-validating cursor identity under `L4`/`L3` after reading `L1`, increasing code length slightly compared to holding `L4 -> L1`.

## Verification

- Visual diagram: [Lock Hierarchy & Deadlock Prevention](../architecture/lock_hierarchy.md).
- Tests:
  - `tests/lock_order_audit.rs::static_audit_forbids_unsafe_and_raw_core_locks`
  - `tests/lock_order_audit.rs::runtime_callbacks_and_metrics_execute_with_zero_locks_held`
  - `tests/concurrency_stress.rs::concurrent_expiration_churn_metrics_and_close_race`
  - `cargo test --release --features lock-check`.
