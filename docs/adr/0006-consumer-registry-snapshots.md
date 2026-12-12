# ADR 0006: Consumer Registry Snapshots

- **Status**: Accepted
- **Date**: 2026-04-07
- **Deciders**: Maintainers

## Context

Every successful `enqueue*` or `enqueue_batch*` call must notify active independent consumers and competing consumer groups that new backlog is available so blocked readers wake promptly and `Consumer::ready()` signals fire.

Acquiring `ConsumerManager::registry` (`L2 RwLock`) on every producer enqueue would:

1. Cause read-side cache-line bouncing on the `L2` `RwLock` counter across all producer threads at high MPMC throughput.
2. Stall producers whenever consumer registration, removal, or idle-consumer eviction takes `L2 (W)`.
3. Increase latency on queues that temporarily have zero registered consumers.

Meanwhile, consumer registration, group membership changes, removal, and idle eviction happen orders of magnitude less frequently than enqueues.

## Decision

Implement a **Copy-on-Write / Read-Copy-Update (RCU) dual-snapshot pattern** inside `ConsumerManager<T>` (`src/consumer_manager.rs`) backed by `arc-swap`:

```rust
pub(crate) struct ConsumerManager<T> {
    queue: Weak<QueueCore<T>>,
    registry: CachePadded<L2RwLock<RegistryState<T>>>,
    active_consumers: ArcSwap<Vec<Arc<ConsumerInner<T>>>>,
    readiness_targets: ArcSwapOption<Vec<ReadinessTarget<T>>>,
}
```

### 1. Authoritative Registry Under `L2`

`RegistryState<T>` holds the mutable source of truth protected by `L2RwLock`:

- `consumers: HashMap<String, Arc<ConsumerInner<T>>>` (all active consumers, independent and grouped),
- `groups: HashMap<String, Arc<ConsumerGroupInner<T>>>` (live groups by name), and
- `group_identities: HashMap<usize, Arc<ConsumerGroupInner<T>>>` (keyed by `Arc::as_ptr(&inner) as usize`) so a stale `ConsumerGroup<T>` handle from a previously removed group can never accidentally mutate or collide with a newly created group reusing the same name.

### 2. Lock-Free RCU Snapshot Publication (`publish_snapshots_locked`)

Every mutating operation (`add_independent_consumer_under_locks`, `add_group_under_locks`, `add_group_member_under_l0`, `remove_consumer_under_l0`, `close_group_locked`, `clean_inactive_under_l0`, `close_all_under_l0`) runs under `L0 -> L2 (W)` and calls `publish_snapshots_locked(&reg)` before releasing `L2`:

- Rebuilds `active_consumers` with all registered `Arc<ConsumerInner<T>>` handles and publishes via `ArcSwap::store`.
- Rebuilds `readiness_targets` containing **only** top-level readiness targets: independent `ReadinessTarget::Consumer` handles plus `ReadinessTarget::Group` handles (grouped members are excluded because groups mirror readiness to their members via `L3 -> L4`).
- When `targets.is_empty()`, publishes `None` to `readiness_targets: ArcSwapOption<Vec<ReadinessTarget<T>>>`.

### 3. Lock-Free Producer & Observer Hot Paths

- **`ConsumerManager::publish_backlog_gain()`** (invoked after `L1` is dropped on every enqueue): Performs a lock-free `self.readiness_targets.load()`. When `None` (zero consumers/groups), it returns immediately in a single atomic load. Otherwise it iterates the immutable `Vec` and invokes `publish_backlog_gain()` on each target (which itself uses lock-free `ReadinessAtomics::try_publish_backlog_gain_lock_free` unless `FLAG_HAS_WAITERS` is set).
- **Lock-free observers**: `consumer_count()`, `get_all_consumers()`, `active_consumer_ids()`, and `all_consumer_stats()` read `active_consumers.load()` without ever acquiring `L2`.
- **Authoritative readers**: `owns_independent_consumer` (checkpoints), `get_consumer`, `get_consumer_group`, `group_count`, `get_all_groups`, `all_group_stats`, and Phase-2 expiration target snapshotting (`notify_expiration_under_l0`) acquire `L2 (R)` briefly to guarantee exact point-in-time membership consistency.

### 4. Non-Widening Lifecycle Integration

Removal and inactivity eviction (`remove_consumer`, `remove_consumer_group`, `close_consumer_group`, `clean_inactive_consumers`) acquire `L0 -> L2 (W) -> L3 / L4` and **never** acquire `L1` ([ADR 0003](0003-concurrency-and-lock-hierarchy.md)). Combined with RCU snapshots, consumer churn neither blocks `L1` spine access nor blocks producer readiness notification.

## Consequences

### Positive

- **Zero `L2` lock contention on the enqueue hot path**: Producers never touch `ConsumerManager::registry`.
- **Single-load empty-registry fast path**: Queues with no consumers pay one `ArcSwapOption::load` (`None`) per enqueue.
- **Safe concurrent iteration**: Readers holding an RCU guard iterate an immutable `Vec<ReadinessTarget<T>>`; concurrently removed consumers have `FLAG_TERMINAL` set, so any late `publish_backlog_gain()` on a removed consumer is a harmless no-op.
- **Stale-handle immunity**: `group_identities` prevents name-reuse ABA bugs when groups are removed and recreated concurrently.

### Negative / Trade-Offs

- **O(C + G) allocation on registry mutations**: Adding or removing a consumer/group allocates fresh snapshot `Vec`s. Because registry changes are infrequent relative to message traffic, this trade-off is strongly favorable.
- **Brief eventual visibility for lock-free observers**: `consumer_count()` or an in-flight `publish_backlog_gain()` may observe the previous snapshot for a few nanoseconds while an `L2 (W)` mutation publishes the replacement `Arc`. All correctness-critical paths (`cursor()`, `restore_cursor()`, Phase-2 expiration) read `L2 (R)` directly.

## Verification

- Visual diagram: [Consumer & Group Tracking](../architecture/consumer_tracking.md).
- Tests:
  - `src/consumer_manager.rs::tests::broadcast_independent_consumers_and_bounded_history` (verifies `readiness_targets.load().is_none()` before registration and after all consumers are removed)
  - `tests/consumers_and_groups.rs::competing_consumer_group_partitions_items_without_duplicates`
  - `tests/consumers_and_groups.rs::queue_get_all_groups_and_group_try_add_consumer`
  - `tests/expiration_and_memory.rs::inactive_consumer_eviction_closes_empty_groups`
  - `tests/concurrency_stress.rs::concurrent_expiration_churn_metrics_and_close_race`
