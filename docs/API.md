# Rust API Reference (`mpmc_queue`)

Complete public API reference for the `mpmc-queue` crate (`mpmc_queue`, Rust Edition 2024, `#![forbid(unsafe_code)]`).

All primary types, traits, functions, and constants are re-exported at the crate root (`mpmc_queue::*`) and organized into submodules (`cancel`, `chunk`, `config`, `consumer`, `consumer_group`, `consumer_manager`, `data`, `error`, `memory`, `metrics`, `payload`, `queue`, `readiness`, `sync_order`).

## Table of Contents

- [1. Queue API (`Queue<T>`)](#1-queue-api-queuet)
  - [Constructors and Lifecycle](#constructors-and-lifecycle)
  - [Enqueue Operations](#enqueue-operations)
  - [Consumer and Group Management](#consumer-and-group-management)
  - [TTL and Expiration Control](#ttl-and-expiration-control)
  - [Statistics and Metrics](#statistics-and-metrics)
- [2. Consumer API (`Consumer<T>`)](#2-consumer-api-consumert)
  - [Identity, State, and Readiness](#identity-state-and-readiness)
  - [Single and Batch Reads](#single-and-batch-reads)
  - [Filtered Reads](#filtered-reads)
  - [Checkpointing (`ConsumerCursor`)](#checkpointing-consumercursor)
  - [Channel Streaming (`NativeReceiver<T>`)](#channel-streaming-nativereceivert)
  - [Expiration Notifications](#expiration-notifications)
- [3. ConsumerGroup API (`ConsumerGroup<T>`)](#3-consumergroup-api-consumergroupt)
- [4. Cancellation and Signaling Types](#4-cancellation-and-signaling-types)
  - [`CancelSource`, `CancelToken`, and `WakeGuard`](#cancelsource-canceltoken-and-wakeguard)
  - [`CancelContext`](#cancelcontext)
  - [`ReadySignal` and `DoneHandle`](#readysignal-and-donehandle)
  - [`NotificationReceiver` and `NotificationTryRecvError`](#notificationreceiver-and-notificationtryrecverror)
- [5. Payloads and Memory Sizing](#5-payloads-and-memory-sizing)
  - [`PayloadSize` Trait](#payloadsize-trait)
  - [`Sizeable`, `SizeableBox<S>`, and `checked_sizeable_bytes`](#sizeable-sizeableboxs-and-checked_sizeable_bytes)
  - [`DynamicPayload` Enum](#dynamicpayload-enum)
  - [Checked Arithmetic Helpers](#checked-arithmetic-helpers)
  - [`MemoryTracker` and `MemoryStats`](#memorytracker-and-memorystats)
- [6. Data, Configuration, Metrics, Storage, and Lock-Ordering Types](#6-data-configuration-metrics-storage-and-lock-ordering-types)
  - [`QueueData<T>` and `QueueEvent`](#queuedatat-and-queueevent)
  - [`QueueConfig` and `NormalizedQueueConfig`](#queueconfig-and-normalizedqueueconfig)
  - [Stats Structs (`QueueStats`, `ConsumerStats`, `ConsumerGroupStats`)](#stats-structs-queuestats-consumerstats-consumergroupstats)
  - [Metrics (`Metrics`, `QueueMetricsSnapshot`, `MetricsSnapshot`)](#metrics-metrics-queuemetricssnapshot-metricssnapshot)
  - [Storage Primitives (`ChunkedList<T>`, `ChunkNode<T>`, Summaries)](#storage-primitives-chunkedlistt-chunknodet-summaries)
  - [Lock-Ordering and Cache-Padding Primitives (`sync_order`)](#lock-ordering-and-cache-padding-primitives-sync_order)
- [7. Error Types and Precedence Rules](#7-error-types-and-precedence-rules)
  - [`Result<T>` and `QueueError`](#resultt-and-queueerror)
  - [Error Constructors and Predicates](#error-constructors-and-predicates)
  - [Error Precedence Rules](#error-precedence-rules)
- [8. Constants, Subtle Semantics, Thread-Safety, and Complexity](#8-constants-subtle-semantics-thread-safety-and-complexity)
  - [Constants](#constants)
  - [Subtle Semantics](#subtle-semantics)
  - [Thread-Safety and Memory-Safety Guarantees](#thread-safety-and-memory-safety-guarantees)
  - [Time and Space Complexity Summary](#time-and-space-complexity-summary)
- [Related Documentation](#related-documentation)

---

## 1. Queue API (`Queue<T>`)

```rust
pub struct Queue<T = DynamicPayload>
where
    T: PayloadSize + Clone + Send + Sync + 'static
```

`Queue<T>` is a bounded, TTL-retained, in-memory multi-producer multi-consumer (MPMC) log queue. It supports both **independent broadcast consumers** (every consumer reads every item at its own cursor) and **competing consumer groups** (members share a single group cursor for load-balanced work distribution).

- **Handle semantics**: `Queue<T>` implements `Clone` and `Debug`. Cloning returns another lightweight handle (`Arc`) pointing to the same queue instance.
- **RAII teardown**: Dropping the **last** `Queue<T>` handle automatically invokes `close()`, signaling all waiters, closing all consumers and groups, clearing retained items, and joining the background expiration worker thread.
- **Default payload type**: `Queue` without an explicit type argument defaults to `Queue<DynamicPayload>` for heterogeneous Go-style dynamic payloads. For zero-overhead typed queues, parameterize directly (e.g., `Queue<String>`, `Queue<Arc<[u8]>>`, or `Queue<MyEvent>`).

### Constructors and Lifecycle

| Method | Signature | Description |
| :--- | :--- | :--- |
| `Queue::new` | `pub fn new(name: impl Into<String>) -> Self` | Creates a queue using `QueueConfig::default()` (`10m` TTL, `1 MiB` tracked memory cap, unlimited items, `1000`-entry consumer history, `30s` expiration check interval, eviction disabled). |
| `Queue::with_ttl` | `pub fn with_ttl(name: impl Into<String>, ttl: Duration) -> Self` | Creates a queue with a custom `ttl` and default memory/item bounds. Passing `Duration::ZERO` disables TTL expiration at construction. |
| `Queue::with_config` | `pub fn with_config(name: impl Into<String>, config: QueueConfig) -> Self` | Creates a queue after normalizing `config` via `QueueConfig::normalize()`. Spawns the background expiration/eviction worker thread. |
| `Queue::name` | `pub fn name(&self) -> &str` | Returns the queue's immutable name. |
| `Queue::is_closed` | `pub fn is_closed(&self) -> bool` | Returns `true` if shutdown has begun or completed. |
| `Queue::done` | `pub fn done(&self) -> DoneHandle` | Returns a broadcast [`DoneHandle`](#readysignal-and-donehandle) signaled immediately when shutdown initiates. |
| `Queue::is_empty` | `pub fn is_empty(&self) -> bool` | Lock-free check (`Acquire` load) returning `true` when zero items are currently retained. |
| `Queue::get_memory_usage` | `pub fn get_memory_usage(&self) -> i64` | Returns currently tracked memory usage in bytes (structural chunk overhead + admitted dynamic item bytes). |
| `Queue::close` | `pub fn close(&self)` | Idempotently shuts down the queue: stops producers, closes all consumers and groups, clears retained items, wakes all waiters, and joins the background worker thread. |
| `Queue::close_with_context` | `pub fn close_with_context(&self, ctx: &CancelContext) -> Result<()>` | Initiates the same single linearized shutdown while waiting for completion under `ctx`. Returns `Err(QueueError::Cancelled \| DeadlineExceeded)` if `ctx` expires before teardown finishes; teardown itself still runs to completion once. |

### Enqueue Operations

All enqueue methods compute dynamic payload sizes **strictly outside all queue locks** (`assert_no_locks_held`) before acquiring `L1` (`QueueSpine`). Batch admissions are **staged and atomic (all-or-nothing)**: if any item fails validation, or if the batch exceeds `max_items` or `max_memory`, zero items are admitted and all reserved bytes are rolled back.

| Method | Signature | Description |
| :--- | :--- | :--- |
| `Queue::try_enqueue` | `pub fn try_enqueue(&self, payload: T) -> Result<()>` | Non-blocking single-item enqueue. Fails immediately with `QueueClosed`, `InvalidPayloadSize`, `QueueFull`, or `MemoryLimit`. |
| `Queue::enqueue` | `pub fn enqueue(&self, payload: T) -> Result<()>` | Blocking single-item enqueue using `CancelContext::background()`. Waits for capacity only while expiration is effective; otherwise fails fast. |
| `Queue::enqueue_with_context` | `pub fn enqueue_with_context(&self, ctx: &CancelContext, payload: T) -> Result<()>` | Blocking single-item enqueue bounded by `ctx`. A committed write wins over late cancellation; otherwise cancellation outranks simultaneous shutdown or capacity waits. |
| `Queue::try_enqueue_batch` | `pub fn try_enqueue_batch(&self, payloads: Vec<T>) -> Result<()>` | Non-blocking atomic batch enqueue. Empty `Vec` succeeds immediately unless the queue is closed. |
| `Queue::enqueue_batch` | `pub fn enqueue_batch(&self, payloads: Vec<T>) -> Result<()>` | Blocking atomic batch enqueue using `CancelContext::background()`. Waits only while expiration is effective and the batch can theoretically fit within total queue limits. |
| `Queue::enqueue_batch_with_context` | `pub fn enqueue_batch_with_context(&self, ctx: &CancelContext, payloads: Vec<T>) -> Result<()>` | Blocking atomic batch enqueue bounded by `ctx`. Empty `Vec` succeeds immediately if `ctx` is active and the queue is open. |

**Blocking vs. Fail-Fast Admission Contract**:
Blocking `enqueue*` methods park on a capacity generation **only** when all of the following hold:
1. `expiration_enabled == true`,
2. `ttl > Duration::ZERO`,
3. the background expiration worker thread is running,
4. `expiration_check_interval > Duration::ZERO`, and
5. the request is not impossible against total queue caps (i.e., `item_count <= max_items` and `prospective_reservation_bytes <= max_memory`).

Otherwise, blocking `enqueue*` fails fast with `QueueError::QueueFull` or `QueueError::MemoryLimit` so producers never hang when space can never be reclaimed automatically.

```rust
use std::time::Duration;
use mpmc_queue::{CancelContext, Queue, QueueConfig, Result};

fn main() -> Result<()> {
    let queue: Queue<String> = Queue::with_config(
        "orders",
        QueueConfig::new()
            .with_ttl(Duration::from_secs(30))
            .with_max_items(100)
            .with_max_memory(2 * 1024 * 1024),
    );

    // Non-blocking single and atomic batch admission.
    queue.try_enqueue("order-1".to_owned())?;
    queue.try_enqueue_batch(vec!["order-2".to_owned(), "order-3".to_owned()])?;

    // Bounded blocking enqueue with a timeout context.
    let ctx = CancelContext::with_timeout(Duration::from_millis(50));
    match queue.enqueue_with_context(&ctx, "order-4".to_owned()) {
        Ok(()) => {}
        Err(e) if e.is_capacity_error() || e.is_context_error() => {
            // Handle backpressure or timeout.
        }
        Err(e) => return Err(e),
    }

    queue.close();
    Ok(())
}
```

### Consumer and Group Management

Registration (`try_add_consumer`, `try_add_consumer_group`) snapshots the current first chunk, backlog presence, and `reclamation_epoch` atomically under `L0 -> L1 (R) -> L2 (W)`. Removal and inactivity eviction (`remove_consumer`, `remove_consumer_group`, `clean_inactive_consumers`) follow ADR-0003's **non-widening rule** (`L0 -> L2 -> L3/L4`, never locking `L1`).

| Method | Signature | Description |
| :--- | :--- | :--- |
| `Queue::try_add_consumer` | `pub fn try_add_consumer(&self) -> Result<Consumer<T>>` | Registers a new independent broadcast consumer positioned at the current oldest retained item. Returns `Err(QueueError::QueueClosed)` if closed. |
| `Queue::add_consumer` | `pub fn add_consumer(&self) -> Option<Consumer<T>>` | Convenience wrapper over `try_add_consumer()` returning `None` when closed. |
| `Queue::try_add_consumer_group` | `pub fn try_add_consumer_group(&self, name: impl Into<String>) -> Result<ConsumerGroup<T>>` | Registers a new competing consumer group. Fails with `QueueError::Other("consumer group name cannot be empty")` for empty/whitespace-only names, `QueueError::QueueClosed` when closed, or `QueueError::Other("consumer group <name> already exists")` for duplicates. |
| `Queue::add_consumer_group` | `pub fn add_consumer_group(&self, name: impl Into<String>) -> Option<ConsumerGroup<T>>` | Convenience wrapper over `try_add_consumer_group()` returning `None` on error. |
| `Queue::remove_consumer` | `pub fn remove_consumer(&self, consumer_id: &str) -> bool` | Detaches and closes a consumer by its string ID (independent or group member). Returns `true` if found and removed. |
| `Queue::remove_consumer_group` | `pub fn remove_consumer_group(&self, name: &str) -> bool` | Detaches and closes a consumer group and all its member consumers. Returns `true` if found and removed. |
| `Queue::clean_inactive_consumers` | `pub fn clean_inactive_consumers(&self, timeout: Duration) -> usize` | Evicts all consumers whose time since last read (or creation) exceeds `timeout`, closing any consumer groups left empty. Returns the number of evicted consumers. |
| `Queue::get_consumer` | `pub fn get_consumer(&self, consumer_id: &str) -> Option<Consumer<T>>` | Looks up an active consumer by ID. |
| `Queue::get_consumer_group` | `pub fn get_consumer_group(&self, name: &str) -> Option<ConsumerGroup<T>>` | Looks up an active consumer group by name. |
| `Queue::get_all_consumers` | `pub fn get_all_consumers(&self) -> Vec<Consumer<T>>` | Returns a point-in-time snapshot of all currently registered consumers (both independent and grouped). |
| `Queue::get_all_groups` | `pub fn get_all_groups(&self) -> Vec<ConsumerGroup<T>>` | Returns a point-in-time snapshot of all currently registered consumer groups. |
| `Queue::consumer_count` | `pub fn consumer_count(&self) -> usize` | Returns the current number of registered consumers. |
| `Queue::group_count` | `pub fn group_count(&self) -> usize` | Returns the current number of registered consumer groups. |

### TTL and Expiration Control

| Method | Signature | Description |
| :--- | :--- | :--- |
| `Queue::set_ttl` | `pub fn set_ttl(&self, ttl: Duration)` | Updates the retention TTL under `L1 (W)` and rotates the capacity generation so blocked producers re-evaluate. **Does not** override an explicit `disable_expiration()` call. |
| `Queue::get_ttl` | `pub fn get_ttl(&self) -> Duration` | Returns the currently configured TTL. |
| `Queue::enable_expiration` | `pub fn enable_expiration(&self)` | Re-enables TTL expiration and rotates the capacity generation. |
| `Queue::disable_expiration` | `pub fn disable_expiration(&self)` | Disables TTL expiration and wakes blocked producers so they fail fast instead of hanging. |
| `Queue::force_expiration` | `pub fn force_expiration(&self) -> usize` | Runs an immediate two-phase expiration wave (Phase 1 under `L0 -> L1 (W)`, Phase 2 cursor publication under `L0 -> L2/L3/L4` outside `L1`) and returns the number of reclaimed items. Returns `0` once shutdown has initiated (checked before and after acquiring `L0`). |

### Statistics and Metrics

| Method | Signature | Description |
| :--- | :--- | :--- |
| `Queue::get_queue_stats` | `pub fn get_queue_stats(&self) -> QueueStats` | Returns point-in-time queue operational stats (`name`, `total_items`, `memory_usage`, `memory_percent`, `consumer_count`, `created_at`, `ttl`). |
| `Queue::get_consumer_stats` | `pub fn get_consumer_stats(&self) -> Vec<ConsumerStats>` | Returns point-in-time statistics for every registered consumer. |
| `Queue::get_group_stats` | `pub fn get_group_stats(&self) -> Vec<ConsumerGroupStats>` | Returns point-in-time statistics for every registered consumer group. |
| `Queue::metrics` | `pub fn metrics(&self) -> Arc<Metrics>` | Returns a shared handle to the queue's singleton [`Metrics`](#metrics-metrics-queuemetricssnapshot-metricssnapshot) collector. |
| `Queue::get_metrics` | `pub fn get_metrics(&self) -> QueueMetricsSnapshot` | Captures a full metrics snapshot for the current reset window (lock-free with respect to `MetricsLeaf`). |
| `Queue::get_legacy_metrics` | `pub fn get_legacy_metrics(&self) -> MetricsSnapshot` | Captures a Go-legacy compatibility metrics snapshot (`QueueMetricsSnapshot::into()`). |
| `Queue::reset_metrics` | `pub fn reset_metrics(&self)` | Resets interval counters, rate window, and latency samples while preserving live gauges and monotonic lifetime Prometheus `*_total` counters. |
| `Queue::get_prometheus_metrics` | `pub fn get_prometheus_metrics(&self) -> String` | Formats all lifetime counters and current interval gauges in Prometheus 0.0.4 text exposition format. |

---

## 2. Consumer API (`Consumer<T>`)

```rust
pub struct Consumer<T = DynamicPayload>
```

Methods on `Consumer<T>` are implemented for `T: Clone + Send + Sync + 'static`. `Consumer<T>` implements `Clone` (cheap `Arc` handle clone) and `Debug`. A consumer is either:
- **Independent** (created by `Queue::try_add_consumer` / `add_consumer`): maintains its own private cursor, supports predicate filtering (`*_where`) and checkpointing (`cursor` / `restore_cursor`).
- **Grouped** (created by `ConsumerGroup::add_consumer` / `try_add_consumer`): competes on its parent group's shared cursor so each item is delivered to at most one member; filtering and cursor checkpointing are rejected by design.

### Identity, State, and Readiness

| Method | Signature | Description |
| :--- | :--- | :--- |
| `Consumer::id` | `pub fn id(&self) -> &str` | Returns the consumer's unique UUIDv4 string identifier. |
| `Consumer::uuid` | `pub fn uuid(&self) -> Uuid` | Returns the consumer's [`Uuid`]. |
| `Consumer::is_grouped` | `pub fn is_grouped(&self) -> bool` | Returns `true` if this consumer belongs to a `ConsumerGroup`. |
| `Consumer::group_name` | `pub fn group_name(&self) -> Option<&str>` | Returns the owning group's name if grouped, or `None` if independent. |
| `Consumer::is_closed` | `pub fn is_closed(&self) -> bool` | Returns `true` if this consumer has been closed. |
| `Consumer::done` | `pub fn done(&self) -> DoneHandle` | Returns a [`DoneHandle`](#readysignal-and-donehandle) signaled when this consumer closes. |
| `Consumer::ready` | `pub fn ready(&self) -> ReadySignal` | Returns a level-triggered [`ReadySignal`](#readysignal-and-donehandle). Observing or waiting on `ready()` never consumes items or starves blocking `read*` calls. |
| `Consumer::has_more_data` | `pub fn has_more_data(&self) -> bool` | Returns `true` if unread items remain ahead of this consumer's cursor (or its group's cursor). |
| `Consumer::unread_count` | `pub fn unread_count(&self) -> usize` | Counts unread items remaining from the current cursor to the tail of the queue. |
| `Consumer::dequeue_history` | `pub fn dequeue_history(&self) -> Vec<DequeueRecord>` | Returns a snapshot of the bounded circular dequeue history (oldest to newest, capped at `max_consumer_history`). |
| `Consumer::last_read_time` | `pub fn last_read_time(&self) -> SystemTime` | Returns the wall-clock timestamp of the most recent successful read (or creation time if unread). |
| `Consumer::stats` | `pub fn stats(&self) -> ConsumerStats` | Returns a point-in-time [`ConsumerStats`](#stats-structs-queuestats-consumerstats-consumergroupstats) snapshot. |
| `Consumer::close` | `pub fn close(&self)` | Closes this consumer and detaches it from its queue (and group, if grouped) without acquiring `L1`. Idempotent. |

### Single and Batch Reads

All read paths follow ADR-0003's **snapshot-before-read** protocol and release every lock before blocking.

| Method | Signature | Description |
| :--- | :--- | :--- |
| `Consumer::try_read` | `pub fn try_read(&self) -> Option<QueueData<T>>` | Non-blocking attempt to read the next item. Returns `None` if caught up or closed. |
| `Consumer::read` | `pub fn read(&self) -> Option<QueueData<T>>` | Blocks until an item is available, or returns `None` once the consumer, its group, or the queue closes. |
| `Consumer::read_with_context` | `pub fn read_with_context(&self, ctx: &CancelContext) -> Result<Option<QueueData<T>>>` | Blocking read bounded by `ctx`. Readable data wins over simultaneous cancellation. Returns `Ok(Some(item))`, `Ok(None)` on closure, or `Err(Cancelled \| DeadlineExceeded)`. |
| `Consumer::try_read_batch` | `pub fn try_read_batch(&self, limit: usize) -> Vec<QueueData<T>>` | Non-blocking batch read up to `limit` items. Returns an empty `Vec` if `limit == 0`, caught up, or closed. |
| `Consumer::read_batch` | `pub fn read_batch(&self, limit: usize) -> Option<Vec<QueueData<T>>>` | Blocks for the first item, then drains up to `limit - 1` additional immediately available items without blocking again. Returns `None` if `limit == 0` or closed before reading the first item. |
| `Consumer::read_batch_with_context` | `pub fn read_batch_with_context(&self, ctx: &CancelContext, limit: usize) -> BatchRead<T>` | Blocking batch read bounded by `ctx`. Preserves partial batches when `ctx` expires mid-drain (see `BatchRead<T>` below). |

#### `BatchRead<T>` and `DequeueRecord`

```rust
#[derive(Debug, Clone)]
pub struct BatchRead<T = DynamicPayload> {
    pub items: Option<Vec<QueueData<T>>>,
    pub error: Option<QueueError>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DequeueRecord {
    pub data_id: u64,
    pub timestamp: SystemTime,
}
```

`BatchRead<T>` has four exact outcome states:

| `items` | `error` | Meaning |
| :--- | :--- | :--- |
| `None` | `None` | Closed before the first item was read, or `limit == 0`. |
| `None` | `Some(err)` | `ctx` cancelled or timed out before any item was read. |
| `Some(vec)` | `None` | `1..=limit` items read cleanly without context error. |
| `Some(vec)` | `Some(err)` | At least 1 item was read, then `ctx` ended before draining further items. |

### Filtered Reads

Filtered reads evaluate `predicate(&QueueData<T>) -> bool` **strictly outside all queue locks** (`assert_no_locks_held`). Non-matching items are permanently consumed past the consumer's cursor (and counted in `dequeued_items` metrics).

| Method | Signature | Description |
| :--- | :--- | :--- |
| `Consumer::try_read_where` | `pub fn try_read_where<F>(&self, predicate: F) -> Result<Option<QueueData<T>>> where F: FnMut(&QueueData<T>) -> bool` | Non-blocking scan advancing past non-matching items until a match is found or backlog is exhausted (`Ok(None)`). |
| `Consumer::read_where` | `pub fn read_where<F>(&self, predicate: F) -> Result<Option<QueueData<T>>> where F: FnMut(&QueueData<T>) -> bool` | Blocking scan until a matching item arrives or the consumer/queue closes (`Ok(None)`). |
| `Consumer::read_where_with_context` | `pub fn read_where_with_context<F>(&self, ctx: &CancelContext, predicate: F) -> Result<Option<QueueData<T>>> where F: FnMut(&QueueData<T>) -> bool` | Blocking scan bounded by `ctx`. |

> **Group-member restriction**: On a grouped consumer (`is_grouped() == true`), all three `*_where` methods immediately record a dequeue error and return `Err(QueueError::FilterNotSupported)` **ahead of** closed or cancellation checks.

### Checkpointing (`ConsumerCursor`)

Independent consumers can capture opaque, validated position checkpoints and replay retained items later. `ConsumerCursor` holds no strong chunk references, never pins memory, and cannot prevent TTL expiration.

| Method | Signature | Description |
| :--- | :--- | :--- |
| `Consumer::cursor` | `pub fn cursor(&self) -> Result<ConsumerCursor>` | Captures an opaque checkpoint for this independent consumer. Returns `Err(QueueError::InvalidPosition)` for group members and `Err(QueueError::QueueClosed)` if closed or unregistered. |
| `Consumer::restore_cursor` | `pub fn restore_cursor(&self, cursor: &ConsumerCursor) -> Result<()>` | Restores a previously captured cursor. Validates `cursor.is_issued()`, owning queue ID, owning consumer UUID, `clear_generation`, and `[base_offset..=next_offset]` retention range. |

```rust
use mpmc_queue::{Queue, Result};

fn main() -> Result<()> {
    let queue: Queue<u64> = Queue::new("numbers");
    let consumer = queue.try_add_consumer()?;

    queue.try_enqueue_batch(vec![10, 20, 30])?;

    let checkpoint = consumer.cursor()?;
    assert!(checkpoint.is_issued());
    assert_eq!(consumer.try_read().unwrap().payload, 10);

    // Rewind to checkpoint and filter for values >= 20.
    consumer.restore_cursor(&checkpoint)?;
    let matched = consumer.try_read_where(|item| item.payload >= 20)?.unwrap();
    assert_eq!(matched.payload, 20);
    assert_eq!(consumer.try_read().unwrap().payload, 30);

    consumer.close();
    queue.close();
    Ok(())
}
```

### Channel Streaming (`NativeReceiver<T>`)

| Method | Signature | Description |
| :--- | :--- | :--- |
| `Consumer::native_channel` | `pub fn native_channel(&self, ctx: CancelContext) -> NativeReceiver<T>` | Spawns a dedicated background feeder thread streaming items into a capacity-1 rendezvous buffer until `ctx` ends, the consumer/group/queue closes, or the returned `NativeReceiver` is dropped. Notice `ctx` is passed **by value**. |

```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NativeTryRecvError {
    Empty,
    Closed,
}

pub struct NativeReceiver<T = DynamicPayload> { /* private fields */ }
```

Methods implemented on `NativeReceiver<T>` for `T: Send + 'static`:

| Method / Trait | Signature | Description |
| :--- | :--- | :--- |
| `NativeReceiver::try_recv` | `pub fn try_recv(&self) -> std::result::Result<QueueData<T>, NativeTryRecvError>` | Non-blocking take of the next buffered item (`Err(Empty)` or `Err(Closed)`). |
| `NativeReceiver::recv` | `pub fn recv(&self) -> Option<QueueData<T>>` | Blocks until the next item arrives or the stream closes (`None`). |
| `NativeReceiver::recv_timeout` | `pub fn recv_timeout(&self, timeout: Duration) -> Result<Option<QueueData<T>>>` | Blocks until an item arrives, stream closes (`Ok(None)`), or `timeout` elapses (`Err(QueueError::DeadlineExceeded)`). |
| `NativeReceiver::recv_with_context` | `pub fn recv_with_context(&self, ctx: &CancelContext) -> Result<Option<QueueData<T>>>` | Blocks until an item arrives, stream closes (`Ok(None)`), or `ctx` cancels/times out. |
| `Iterator` | `impl<T: Send + 'static> Iterator for NativeReceiver<T>` (`Item = QueueData<T>`) | Enables `for item in receiver { ... }` loops, delegating to `self.recv()`. |
| `Drop` | `impl<T> Drop for NativeReceiver<T>` | Cancels the internal feeder context, unblocks any pending rendezvous send, and **joins** the feeder thread cleanly. |

```rust
use std::time::Duration;
use mpmc_queue::{CancelContext, Queue, Result};

fn main() -> Result<()> {
    let queue: Queue<String> = Queue::new("stream");
    let consumer = queue.try_add_consumer()?;
    queue.try_enqueue("msg-1".to_owned())?;
    queue.try_enqueue("msg-2".to_owned())?;

    let rx = consumer.native_channel(CancelContext::with_timeout(Duration::from_millis(50)));
    let received: Vec<String> = rx.map(|d| d.payload).collect();
    assert_eq!(received, vec!["msg-1", "msg-2"]);

    queue.close();
    Ok(())
}
```

### Expiration Notifications

| Method | Signature | Description |
| :--- | :--- | :--- |
| `Consumer::notification_channel` | `pub fn notification_channel(&self) -> NotificationReceiver` | Returns a cloneable [`NotificationReceiver`](#notificationreceiver-and-notificationtryrecverror) buffered up to `NOTIFICATION_CHANNEL_CAPACITY` (`100`) entries. Emits the count of **unread** items lost ahead of this consumer during TTL expiration waves. |
| `Consumer::notify_expired_items` | `pub fn notify_expired_items(&self, count: usize)` | Manually delivers an expired-item count (`count > 0`) to this consumer's notification channel (non-blocking; drops if full or closed). |

---

## 3. ConsumerGroup API (`ConsumerGroup<T>`)

```rust
#[derive(Clone)]
pub struct ConsumerGroup<T = DynamicPayload>
```

Methods on `ConsumerGroup<T>` are implemented for `T: Clone + Send + Sync + 'static`. All member consumers added to a `ConsumerGroup<T>` compete on a single shared cursor (`L3`) so each retained queue item is consumed at most once across the group, while separate consumer groups and independent consumers each observe the full stream independently.

| Method | Signature | Description |
| :--- | :--- | :--- |
| `ConsumerGroup::name` | `pub fn name(&self) -> &str` | Returns the consumer group's unique name. |
| `ConsumerGroup::is_closed` | `pub fn is_closed(&self) -> bool` | Returns `true` if this group has been closed. |
| `ConsumerGroup::done` | `pub fn done(&self) -> DoneHandle` | Returns a [`DoneHandle`](#readysignal-and-donehandle) signaled when this group closes. |
| `ConsumerGroup::ready` | `pub fn ready(&self) -> ReadySignal` | Returns a level-triggered [`ReadySignal`](#readysignal-and-donehandle) reflecting shared group backlog availability. |
| `ConsumerGroup::notification_channel` | `pub fn notification_channel(&self) -> NotificationReceiver` | Returns the group's bounded expiration [`NotificationReceiver`](#notificationreceiver-and-notificationtryrecverror). |
| `ConsumerGroup::add_consumer` | `pub fn add_consumer(&self) -> Result<Consumer<T>>` | Registers a new member `Consumer<T>` competing on this group's shared cursor. Fails with `QueueError::QueueClosed` if the group or queue is closed. |
| `ConsumerGroup::try_add_consumer` | `pub fn try_add_consumer(&self) -> Result<Consumer<T>>` | Alias for `add_consumer()`. |
| `ConsumerGroup::try_read` | `pub fn try_read(&self) -> Option<QueueData<T>>` | Non-blocking read directly from the group's shared cursor without creating a member consumer. |
| `ConsumerGroup::try_read_where` | `pub fn try_read_where<F>(&self, _predicate: F) -> Result<Option<QueueData<T>>> where F: Fn(&QueueData<T>) -> bool` | Always records a dequeue error metric and returns `Err(QueueError::FilterNotSupported)` (filtering would skip and permanently drop items for other competing members). |
| `ConsumerGroup::notify_expired_items` | `pub fn notify_expired_items(&self, count: usize)` | Manually delivers an expired-item count to the group's notification channel. |
| `ConsumerGroup::has_more_data` | `pub fn has_more_data(&self) -> bool` | Returns `true` if unread items remain ahead of the shared group cursor. |
| `ConsumerGroup::unread_count` | `pub fn unread_count(&self) -> usize` | Returns the number of unread items remaining for this group. |
| `ConsumerGroup::stats` | `pub fn stats(&self) -> ConsumerGroupStats` | Returns a point-in-time [`ConsumerGroupStats`](#stats-structs-queuestats-consumerstats-consumergroupstats) snapshot. |
| `ConsumerGroup::close` | `pub fn close(&self)` | Closes the group and all its member consumers, detaching them from the queue without acquiring `L1`. Idempotent. |

```rust
use std::collections::HashSet;
use std::thread;
use mpmc_queue::{Queue, Result};

fn main() -> Result<()> {
    let queue: Queue<u64> = Queue::new("jobs");
    let group = queue.try_add_consumer_group("workers")?;
    let worker_a = group.add_consumer()?;
    let worker_b = group.add_consumer()?;

    queue.try_enqueue_batch((0..20).collect())?;

    let h1 = thread::spawn(move || {
        let mut seen = Vec::new();
        while let Some(item) = worker_a.try_read() {
            seen.push(item.payload);
        }
        seen
    });
    let h2 = thread::spawn(move || {
        let mut seen = Vec::new();
        while let Some(item) = worker_b.try_read() {
            seen.push(item.payload);
        }
        seen
    });

    let mut all: Vec<u64> = h1.join().unwrap();
    all.extend(h2.join().unwrap());
    let unique: HashSet<u64> = all.iter().copied().collect();
    assert_eq!(all.len(), 20);
    assert_eq!(unique.len(), 20); // Every item processed exactly once across the group.

    group.close();
    queue.close();
    Ok(())
}
```

---

## 4. Cancellation and Signaling Types

All blocking operations use zero-polling OS-thread `Condvar` waits with immediate wake registration and enforce `assert_no_locks_held` before parking.

### `CancelSource`, `CancelToken`, and `WakeGuard`

```rust
#[derive(Clone, Debug)]
pub struct CancelSource { /* private */ }

#[derive(Clone, Debug)]
pub struct CancelToken { /* private */ }

pub struct WakeGuard { /* private */ }
```

| Type / Method | Signature | Description |
| :--- | :--- | :--- |
| `CancelSource::new` | `pub fn new() -> (Self, CancelToken)` | Creates a linked `(CancelSource, CancelToken)` pair. |
| `CancelSource::cancel` | `pub fn cancel(&self)` | Idempotently cancels all paired tokens and immediately invokes all registered wake callbacks (strictly after releasing internal waiter locks). |
| `CancelSource::is_cancelled` | `pub fn is_cancelled(&self) -> bool` | Returns `true` if cancellation has been triggered. |
| `CancelSource::token` | `pub fn token(&self) -> CancelToken` | Creates an additional `CancelToken` linked to this source. |
| `CancelToken::new` | `pub fn new() -> (CancelSource, Self)` | Convenience alias for `CancelSource::new()`. |
| `CancelToken::is_cancelled` | `pub fn is_cancelled(&self) -> bool` | Returns `true` if the paired `CancelSource` was cancelled. |
| `CancelToken::register_wake` | `pub fn register_wake(&self, cb: impl Fn() + Send + Sync + 'static) -> Option<WakeGuard>` | Registers a wake callback invoked on cancellation. If already cancelled, invokes `cb` immediately and returns `None`. Dropping the returned `WakeGuard` unregisters `cb` so long-lived tokens never leak waiters. |
| `CancelToken::wait` | `pub fn wait(&self)` | Blocks the calling thread until cancelled. |
| `CancelToken::wait_timeout` | `pub fn wait_timeout(&self, timeout: Duration) -> bool` | Blocks until cancelled (`true`) or `timeout` elapses (`false`). |

### `CancelContext`

```rust
#[derive(Clone, Default, Debug)]
pub struct CancelContext { /* private */ }
```

Mirrors Go's `context.Context` for synchronous Rust threads. `CancelContext::background()` performs zero heap allocations.

| Method | Signature | Description |
| :--- | :--- | :--- |
| `CancelContext::background` | `pub const fn background() -> Self` | Returns a non-cancelling, deadline-free context (zero allocations). |
| `CancelContext::with_token` | `pub fn with_token(token: CancelToken) -> Self` | Context cancelled when `token` cancels. |
| `CancelContext::with_timeout` | `pub fn with_timeout(timeout: Duration) -> Self` | Context expiring after `timeout` from `Instant::now()`. |
| `CancelContext::with_deadline` | `pub const fn with_deadline(deadline: Instant) -> Self` | Context expiring at monotonic `deadline`. |
| `CancelContext::with_token_and_timeout` | `pub fn with_token_and_timeout(token: CancelToken, timeout: Duration) -> Self` | Context combining both a `CancelToken` and a relative `timeout`. |
| `CancelContext::with_token_and_deadline` | `pub const fn with_token_and_deadline(token: CancelToken, deadline: Instant) -> Self` | Context combining both a `CancelToken` and an absolute `deadline`. |
| `CancelContext::token` | `pub fn token(&self) -> Option<&CancelToken>` | Returns the optional attached `CancelToken`. |
| `CancelContext::deadline` | `pub fn deadline(&self) -> Option<Instant>` | Returns the optional monotonic deadline. |
| `CancelContext::remaining` | `pub fn remaining(&self) -> Option<Duration>` | Returns remaining time until deadline (`Some(Duration::ZERO)` if already elapsed), or `None` if no deadline is set. |
| `CancelContext::err` | `pub fn err(&self) -> Option<QueueError>` | Returns `Some(QueueError::Cancelled)` if the token is cancelled (checked first), `Some(QueueError::DeadlineExceeded)` if past deadline, else `None`. |
| `CancelContext::check` | `pub fn check(&self) -> Result<()>` | Returns `Err(err)` if `self.err()` is `Some`, else `Ok(())`. |
| `CancelContext::has_deadline_or_token` | `pub fn has_deadline_or_token(&self) -> bool` | Returns `true` if either a token or a deadline is attached. |
| `CancelContext::is_done` | `pub fn is_done(&self) -> bool` | Returns `true` if cancelled or past deadline. |
| `CancelContext::register_wake` | `pub fn register_wake(&self, cb: impl Fn() + Send + Sync + 'static) -> Option<WakeGuard>` | Delegates to `token.register_wake(cb)` if a token is attached. |
| `CancelContext::wait_condvar` | `pub fn wait_condvar<T: Send + 'static>(&self, pair: &Arc<(Mutex<T>, Condvar)>, predicate: impl FnMut(&T) -> bool) -> Result<()>` | Parks on `(Mutex<T>, Condvar)` until `predicate(&state)` returns `true` (evaluated before cancellation so ready state wins) or `self` ends. |

### `ReadySignal` and `DoneHandle`

```rust
#[derive(Clone, Debug)]
pub struct ReadySignal { /* private */ }

#[derive(Clone, Default, Debug)]
pub struct DoneHandle { /* private */ }
```

- **`ReadySignal`**: Level-triggered readiness handle returned by `Consumer::ready()` and `ConsumerGroup::ready()`. When data is already readable or the owner is terminal, `ReadySignal` uses a zero-allocation satisfied fast path. Waiting on `ReadySignal` never consumes readiness or starves concurrent `read*` waiters.
  - `pub fn is_ready(&self) -> bool`
  - `pub fn wait(&self)`
  - `pub fn wait_timeout(&self, timeout: Duration) -> bool`
  - `pub fn wait_with_context(&self, ctx: &CancelContext) -> Result<()>` (readiness wins if already satisfied)
- **`DoneHandle`**: Broadcast closure handle returned by `Queue::done()`, `Consumer::done()`, and `ConsumerGroup::done()`.
  - `pub fn new() -> Self`
  - `pub fn is_done(&self) -> bool`
  - `pub fn wait(&self)`
  - `pub fn wait_timeout(&self, timeout: Duration) -> bool`
  - `pub fn wait_with_context(&self, ctx: &CancelContext) -> Result<()>`

### `NotificationReceiver` and `NotificationTryRecvError`

```rust
pub const NOTIFICATION_CHANNEL_CAPACITY: usize = 100;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NotificationTryRecvError {
    Empty,
    Closed,
}

#[derive(Clone, Debug)]
pub struct NotificationReceiver { /* private */ }
```

Bounded FIFO receiver returned by `Consumer::notification_channel()` and `ConsumerGroup::notification_channel()`. Delivers the count of unread items expired ahead of the consumer/group; if the 100-entry buffer is full, new notifications are dropped rather than blocking expiration.

| Method | Signature | Description |
| :--- | :--- | :--- |
| `NotificationReceiver::try_recv` | `pub fn try_recv(&self) -> std::result::Result<usize, NotificationTryRecvError>` | Non-blocking pop of the next expired-item count (`Err(Empty)` or `Err(Closed)`). |
| `NotificationReceiver::recv` | `pub fn recv(&self) -> Option<usize>` | Blocks until a notification arrives or the owner closes and drains (`None`). |
| `NotificationReceiver::recv_timeout` | `pub fn recv_timeout(&self, timeout: Duration) -> Result<Option<usize>>` | Blocks until notification, closure (`Ok(None)`), or timeout (`Err(QueueError::DeadlineExceeded)`). |
| `NotificationReceiver::recv_with_context` | `pub fn recv_with_context(&self, ctx: &CancelContext) -> Result<Option<usize>>` | Blocks until notification, closure (`Ok(None)`), or `ctx` cancellation/deadline. |
| `NotificationReceiver::len` | `pub fn len(&self) -> usize` | Number of currently buffered notifications. |
| `NotificationReceiver::is_empty` | `pub fn is_empty(&self) -> bool` | Returns `true` if zero notifications are buffered. |

---

## 5. Payloads and Memory Sizing

Memory accounting implements [ADR-0005](adr/0005-memory-estimation-strategy.md): inline `QueueData<T>` slot storage is charged **once per allocated chunk** (`default_chunk_overhead_bytes::<T>()`) so per-item accounting measures only **dynamic retained heap bytes** plus enqueue-event metadata strings (`queue_name.len() + event_type.len()`).

### `PayloadSize` Trait

```rust
pub trait PayloadSize: Clone + Send + Sync + 'static {
    fn payload_size_bytes(&self) -> Result<i64>;
}
```

Implementations report dynamic retained heap bytes (excluding `size_of::<Self>()`).

**Built-in `PayloadSize` implementations**:

| Type | Tracked Dynamic Bytes |
| :--- | :--- |
| `()`, `bool`, `char`, `i8`..`i128`, `isize`, `u8`..`u128`, `usize`, `f32`, `f64`, `&'static str`, `&'static [u8]` | `0` (fixed inline size already included in chunk overhead) |
| `String` | `self.capacity()` |
| `Box<str>`, `Arc<str>`, `Box<[u8]>`, `Arc<[u8]>` | `self.len()` |
| `Option<T>` | `0` for `None`; `inner.payload_size_bytes()` for `Some(inner)` |
| `Box<T>`, `Arc<T>` | `size_of::<T>() + (**self).payload_size_bytes()` |
| `Vec<T>` | `capacity * size_of::<T>()` + sum of element dynamic bytes (O(1) fast path for zero-dynamic primitive `T`) |
| `[T; N]` | `0` for zero-dynamic primitive `T`; else sum of element dynamic bytes |
| `BTreeMap<K, V>` | `map_backing_bytes(len, size_of::<K>(), size_of::<V>())` + key/value dynamic bytes |
| `HashMap<K, V, S>` (`S: BuildHasher + Clone + Send + Sync + 'static`) | `map_backing_bytes(len.max(capacity), size_of::<K>(), size_of::<V>())` + key/value dynamic bytes |
| `Arc<dyn Sizeable>` | `checked_sizeable_bytes(self.as_ref())` |
| `SizeableBox<S>` | `checked_sizeable_bytes(&self.0)` |
| `DynamicPayload` | Iterative bounded traversal (see [`DynamicPayload`](#dynamicpayload-enum)) |

```rust
use mpmc_queue::{PayloadSize, Queue, Result, add_i64, usize_to_i64};

#[derive(Clone, Debug, PartialEq, Eq)]
struct Event {
    topic: String,
    body: Vec<u8>,
}

impl PayloadSize for Event {
    fn payload_size_bytes(&self) -> Result<i64> {
        let topic_bytes = usize_to_i64(self.topic.capacity())?;
        let body_bytes = usize_to_i64(self.body.capacity())?;
        add_i64(topic_bytes, body_bytes)
    }
}

fn main() -> Result<()> {
    let queue: Queue<Event> = Queue::new("events");
    queue.try_enqueue(Event {
        topic: "orders".to_owned(),
        body: vec![1, 2, 3, 4],
    })?;
    queue.close();
    Ok(())
}
```

### `Sizeable`, `SizeableBox<S>`, and `checked_sizeable_bytes`

```rust
pub trait Sizeable: Send + Sync + fmt::Debug {
    fn size(&self) -> i64;
}

#[derive(Clone, Debug)]
pub struct SizeableBox<S: Sizeable + Clone + 'static>(pub S);

pub fn checked_sizeable_bytes(sizeable: &dyn Sizeable) -> Result<i64>
```

- `SizeableBox::new(inner: S) -> Self`, `SizeableBox::inner(&self) -> &S`, `SizeableBox::into_inner(self) -> S`.
- `checked_sizeable_bytes` asserts no queue locks are held, executes `sizeable.size()` inside `catch_unwind`, and returns `Err(QueueError::InvalidPayloadSize)` if the method panics or returns a negative count.

### `DynamicPayload` Enum

```rust
#[derive(Clone, Debug)]
pub enum DynamicPayload {
    Null,
    Bool(bool),
    Int(i64),
    Uint(u64),
    Float(f64),
    String(String),
    Bytes(Vec<u8>),
    List(Vec<DynamicPayload>),
    Map(BTreeMap<String, DynamicPayload>),
    Shared(Arc<DynamicPayload>),
    Custom(Arc<dyn Sizeable>),
    Opaque {
        value: Arc<dyn Any + Send + Sync>,
        bytes: i64,
    },
    Unsupported(&'static str),
}
```

Heterogeneous payload type and default type parameter of `Queue<T>`. Cloning is shallow (`Arc::clone`) for `Shared`, `Custom`, and `Opaque`.

**Constructors & Accessors**:
- `DynamicPayload::custom<S: Sizeable + 'static>(sizeable: S) -> Self`
- `DynamicPayload::shared(inner: DynamicPayload) -> Self`
- `DynamicPayload::opaque<T: Any + Send + Sync + 'static>(value: T, bytes: i64) -> Self`
- `as_str(&self) -> Option<&str>`
- `as_bytes(&self) -> Option<&[u8]>`
- `as_i64(&self) -> Option<i64>`
- `as_u64(&self) -> Option<u64>`
- `as_f64(&self) -> Option<f64>`
- `as_bool(&self) -> Option<bool>`
- `downcast_opaque<T: Any + Send + Sync + 'static>(&self) -> Option<&T>`

**`From` conversions**: Implemented for `()`, `bool`, `i32`, `i64`, `u32`, `u64`, `f64`, `String`, `&str`, `Vec<u8>`, `&[u8]`, `Vec<DynamicPayload>`, `BTreeMap<String, DynamicPayload>`, `Arc<DynamicPayload>`, and `Arc<dyn Sizeable>`.

**Iterative Traversal & Safety Rules**:
- Traversal uses an explicit stack bounded by `MAX_PAYLOAD_DEPTH` (`1_000`), `MAX_PAYLOAD_VISITS` (`1_000_000`), and `MAX_PAYLOAD_IDENTITIES` (`10_000` unique `Arc` pointers in `Shared`). Exceeding any budget returns `Err(QueueError::InvalidPayloadSize)`.
- **Root-only `Sizeable`**: `DynamicPayload::Custom` invokes `checked_sizeable_bytes` **only** when at the root (`depth == 0`). Nested `Custom` variants inside `List`, `Map`, or `Shared` are never invoked (ADR-0005).
- **Root scalar sizing**: At `depth == 0`, `Bool`, `Int`, `Uint`, and `Float` report `size_of::<bool / i64 / u64 / f64>()` (`1`, `8`, `8`, `8` bytes); when nested inside `List`/`Map`/`Shared`, their inline storage is already counted by the container's backing array so they contribute `0` additional bytes.
- **`Opaque` and `Unsupported`**: `Opaque { bytes, .. }` rejects `bytes < 0`; `Unsupported(kind)` always returns `Err(QueueError::InvalidPayloadSize)`.

### Checked Arithmetic Helpers

| Function | Signature | Description |
| :--- | :--- | :--- |
| `add_i64` | `pub fn add_i64(a: i64, b: i64) -> Result<i64>` | Checked non-negative `i64` addition; rejects negative inputs or overflow with `QueueError::InvalidPayloadSize`. |
| `mul_i64` | `pub fn mul_i64(a: i64, b: i64) -> Result<i64>` | Checked non-negative `i64` multiplication; rejects negative inputs or overflow with `QueueError::InvalidPayloadSize`. |
| `usize_to_i64` | `pub fn usize_to_i64(value: usize) -> Result<i64>` | Checked `usize -> i64` conversion; rejects values `> i64::MAX` with `QueueError::InvalidPayloadSize`. |

### `MemoryTracker` and `MemoryStats`

```rust
pub const BASE_QUEUE_DATA_SIZE: i64 = size_of::<QueueData<DynamicPayload>>() as i64;
pub const BASE_QUEUE_EVENT_SIZE: i64 = size_of::<QueueEvent>() as i64;

pub const fn default_chunk_overhead_bytes<T>() -> i64 // size_of::<[Option<QueueData<T>>; CHUNK_SIZE]>() + 384

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct MemoryStats {
    pub used_bytes: i64,
    pub max_bytes: i64,
    pub usage_percent: f64,
    pub is_near_limit: bool, // true when usage_percent > 90.0
}

#[derive(Debug)]
pub struct MemoryTracker { /* private */ }
```

| Method | Signature | Description |
| :--- | :--- | :--- |
| `MemoryTracker::new` | `pub fn new(max_memory: i64) -> Self` | Creates a tracker defaulting `<= 0` to `MAX_QUEUE_MEMORY` and using `default_chunk_overhead_bytes::<DynamicPayload>()`. |
| `MemoryTracker::with_chunk_overhead` | `pub fn with_chunk_overhead(max_memory: i64, chunk_overhead_bytes: i64) -> Self` | Creates a tracker with an explicit per-chunk structural byte charge. |
| `MemoryTracker::max_memory` | `pub fn max_memory(&self) -> i64` | Returns configured tracked memory cap in bytes. |
| `MemoryTracker::chunk_overhead_bytes` | `pub fn chunk_overhead_bytes(&self) -> i64` | Returns per-chunk structural overhead in bytes. |
| `MemoryTracker::estimate_queue_data_size_checked` | `pub fn estimate_queue_data_size_checked<T: PayloadSize>(&self, data: &QueueData<T>) -> Result<i64>` | Computes `event_metadata_bytes + payload_size_bytes` strictly outside all queue locks. |
| `MemoryTracker::estimate_queue_data_size` | `#[deprecated] pub fn estimate_queue_data_size<T: PayloadSize>(&self, data: &QueueData<T>) -> i64` | Deprecated wrapper returning `i64::MAX` on sizing failure. Use `estimate_queue_data_size_checked`. |
| `MemoryTracker::estimate_payload_size` | `pub fn estimate_payload_size<T: PayloadSize>(&self, payload: &T) -> Result<i64>` | Estimates dynamic bytes for a raw payload strictly outside all queue locks. |
| `MemoryTracker::reservation_bytes` | `pub fn reservation_bytes(&self, dynamic_bytes: i64, new_chunks: i64) -> Result<i64>` | Checked `dynamic_bytes + new_chunks * chunk_overhead_bytes`. |
| `MemoryTracker::reserve` | `pub fn reserve(&self, bytes: i64) -> Result<()>` | Atomically CAS-reserves `bytes` against `max_memory` (`InvalidPayloadSize` if `< 0`/overflow; `MemoryLimit` if over cap). |
| `MemoryTracker::rollback` | `pub fn rollback(&self, bytes: i64)` | Refunds reserved bytes for an aborted staged admission. |
| `MemoryTracker::can_add_data` | `pub fn can_add_data<T>(&self, data: &QueueData<T>) -> bool` | Checks if `data.size()` fits within remaining capacity. |
| `MemoryTracker::add_data` / `remove_data` | `pub fn add_data<T>(&self, data: &QueueData<T>)` / `pub fn remove_data<T>(&self, data: &QueueData<T>)` | Adds or releases `data.size()` bytes (release saturates at `0`). |
| `MemoryTracker::add_chunk` / `remove_chunk` | `pub fn add_chunk(&self)` / `pub fn remove_chunk(&self)` | Charges or releases one chunk's structural overhead. |
| `MemoryTracker::release_bytes` | `pub fn release_bytes(&self, bytes: i64)` | Releases `bytes`, saturating at `0`. |
| `MemoryTracker::release_expired` | `pub fn release_expired(&self, removed_item_bytes: i64, removed_chunks: i64)` | Single saturating atomic release of expired item bytes plus detached chunk overhead. |
| `MemoryTracker::memory_usage` | `pub fn memory_usage(&self) -> i64` | Current tracked bytes (`Acquire` load). |
| `MemoryTracker::memory_usage_percent` | `pub fn memory_usage_percent(&self) -> f64` | Current tracked memory percentage (`0.0..=100.0+`). |
| `MemoryTracker::is_near_limit` | `pub fn is_near_limit(&self) -> bool` | Returns `true` when `memory_usage_percent() > 90.0`. |
| `MemoryTracker::stats` | `pub fn stats(&self) -> MemoryStats` | Captures a point-in-time `MemoryStats` snapshot. |

---

## 6. Data, Configuration, Metrics, Storage, and Lock-Ordering Types

### `QueueData<T>` and `QueueEvent`

Implements [ADR-0004](adr/0004-queuedata-ownership-contract.md) (Shallow Ownership Contract): envelope metadata (`id`, `enqueue_event`, `created`, monotonic `created_instant`, internal trusted `size`) is value-cloned on admission and read, while `payload: T` is cloned via `T::clone` (shallow for `Arc`-backed payloads).

```rust
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueueEvent {
    pub timestamp: SystemTime,
    pub queue_name: String,
    pub event_type: String, // "enqueue" or "dequeue"
}

#[derive(Debug, Clone)]
pub struct QueueData<T = DynamicPayload> {
    pub id: u64,
    pub payload: T,
    pub enqueue_event: QueueEvent,
    pub created: SystemTime,
    // private: created_instant: Instant, size: i64
}
```

- **`QueueEvent` methods**:
  - `QueueEvent::enqueue(queue_name: impl Into<String>, timestamp: SystemTime) -> Self`
  - `QueueEvent::dequeue(queue_name: impl Into<String>, timestamp: SystemTime) -> Self`
- **`QueueData<T>` methods**:
  - `QueueData::new(payload: T, queue_name: impl Into<String>) -> Self` — assigns a globally unique, monotonically increasing non-zero `id` (`>= 1`).
  - `QueueData::size(&self) -> i64` — returns the stored trusted dynamic byte count (`0` before checked admission).
  - `#[deprecated] QueueData::set_size(&mut self, size: i64)` — sets local metadata only; checked queue and `ChunkedList` admission always overwrite it with trusted bytes.
  - `QueueData::enqueue_event(&self) -> &QueueEvent`
  - `QueueData::created_instant(&self) -> Instant` — monotonic instant used for clock-jump-safe TTL evaluation.
  - `QueueData::is_expired(&self, ttl: Duration) -> bool` — strict comparison (`self.created_instant.elapsed() > ttl`).
  - `QueueData::is_expired_at(&self, ttl: Duration, now: Instant) -> bool` — strict comparison (`now.saturating_duration_since(self.created_instant) > ttl`).
  - `QueueData::backdate(&mut self, age: Duration)` — shifts monotonic and wall-clock timestamps backward for deterministic tests without sleeping.

### `QueueConfig` and `NormalizedQueueConfig`

```rust
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueueConfig {
    pub ttl: Duration,                       // Default: DEFAULT_TTL (600s)
    pub max_memory: i64,                     // Default: MAX_QUEUE_MEMORY (1 MiB)
    pub max_items: i64,                      // Default: 0 (unlimited)
    pub max_consumer_history: i64,           // Default: 1000
    pub expiration_check_interval: Duration, // Default: DEFAULT_EXPIRATION_CHECK_INTERVAL (30s)
    pub consumer_eviction_timeout: Duration, // Default: Duration::ZERO (disabled)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NormalizedQueueConfig {
    pub ttl: Duration,
    pub expiration_enabled: bool,
    pub max_memory: i64,
    pub max_items: Option<i64>,
    pub max_consumer_history: usize,
    pub expiration_check_interval: Duration,
    pub consumer_eviction_timeout: Option<Duration>,
}
```

**Builder methods on `QueueConfig`**:
- `QueueConfig::new() -> Self` (same as `Default::default()`)
- `with_ttl(self, ttl: Duration) -> Self`
- `with_max_memory(self, max_memory: i64) -> Self`
- `with_max_items(self, max_items: i64) -> Self`
- `with_max_consumer_history(self, max_consumer_history: i64) -> Self`
- `with_expiration_check_interval(self, interval: Duration) -> Self`
- `with_consumer_eviction_timeout(self, timeout: Duration) -> Self`
- `normalize(&self) -> NormalizedQueueConfig`

**Normalization rules**:
- `max_memory <= 0` -> `MAX_QUEUE_MEMORY` (`1_048_576` bytes).
- `max_items <= 0` -> `None` (no item-count cap).
- `max_consumer_history <= 0` -> `0`.
- `expiration_check_interval == Duration::ZERO` -> `DEFAULT_EXPIRATION_CHECK_INTERVAL` (`30s`).
- `expiration_enabled` -> `!ttl.is_zero()`.
- `consumer_eviction_timeout == Duration::ZERO` -> `None` (automatic eviction disabled).

### Stats Structs (`QueueStats`, `ConsumerStats`, `ConsumerGroupStats`)

```rust
#[derive(Debug, Clone, PartialEq)]
pub struct QueueStats {
    pub name: String,
    pub total_items: i64,
    pub memory_usage: i64,
    pub memory_percent: f64,
    pub consumer_count: usize,
    pub created_at: SystemTime,
    pub ttl: Duration,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConsumerStats {
    pub id: String,
    pub group_name: Option<String>,
    pub last_read_time: SystemTime,
    pub unread_count: usize,
    pub history_len: usize,
    pub total_items_read: i64,
    pub closed: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConsumerGroupStats {
    pub name: String,
    pub member_count: usize,
    pub unread_count: usize,
    pub closed: bool,
}
```

### Metrics (`Metrics`, `QueueMetricsSnapshot`, `MetricsSnapshot`)

`Metrics` is the queue's singleton metrics collector (accessed via `Queue::metrics()`). It tracks both **monotonic lifetime counters** (used by Prometheus `*_total` counters) and a **resettable interval window** (`ArcSwap<MetricsWindow>`) with lock-free latency rings (`MAX_LATENCY_SAMPLES = 1000`).

| Method on `Metrics` | Signature | Description |
| :--- | :--- | :--- |
| `Metrics::snapshot` | `pub fn snapshot(&self) -> QueueMetricsSnapshot` | Lock-free snapshot of the current reset window combined with live queue gauges (queried with zero locks held). |
| `Metrics::legacy_snapshot` | `pub fn legacy_snapshot(&self) -> MetricsSnapshot` | Converts `self.snapshot()` into the Go-legacy `MetricsSnapshot`. |
| `Metrics::reset` | `pub fn reset(&self)` | Acquires orthogonal `MetricsLeaf` (`reset_lock`) to swap in a fresh interval window. Preserves live gauges and lifetime Prometheus counters. |
| `Metrics::get_prometheus_metrics` | `pub fn get_prometheus_metrics(&self) -> String` | Renders Prometheus 0.0.4 exposition text with `queue="<escaped_name>"` labels. |

```rust
#[derive(Debug, Clone, PartialEq)]
pub struct QueueMetricsSnapshot {
    pub queue_name: String,
    pub timestamp: SystemTime,
    pub total_items: i64,
    pub memory_usage: i64,
    pub memory_percent: f64,
    pub consumer_count: usize,
    pub enqueue_attempts: i64,
    pub enqueue_successes: i64,
    pub enqueued_items: i64,
    pub enqueue_errors: i64,
    pub dequeue_attempts: i64,
    pub dequeue_successes: i64,
    pub dequeued_items: i64,
    pub dequeue_errors: i64,
    pub total_expired: i64,
    pub memory_limit_hits: i64,
    pub avg_enqueue_latency: Duration,
    pub p95_enqueue_latency: Duration,
    pub enqueue_latency_samples: usize,
    pub avg_dequeue_latency: Duration,
    pub p95_dequeue_latency: Duration,
    pub dequeue_latency_samples: usize,
    pub enqueue_rate: f64,
    pub dequeue_rate: f64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct MetricsSnapshot {
    pub queue_name: String,
    pub timestamp: SystemTime,
    pub total_items: i64,
    pub memory_usage: i64,
    pub memory_percent: f64,
    pub consumer_count: usize,
    pub total_enqueued: i64,    // Maps to QueueMetricsSnapshot::enqueue_attempts
    pub total_dequeued: i64,    // Maps to QueueMetricsSnapshot::dequeue_successes
    pub total_expired: i64,
    pub enqueue_errors: i64,
    pub dequeue_errors: i64,
    pub memory_limit_hits: i64,
    pub avg_enqueue_latency: Duration,
    pub p95_enqueue_latency: Duration,
    pub avg_dequeue_latency: Duration,
    pub p95_dequeue_latency: Duration,
    pub enqueue_rate: f64,
    pub dequeue_rate: f64,
}
```

> **Legacy snapshot vs. Prometheus mapping note**: `From<QueueMetricsSnapshot> for MetricsSnapshot` maps `total_enqueued` to `enqueue_attempts` and `total_dequeued` to `dequeue_successes` (matching Go's legacy struct compatibility). By contrast, the deprecated Prometheus compatibility counters `mpmc_queue_enqueued_total` and `mpmc_queue_dequeued_total` export lifetime `enqueued_items` and `dequeued_items`. Prefer `QueueMetricsSnapshot` and the canonical `mpmc_queue_enqueued_items_total` / `mpmc_queue_dequeued_items_total` metrics for unambiguous item vs. call accounting.

**Prometheus 0.0.4 Metrics Exported by `get_prometheus_metrics()`** (all labeled with `{queue="<name>"}`):
- **Gauges (10)**: `mpmc_queue_depth`, `mpmc_queue_memory_bytes`, `mpmc_queue_memory_percent`, `mpmc_queue_consumers`, `mpmc_queue_enqueue_latency_avg_seconds`, `mpmc_queue_enqueue_latency_p95_seconds`, `mpmc_queue_dequeue_latency_avg_seconds`, `mpmc_queue_dequeue_latency_p95_seconds`, `mpmc_queue_enqueue_rate`, `mpmc_queue_dequeue_rate`.
- **Lifetime Counters (10 + 2 legacy aliases)**: `mpmc_queue_enqueue_attempts_total`, `mpmc_queue_enqueue_successes_total`, `mpmc_queue_enqueued_items_total`, `mpmc_queue_enqueue_errors_total`, `mpmc_queue_dequeue_attempts_total`, `mpmc_queue_dequeue_successes_total`, `mpmc_queue_dequeued_items_total`, `mpmc_queue_dequeue_errors_total`, `mpmc_queue_expired_total`, `mpmc_queue_memory_limit_hits_total`, plus deprecated aliases `mpmc_queue_enqueued_total` and `mpmc_queue_dequeued_total`.

See [Operations Guide](OPERATIONS.md) for Prometheus alerting rules and dashboards.

### Storage Primitives (`ChunkedList<T>`, `ChunkNode<T>`, Summaries)

Low-level storage building blocks implementing [ADR-0002](adr/0002-chunked-list-data-structure.md). Most applications interact only with `Queue<T>`, `Consumer<T>`, and `ConsumerGroup<T>`; these types are exposed for custom storage tooling, testing, and white-box inspection.

- **`ConsumerCursor`** (`#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]`):
  - `pub const fn is_issued(&self) -> bool` — `false` for `ConsumerCursor::default()`.
  - `pub const fn offset(&self) -> u64` — monotonic stream offset captured at checkpoint time.
- **`ChunkExpiredSummary`** (`#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]`):
  - Fields: `removed: usize`, `removed_bytes: i64`, `old_head: usize`, `new_head: usize`, `is_empty: bool`.
- **`ChunkRemovalInfo<T>`** (`#[derive(Debug, Clone)]`):
  - Fields: `chunk: Arc<ChunkNode<T>>`, `removed_count: usize`, `old_head: usize`, `new_head: usize`.
- **`ExpirationSweepSummary<T>`** (`#[derive(Debug, Clone)]`):
  - Fields: `total_removed: usize`, `total_removed_bytes: i64`, `removed_chunks: i64`, `new_first_chunk: Option<Arc<ChunkNode<T>>>`.
- **`has_backlog_from<T>`**:
  - `pub fn has_backlog_from<T>(total_items: &AtomicI64, chunk: Option<&Arc<ChunkNode<T>>>, index_in_chunk: usize) -> bool` — lock-free atomic check safe to call while holding `L3` or `L4`.
- **`ChunkNode<T>`**:
  - `new() -> Arc<Self>`, `id(&self) -> u64`, `size(&self) -> usize`, `head(&self) -> usize`, `is_full(&self) -> bool`, `is_empty(&self) -> bool`, `is_reclaimed(&self) -> bool`, `next(&self) -> Option<Arc<ChunkNode<T>>>`, `has_next(&self) -> bool`, `add(&self, data: QueueData<T>) -> bool`, `get_slot_value(&self, index: usize) -> Option<QueueData<T>> where T: Clone`, `remove_expired(&self, ttl: Duration) -> (usize, Vec<QueueData<T>>)`, `remove_expired_summary(&self, ttl: Duration, now: Instant) -> ChunkExpiredSummary`, `earliest_expiry(&self) -> Option<SystemTime>`, `earliest_expiry_instant(&self) -> Option<Instant>`.
- **`ChunkedList<T>`**:
  - Core methods: `new(memory_tracker: Arc<MemoryTracker>) -> Self`, `total_items(&self) -> i64`, `is_empty(&self) -> bool`, `chunk_count(&self) -> usize`, `base_offset(&self) -> u64`, `next_offset(&self) -> u64`, `clear_generation(&self) -> u64`, `memory_usage(&self) -> i64`, `memory_tracker(&self) -> &Arc<MemoryTracker>`, `first_chunk(&self) -> Option<Arc<ChunkNode<T>>>`, `last_chunk(&self) -> Option<Arc<ChunkNode<T>>>`, `has_backlog_from(&self, chunk: Option<&Arc<ChunkNode<T>>>, index_in_chunk: usize) -> bool`, `tail_free_slots(&self) -> usize`, `required_new_chunks(&self, item_count: usize) -> i64`, `reservation_bytes(&self, dynamic_bytes: i64, item_count: usize) -> Result<i64>`, `enqueue_one_validated(&mut self, data: QueueData<T>, size: i64) -> Result<()>`, `enqueue_batch_validated(&mut self, items: Vec<QueueData<T>>) -> Result<()>`, `remove_expired_data(&mut self, ttl: Duration) -> (usize, Vec<ChunkRemovalInfo<T>>)`, `remove_expired_summary_into(&mut self, ttl: Duration, now: Instant, removal_buf: &mut Vec<ChunkRemovalInfo<T>>) -> ExpirationSweepSummary<T>`, `clear(&mut self)`, `offset_at_position(&self, chunk: Option<&Arc<ChunkNode<T>>>, index: usize, trusted_owner: bool) -> Result<u64>`, `position_at_offset(&self, offset: u64) -> (Option<Arc<ChunkNode<T>>>, usize)`, `count_items_from(&self, chunk: Option<&Arc<ChunkNode<T>>>, index_in_chunk: usize) -> i64`, `iterate_from_unlocked<F>(start_chunk: Option<Arc<ChunkNode<T>>>, start_index: usize, callback: F)`, `iterate_from<F>(&self, start_chunk: Option<Arc<ChunkNode<T>>>, start_index: usize, callback: F)`.
  - Additional methods when `T: PayloadSize`: `enqueue(&mut self, data: QueueData<T>) -> Result<()>`, `enqueue_batch(&mut self, items: Vec<QueueData<T>>) -> Result<()>`.

### Lock-Ordering and Cache-Padding Primitives (`sync_order`)

Re-exported at crate root (`mpmc_queue::*`) to enforce [ADR-0003](adr/0003-concurrency-and-lock-hierarchy.md) in tests, debug builds, and release builds compiled with `--features lock-check` (zero-cost wrappers over `std::sync::{Mutex, RwLock}` in default release builds):

- **`CachePadded<T>`** (`#[repr(align(64))]`): `new(value: T) -> Self`, `into_inner(self) -> T`, `Deref`, `DerefMut`, `From<T>`, `Default`, `Debug`.
- **`LockLevel`** (`#[repr(u8)]`): `L0CleanupPublication` (`0`), `L1QueueSpine` (`1`), `L2ConsumerManager` (`2`), `L3ConsumerGroup` (`3`), `L4Consumer` (`4`), `L5ChunkNode` (`5`), `MetricsLeaf` (`100`), with `from_rank(u8) -> Self`, `is_metrics_leaf(self) -> bool`, `is_leaf(self) -> bool`, and `Display`.
- **`OrderedMutex<const LEVEL: u8, T>`**: `new(T)`, `level()`, `lock()`, `try_lock()`.
- **`OrderedRwLock<const LEVEL: u8, T>`**: `new(T)`, `level()`, `read()`, `write()`, `try_read()`, `try_write()`.
- **Level Type Aliases**: `L0Mutex<T>`, `L1RwLock<T>`, `L2RwLock<T>`, `L3Mutex<T>`, `L4Mutex<T>`, `L5RwLock<T>`, `MetricsMutex<T>`, `MetricsRwLock<T>`.
- **Submodule-only helpers (`mpmc_queue::sync_order::*`)**: `rank::*` numeric `u8` constants, guard types (`OrderedMutexGuard`, `OrderedRwLockReadGuard`, `OrderedRwLockWriteGuard`), and runtime assertion helpers (`assert_no_locks_held(&str)`, `assert_lock_held(LockLevel, &str)`, `assert_lock_not_held(LockLevel, &str)`, `held_locks() -> Vec<LockLevel>`).

---

## 7. Error Types and Precedence Rules

### `Result<T>` and `QueueError`

```rust
pub type Result<T> = std::result::Result<T, QueueError>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum QueueError {
    InvalidPredicate { reason: String },
    InvalidPayloadSize { reason: String },
    QueueClosed { operation: Option<String> },
    ConsumerNotFound { id: String },
    InvalidPosition { position: i64, reason: Option<String> },
    MemoryLimit { current: i64, max: i64, needed: i64 },
    QueueFull { max_items: i64 },
    FilterNotSupported,
    Cancelled,
    DeadlineExceeded,
    Other { message: String },
}
```

`QueueError` implements `std::fmt::Display` and `std::error::Error`.

| Variant | `Display` Format | Typical Source |
| :--- | :--- | :--- |
| `InvalidPredicate { reason }` | `invalid predicate: <reason>` | Predicate validation error. |
| `InvalidPayloadSize { reason }` | `invalid payload size: <reason>` | Negative/panicking `Sizeable`, `DynamicPayload::Unsupported`, negative `Opaque` bytes, traversal budget exceeded, or `i64` arithmetic overflow. |
| `QueueClosed { operation: Some(op) }` | `queue closed: cannot perform <op> operation` | Enqueue, registration, or cursor operation on a closed queue/consumer. |
| `QueueClosed { operation: None }` | `queue closed` | Generic closure error. |
| `ConsumerNotFound { id }` | `consumer not found: <id>` | Consumer ID lookup failure. |
| `InvalidPosition { position, reason }` | `invalid position <pos>: <reason>` (or `invalid position: <pos>`) | Unissued, cross-queue, cross-consumer, cleared, expired/out-of-range, or grouped cursor operation. |
| `MemoryLimit { current, max, needed }` | `memory limit exceeded: current=<c>, max=<m>, needed=<n>` | Tracked memory cap reached and either non-blocking, impossible, or expiration ineffective. |
| `QueueFull { max_items }` | `queue item limit reached: max=<m>` | `max_items` cap reached and either non-blocking, impossible, or expiration ineffective. |
| `FilterNotSupported` | `filtering operations are not supported for consumer groups` | `*_where` called on a `ConsumerGroup` or grouped `Consumer`. |
| `Cancelled` | `operation cancelled` | `CancelToken` cancelled via `CancelSource::cancel()`. |
| `DeadlineExceeded` | `operation deadline exceeded` | `CancelContext` timeout/deadline elapsed. |
| `Other { message }` | `<message>` | Empty or duplicate consumer group name, or internal error messages. |

### Error Constructors and Predicates

- **Constructors**: `QueueError::invalid_predicate`, `invalid_payload_size`, `queue_closed`, `closed`, `consumer_not_found`, `invalid_position`, `memory_limit`, `queue_full`, `other`.
- **Classification Predicates**:
  - `is_closed(&self) -> bool` (`QueueClosed`)
  - `is_cancelled(&self) -> bool` (`Cancelled`)
  - `is_deadline_exceeded(&self) -> bool` (`DeadlineExceeded`)
  - `is_context_error(&self) -> bool` (`Cancelled | DeadlineExceeded`)
  - `is_capacity_error(&self) -> bool` (`QueueFull | MemoryLimit`)
  - `is_memory_limit(&self) -> bool` (`MemoryLimit`)
  - `is_queue_full(&self) -> bool` (`QueueFull`)
  - `is_invalid_payload_size(&self) -> bool` (`InvalidPayloadSize`)

### Error Precedence Rules

1. **Blocking `enqueue_with_context` / `enqueue_batch_with_context`**:
   - Pre-entry: `ctx.check()` (`Cancelled` > `DeadlineExceeded`) -> `QueueClosed` -> empty batch returns `Ok(())` -> pre-lock sizing (`InvalidPayloadSize`).
   - Capacity rejection: `max_items` (`QueueFull`) is always evaluated **before** `max_memory` (`MemoryLimit`).
   - Wait wakeups: a **committed write** wins over late cancellation; otherwise `CancelContext` (`Cancelled` / `DeadlineExceeded`) outranks simultaneous queue shutdown (`QueueClosed`).
2. **Non-blocking `try_enqueue` / `try_enqueue_batch`**:
   - `QueueClosed` -> (for batch: empty returns `Ok(())`) -> pre-lock sizing (`InvalidPayloadSize`) -> `L1 (W)` recheck `QueueClosed` -> `QueueFull` -> `MemoryLimit`.
3. **Blocking `read_with_context`**:
   - Immediately readable data wins over simultaneous cancellation.
   - If empty: `ctx.err()` -> closure (`Ok(None)`).
4. **Filtered reads (`try_read_where`, `read_where`, `read_where_with_context`)**:
   - On grouped consumers, `Err(QueueError::FilterNotSupported)` is returned **first**, ahead of closed or cancelled checks.
5. **Group creation (`try_add_consumer_group`)**:
   - Empty/whitespace name (`Other`) -> `QueueClosed` -> duplicate name (`Other`).

---

## 8. Constants, Subtle Semantics, Thread-Safety, and Complexity

### Constants

| Constant | Type | Value | Description |
| :--- | :--- | :--- | :--- |
| `DEFAULT_TTL` | `Duration` | `600s` (10 min) | Default item retention TTL. |
| `DEFAULT_EXPIRATION_CHECK_INTERVAL` | `Duration` | `30s` | Default background expiration worker scan interval. |
| `CHUNK_SIZE` | `usize` | `1_000` | Fixed number of item slots stored inline per `ChunkNode`. |
| `DEFAULT_MAX_CONSUMER_HISTORY` | `usize` | `1_000` | Default per-consumer circular dequeue history capacity. |
| `MAX_QUEUE_MEMORY` | `i64` | `1_048_576` (1 MiB) | Default tracked memory limit per queue. |
| `MAX_LATENCY_SAMPLES` | `usize` | `1_000` | Circular latency sample ring size per metrics window. |
| `NOTIFICATION_CHANNEL_CAPACITY` | `usize` | `100` | Maximum buffered expired-item notifications per consumer/group. |
| `MAX_PAYLOAD_DEPTH` | `usize` | `1_000` | Maximum nesting depth during `DynamicPayload` sizing. |
| `MAX_PAYLOAD_IDENTITIES` | `usize` | `10_000` | Maximum deduplicated `Arc` pointers per `DynamicPayload` traversal. |
| `MAX_PAYLOAD_VISITS` | `usize` | `1_000_000` | Maximum visited nodes per `DynamicPayload` traversal. |
| `BASE_QUEUE_DATA_SIZE` | `i64` | `size_of::<QueueData<DynamicPayload>>()` | Baseline inline size of `QueueData<DynamicPayload>`. |
| `BASE_QUEUE_EVENT_SIZE` | `i64` | `size_of::<QueueEvent>()` | Baseline inline size of `QueueEvent`. |

### Subtle Semantics

- **Retained-log model**: Reading an item advances the consumer's (or group's) cursor; it does **not** remove the item from the queue. Items remain retained until TTL expiration or `Queue::close()`.
- **`set_ttl` vs. `disable_expiration`**: Calling `set_ttl(positive_duration)` updates the TTL and wakes blocked producers, but does **not** re-enable expiration if `disable_expiration()` was called. Call `enable_expiration()` explicitly to resume automatic expiration.
- **Zero-value `ConsumerCursor`**: `ConsumerCursor::default()` has `is_issued() == false` and is always rejected by `restore_cursor()`.
- **Epoch-fenced expiration**: Expiration waves publish monotonically increasing epochs; consumers ignore waves with `epoch <= last_applied_epoch` and preserve forward progress on live chunks. `force_expiration()` returns `0` once shutdown initiates.
- **RAII `Queue` and `NativeReceiver` drops**: Dropping the last `Queue<T>` clone blocks until the background expiration worker thread exits. Dropping a `NativeReceiver<T>` cancels and joins its feeder thread. Never drop either while holding any queue lock.
- **`QueueData::size()` before admission**: A standalone `QueueData::new(...)` has `size() == 0` until admitted via `Queue` or `ChunkedList`, which overwrites it with trusted dynamic bytes.

### Thread-Safety and Memory-Safety Guarantees

- **Zero `unsafe` code**: Enforced crate-wide via `#![forbid(unsafe_code)]`.
- **Concurrent access**: `Queue<T>`, `Consumer<T>`, `ConsumerGroup<T>`, `CancelContext`, `CancelSource`, `CancelToken`, `ReadySignal`, `DoneHandle`, `NotificationReceiver`, `MemoryTracker`, and `Metrics` are all safe to share across threads (`Send + Sync` when `T: Send + Sync`).
- **Strict lock hierarchy (ADR-0003)**: All locks obey `L0 -> L1 -> L2 -> L3 -> L4 -> L5`, with `MetricsLeaf` strictly orthogonal. Run `cargo test --release --features lock-check` to enable runtime lock-order and callback-isolation assertions in release builds.
- **Zero caller callbacks under locks**: `PayloadSize::payload_size_bytes`, `Sizeable::size`, `*_where` filter predicates, and `ChunkedList::iterate_from` callbacks always execute with zero queue or metrics locks held.
- **Acyclic ownership**: `Consumer`, `ConsumerGroup`, `ConsumerManager`, and `Metrics` hold only `Weak` references back to queue internals; detached chunks sever `next` links and mark themselves reclaimed so stale cursors cannot pin downstream memory.

### Time and Space Complexity Summary

Let $C = \text{CHUNK\_SIZE} = 1000$, $N$ be retained items, $K = \lceil N / C \rceil$ be active chunks, $M$ be active consumers/groups, and $B$ be batch size.

| Operation | Time Complexity | Extra Space | Notes |
| :--- | :--- | :--- | :--- |
| `try_enqueue` / `enqueue` | $O(1)$ amortized + payload sizing | $O(1)$ ($O(C)$ on chunk roll) | Lock-free RCU fan-out wakes $M$ readiness targets outside `L1`. |
| `try_enqueue_batch(B)` | $O(B)$ + payload sizing | $O(B)$ staging | Atomic all-or-nothing commit under one `L1 (W)` acquisition. |
| `try_read` / `read` | $O(1)$ amortized | $O(1)$ | Snapshot-before-read (`L4/L3 -> L1(R)+L5(R) -> L4/L3`). |
| `try_read_batch(L)` | $O(L)$ | $O(L)$ output `Vec` | Drains up to `L` items without blocking after the first item. |
| `try_read_where` / `read_where` | $O(S)$ for $S$ scanned items | $O(1)$ | Predicate runs completely unlocked per item. |
| `cursor` / `restore_cursor` | $O(K)$ | $O(1)$ | Scans live chunk headers (`K = N / 1000`); holds no chunk refs. |
| `unread_count` | $O(K)$ | $O(1)$ | Sums remaining live slots across chunks from cursor to tail. |
| `has_more_data` / `is_empty` | $O(1)$ | $O(1)$ | Lock-free atomic chunk/total checks. |
| `try_add_consumer` / `remove_consumer` | $O(M)$ snapshot rebuild | $O(M)$ RCU snapshot | Removals never lock `L1` (non-widening). |
| `force_expiration` (per wave) | $O(E + M)$ for $E$ expired items | $O(K_{\text{touched}})$ reused buffer | Phase 1 drops expired slots under `L1(W)+L5(W)`; Phase 2 notifies $M$ outside `L1`. |
| `get_metrics` / `get_prometheus_metrics` | $O(S_{\text{lat}} \log S_{\text{lat}})$ | $O(S_{\text{lat}})$ | Sorts at most `MAX_LATENCY_SAMPLES` (`1000`) durations for p95. |

---

## Related Documentation

- [Documentation Index](README.md) — Guide map and architecture decision records
- [Architecture Overview](ARCHITECTURE.md) — Components, ownership graph, and data flow
- [Concurrency & Internals](INTERNALS.md) — Lock hierarchy (`L0`–`L5`), Dekker readiness, two-phase expiration, and `LatencyRing`
- [Operations Guide](OPERATIONS.md) — Memory sizing, capacity planning, Prometheus catalog, and runbooks
- [Performance Characteristics](PERFORMANCE.md) — Throughput, latency, and allocation profiles
- [Benchmarking Guide](BENCHMARKING.md) — Running Criterion benchmarks and stress harnesses
- [Troubleshooting Guide](TROUBLESHOOTING.md) — Diagnosing backpressure, slow consumers, and shutdown issues
- [`qctl` Interactive CLI](QCTL.md) — Interactive command-line tool reference
- Architecture Decision Records: [ADR-0001](adr/0001-architecture-overview.md), [ADR-0002](adr/0002-chunked-list-data-structure.md), [ADR-0003](adr/0003-concurrency-and-lock-hierarchy.md), [ADR-0004](adr/0004-queuedata-ownership-contract.md), [ADR-0005](adr/0005-memory-estimation-strategy.md), [ADR-0006](adr/0006-consumer-registry-snapshots.md)
