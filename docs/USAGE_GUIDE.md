# `mpmc-queue` Usage Guide

This cookbook covers day-to-day and production usage of `mpmc-queue` in Rust: blocking vs. non-blocking contracts, cooperative cancellation, broadcast and competing topologies, atomic batches, readiness signaling, filtering, checkpoints, payload sizing, lifecycle management, migrations from standard Rust primitives, and deterministic unit testing.

## Table of Contents

- [1. Blocking vs. Non-Blocking Matrices](#1-blocking-vs-non-blocking-matrices)
- [2. Cooperative Cancellation (`CancelContext`, `CancelSource`, `CancelToken`)](#2-cooperative-cancellation-cancelcontext-cancelsource-canceltoken)
- [3. Consumer Topologies: Broadcast, Competing & Hybrid](#3-consumer-topologies-broadcast-competing--hybrid)
- [4. Atomic Batch Admission & `BatchRead<T>`](#4-atomic-batch-admission--batchreadt)
- [5. Readiness Signaling, Streaming & Expiration Notifications](#5-readiness-signaling-streaming--expiration-notifications)
- [6. Predicate Filtering](#6-predicate-filtering)
- [7. Cursor Checkpoints (`cursor()` & `restore_cursor()`)](#7-cursor-checkpoints-cursor--restore_cursor)
- [8. Payload Sizing Strategies & `DynamicPayload`](#8-payload-sizing-strategies--dynamicpayload)
- [9. Dynamic TTL, Inactivity Eviction & Graceful Shutdown](#9-dynamic-ttl-inactivity-eviction--graceful-shutdown)
- [10. Migration Guides](#10-migration-guides)
- [11. Real-World Architecture Recipes](#11-real-world-architecture-recipes)
- [12. Deterministic Unit-Testing Patterns](#12-deterministic-unit-testing-patterns)

---

## 1. Blocking vs. Non-Blocking Matrices

### Producer Admission Matrix (`Queue<T>`)

Every admission method computes trusted payload bytes **before** acquiring any lock and checks `max_items` **before** `max_memory`.

| Method | Blocks on Full Capacity? | Honors `CancelContext`? | Empty Batch Behavior | Typical Error Variants |
| :--- | :--- | :--- | :--- | :--- |
| `try_enqueue(payload)` | Never | N/A | N/A | `QueueFull`, `MemoryLimit`, `QueueClosed`, `InvalidPayloadSize` |
| `enqueue(payload)` | Only when expiration can reclaim capacity* | No | N/A | `QueueFull`, `MemoryLimit`, `QueueClosed`, `InvalidPayloadSize` |
| `enqueue_with_context(&ctx, payload)` | Only when expiration can reclaim capacity* | Yes | N/A | `Cancelled`, `DeadlineExceeded`, `QueueFull`, `MemoryLimit`, `QueueClosed`, `InvalidPayloadSize` |
| `try_enqueue_batch(vec)` | Never | N/A | `Ok(())` without acquiring `L1` | `QueueFull`, `MemoryLimit`, `QueueClosed`, `InvalidPayloadSize` |
| `enqueue_batch(vec)` | Only when expiration can reclaim capacity* | No | `Ok(())` without acquiring `L1` | `QueueFull`, `MemoryLimit`, `QueueClosed`, `InvalidPayloadSize` |
| `enqueue_batch_with_context(&ctx, vec)` | Only when expiration can reclaim capacity* | Yes | `Ok(())` without acquiring `L1` | `Cancelled`, `DeadlineExceeded`, `QueueFull`, `MemoryLimit`, `QueueClosed`, `InvalidPayloadSize` |

**\*Fail-Fast Capacity Rule**: Blocking `enqueue*` waits for capacity **only while**:
1. `expiration_enabled == true` and `ttl > Duration::ZERO`,
2. the background expiration worker is running with `expiration_check_interval > Duration::ZERO`, and
3. the item or batch is not inherently larger than total configured `max_items` or `max_memory`.

If any of those conditions is false (or becomes false via `disable_expiration()` or `set_ttl(Duration::ZERO)` while waiting), blocking enqueue wakes up and fails fast with `QueueError::QueueFull` or `QueueError::MemoryLimit`.

### Consumer Read Matrix (`Consumer<T>`)

| Method | Blocks? | Return Type | When Empty & Open | When Closed (No Unread Data) | Group Member Support |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `try_read()` | No | `Option<QueueData<T>>` | `None` | `None` | Yes |
| `read()` | Yes | `Option<QueueData<T>>` | Blocks until item or close | `None` | Yes |
| `read_with_context(&ctx)` | Yes | `Result<Option<QueueData<T>>>` | Blocks until item, close, or `ctx` | `Ok(None)` | Yes |
| `try_read_batch(limit)` | No | `Vec<QueueData<T>>` | Empty `Vec` | Empty `Vec` | Yes |
| `read_batch(limit)` | Yes | `Option<Vec<QueueData<T>>>` | Blocks for 1st item, then drains up to `limit` | `None` | Yes |
| `read_batch_with_context(&ctx, limit)` | Yes | `BatchRead<T>` | Blocks for 1st item, then drains up to `limit` | `BatchRead { items: None, error: None }` | Yes |
| `try_read_where(pred)` | No | `Result<Option<QueueData<T>>>` | `Ok(None)` | `Ok(None)` | `Err(FilterNotSupported)` |
| `read_where(pred)` | Yes | `Result<Option<QueueData<T>>>` | Blocks until match or close | `Ok(None)` | `Err(FilterNotSupported)` |
| `read_where_with_context(&ctx, pred)` | Yes | `Result<Option<QueueData<T>>>` | Blocks until match, close, or `ctx` | `Ok(None)` | `Err(FilterNotSupported)` |

---

## 2. Cooperative Cancellation (`CancelContext`, `CancelSource`, `CancelToken`)

`CancelContext` provides lightweight, zero-async-runtime cooperative cancellation and deadlines across all `*_with_context` methods and wait handles.

### Constructors & Inspection

```rust
use std::time::{Duration, Instant};
use mpmc_queue::{CancelContext, CancelToken};

// Non-cancelling background context (const, zero allocations)
let bg = CancelContext::background();

// Manual cancellation pair
let (source, token) = CancelToken::new();
let ctx_token = CancelContext::with_token(token.clone());

// Relative timeout or absolute monotonic deadline
let ctx_timeout = CancelContext::with_timeout(Duration::from_millis(250));
let ctx_deadline = CancelContext::with_deadline(Instant::now() + Duration::from_secs(2));

// Combined manual token + deadline (whichever triggers first wins)
let ctx_both = CancelContext::with_token_and_timeout(token.clone(), Duration::from_secs(5));
let ctx_both_abs = CancelContext::with_token_and_deadline(token, Instant::now() + Duration::from_secs(5));

assert!(!bg.is_done());
assert!(ctx_timeout.remaining().is_some());
source.cancel();
assert!(ctx_token.is_done());
assert!(ctx_both.check().is_err()); // Err(QueueError::Cancelled)
```

### Shared Service Shutdown Token Across Multiple Workers

Clone `CancelToken` freely across threads while keeping one `CancelSource` in your shutdown coordinator:

```rust
use std::thread;
use std::time::Duration;
use mpmc_queue::{CancelContext, CancelToken, Queue, QueueError};

fn run_cancellable_workers(queue: &Queue<String>) -> Result<(), QueueError> {
    let (shutdown_src, shutdown_tok) = CancelToken::new();
    let group = queue.try_add_consumer_group("workers")?;

    let mut handles = Vec::new();
    for worker_id in 0..3 {
        let member = group.add_consumer()?;
        let tok = shutdown_tok.clone();
        handles.push(thread::spawn(move || {
            let ctx = CancelContext::with_token(tok);
            loop {
                match member.read_with_context(&ctx) {
                    Ok(Some(item)) => {
                        println!("worker-{worker_id}: {}", item.payload);
                    }
                    Ok(None) => break, // Queue or group closed cleanly
                    Err(QueueError::Cancelled) => break, // Cooperative stop
                    Err(err) => {
                        eprintln!("worker-{worker_id} error: {err}");
                        break;
                    }
                }
            }
        }));
    }

    queue.try_enqueue("job-1".to_owned())?;
    thread::sleep(Duration::from_millis(20));

    // Signal all workers to exit promptly, even if the queue remains open.
    shutdown_src.cancel();
    for handle in handles {
        handle.join().expect("worker join");
    }
    Ok(())
}
```

### Precedence Guarantee

When readable data is already available in the log **at the same time** a `CancelContext` is cancelled or expired, `read_with_context` returns `Ok(Some(item))` first (readable data wins over simultaneous cancellation). Only when the consumer must wait does cancellation or deadline expiration interrupt the call with `Err(QueueError::Cancelled)` or `Err(QueueError::DeadlineExceeded)`.

---

## 3. Consumer Topologies: Broadcast, Competing & Hybrid

### Broadcast Topology (Independent Consumers)

Every call to `queue.try_add_consumer()` (or `queue.add_consumer() -> Option<Consumer<T>>`) creates a consumer with its own UUID, cursor starting at the oldest currently retained item, and bounded `DequeueRecord` ring buffer:

```rust
use mpmc_queue::Queue;

fn broadcast_example() -> Result<(), Box<dyn std::error::Error>> {
    let q: Queue<String> = Queue::new("broadcast");
    q.try_enqueue("alpha".to_owned())?;
    q.try_enqueue("beta".to_owned())?;

    let c1 = q.try_add_consumer()?;
    let c2 = q.try_add_consumer()?;

    // Independent cursors: c1 and c2 both see alpha then beta.
    assert_eq!(c1.unread_count(), 2);
    assert_eq!(c2.unread_count(), 2);
    assert_eq!(c1.try_read().unwrap().payload, "alpha");
    assert_eq!(c2.try_read().unwrap().payload, "alpha");

    // Per-consumer history ring (default capacity 1,000)
    assert_eq!(c1.dequeue_history().len(), 1);
    assert!(c1.has_more_data());

    q.close();
    Ok(())
}
```

### Competing Topology (`ConsumerGroup<T>`)

A `ConsumerGroup<T>` maintains a single shared cursor under `L3`. Calling `group.add_consumer()` (or `group.try_add_consumer()`) attaches a member `Consumer<T>` whose reads advance the shared cursor atomically:

```rust
use mpmc_queue::Queue;

fn competing_group_example() -> Result<(), Box<dyn std::error::Error>> {
    let q: Queue<u64> = Queue::new("tasks");
    for id in 0..6 {
        q.try_enqueue(id)?;
    }

    let group = q.try_add_consumer_group("pool")?;
    let w1 = group.add_consumer()?;
    let w2 = group.add_consumer()?;

    assert!(w1.is_grouped());
    assert_eq!(w1.group_name(), Some("pool"));

    // Direct non-blocking read on the group itself is also supported:
    let first = group.try_read().unwrap().payload;
    let second = w1.try_read().unwrap().payload;
    let third = w2.try_read().unwrap().payload;
    assert_eq!((first, second, third), (0, 1, 2));

    let gstats = group.stats();
    assert_eq!(gstats.member_count, 2);
    assert_eq!(gstats.unread_count, 3);

    // Closing a group closes all member consumers without closing the queue.
    group.close();
    assert!(w1.is_closed());
    assert!(!q.is_closed());

    q.close();
    Ok(())
}
```

### Hybrid Topology (Audit + Competing Workers on One Queue)

Because reads are non-destructive, independent consumers and multiple named consumer groups coexist cleanly on the same `Queue<T>`:

```rust
use mpmc_queue::Queue;

fn hybrid_topology() -> Result<(), Box<dyn std::error::Error>> {
    let orders: Queue<String> = Queue::new("orders");

    // 1. Independent audit log consumer sees every order
    let audit = orders.try_add_consumer()?;
    // 2. Competing payment workers split every order once
    let payments = orders.try_add_consumer_group("payments")?;
    let pay_w1 = payments.add_consumer()?;
    let pay_w2 = payments.add_consumer()?;
    // 3. Competing shipping workers ALSO split every order once
    let shipping = orders.try_add_consumer_group("shipping")?;
    let ship_w1 = shipping.add_consumer()?;

    orders.try_enqueue_batch(vec!["ord-1".into(), "ord-2".into()])?;

    // Audit sees both
    assert_eq!(audit.try_read_batch(10).len(), 2);
    // Payment workers split both
    assert!(pay_w1.try_read().is_some());
    assert!(pay_w2.try_read().is_some());
    assert!(pay_w1.try_read().is_none());
    // Shipping group independently sees both
    assert_eq!(ship_w1.try_read_batch(10).len(), 2);

    orders.close();
    Ok(())
}
```

### Registry Inspection & Explicit Removal

```rust
use mpmc_queue::Queue;

fn manage_registry(queue: &Queue<String>) -> Result<(), Box<dyn std::error::Error>> {
    let c = queue.try_add_consumer()?;
    let id = c.id().to_owned();

    assert_eq!(queue.consumer_count(), 1);
    assert!(queue.get_consumer(&id).is_some());

    for stats in queue.get_consumer_stats() {
        println!(
            "consumer={} group={:?} unread={} total_read={} closed={}",
            stats.id, stats.group_name, stats.unread_count, stats.total_items_read, stats.closed
        );
    }

    // Non-widening removal (acquires L0 -> L2 -> L4 without blocking L1 producers)
    assert!(queue.remove_consumer(&id));
    assert!(c.is_closed());
    Ok(())
}
```

---

## 4. Atomic Batch Admission & `BatchRead<T>`

### All-or-Nothing Batch Enqueue

`try_enqueue_batch`, `enqueue_batch`, and `enqueue_batch_with_context` pre-size every payload outside all locks, compute the exact number of new `1,000`-slot chunks required, reserve total bytes atomically, and stage multi-chunk chains before publishing. If **any** item has an invalid size or the batch exceeds `max_items` or `max_memory`, **zero items** are committed and all reserved bytes are rolled back:

```rust
use std::time::Duration;
use mpmc_queue::{CancelContext, Queue, QueueConfig, QueueError};

fn batch_admission() -> Result<(), QueueError> {
    let q: Queue<String> = Queue::with_config(
        "batch-demo",
        QueueConfig::default().with_max_items(3),
    );

    // Empty batch is a zero-lock no-op.
    q.try_enqueue_batch(Vec::new())?;

    // Atomic rejection: 4 items > max_items(3) -> 0 items admitted.
    let too_big = vec!["a".into(), "b".into(), "c".into(), "d".into()];
    assert!(matches!(
        q.try_enqueue_batch(too_big),
        Err(QueueError::QueueFull { max_items: 3 })
    ));
    assert!(q.is_empty());

    // Succeeds atomically.
    let ctx = CancelContext::with_timeout(Duration::from_millis(50));
    q.enqueue_batch_with_context(&ctx, vec!["a".into(), "b".into(), "c".into()])?;
    assert_eq!(q.get_queue_stats().total_items, 3);

    q.close();
    Ok(())
}
```

### Bounded Batch Reads & Lossless `BatchRead<T>`

When reading with a deadline via `read_batch_with_context(&ctx, limit)`, a context can expire **after** one or more items have already been removed from the consumer's cursor. Rather than discarding those items behind an `Err(...)`, `mpmc-queue` returns `BatchRead<T> { items: Option<Vec<QueueData<T>>>, error: Option<QueueError> }`:

| `items` | `error` | Meaning |
| :--- | :--- | :--- |
| `None` | `None` | `limit == 0`, or consumer/group/queue closed before any item was read. |
| `None` | `Some(err)` | `ctx` cancelled or timed out before the first item arrived. |
| `Some(vec)` | `None` | Cleanly collected `1..=limit` items (first item may have waited; subsequent items drained non-blockingly). |
| `Some(vec)` | `Some(err)` | Collected `>= 1` items, then `ctx` ended before reaching `limit`. **Process `vec` before handling `err`!** |

```rust
use std::time::Duration;
use mpmc_queue::{BatchRead, CancelContext, Consumer, QueueError};

fn drain_batch(consumer: &Consumer<String>) -> Result<(), QueueError> {
    let ctx = CancelContext::with_timeout(Duration::from_millis(100));
    let BatchRead { items, error } = consumer.read_batch_with_context(&ctx, 64);

    // Always process any returned items first so partial batches are never lost.
    if let Some(batch) = items {
        for item in batch {
            println!("processed id={} payload={}", item.id, item.payload);
        }
    }

    match error {
        None => Ok(()),
        Some(QueueError::DeadlineExceeded) => Ok(()),
        Some(err) => Err(err),
    }
}
```

---

## 5. Readiness Signaling, Streaming & Expiration Notifications

### Level-Triggered `ReadySignal` (`ready()`)

`consumer.ready()` and `group.ready()` return a `ReadySignal` backed by an **observational** generation that is completely isolated from blocking `read*` eligibility wakeups. Calling `ready()` never steals a wakeup from another thread blocked in `read()`, and when backlog already exists, `ready()` takes a zero-allocation satisfied fast path.

```rust
use std::time::Duration;
use mpmc_queue::{CancelContext, Queue};

fn poll_with_ready_signal(queue: &Queue<String>) -> Result<(), Box<dyn std::error::Error>> {
    let consumer = queue.try_add_consumer()?;
    let signal = consumer.ready();

    if !signal.is_ready() {
        // Wait up to 50ms for backlog (or terminal close) without holding any lock.
        let became_ready = signal.wait_timeout(Duration::from_millis(50));
        if !became_ready {
            return Ok(());
        }
    }

    // Or wait with a CancelContext:
    let ctx = CancelContext::with_timeout(Duration::from_millis(50));
    let _ = consumer.ready().wait_with_context(&ctx);

    while let Some(item) = consumer.try_read() {
        println!("got {}", item.payload);
    }
    Ok(())
}
```

### Channel-Style Streaming with `NativeReceiver<T>` (`native_channel(ctx)`)

`consumer.native_channel(ctx)` spawns a dedicated background feeder thread that forwards items through a capacity-1 rendezvous slot into a `NativeReceiver<T>`. Note that `ctx` is passed **by value** (`CancelContext`):

- Implements `Iterator<Item = QueueData<T>>` (`for item in rx { ... }`).
- Supports `try_recv()` (`Err(NativeTryRecvError::Empty | Closed)`), `recv()`, `recv_timeout(Duration)`, and `recv_with_context(&ctx)`.
- Dropping `NativeReceiver<T>` cancels its internal feeder token and joins the feeder thread cleanly (no leaked threads).

```rust
use std::time::Duration;
use mpmc_queue::{CancelContext, NativeTryRecvError, Queue};

fn stream_items(queue: &Queue<String>) -> Result<(), Box<dyn std::error::Error>> {
    let consumer = queue.try_add_consumer()?;
    queue.try_enqueue_batch(vec!["one".into(), "two".into()])?;

    let rx = consumer.native_channel(CancelContext::with_timeout(Duration::from_millis(100)));

    match rx.try_recv() {
        Ok(item) => println!("try_recv: {}", item.payload),
        Err(NativeTryRecvError::Empty) => println!("feeder still priming"),
        Err(NativeTryRecvError::Closed) => println!("stream ended"),
    }

    // Iterate remaining items until ctx expires or queue closes.
    for item in rx {
        println!("streamed: {}", item.payload);
    }
    Ok(())
}
```

### Expiration Notifications (`notification_channel()`)

When a TTL expiration wave skips unread items ahead of a consumer or consumer group, the queue delivers the skipped item count through a bounded non-blocking channel (`NOTIFICATION_CHANNEL_CAPACITY = 100`). If the receiver falls behind and the channel fills, excess notifications are dropped rather than stalling expiration:

```rust
use mpmc_queue::{NotificationTryRecvError, Queue};

fn check_expired_skips(queue: &Queue<String>) -> Result<(), Box<dyn std::error::Error>> {
    let consumer = queue.try_add_consumer()?;
    let notif = consumer.notification_channel();

    match notif.try_recv() {
        Ok(skipped_count) => {
            eprintln!("warning: {skipped_count} unread items expired before consumer caught up");
        }
        Err(NotificationTryRecvError::Empty) => {}
        Err(NotificationTryRecvError::Closed) => {}
    }

    println!("pending notifications: {} (empty={})", notif.len(), notif.is_empty());
    Ok(())
}
```

---

## 6. Predicate Filtering

Independent consumers support three predicate-filtered read methods:

- `consumer.try_read_where(|data| ...)`
- `consumer.read_where(|data| ...)`
- `consumer.read_where_with_context(&ctx, |data| ...)`

Key guarantees:
1. **Zero locks held during predicate execution**: `QueueData<T>` is read and cloned outside `L0`–`L5` before your closure runs (verified by `assert_no_locks_held`).
2. **Cursor advances past non-matches**: Rejected items are skipped for *this* consumer only; other consumers and groups still see them.
3. **Unsupported on groups**: Calling `*_read_where*` on a `ConsumerGroup<T>` or any member `Consumer<T>` belonging to a group immediately returns `Err(QueueError::FilterNotSupported)`—even ahead of closed or cancelled checks.

```rust
use mpmc_queue::{Queue, QueueError};

fn filter_demo() -> Result<(), QueueError> {
    let q: Queue<i64> = Queue::new("numbers");
    q.try_enqueue_batch(vec![1, 2, 3, 4, 5])?;

    let evens = q.try_add_consumer()?;
    let mut collected = Vec::new();
    while let Some(item) = evens.try_read_where(|d| d.payload % 2 == 0)? {
        collected.push(item.payload);
    }
    assert_eq!(collected, vec![2, 4]);

    // Consumer groups and group members reject predicate filtering explicitly.
    let group = q.try_add_consumer_group("workers")?;
    let member = group.add_consumer()?;
    assert!(matches!(
        group.try_read_where(|_| true),
        Err(QueueError::FilterNotSupported)
    ));
    assert!(matches!(
        member.try_read_where(|_| true),
        Err(QueueError::FilterNotSupported)
    ));

    q.close();
    Ok(())
}
```

---

## 7. Cursor Checkpoints (`cursor()` & `restore_cursor()`)

Independent consumers can capture opaque, validated stream checkpoints (`ConsumerCursor`) and rewind or replay within the currently retained log window.

### Transactional Retry / Rollback Pattern

```rust
use mpmc_queue::{ConsumerCursor, Queue, QueueError};

fn transactional_consume(
    queue: &Queue<String>,
    mut process: impl FnMut(&str) -> bool,
) -> Result<(), QueueError> {
    let consumer = queue.try_add_consumer()?;

    // Save checkpoint before attempting downstream side effect.
    let checkpoint: ConsumerCursor = consumer.cursor()?;
    assert!(checkpoint.is_issued());
    let saved_offset = checkpoint.offset();

    if let Some(item) = consumer.try_read() {
        if !process(&item.payload) {
            // Rewind consumer back to saved_offset so the item will be retried.
            consumer.restore_cursor(&checkpoint)?;
            println!("rolled back consumer to offset {saved_offset}");
        }
    }
    Ok(())
}
```

### Validation & Error Matrix for `cursor()` / `restore_cursor()`

`ConsumerCursor` is a lightweight `Copy` value (`queue_id`, `consumer_id`, `offset`, `clear_generation`, `issued`). It holds **no** `Arc<ChunkNode<T>>` references, so storing a checkpoint never pins memory or prevents TTL expiration.

| Condition | Error Returned |
| :--- | :--- |
| Called on a `ConsumerGroup` member | `QueueError::InvalidPosition { position: 0, .. }` |
| `ConsumerCursor::default()` (unissued) passed to `restore_cursor` | `QueueError::InvalidPosition { position: 0, .. }` |
| Cursor belongs to a different `Queue` instance | `QueueError::InvalidPosition { .. }` |
| Cursor belongs to a different `Consumer` UUID | `QueueError::InvalidPosition { .. }` |
| Queue was cleared since checkpoint was captured (`clear_generation` changed) | `QueueError::InvalidPosition { .. }` |
| `cursor.offset()` fell behind `base_offset` (items expired) or exceeded `next_offset` | `QueueError::InvalidPosition { .. }` |
| Consumer or queue is closed / shutting down / removed | `QueueError::QueueClosed { .. }` |

---

## 8. Payload Sizing Strategies & `DynamicPayload`

`mpmc-queue` estimates dynamic heap bytes strictly outside locks before admission (ADR-0005). Inline `size_of::<QueueData<T>>()` bytes are charged once per `1,000`-slot chunk via `default_chunk_overhead_bytes::<T>()` and must **not** be double-counted in `PayloadSize::payload_size_bytes`.

### Built-In `PayloadSize` Accounting Rules

| Rust Type | Dynamic Bytes Charged |
| :--- | :--- |
| `()`, `bool`, `char`, `i8`..`i128`, `isize`, `u8`..`u128`, `usize`, `f32`, `f64`, `&'static str`, `&'static [u8]` | `0` |
| `String` | `self.capacity()` |
| `Box<str>`, `Arc<str>` | `self.len()` |
| `Box<[u8]>`, `Arc<[u8]>` | `self.len()` |
| `Vec<T>` | `self.capacity() * size_of::<T>()` + element dynamic bytes (skipped for zero-dynamic primitives) |
| `[T; N]` | Sum of element dynamic bytes (skipped for zero-dynamic primitives) |
| `Option<T>` | Inner `payload_size_bytes()` if `Some`, else `0` |
| `Box<T>`, `Arc<T>` | `size_of::<T>()` + inner `payload_size_bytes()` |
| `BTreeMap<K, V>` | Power-of-two bucket estimate from `self.len()` + key/value dynamic bytes |
| `HashMap<K, V, S>` | Power-of-two bucket estimate from `self.len().max(self.capacity())` + key/value dynamic bytes |
| `SizeableBox<S>`, `Arc<dyn Sizeable>` | `checked_sizeable_bytes(...)` (catches panics, rejects `< 0`) |
| `DynamicPayload` | Iterative bounded traversal (`MAX_PAYLOAD_DEPTH`, `MAX_PAYLOAD_IDENTITIES`, `MAX_PAYLOAD_VISITS`) |

### Shallow-Clone Sharing with `Arc` (ADR-0004)

`QueueData<T>` clones its metadata envelope (`id`, `enqueue_event`, `created`) by value on admission and read, while cloning `payload` via `T::clone`. For large immutable payloads read by many broadcast consumers, wrap your payload in `Arc<[u8]>`, `Arc<str>`, or `Arc<MyStruct>` so reads are `O(1)` atomic refcount increments instead of deep copies:

```rust
use std::sync::Arc;
use mpmc_queue::Queue;

fn zero_copy_fanout() -> Result<(), Box<dyn std::error::Error>> {
    let q: Queue<Arc<[u8]>> = Queue::new("frames");
    let c1 = q.try_add_consumer()?;
    let c2 = q.try_add_consumer()?;

    let frame: Arc<[u8]> = Arc::from(vec![0u8; 4096]);
    q.try_enqueue(Arc::clone(&frame))?;

    let d1 = c1.try_read().unwrap();
    let d2 = c2.try_read().unwrap();
    assert!(Arc::ptr_eq(&d1.payload, &d2.payload));

    q.close();
    Ok(())
}
```

### Custom `PayloadSize` with Overflow-Safe Helpers

Use `add_i64`, `mul_i64`, and `usize_to_i64` from `mpmc_queue` so arithmetic overflow becomes `QueueError::InvalidPayloadSize` rather than wrapping or panicking:

```rust
use mpmc_queue::{PayloadSize, QueueError, add_i64, usize_to_i64};

#[derive(Clone, Debug)]
struct MetricSample {
    name: String,
    tags: Vec<(String, String)>,
    value: f64,
}

impl PayloadSize for MetricSample {
    fn payload_size_bytes(&self) -> Result<i64, QueueError> {
        let mut total = self.name.payload_size_bytes()?;
        total = add_i64(total, usize_to_i64(self.tags.capacity() * std::mem::size_of::<(String, String)>())?)?;
        for (k, v) in &self.tags {
            total = add_i64(total, k.payload_size_bytes()?)?;
            total = add_i64(total, v.payload_size_bytes()?)?;
        }
        Ok(total)
    }
}
```

### Custom `Sizeable` & `SizeableBox<S>`

When you prefer a simple `fn size(&self) -> i64` trait (matching Go's `Sizeable`), implement `Sizeable`. If `size()` panics or returns a negative number, checked admission catches it and returns `QueueError::InvalidPayloadSize`:

```rust
use mpmc_queue::{Queue, QueueError, Sizeable, SizeableBox};

#[derive(Clone, Debug)]
struct Packet(Vec<u8>);

impl Sizeable for Packet {
    fn size(&self) -> i64 {
        self.0.capacity() as i64
    }
}

fn sizeable_demo() -> Result<(), QueueError> {
    let q: Queue<SizeableBox<Packet>> = Queue::new("packets");
    q.try_enqueue(SizeableBox::new(Packet(vec![7; 512])))?;
    q.close();
    Ok(())
}
```

### Heterogeneous `DynamicPayload` (Default Type Parameter of `Queue`)

When you omit the type parameter (`let q = Queue::new("events");`), `Queue` defaults to `Queue<DynamicPayload>`. All 13 variants of `DynamicPayload`:

- Scalars: `Null`, `Bool(bool)`, `Int(i64)`, `Uint(u64)`, `Float(f64)`
- Heap values: `String(String)`, `Bytes(Vec<u8>)`
- Containers: `List(Vec<DynamicPayload>)`, `Map(BTreeMap<String, DynamicPayload>)`
- Shared graph node: `Shared(Arc<DynamicPayload>)` (deduplicates identical `Arc` pointers up to `MAX_PAYLOAD_IDENTITIES = 10_000`)
- Root-only custom sizeable: `Custom(Arc<dyn Sizeable>)` (accepted at root `depth == 0`; nested `Custom` returns `InvalidPayloadSize`)
- Shared opaque value: `Opaque { value: Arc<dyn Any + Send + Sync>, bytes: i64 }` (`bytes` must be `>= 0`)
- Unsupported sentinel: `Unsupported(&'static str)` (always rejected with `QueueError::InvalidPayloadSize`)

Traversal is iterative (no stack overflow) and bounded by `MAX_PAYLOAD_DEPTH = 1_000`, `MAX_PAYLOAD_IDENTITIES = 10_000`, and `MAX_PAYLOAD_VISITS = 1_000_000`.

```rust
use std::collections::BTreeMap;
use std::sync::Arc;
use mpmc_queue::{DynamicPayload, Queue, QueueError};

fn dynamic_payload_demo() -> Result<(), QueueError> {
    let q = Queue::new("heterogeneous");
    let c = q.try_add_consumer()?;

    let mut meta = BTreeMap::new();
    meta.insert("service".to_owned(), DynamicPayload::String("checkout".to_owned()));
    meta.insert("retry".to_owned(), DynamicPayload::Int(2));

    let shared_blob = DynamicPayload::shared(DynamicPayload::Bytes(vec![0u8; 1024]));
    q.try_enqueue(DynamicPayload::Map(meta))?;
    q.try_enqueue(DynamicPayload::List(vec![shared_blob.clone(), shared_blob]))?;
    q.try_enqueue(DynamicPayload::opaque(Arc::new(42_u32), 4))?;

    // Unsupported values fail fast before acquiring any lock.
    assert!(q
        .try_enqueue(DynamicPayload::Unsupported("closure"))
        .unwrap_err()
        .is_invalid_payload_size());

    let first = c.try_read().unwrap();
    let _second = c.try_read().unwrap();
    let third = c.try_read().unwrap();
    assert!(matches!(first.payload, DynamicPayload::Map(_)));
    assert_eq!(
        third.payload.downcast_opaque::<Arc<u32>>().map(|v| **v),
        Some(42)
    );

    q.close();
    Ok(())
}
```

---

## 9. Dynamic TTL, Inactivity Eviction & Graceful Shutdown

### Runtime TTL Controls

```rust
use std::time::Duration;
use mpmc_queue::Queue;

fn dynamic_ttl(queue: &Queue<String>) {
    // Query and update retention window dynamically.
    let prev = queue.get_ttl();
    queue.set_ttl(Duration::from_secs(30));

    // Disabling expiration wakes any producers blocked waiting for capacity so
    // they fail fast with QueueFull / MemoryLimit instead of hanging.
    queue.disable_expiration();

    // Note: set_ttl() does NOT re-enable expiration after disable_expiration().
    queue.set_ttl(prev);
    queue.enable_expiration();

    // Run a complete two-phase expiration wave synchronously.
    // Returns 0 immediately once queue shutdown has initiated.
    let reclaimed = queue.force_expiration();
    println!("force_expiration reclaimed {reclaimed} items");
}
```

### Inactivity Consumer Eviction

Abandoned consumers can be evicted automatically by the background worker via `QueueConfig::with_consumer_eviction_timeout(timeout)` or manually on demand:

```rust
use std::time::Duration;
use mpmc_queue::{Queue, QueueConfig};

fn eviction_demo() -> Result<(), Box<dyn std::error::Error>> {
    let q: Queue<String> = Queue::with_config(
        "sessions",
        QueueConfig::default()
            .with_expiration_check_interval(Duration::from_secs(5))
            .with_consumer_eviction_timeout(Duration::from_secs(60)),
    );

    let _stale = q.try_add_consumer()?;

    // Manual eviction uses non-widening L0 -> L2 locking (never blocks L1 producers).
    let evicted = q.clean_inactive_consumers(Duration::from_secs(60));
    println!("evicted {evicted} inactive consumers");

    q.close();
    Ok(())
}
```

### Graceful Shutdown (`done()`, `close()`, `close_with_context()`, `Drop`)

1. **`queue.done()` / `consumer.done()` / `group.done()`**: Return a cloneable `DoneHandle` (`is_done()`, `wait()`, `wait_timeout(Duration)`, `wait_with_context(&ctx)`) that triggers immediately when shutdown starts.
2. **`queue.close()`**: Idempotent, linearized single shutdown. Marks shutdown initiated, closes all consumers and groups, wakes blocked producers and readers, clears retained chunks, and joins the background expiration worker thread.
3. **`queue.close_with_context(&ctx)`**: Waits for shutdown completion up to `ctx`. If `ctx` cancels or expires, it returns `Err(QueueError::Cancelled)` or `Err(QueueError::DeadlineExceeded)` to the caller while the initiated teardown still runs to completion once in the background.
4. **RAII `Drop`**: `Queue<T>` wraps `Arc<QueueGuard<T>>`. Dropping the last `Queue<T>` clone automatically invokes `close()` and joins the background worker thread. Calling `queue.close()` explicitly before joining worker threads is still recommended so blocked consumers wake up before `handle.join()`.

```rust
use std::thread;
use std::time::Duration;
use mpmc_queue::{CancelContext, Queue};

fn graceful_shutdown_sequence() -> Result<(), Box<dyn std::error::Error>> {
    let queue: Queue<String> = Queue::new("shutdown-demo");
    let consumer = queue.try_add_consumer()?;
    let done = queue.done();

    let worker = thread::spawn(move || {
        while let Some(item) = consumer.read() {
            println!("handled {}", item.payload);
        }
    });

    queue.try_enqueue("final-message".to_owned())?;

    // Bounded shutdown wait
    let close_ctx = CancelContext::with_timeout(Duration::from_secs(2));
    queue.close_with_context(&close_ctx)?;
    assert!(done.is_done());

    worker.join().expect("worker exited cleanly");
    Ok(())
}
```

---

## 10. Migration Guides

### Migrating from `std::sync::mpsc` / `crossbeam-channel`

**Before (`crossbeam-channel`):**

```rust
let (tx, rx) = crossbeam_channel::bounded::<String>(1024);
let rx2 = rx.clone(); // Competing workers only

tx.send("job-1".to_owned())?;
let item = rx.recv()?;
```

**After (`mpmc-queue` competing group + optional audit consumer):**

```rust
use std::time::Duration;
use mpmc_queue::{Queue, QueueConfig};

let queue: Queue<String> = Queue::with_config(
    "jobs",
    QueueConfig::default()
        .with_max_items(1024)
        .with_max_memory(8 * 1024 * 1024)
        .with_ttl(Duration::from_secs(60)),
);

let workers = queue.try_add_consumer_group("workers")?;
let rx1 = workers.add_consumer()?;
let rx2 = workers.add_consumer()?;

// Bonus: add an independent observer without disturbing the workers!
let audit = queue.try_add_consumer()?;

queue.enqueue("job-1".to_owned())?;
if let Some(item) = rx1.read() {
    println!("worker 1 got {}", item.payload);
}
let _ = (rx2, audit);
queue.close();
```

Key differences to remember:
- Capacity is bounded by both `max_items` and `max_memory` (bytes).
- Items remain retained until TTL expiration or `close()`; reading does not free capacity.
- Replace `drop(tx)` EOF signaling with `queue.close()` or `CancelSource::cancel()`.

### Migrating from `tokio::sync::broadcast`

`mpmc-queue` is synchronous (`std::sync` / OS thread blocking). When replacing `tokio::sync::broadcast` to gain TTL retention, byte caps, checkpoints, or competing groups alongside broadcast:

- **Non-blocking hot path inside async tasks**: `try_enqueue`, `try_enqueue_batch`, `try_read`, and `try_read_batch` never block and can be called directly in sync helpers.
- **Blocking waits inside Tokio**: Run `consumer.read_with_context(&ctx)` or `consumer.ready().wait_with_context(&ctx)` inside `tokio::task::spawn_blocking` (or a dedicated OS thread forwarding into a Tokio channel), and wire your Tokio cancellation signal to `CancelSource::cancel()`.
- **No silent ring overwrite**: Unlike `tokio::sync::broadcast` (`RecvError::Lagged`), slow consumers are never overwritten by new writes; items expire only according to TTL, and skipped counts are reported on `notification_channel()`.

### Migrating from `Arc<(Mutex<VecDeque<T>>, Condvar)>`

Replace custom mutex + condvar boilerplate with `Queue<T>`:

- Eliminate coarse lock contention between producers, readers, and metrics collectors.
- Replace manual `Condvar::wait_timeout` loops with `read_with_context(&CancelContext::with_timeout(...))` or `ReadySignal::wait_timeout(...)`.
- Gain built-in byte accounting, atomic batch rollback, TTL expiration, and Prometheus metrics with zero `unsafe` code.

---

## 11. Real-World Architecture Recipes

### Recipe A: Multi-Stage Typed Data Pipeline

Chain multiple queues with typed custom `PayloadSize` structs so each stage scales independently and maintains its own memory budget and Prometheus metrics:

```rust
use mpmc_queue::{PayloadSize, Queue, QueueError, add_i64};

#[derive(Clone, Debug)]
struct ParsedLog {
    level: String,
    body: String,
}

impl PayloadSize for ParsedLog {
    fn payload_size_bytes(&self) -> Result<i64, QueueError> {
        add_i64(self.level.payload_size_bytes()?, self.body.payload_size_bytes()?)
    }
}

fn run_pipeline() -> Result<(), QueueError> {
    let raw: Queue<String> = Queue::new("stage-1-raw");
    let parsed: Queue<ParsedLog> = Queue::new("stage-2-parsed");

    raw.try_enqueue_batch(vec![
        "INFO|boot".to_owned(),
        "ERROR|disk full".to_owned(),
    ])?;

    let raw_in = raw.try_add_consumer()?;
    while let Some(item) = raw_in.try_read() {
        if let Some((level, body)) = item.payload.split_once('|') {
            parsed.try_enqueue(ParsedLog {
                level: level.to_owned(),
                body: body.to_owned(),
            })?;
        }
    }

    let alerts = parsed.try_add_consumer()?;
    while let Some(err_log) = alerts.try_read_where(|d| d.payload.level == "ERROR")? {
        println!("PAGE ON-CALL: {}", err_log.payload.body);
    }

    parsed.close();
    raw.close();
    Ok(())
}
```

See the complete runnable program in [`examples/data_pipeline.rs`](../examples/data_pipeline.rs).

### Recipe B: Correlated Request-Response with Deadlines

Use one shared `requests` queue (with a competing processor group for horizontal scaling) and lightweight per-request reply queues bounded by `CancelContext::with_timeout`:

- Client creates a reply `Queue<Response>` and adds its consumer before enqueueing the request.
- Worker reads from `requests`, computes the answer, and calls `reply_queue.try_enqueue(resp)`.
- Client waits with `reply_consumer.read_with_context(&CancelContext::with_timeout(Duration::from_secs(2)))`, then closes the reply queue.

See the complete runnable implementation in [`examples/request_response.rs`](../examples/request_response.rs).

### Recipe C: Telemetry Fan-Out (Prometheus + Alerting + Archive)

1. Producers enqueue `Arc<TelemetryEvent>` into a single `Queue<Arc<TelemetryEvent>>` with a 5-minute TTL and 32 MiB `max_memory`.
2. A competing `ConsumerGroup` (`"alert-evaluators"`) scales across CPU cores to evaluate threshold rules once per event.
3. An independent broadcast `Consumer` streams events into cold storage in batches of `256` via `read_batch_with_context`.
4. Your HTTP metrics handler exports `queue.get_prometheus_metrics()` directly at `/metrics`.

---

## 12. Deterministic Unit-Testing Patterns

### Rule 1: Never Hang Tests on Unbounded Blocking Calls

Prefer `try_enqueue` / `try_read` whenever data is already present, and always pass a short `CancelContext::with_timeout` when testing blocking behavior:

```rust
use std::time::Duration;
use mpmc_queue::{CancelContext, Queue, QueueError};

#[test]
fn read_times_out_when_empty() {
    let q: Queue<String> = Queue::new("test-timeout");
    let c = q.try_add_consumer().unwrap();

    let ctx = CancelContext::with_timeout(Duration::from_millis(20));
    assert!(matches!(
        c.read_with_context(&ctx),
        Err(QueueError::DeadlineExceeded)
    ));
    q.close();
}
```

### Rule 2: Test Expiration Without Long Sleeps

Use a short TTL plus `force_expiration()` for fast, deterministic expiration tests (and `QueueData::backdate(Duration)` when unit-testing standalone `QueueData` / `ChunkedList` logic):

```rust
use std::thread;
use std::time::Duration;
use mpmc_queue::{Queue, QueueConfig};

#[test]
fn force_expiration_reclaims_aged_items() {
    let q: Queue<String> = Queue::with_config(
        "test-expiry",
        QueueConfig::default()
            .with_ttl(Duration::from_millis(15))
            .with_expiration_check_interval(Duration::from_secs(60)),
    );

    q.try_enqueue("ephemeral".to_owned()).unwrap();
    thread::sleep(Duration::from_millis(25));

    let reclaimed = q.force_expiration();
    assert_eq!(reclaimed, 1);
    assert!(q.is_empty());
    q.close();
}
```

### Rule 3: Test Fail-Fast Capacity & Cancellation Contracts

```rust
use mpmc_queue::{CancelContext, CancelToken, Queue, QueueConfig, QueueError};

#[test]
fn fail_fast_and_cancel_contracts() {
    let q: Queue<String> = Queue::with_config(
        "test-bounds",
        QueueConfig::default()
            .with_ttl(std::time::Duration::ZERO) // Expiration disabled -> fail-fast
            .with_max_items(1),
    );

    q.try_enqueue("first".to_owned()).unwrap();

    // Blocking enqueue fails fast when expiration is disabled.
    assert_eq!(
        q.enqueue("second".to_owned()),
        Err(QueueError::QueueFull { max_items: 1 })
    );

    // Pre-cancelled context on a queue with expiration enabled returns Cancelled.
    let q_exp: Queue<String> = Queue::with_config(
        "test-cancel",
        QueueConfig::default().with_max_items(1),
    );
    q_exp.try_enqueue("first".to_owned()).unwrap();
    let (src, tok) = CancelToken::new();
    src.cancel();
    let ctx = CancelContext::with_token(tok);
    assert_eq!(
        q_exp.enqueue_with_context(&ctx, "second".to_owned()),
        Err(QueueError::Cancelled)
    );

    q.close();
    q_exp.close();
}
```

### Rule 4: Verify Concurrency Invariants Under `lock-check`

Run your test suite in release mode with ADR-0003 lock-order and callback-isolation assertions enabled:

```bash
cargo test --release --features lock-check
```

---

## Related Documentation

- [Getting Started](GETTING_STARTED.md) — progressive onboarding tutorial
- [API Reference](API.md) — full type, method, and error reference
- [Comparison Guide](COMPARISON.md) — trade-offs vs Rust channels and external brokers
- [Operations Guide](OPERATIONS.md) — memory sizing, Prometheus metrics, and runbooks
- [Performance Guide](PERFORMANCE.md) — hot-path optimizations and contention avoidance
- [Troubleshooting Guide](TROUBLESHOOTING.md) — diagnosing errors and lock-check failures
- [Architecture Overview](ARCHITECTURE.md) & [Internals Reference](INTERNALS.md) — deep design and lock hierarchy
- [Examples Catalog](../examples/README.md) — 6 runnable sample programs
