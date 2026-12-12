# Troubleshooting Guide

Symptom-driven diagnostics, fixes, and Rust recipes for common operational and development issues in `mpmc-queue`.

## Table of Contents

- [Memory Issues](#memory-issues)
- [Performance Issues](#performance-issues)
- [Data Issues](#data-issues)
- [Concurrency Issues](#concurrency-issues)
- [Expiration Issues](#expiration-issues)
- [Debugging Tips and Recipes](#debugging-tips-and-recipes)
- [See Also](#see-also)

---

## Memory Issues

### Memory Limit Exceeded (`QueueError::MemoryLimit`)

**Symptom:**

```text
memory limit exceeded: current=1048000, max=1048576, needed=1000
```

`try_enqueue` / `enqueue` (or their batch equivalents) fail with `QueueError::MemoryLimit { current, max, needed }`, and `mpmc_queue_memory_limit_hits_total` increases.

**Diagnosis:**

Inspect current tracked memory, chunk structural overhead (`default_chunk_overhead_bytes::<T>()`), and active TTL settings:

```rust,no_run
use mpmc_queue::{Queue, default_chunk_overhead_bytes};

fn diagnose_memory<T: mpmc_queue::PayloadSize>(q: &Queue<T>) {
    let stats = q.get_queue_stats();
    let chunk_overhead = default_chunk_overhead_bytes::<T>();
    let estimated_chunks = ((stats.total_items + 999) / 1000).max(0);
    println!(
        "items={}, tracked={} B ({:.1}%), ttl={:?}, chunk_overhead={} B, ~chunks={}",
        stats.total_items,
        stats.memory_usage,
        stats.memory_percent,
        stats.ttl,
        chunk_overhead,
        estimated_chunks,
    );
}
```

Remember that `default_chunk_overhead_bytes::<T>()` is charged once per `1,000`-slot chunk (for example, `120,384` B for `Queue<u64>`, `136,384` B for `Queue<String>`, `144,384` B for `Queue<DynamicPayload>` on 64-bit). Under the default `1 MiB` (`1,048,576` B) `max_memory`, a queue holds at most 7–8 chunks before hitting the budget even with small payloads.

**Solutions:**

1. **Force expiration of already-aged items:**
   ```rust,no_run
   # use mpmc_queue::Queue;
   # fn ex(q: &Queue<String>) {
   let removed = q.force_expiration();
   println!("Reclaimed {removed} expired items");
   # }
   ```
2. **Shorten TTL or expiration sweep interval:**
   ```rust,no_run
   use std::time::Duration;
   use mpmc_queue::{Queue, QueueConfig};

   let q: Queue<String> = Queue::with_config(
       "events",
       QueueConfig::new()
           .with_ttl(Duration::from_secs(120))
           .with_expiration_check_interval(Duration::from_secs(5))
           .with_max_memory(64 * 1024 * 1024),
   );
   q.close();
   ```
3. **Eliminate excess spare `capacity()` or store external references for large blobs:**
   ```rust,no_run
   use std::sync::Arc;
   use mpmc_queue::{Queue, Result};

   // Compact: store Arc<[u8]> (exact length, zero spare capacity) or an external storage key
   fn enqueue_compact(q: &Queue<Arc<[u8]>>, mut raw: Vec<u8>) -> Result<()> {
       raw.shrink_to_fit();
       let shared: Arc<[u8]> = Arc::from(raw.into_boxed_slice());
       q.try_enqueue(shared)
   }
   ```
4. **Raise `max_memory` or shard across multiple queues** (see [OPERATIONS.md](./OPERATIONS.md#capacity-planning-and-memory-sizing)).

---

### Memory Does Not Drop Immediately When Consumers Read

**Symptom:**

Consumers drain every unread item (`consumer.unread_count() == 0`), yet `queue.get_memory_usage()` stays flat or drops only in stair-steps of ~120–144 KiB.

**Diagnosis:**

`mpmc-queue` is a **TTL-retained log**, not a destructive pop queue. Reading an item advances a consumer's cursor without removing the item from the spine. Additionally:
- Individual item dynamic bytes are reclaimed when TTL expiration sweeps past those slots.
- A chunk's structural overhead (`default_chunk_overhead_bytes::<T>()`) is only released once all `1,000` slots in that chunk have expired and the chunk is tombstoned and detached.

**Solutions:**

1. Lower `ttl` and `expiration_check_interval` if items do not need long replay retention.
2. Call `queue.force_expiration()` periodically when running tight memory budgets.
3. Ensure `with_max_consumer_history(0)` is configured if you have many consumers and do not inspect `consumer.dequeue_history()`.
4. Keep `max_memory` sized for `ceil(peak_retained_items / 1000) + 1` chunks so rollover into a fresh chunk does not fail while the oldest chunk awaits full reclamation.

---

### `QueueError::InvalidPayloadSize` on Admission

**Symptom:**

```text
invalid payload size: ...
```

Producers fail with `QueueError::InvalidPayloadSize { reason }` and `mpmc_queue_enqueue_errors_total` increments while `mpmc_queue_memory_limit_hits_total` does not.

**Diagnosis:**

Payload sizing runs strictly outside all queue locks before admission (`ADR 0005`). Common causes include:
- A custom `Sizeable::size()` implementation returned a negative `i64` or panicked (caught via `std::panic::catch_unwind`).
- A `DynamicPayload` contained `DynamicPayload::Unsupported(_)`.
- A `DynamicPayload` exceeded bounded traversal limits:
  - `MAX_PAYLOAD_DEPTH = 1_000`
  - `MAX_PAYLOAD_IDENTITIES = 10_000` (distinct `Arc` pointers tracked for deduplication)
  - `MAX_PAYLOAD_VISITS = 1_000_000`
- Checked `i64` arithmetic overflowed while summing dynamic bytes.

**Solutions:**

1. **Fix custom `Sizeable::size()` to return a non-negative `i64` without panicking:**
   ```rust,no_run
   use mpmc_queue::{Queue, Result, Sizeable, SizeableBox};

   #[derive(Clone, Debug)]
   struct TelemetryFrame {
       body: Vec<u8>,
   }

   impl Sizeable for TelemetryFrame {
       fn size(&self) -> i64 {
           // Always non-negative and panic-free
           i64::try_from(self.body.capacity()).unwrap_or(i64::MAX)
       }
   }

   fn enqueue_frame(q: &Queue<SizeableBox<TelemetryFrame>>, body: Vec<u8>) -> Result<()> {
       q.try_enqueue(SizeableBox::new(TelemetryFrame { body }))
   }
   ```
2. **Replace deeply nested `DynamicPayload` graphs with concrete typed structs implementing `PayloadSize`.**
3. **Inspect `reason` in logs** (`if let Err(QueueError::InvalidPayloadSize { reason }) = res`) to pinpoint the exact violation.

---

### Process RSS Is Higher Than `queue.get_memory_usage()`

**Symptom:**

Container or OS memory monitoring reports higher RSS than `mpmc_queue_memory_bytes`.

**Diagnosis:**

`get_memory_usage()` enforces a bounded **tracked admission budget**, not exact OS RSS:
- System allocators (`glibc malloc`, `jemalloc`, `mimalloc`, macOS `libmalloc`) round allocations up to size classes and retain freed arenas in thread-local caches.
- Consumer `DequeueRecord` history rings (default `1,000` records per consumer), `NotificationReceiver` rings (`100` slots each), and `Metrics` latency rings (`1,000` samples each) sit outside queue payload accounting.
- Under [ADR 0004](./adr/0004-queuedata-ownership-contract.md), payloads mutated via interior mutability (`Arc<Mutex<Vec<u8>>>`) after enqueue are not re-measured, and under-reported custom `Sizeable::size()` values hide real heap usage.

**Solutions:**

1. Leave container RSS headroom above `max_memory` (commonly `1.5x`–`2x` when workloads allocate heavily alongside the queue).
2. Avoid mutating shared payloads through interior mutability after admission.
3. Audit custom `Sizeable::size()` and `PayloadSize::payload_size_bytes()` implementations to include owned heap capacities.
4. Set `.with_max_consumer_history(0)` if dequeue history is unused.

---

## Performance Issues

### Low Enqueue or Dequeue Throughput

**Symptom:**

Throughput is well below expected rates, or `mpmc_queue_enqueue_latency_p95_seconds` / `mpmc_queue_dequeue_latency_p95_seconds` climbs under load.

**Diagnosis:**

Check the metrics snapshot and verify whether you are performing single-item calls, deep-cloning large payloads across multiple consumers, or accidentally running with `--features lock-check` or debug builds:

```rust,no_run
use mpmc_queue::Queue;

fn inspect_perf<T: mpmc_queue::PayloadSize>(q: &Queue<T>) {
    let m = q.get_metrics();
    println!(
        "enq_rate={:.0}/s (p95={:?}), deq_rate={:.0}/s (p95={:?}), depth={}, consumers={}",
        m.enqueue_rate,
        m.p95_enqueue_latency,
        m.dequeue_rate,
        m.p95_dequeue_latency,
        m.total_items,
        m.consumer_count,
    );
}
```

**Solutions:**

1. **Confirm release mode without `lock-check`:** Debug builds and `--features lock-check` add thread-local stack checks on every lock acquisition. Build production binaries with `cargo build --release` (default features).
2. **Use batch operations:** Replace tight single-item loops with `try_enqueue_batch` / `enqueue_batch` and `try_read_batch` / `read_batch_with_context`.
3. **Share large payloads via `Arc<T>`:** Use `Queue<Arc<[u8]>>` or `Queue<Arc<MyEvent>>` so multi-consumer reads clone a pointer instead of copying buffers.
4. **Switch from `DynamicPayload` to typed `Queue<T>`:** Eliminates enum dispatch and O(N) dynamic container traversal during pre-lock sizing.
5. **Disable unused dequeue history:** `.with_max_consumer_history(0)`.

See [PERFORMANCE.md](./PERFORMANCE.md) for detailed fast-vs-slow patterns and profiling steps.

---

### Slow Filtering with `try_read_where` / `read_where`

**Symptom:**

A filtered consumer lags behind producers or consumes high CPU scanning the queue.

**Diagnosis:**

`try_read_where` and `read_where*` advance linearly through every unread item, cloning each envelope and executing the predicate outside locks until a match is found. Selective predicates (for example, matching 1% of traffic) inspect and skip 99% of items. Every skipped item also increments `mpmc_queue_dequeued_items_total`.

**Solutions:**

1. **Keep predicates fast and allocation-free:** Avoid regex compilation, I/O, or heap allocations inside the closure.
2. **Batch-read and filter in application code** when you need to inspect or route multiple categories in a single pass:
   ```rust,no_run
   use mpmc_queue::Consumer;

   fn drain_and_route(consumer: &Consumer<String>) {
       let batch = consumer.try_read_batch(256);
       for item in batch {
           if item.payload.starts_with("ERROR:") {
               // handle error event
           }
       }
   }
   ```
3. **Use separate queues per topic/priority** (e.g., `orders-high` vs. `orders-normal`) when selectivity is low.

---

### High Producer Contention Under Many Threads

**Symptom:**

Adding producer threads lowers total throughput and spikes `mpmc_queue_enqueue_latency_p95_seconds`.

**Diagnosis:**

All admissions serialize on `L1` (`QueueCore::spine_lock`) write lock. Dozens of threads calling single-item `try_enqueue` in tight loops spend most of their time contending on `L1`.

**Solutions:**

1. **Batch per producer thread** (50–500 items per `try_enqueue_batch`) to cut `L1` acquisitions proportionally.
2. **Shard across `N` queues by partition key** (`queues[hash(key) % N]`), removing cross-partition `L1` contention completely.
3. **Verify `PayloadSize` is O(1):** Even though sizing executes outside `L1`, expensive traversals inflate per-call enqueue latency recorded in `mpmc_queue_enqueue_latency_*`.

---

## Data Issues

### Consumers Missing Items (Expiration Gaps)

**Symptom:**

A consumer skips a range of monotonic `QueueData::id` values, or `consumer.notification_channel().try_recv()` returns `Ok(expired_count)`.

**Diagnosis:**

Items reached their TTL and were reclaimed by the background expiration worker (or `force_expiration()`) before the consumer's cursor reached them. During Phase 2 of expiration, the queue advances the stale cursor to the earliest surviving item and posts the missed count to the consumer's (or group's) `NotificationReceiver`.

```rust,no_run
use mpmc_queue::{Consumer, NotificationTryRecvError};

fn check_gaps<T: mpmc_queue::PayloadSize>(consumer: &Consumer<T>) {
    let notif = consumer.notification_channel();
    loop {
        match notif.try_recv() {
            Ok(missed) => eprintln!("consumer {} missed {missed} expired items", consumer.id()),
            Err(NotificationTryRecvError::Empty) => break,
            Err(NotificationTryRecvError::Closed) => break,
        }
    }
}
```

**Solutions:**

1. **Increase `ttl`:** Give slow consumers more retention headroom via `QueueConfig::with_ttl(...)` or `queue.set_ttl(...)`.
2. **Speed up consumption:** Switch to `try_read_batch` / `read_batch_with_context`, or parallelize processing with a `ConsumerGroup`.
3. **Monitor `unread_count()` and `NotificationReceiver`:** Alert when consumer lag approaches your TTL window.

---

### Unexpected Duplicate Items Across Consumers (Independent vs. Consumer Group)

**Symptom:**

Every worker processes the same item, causing duplicate side effects.

**Diagnosis:**

Calling `queue.try_add_consumer()` creates an **independent broadcast consumer** with its own private cursor. Every independent consumer receives every item admitted after it registers.

**Solution:**

Use a **competing `ConsumerGroup`** (`queue.try_add_consumer_group("workers")` + `group.add_consumer()`) when you want work-sharing semantics where each item is delivered to exactly one worker in the group:

```rust,no_run
use mpmc_queue::{Queue, Result};

fn competing_workers() -> Result<()> {
    let q: Queue<String> = Queue::new("jobs");
    let group = q.try_add_consumer_group("job-workers")?;

    let worker_a = group.add_consumer()?;
    let worker_b = group.add_consumer()?;

    q.try_enqueue_batch(vec!["job-1".into(), "job-2".into()])?;

    // Each job is delivered to only one worker in the group
    let first = worker_a.try_read().expect("job-1");
    let second = worker_b.try_read().expect("job-2");
    assert_ne!(first.id, second.id);

    q.close();
    Ok(())
}
```

---

### Items Processed Out of Order

**Symptom:**

Downstream side effects appear out of chronological order even though items were enqueued sequentially.

**Diagnosis:**

1. **Competing `ConsumerGroup` workers:** Items are handed out in FIFO order on the shared group cursor, but concurrent workers finish processing at different speeds.
2. **Concurrent producers:** Multiple threads calling `enqueue` race on `L1`; the queue enforces strict linearizable order by `L1` admission (`QueueData::id`), not by the wall clock before `enqueue` was called.

**Solutions:**

1. **Single consumer per ordered stream:** If strict processing order is required, use one consumer per queue (or partition by entity key across `N` queues with one worker per partition).
2. **Order by `QueueData::id`:** Each admitted item receives a strictly increasing monotonic `u64` `id` within the queue; downstream sinks can reorder or deduplicate using `item.id`.

---

### `QueueError::InvalidPosition` on `cursor()` or `restore_cursor()`

**Symptom:**

```text
invalid position ...: ...
```

Calling `consumer.cursor()` or `consumer.restore_cursor(&saved)` returns `QueueError::InvalidPosition`.

**Diagnosis:**

`ConsumerCursor` is an opaque, queue-and-consumer-validated checkpoint:
- Checkpoints are only supported on **independent** consumers, not competing `ConsumerGroup` members.
- Restoring a cursor obtained from a different queue or a different consumer fails validation.
- Calling `cursor()` or `restore_cursor()` on a closed consumer or closed queue fails.
- If the checkpointed chunk has already been tombstoned/reclaimed by TTL expiration, `restore_cursor()` heals forward or rejects invalid positions depending on state.

**Solution:**

Use `cursor()` / `restore_cursor()` strictly on the same live independent `Consumer<T>`, and handle `QueueError::InvalidPosition` by resetting or re-registering the consumer:

```rust,no_run
use mpmc_queue::{Consumer, QueueError};

fn checkpoint_and_rollback<T: mpmc_queue::PayloadSize>(consumer: &Consumer<T>) {
    let saved = match consumer.cursor() {
        Ok(c) => c,
        Err(err) => {
            eprintln!("cannot capture checkpoint: {err}");
            return;
        }
    };

    if let Some(_item) = consumer.try_read() {
        // Suppose downstream persistence failed; attempt rollback
        if let Err(QueueError::InvalidPosition { position, reason }) =
            consumer.restore_cursor(&saved)
        {
            eprintln!("checkpoint {position} no longer valid: {reason:?}");
        }
    }
}
```

---

### `QueueError::FilterNotSupported` on Group Members

**Symptom:**

```text
filtering operations are not supported for consumer groups
```

Calling `try_read_where`, `read_where`, or `read_where_with_context` on a `Consumer` belonging to a `ConsumerGroup` (or calling `ConsumerGroup::try_read_where`) returns `Err(QueueError::FilterNotSupported)`.

**Diagnosis:**

Skipping non-matching items on a shared group cursor would silently drop those items for all other members of the group. Therefore, predicate filtering is intentionally restricted to independent broadcast consumers.

**Solution:**

Either:
- Use an independent consumer (`queue.try_add_consumer()`) when predicate filtering is needed, or
- Route distinct message types into dedicated queues where each queue has its own `ConsumerGroup`.

---

## Concurrency Issues

### Blocking `enqueue()` / `enqueue_batch()` Returns Immediately with `QueueFull` or `MemoryLimit`

**Symptom:**

You called blocking `queue.enqueue(item)` or `queue.enqueue_batch(items)` expecting the thread to wait for capacity, but it returned `Err(QueueError::QueueFull { .. })` or `Err(QueueError::MemoryLimit { .. })` immediately.

**Diagnosis:**

Blocking enqueue only waits for capacity when **both** of the following hold:
1. TTL reclamation can actually free space: `expiration_enabled && ttl > Duration::ZERO && expiration_worker_running && expiration_check_interval > Duration::ZERO`.
2. The request itself is **possible** against the queue's total caps (`item_count <= max_items` and prospective bytes fit within `max_memory` when empty).

If you set `.with_ttl(Duration::ZERO)`, called `queue.disable_expiration()`, or submitted a single payload/batch larger than `max_memory` or `max_items`, blocking enqueue fails fast rather than deadlocking forever. Also remember `max_items` is checked before `max_memory`.

**Solutions:**

1. Configure a positive `ttl` and keep expiration enabled when producers should wait for aged-out capacity:
   ```rust,no_run
   use std::time::Duration;
   use mpmc_queue::{CancelContext, Queue, QueueConfig};

   let q: Queue<String> = Queue::with_config(
       "bounded-wait",
       QueueConfig::new()
           .with_ttl(Duration::from_secs(5))
           .with_expiration_check_interval(Duration::from_millis(250))
           .with_max_items(100),
   );

   let ctx = CancelContext::with_timeout(Duration::from_secs(2));
   let _res = q.enqueue_with_context(&ctx, "payload".into());
   q.close();
   ```
2. Split batches that exceed `max_items` or `max_memory` into smaller chunks, or raise the configured limits.

---

### Producer or Consumer Thread Appears Stuck / Hangs on Exit

**Symptom:**

A thread blocked in `enqueue`, `read`, `read_batch`, `ready().wait()`, or `native_channel().recv()` never returns during shutdown or tests.

**Diagnosis:**

- Unbounded blocking calls (`enqueue`, `read`, `read_batch`) wait until either data/capacity arrives or the queue/consumer is closed.
- If a `Queue<T>` clone is still alive somewhere (for example, captured inside a background thread closure), `QueueGuard::drop` has not run yet and `queue.close()` was never invoked.
- A consumer blocked on `native_channel(ctx)` keeps a background feeder thread alive until `ctx` cancels/expires, the consumer/queue closes, or the `NativeReceiver` is dropped.

**Solutions:**

1. **Prefer bounded contexts in services and tests:**
   ```rust,no_run
   use std::time::Duration;
   use mpmc_queue::{CancelContext, CancelToken, Queue};

   let q: Queue<u64> = Queue::new("cancellable");
   let consumer = q.try_add_consumer().expect("consumer");
   let (cancel, token) = CancelToken::new();
   let ctx = CancelContext::with_token_and_timeout(token, Duration::from_secs(1));

   // In another thread or signal handler:
   cancel.cancel();

   match consumer.read_with_context(&ctx) {
       Ok(Some(item)) => println!("read {}", item.payload),
       Ok(None) => println!("consumer/queue closed"),
       Err(err) if err.is_context_error() => println!("stopped cleanly: {err}"),
       Err(err) => eprintln!("unexpected error: {err}"),
   }
   q.close();
   ```
2. **Always call `queue.close()` or `queue.close_with_context(&ctx)` explicitly** during shutdown rather than relying solely on `Drop` when multiple clones exist across threads.
3. **Check `BatchRead<T>` on `read_batch_with_context`:** Remember that `BatchRead { items: Some(vec), error: Some(err) }` can carry both a partial non-empty batch and the cancellation/deadline error — always process `items` before breaking on `error`.

---

### `QueueError::QueueClosed` Errors During Shutdown

**Symptom:**

```text
queue closed: cannot perform enqueue operation
```

Producers or late consumer registrations (`try_add_consumer`, `try_add_consumer_group`) return `QueueError::QueueClosed { operation }`.

**Diagnosis:**

`close()` or `close_with_context()` has already initiated shutdown (`queue.is_closed() == true` and `queue.done().is_done() == true`).

**Solution:**

Coordinate shutdown by stopping producers first, and treat `err.is_closed()` as a clean exit condition in worker loops:

```rust,no_run
use mpmc_queue::{Queue, QueueError};

fn producer_step(q: &Queue<String>, msg: String) -> bool {
    match q.try_enqueue(msg) {
        Ok(()) => true,
        Err(err) if err.is_closed() => false, // normal shutdown
        Err(QueueError::MemoryLimit { .. }) | Err(QueueError::QueueFull { .. }) => {
            // apply backpressure / retry
            true
        }
        Err(err) => {
            eprintln!("enqueue failed: {err}");
            false
        }
    }
}
```

---

### Consumer Unexpectedly Closed or `QueueError::ConsumerNotFound`

**Symptom:**

`consumer.is_closed()` becomes `true` while the queue is still open, `consumer.try_read()` returns `None`, or a consumer disappears from `queue.get_consumer(id)`.

**Diagnosis:**

Either:
- `QueueConfig::with_consumer_eviction_timeout(...)` evicted the consumer because it was idle longer than the configured timeout,
- Another thread called `queue.clean_inactive_consumers(timeout)` or `queue.remove_consumer(id)`, or
- The consumer's owning `ConsumerGroup` was closed/removed (or emptied by eviction, which automatically closes the group).

**Solution:**

1. Increase `consumer_eviction_timeout` (or leave it at `Duration::ZERO` to disable automatic eviction) for bursty consumers that legitimately sit idle.
2. Re-register a fresh consumer handle via `queue.try_add_consumer()` (or `group.add_consumer()`) when recovering from idle eviction.

---

### `--features lock-check` Panic Diagnostics (ADR 0003)

**Symptom:**

When running tests, debug builds, or `cargo test --release --features lock-check`, a thread panics with one of three ADR-0003 verifier messages from `src/sync_order.rs`:

1. **Lock-order violation:**
   ```text
   ADR-0003 lock-order violation: cannot acquire L1(queue_spine) while holding L4(consumer) (stack=[L4Consumer])
   ```
   Or mixing `MetricsLeaf` with any queue lock:
   ```text
   ADR-0003 lock-order violation: cannot acquire standalone MetricsLeaf while holding L1(queue_spine) (stack=[L1QueueSpine])
   ```
2. **Lock isolation violation (blocking wait or user callback under a lock):**
   ```text
   ADR-0003 lock isolation violation during `...`: expected no held locks, found [L4Consumer]
   ```
3. **Structural lock invariant violation:**
   ```text
   ADR-0003 invariant violation during `...`: expected L1(queue_spine) NOT to be held, found [L0CleanupPublication, L1QueueSpine]
   ```

**Diagnosis:**

Under `cfg(any(test, debug_assertions, feature = "lock-check"))`, every `OrderedMutex` / `OrderedRwLock` tracks held lock ranks on a thread-local stack and verifies ADR-0003's strict partial order:

```text
L0(cleanup_publication) -> L1(queue_spine) -> L2(consumer_manager) -> L3(consumer_group) -> L4(consumer) -> L5(chunk_node)
Standalone orthogonal leaf: MetricsLeaf (never held alongside L0..=L5)
```

Common triggers when modifying `mpmc-queue` internals or writing re-entrant callbacks:
- **Re-entrant queue calls inside a callback:** Calling `queue.try_enqueue(...)`, `queue.get_queue_stats()`, or `consumer.try_read()` from inside a custom `PayloadSize::payload_size_bytes()`, `Sizeable::size()`, or `read_where` predicate is safe *only* because `mpmc-queue` drops all locks before invoking user code. If an internal change accidentally invokes a callback while holding a lock, `assert_no_locks_held` panics immediately.
- **Acquiring `L1` inside removal/eviction:** `remove_consumer`, `remove_consumer_group`, `close_group`, and `clean_inactive_consumers` must stay non-widening (`L0 -> L2` without `L1`).
- **Reading spine under `L4`/`L3`:** Consumer and group reads must snapshot cursor state under `L4`/`L3`, drop the guard, read under `L1 -> L5`, drop `L1`, and re-acquire `L4`/`L3` to commit.
- **Holding `MetricsLeaf` while calling `Queue::get_queue_stats()`:** Release `Metrics::reset_lock` before querying queue stats.

**Solutions:**

1. Reproduce deterministically with full backtraces:
   ```bash
   RUST_BACKTRACE=1 cargo test --release --features lock-check --test lock_order_audit
   RUST_BACKTRACE=1 cargo test --release --features lock-check --test concurrency_stress
   ```
2. Inspect the `(stack=[...])` printed in the panic message and drop the higher-rank guard in an inner block (`{ let guard = ...; }`) before acquiring the lower-rank lock or entering the blocking wait/callback.
3. Consult [docs/adr/0003-concurrency-and-lock-hierarchy.md](./adr/0003-concurrency-and-lock-hierarchy.md) and [docs/architecture/lock_hierarchy.md](./architecture/lock_hierarchy.md) for allowed lock paths.

---

## Expiration Issues

### Items Are Not Expiring When Expected

**Symptom:**

Items older than your expected TTL remain visible in `mpmc_queue_depth` and `queue.get_queue_stats().total_items`.

**Diagnosis:**

Check all four conditions required for automatic background expiration:
1. `ttl > Duration::ZERO` — passing `QueueConfig::new().with_ttl(Duration::ZERO)` sets `expiration_enabled = false`.
2. `expiration_enabled == true` — calling `queue.disable_expiration()` pauses background sweeps (note that calling `queue.set_ttl(d)` with `d > Duration::ZERO` updates the TTL but does **not** automatically re-enable expiration if `disable_expiration()` was called; call `queue.enable_expiration()`).
3. `expiration_check_interval` — defaults to `30s` (`DEFAULT_EXPIRATION_CHECK_INTERVAL`), so items may remain retained up to one full interval past their TTL unless `force_expiration()` is called.
4. Monotonic TTL stamps — expiration uses monotonic `Instant` timestamps recorded at admission, so wall-clock jumps (`SystemTime`) do not prematurely expire or extend items.

**Solutions:**

```rust,no_run
use std::time::Duration;
use mpmc_queue::{Queue, QueueConfig};

let q: Queue<String> = Queue::with_config(
    "expiring",
    QueueConfig::new()
        .with_ttl(Duration::from_secs(30))
        .with_expiration_check_interval(Duration::from_secs(1)),
);

// If expiration was previously disabled:
q.set_ttl(Duration::from_secs(15));
q.enable_expiration();

// Trigger an immediate sweep without waiting for the next tick:
let removed = q.force_expiration();
println!("swept {removed} items");
q.close();
```

---

### `queue.force_expiration()` Always Returns `0`

**Symptom:**

Calling `queue.force_expiration()` returns `0` even though the queue appears to have old items.

**Diagnosis:**

`force_expiration()` returns `0` in any of these cases:
1. **Shutdown initiated:** Once `close()` or `close_with_context()` starts, `force_expiration()` is guaranteed to return `0` (checked before and after acquiring `L0`).
2. **Expiration disabled or `ttl == Duration::ZERO`:** Sweeps are skipped when expiration is disabled or TTL is zero.
3. **Head item is not yet expired:** Expiration trims strictly from the oldest FIFO prefix. If the oldest item has not passed `ttl` yet, `0` items are removed.

**Solution:**

Verify `!queue.is_closed()`, check `queue.get_ttl()`, ensure `queue.enable_expiration()` was called if previously disabled, and confirm the oldest item's age exceeds `ttl`.

---

### Missed or Dropped `NotificationReceiver` Alerts

**Symptom:**

`Consumer::notification_channel()` or `ConsumerGroup::notification_channel()` stops showing every individual expiration wave under heavy churn.

**Diagnosis:**

Each `NotificationReceiver` is backed by a bounded ring of `NOTIFICATION_CHANNEL_CAPACITY` (`100`) entries. Expiration Phase 2 delivers notifications **strictly non-blocking** — if the 100-slot ring is full because nobody is draining it, new notifications are dropped to prevent slow monitors from stalling expiration or queue admissions.

**Solution:**

Drain `notification_channel()` periodically on a monitoring thread using `recv_with_context(&ctx)` or poll `try_recv()` inside your consumer loop.

---

## Debugging Tips and Recipes

### `QueueError` Quick-Lookup Table

| `QueueError` Variant | Helper Method(s) | Typical Cause | Primary Remedy |
| :--- | :--- | :--- | :--- |
| `MemoryLimit { current, max, needed }` | `is_memory_limit()`, `is_capacity_error()` | Tracked chunk + dynamic bytes exceed `max_memory`. | Call `force_expiration()`, shorten `ttl`, shrink/share payloads (`Arc`), or raise `max_memory`. |
| `QueueFull { max_items }` | `is_queue_full()`, `is_capacity_error()` | `total_items + batch_len > max_items` (checked before `max_memory`). | Shorten `ttl`, raise `max_items`, split oversized batches, or disable via `max_items = 0`. |
| `InvalidPayloadSize { reason }` | `is_invalid_payload_size()` | Negative/panicking `Sizeable::size()`, `DynamicPayload::Unsupported`, traversal limit hit, or `i64` overflow. | Fix `Sizeable::size()`, flatten `DynamicPayload`, or use typed `Queue<T>`. |
| `QueueClosed { operation }` | `is_closed()` | Operation attempted after shutdown started on queue or consumer. | Stop producers before `close()` and exit worker loops cleanly on `err.is_closed()`. |
| `ConsumerNotFound { id }` | — | Consumer ID was never registered, removed, or evicted for inactivity. | Check eviction timeout and re-register if needed. |
| `InvalidPosition { position, reason }` | — | Invalid `cursor()` / `restore_cursor()` target (grouped consumer, wrong queue/consumer, or closed). | Use checkpoints only on the same live independent `Consumer<T>`. |
| `FilterNotSupported` | — | Predicate read (`*read_where*`) called on a `ConsumerGroup` or group member. | Use an independent `Consumer<T>` or dedicate a queue per message class. |
| `InvalidPredicate { reason }` | — | Invalid filter predicate rejected on an independent consumer. | Inspect `reason` and pass a valid predicate closure. |
| `Cancelled` | `is_cancelled()`, `is_context_error()` | Caller's `CancelToken` was cancelled while waiting. | Treat as cooperative shutdown/abort signal. |
| `DeadlineExceeded` | `is_deadline_exceeded()`, `is_context_error()` | `CancelContext` timeout/deadline elapsed before completion. | Retry with backoff, increase timeout, or check upstream bottleneck. |
| `Other { message }` | — | General operational error. | Inspect `message` for context. |

---

### Diagnostic Snapshot Helper

Drop this helper into your service or debug endpoint to print queue health, metrics, consumer lag, and group lag in one place:

```rust,no_run
use mpmc_queue::Queue;

pub fn dump_diagnostics<T: mpmc_queue::PayloadSize>(q: &Queue<T>) {
    let stats = q.get_queue_stats();
    let m = q.get_metrics();

    println!("=== Queue '{}' Diagnostics ===", stats.name);
    println!(
        "closed={} depth={} tracked={}B ({:.1}%) ttl={:?} consumers={} groups={}",
        q.is_closed(),
        stats.total_items,
        stats.memory_usage,
        stats.memory_percent,
        stats.ttl,
        stats.consumer_count,
        q.group_count(),
    );
    println!(
        "window: enq_items={} (attempts={}, ok={}, err={}, rate={:.1}/s, p95={:?})",
        m.enqueued_items,
        m.enqueue_attempts,
        m.enqueue_successes,
        m.enqueue_errors,
        m.enqueue_rate,
        m.p95_enqueue_latency,
    );
    println!(
        "window: deq_items={} (attempts={}, ok={}, err={}, rate={:.1}/s, p95={:?})",
        m.dequeued_items,
        m.dequeue_attempts,
        m.dequeue_successes,
        m.dequeue_errors,
        m.dequeue_rate,
        m.p95_dequeue_latency,
    );
    println!(
        "reclamation: expired={} mem_limit_hits={}",
        m.total_expired, m.memory_limit_hits
    );

    for c in q.get_consumer_stats() {
        println!(
            "  consumer={} group={:?} unread={} read_total={} hist={} closed={}",
            c.id, c.group_name, c.unread_count, c.total_items_read, c.history_len, c.closed
        );
    }
    for g in q.get_group_stats() {
        println!(
            "  group={} members={} unread={} closed={}",
            g.name, g.member_count, g.unread_count, g.closed
        );
    }
}
```

---

### Interactive Reproduction with `qctl`

To quickly experiment with TTL, limits, consumer groups, and Prometheus exposition without writing a Rust binary, use the interactive `qctl` shell (see [QCTL.md](./QCTL.md)):

```bash
cargo run --bin qctl
```

---

### Collecting Debug Information for Bug Reports

When filing a bug report (see [CONTRIBUTING.md](../CONTRIBUTING.md#reporting-bugs)), please include:

1. **Toolchain and environment:**
   ```bash
   rustc --version
   cargo --version
   uname -a
   ```
2. **Queue configuration and payload type `T`:** `max_memory`, `max_items`, `ttl`, `expiration_check_interval`, `consumer_eviction_timeout`, `max_consumer_history`, and whether `T` is `DynamicPayload`, a typed struct, or a `Sizeable` wrapper.
3. **Diagnostic output:** Output of `dump_diagnostics(&queue)` or `queue.get_prometheus_metrics()`.
4. **Lock-check reproduction (for concurrency, hang, or panic bugs):**
   ```bash
   RUST_BACKTRACE=1 cargo test --release --features lock-check
   ```
5. **Minimal standalone reproduction:** Prefer a single `#[test]` using `CancelContext::with_timeout(...)` so maintainers can reproduce deterministically without external services.

---

## See Also

- [Operations Guide](./OPERATIONS.md)
- [Performance Guide](./PERFORMANCE.md)
- [API Reference](./API.md)
- [Internals](./INTERNALS.md)
- [ADR 0003: Concurrency & Lock Hierarchy](./adr/0003-concurrency-and-lock-hierarchy.md)
- [Contributing Guide](../CONTRIBUTING.md)
