# Getting Started with `mpmc-queue`

This tutorial takes you from adding `mpmc-queue` to `Cargo.toml` to building production-ready concurrent Rust applications with broadcast consumers, competing consumer groups, custom payloads, and Prometheus observability.

## Table of Contents

- [1. How the Retained-Log MPMC Model Works](#1-how-the-retained-log-mpmc-model-works)
- [2. Prerequisites & Installation](#2-prerequisites--installation)
- [3. Your First Program](#3-your-first-program)
- [4. Broadcast vs. Competing Consumer Groups](#4-broadcast-vs-competing-consumer-groups)
- [5. Typed Error Handling (`QueueError`)](#5-typed-error-handling-queueerror)
- [6. Three Starter Patterns](#6-three-starter-patterns)
- [7. Monitoring & Observability](#7-monitoring--observability)
- [8. Four Common Pitfalls](#8-four-common-pitfalls)
- [9. Custom Payload Sizing (`PayloadSize` & `Sizeable`)](#9-custom-payload-sizing-payloadsize--sizeable)
- [10. `QueueConfig` Normalization Rules](#10-queueconfig-normalization-rules)
- [11. Production Readiness Checklist](#11-production-readiness-checklist)
- [12. Quick Reference Card & Next Steps](#12-quick-reference-card--next-steps)

---

## 1. How the Retained-Log MPMC Model Works

If you are coming from `std::sync::mpsc` or `crossbeam-channel`, the single most important difference in `mpmc-queue` is **non-destructive log retention**:

1. **Reading does not pop items.** Enqueued items stay in the queue's chunked log (`1,000` slots per chunk) until they age past the configured TTL (`DEFAULT_TTL = 10 min`), are reclaimed by `force_expiration()`, or the queue is closed (`close()` or `Drop`).
2. **Independent consumers (`Consumer<T>`) broadcast.** Each independent consumer tracks its own cursor into the log and reads every retained item independently—including items enqueued before the consumer joined.
3. **Consumer groups (`ConsumerGroup<T>`) compete.** All member consumers created via `group.add_consumer()` share one cursor, so each item is delivered at most once to the group.
4. **Both modes coexist on the same queue.** You can attach a competing worker pool and an independent audit consumer to the same `Queue<T>` simultaneously.
5. **Memory is explicitly bounded.** Every queue enforces a tracked byte cap (`max_memory`, default `1 MiB`) and an optional item cap (`max_items`, default unlimited).

---

## 2. Prerequisites & Installation

- **Rust**: Edition 2024 toolchain (`rustc` 1.85+).
- **Zero `unsafe`**: The crate enforces `#![forbid(unsafe_code)]` with only two runtime dependencies (`uuid` and `arc-swap`).

Add `mpmc-queue` to your `Cargo.toml`:

```toml
[dependencies]
mpmc-queue = { path = "../mpmc-queue-rust" }
```

To enable runtime ADR-0003 lock-hierarchy, callback-isolation, and wait-safety assertions in release builds (they are already on in debug and `cargo test` builds), turn on the `lock-check` feature:

```toml
[dependencies]
mpmc-queue = { path = "../mpmc-queue-rust", features = ["lock-check"] }
```

Verify your workspace builds cleanly:

```bash
cargo test --all-targets
```

---

## 3. Your First Program

Create `src/main.rs` to open a typed `Queue<String>`, enqueue three messages, read them back, and shut the queue down cleanly:

```rust
use mpmc_queue::Queue;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    // 1. Create a typed queue with default configuration (10 min TTL, 1 MiB cap).
    let queue: Queue<String> = Queue::new("getting-started");

    // 2. Register an independent consumer before or after enqueueing.
    let consumer = queue.try_add_consumer()?;

    // 3. Publish messages (non-blocking).
    for msg in ["hello", "from", "mpmc-queue"] {
        queue.try_enqueue(msg.to_owned())?;
    }

    // 4. Drain available messages without blocking.
    while let Some(item) = consumer.try_read() {
        println!(
            "id={} queue={} payload={}",
            item.id, item.enqueue_event.queue_name, item.payload
        );
    }

    // 5. Notice the log still retains all 3 items until TTL expiration or close().
    let stats = queue.get_queue_stats();
    println!(
        "retained={} memory={} bytes consumers={}",
        stats.total_items, stats.memory_usage, stats.consumer_count
    );

    // 6. Explicit idempotent shutdown (dropping the last Queue handle also shuts down).
    queue.close();
    Ok(())
}
```

### Expected Output

```text
id=1 queue=getting-started payload=hello
id=2 queue=getting-started payload=from
id=3 queue=getting-started payload=mpmc-queue
retained=3 memory=128199 bytes consumers=1
```

*(Exact `memory` bytes include the structural overhead of the first `1,000`-slot `ChunkNode<String>` plus dynamic string/event bytes; exact values vary slightly by platform pointer width.)*

---

## 4. Broadcast vs. Competing Consumer Groups

This walkthrough runs two independent broadcast consumers **and** a two-worker competing consumer group on the exact same queue:

```rust
use mpmc_queue::Queue;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let queue: Queue<String> = Queue::new("orders");

    // Enqueue 4 orders up front.
    for i in 1..=4 {
        queue.try_enqueue(format!("order-{i}"))?;
    }

    // --- Broadcast: each independent consumer gets ALL 4 items ---
    let audit = queue.try_add_consumer()?;
    let billing = queue.try_add_consumer()?;

    let audit_items: Vec<String> = std::iter::from_fn(|| audit.try_read())
        .map(|d| d.payload)
        .collect();
    let billing_items: Vec<String> = std::iter::from_fn(|| billing.try_read())
        .map(|d| d.payload)
        .collect();

    println!("audit   saw: {audit_items:?}");
    println!("billing saw: {billing_items:?}");

    // --- Competing group: members split the 4 items (each item once) ---
    let fulfillment = queue.try_add_consumer_group("fulfillment")?;
    let worker_a = fulfillment.add_consumer()?;
    let worker_b = fulfillment.add_consumer()?;

    let mut a_items = Vec::new();
    let mut b_items = Vec::new();
    loop {
        let mut progressed = false;
        if let Some(item) = worker_a.try_read() {
            a_items.push(item.payload);
            progressed = true;
        }
        if let Some(item) = worker_b.try_read() {
            b_items.push(item.payload);
            progressed = true;
        }
        if !progressed {
            break;
        }
    }

    println!("worker_a handled: {a_items:?}");
    println!("worker_b handled: {b_items:?}");

    queue.close();
    Ok(())
}
```

### Expected Output

```text
audit   saw: ["order-1", "order-2", "order-3", "order-4"]
billing saw: ["order-1", "order-2", "order-3", "order-4"]
worker_a handled: ["order-1", "order-3"]
worker_b handled: ["order-2", "order-4"]
```

---

## 5. Typed Error Handling (`QueueError`)

All fallible operations return `mpmc_queue::Result<T>` (`std::result::Result<T, QueueError>`). You can match concrete variants or use the built-in category helpers:

```rust
use std::time::Duration;
use mpmc_queue::{CancelContext, Queue, QueueConfig, QueueError};

fn publish_order(queue: &Queue<String>, order: String) {
    let ctx = CancelContext::with_timeout(Duration::from_millis(100));

    match queue.enqueue_with_context(&ctx, order) {
        Ok(()) => {}
        Err(QueueError::QueueFull { max_items }) => {
            eprintln!("item cap reached (max_items={max_items})");
        }
        Err(QueueError::MemoryLimit { current, max, needed }) => {
            eprintln!("memory cap hit: {current}/{max} bytes (needed {needed})");
        }
        Err(QueueError::DeadlineExceeded) => {
            eprintln!("timed out waiting for capacity");
        }
        Err(QueueError::Cancelled) => {
            eprintln!("caller cancelled enqueue");
        }
        Err(QueueError::QueueClosed { operation }) => {
            eprintln!("queue closed during {:?}", operation);
        }
        Err(QueueError::InvalidPayloadSize { reason }) => {
            eprintln!("invalid payload sizing: {reason}");
        }
        Err(other) => {
            eprintln!("unexpected queue error: {other}");
        }
    }
}
```

### `QueueError` Helper Predicates

| Helper Method | Matches Variants |
| :--- | :--- |
| `err.is_capacity_error()` | `QueueFull { .. }`, `MemoryLimit { .. }` |
| `err.is_queue_full()` | `QueueFull { .. }` |
| `err.is_memory_limit()` | `MemoryLimit { .. }` |
| `err.is_context_error()` | `Cancelled`, `DeadlineExceeded` |
| `err.is_cancelled()` | `Cancelled` |
| `err.is_deadline_exceeded()` | `DeadlineExceeded` |
| `err.is_closed()` | `QueueClosed { .. }` |
| `err.is_invalid_payload_size()` | `InvalidPayloadSize { .. }` |

Note that `max_items` is always evaluated **before** `max_memory` during admission, so a queue hitting both limits simultaneously reports `QueueError::QueueFull`.

---

## 6. Three Starter Patterns

### Pattern 1: Competing Worker Pool

Distribute jobs across OS threads using a `ConsumerGroup<T>` and stop cleanly when the queue closes:

```rust
use std::thread;
use mpmc_queue::Queue;

fn run_worker_pool() -> Result<(), Box<dyn std::error::Error>> {
    let jobs: Queue<String> = Queue::new("jobs");
    let group = jobs.try_add_consumer_group("workers")?;

    let mut handles = Vec::new();
    for worker_id in 0..4 {
        let member = group.add_consumer()?;
        handles.push(thread::spawn(move || {
            // Blocks until a job arrives; returns None once queue/group closes.
            while let Some(item) = member.read() {
                println!("worker-{worker_id} processed {}", item.payload);
            }
        }));
    }

    for i in 0..12 {
        jobs.enqueue(format!("task-{i}"))?;
    }

    // Wait briefly or coordinate via a results queue, then shut down.
    jobs.close();
    for handle in handles {
        handle.join().expect("worker join");
    }
    Ok(())
}
```

See the full runnable version in [`examples/worker_pool.rs`](../examples/worker_pool.rs).

### Pattern 2: Fan-Out Event Pipeline with Predicate Filtering

Attach multiple independent consumers to the same stream and filter locally without locking the queue:

```rust
use std::time::Duration;
use mpmc_queue::{CancelContext, Queue, QueueError};

fn run_fanout_filter() -> Result<(), Box<dyn std::error::Error>> {
    let logs: Queue<String> = Queue::new("app-logs");

    let all_logs = logs.try_add_consumer()?;
    let error_alerts = logs.try_add_consumer()?;

    logs.try_enqueue_batch(vec![
        "INFO startup complete".to_owned(),
        "WARN cache miss".to_owned(),
        "ERROR database timeout".to_owned(),
    ])?;

    // Independent consumer 1 sees every log entry.
    assert_eq!(all_logs.try_read_batch(10).len(), 3);

    // Independent consumer 2 skips non-matching entries until an ERROR arrives.
    let ctx = CancelContext::with_timeout(Duration::from_millis(50));
    match error_alerts.read_where_with_context(&ctx, |d| d.payload.starts_with("ERROR")) {
        Ok(Some(alert)) => println!("ALERT: {}", alert.payload),
        Ok(None) => println!("queue closed"),
        Err(QueueError::DeadlineExceeded) => println!("no errors within timeout"),
        Err(err) => return Err(err.into()),
    }

    logs.close();
    Ok(())
}
```

Predicates always execute strictly outside all queue locks. Non-matching items advance that consumer's cursor without affecting any other consumer.

### Pattern 3: Bounded TTL Event Buffer

Retain a rolling window of recent events and reclaim expired data automatically (or on demand):

```rust
use std::time::Duration;
use mpmc_queue::{Queue, QueueConfig};

fn run_ttl_buffer() -> Result<(), Box<dyn std::error::Error>> {
    let config = QueueConfig::default()
        .with_ttl(Duration::from_secs(30))
        .with_expiration_check_interval(Duration::from_secs(5))
        .with_max_memory(4 * 1024 * 1024)
        .with_consumer_eviction_timeout(Duration::from_secs(120));

    let events: Queue<String> = Queue::with_config("rolling-events", config);
    events.try_enqueue("metric:cpu=42%".to_owned())?;

    // Inspect or adjust TTL dynamically at runtime.
    assert_eq!(events.get_ttl(), Duration::from_secs(30));
    events.set_ttl(Duration::from_secs(15));

    // Trigger an immediate two-phase expiration sweep if needed.
    let reclaimed = events.force_expiration();
    println!("reclaimed {reclaimed} expired items");

    events.close();
    Ok(())
}
```

---

## 7. Monitoring & Observability

`mpmc-queue` ships with zero-allocation hot-path metrics and Prometheus 0.0.4 exposition out of the box:

```rust
use mpmc_queue::Queue;

fn inspect_queue(queue: &Queue<String>) {
    // Lightweight operational gauge snapshot
    let stats = queue.get_queue_stats();
    println!("{stats}"); // Implements Display
    println!("tracked bytes: {}", queue.get_memory_usage());

    // Comprehensive window snapshot (counters, cumulative-average rates, avg & P95 latency)
    let snap = queue.get_metrics();
    println!(
        "enqueued={} dequeued={} expired={} mem_hits={} p95_enq={:?} (n={})",
        snap.enqueued_items,
        snap.dequeued_items,
        snap.total_expired,
        snap.memory_limit_hits,
        snap.p95_enqueue_latency,
        snap.enqueue_latency_samples,
    );

    // Reset the interval window without clearing live gauges or Prometheus *_total counters
    queue.reset_metrics();

    // Render Prometheus 0.0.4 text exposition
    let prom = queue.get_prometheus_metrics();
    println!("{prom}");
}
```

See [`examples/metrics_observability.rs`](../examples/metrics_observability.rs) and [Operations Guide](OPERATIONS.md) for the full Prometheus metric catalog and alerting guidance.

---

## 8. Four Common Pitfalls

### Pitfall 1: Expecting Reads to Free Memory

Because `mpmc-queue` is a **retained log**, calling `consumer.read()` or `try_read()` only advances that consumer's cursor—it does **not** remove items or reduce `get_memory_usage()`.

- **Fix**: Size `max_memory` for your retention window (`ingress_rate_bytes_per_sec * ttl` plus chunk overhead), tune `ttl` and `expiration_check_interval`, or call `force_expiration()` after shortening TTL.

### Pitfall 2: Expecting Blocking `enqueue()` to Wait When Expiration Is Off

Blocking `enqueue` / `enqueue_with_context` / `enqueue_batch` wait for capacity **only while** `expiration_enabled && ttl > 0 && expiration_worker_running && expiration_check_interval > 0` and the request fits within total configured caps.

- **Fix**: If you configure `.with_ttl(Duration::ZERO)` or call `queue.disable_expiration()`, capacity will never free itself automatically, so blocking `enqueue()` intentionally fails fast with `QueueError::QueueFull` or `QueueError::MemoryLimit`. Use a positive TTL if you want producers to wait on expiration, or handle capacity errors explicitly with `try_enqueue`.

### Pitfall 3: Calling Filter or Checkpoint APIs on a Consumer Group Member

Predicate filtering (`try_read_where`, `read_where`, `read_where_with_context`) and cursor checkpoints (`cursor()`, `restore_cursor()`) are only defined for **independent** broadcast consumers:

- On a group member or `ConsumerGroup`, `*_read_where*` immediately returns `Err(QueueError::FilterNotSupported)`.
- On a group member, `cursor()` and `restore_cursor()` return `Err(QueueError::InvalidPosition { .. })`.
- **Fix**: Use an independent consumer for filtered streams or replayable checkpoints; for worker pools, filter inside the worker loop or route into dedicated per-topic queues.

### Pitfall 4: Calling Unbounded `read()` Without Shutdown or `CancelContext`

Calling `consumer.read()` with no producer and no `queue.close()` will block forever—especially painful in unit tests.

- **Fix**: In production, prefer `read_with_context(&ctx)` with a shared `CancelToken` tied to service shutdown, and ensure `queue.close()` runs on exit. In unit tests, prefer `try_read()` / `try_enqueue()` or short `CancelContext::with_timeout(Duration::from_millis(50))`.

---

## 9. Custom Payload Sizing (`PayloadSize` & `Sizeable`)

Standard types (`String`, `Vec<T>`, `Box<str>`, `Arc<str>`, `Box<[u8]>`, `Arc<[u8]>`, `Option<T>`, `Box<T>`, `Arc<T>`, `[T; N]`, `BTreeMap`, `HashMap`, and scalar primitives) already implement `PayloadSize`.

### Option A: Implement `PayloadSize` Directly (Recommended for Typed Queues)

Return only **dynamic heap bytes** owned by your struct (inline struct bytes are already accounted for once per `1,000`-slot chunk via `default_chunk_overhead_bytes::<T>()`):

```rust
use mpmc_queue::{PayloadSize, Queue, QueueError, add_i64};

#[derive(Clone, Debug)]
struct AuditEvent {
    actor: String,
    action: String,
    payload: Vec<u8>,
}

impl PayloadSize for AuditEvent {
    fn payload_size_bytes(&self) -> Result<i64, QueueError> {
        let a = self.actor.payload_size_bytes()?;
        let b = self.action.payload_size_bytes()?;
        let c = self.payload.payload_size_bytes()?;
        add_i64(add_i64(a, b)?, c)
    }
}

fn demo() -> Result<(), QueueError> {
    let q: Queue<AuditEvent> = Queue::new("audit");
    q.try_enqueue(AuditEvent {
        actor: "alice".to_owned(),
        action: "login".to_owned(),
        payload: vec![1, 2, 3, 4],
    })?;
    q.close();
    Ok(())
}
```

### Option B: Implement `Sizeable` (for `SizeableBox<S>` or `DynamicPayload::custom`)

If you want a simpler `fn size(&self) -> i64` interface (or want to mix custom structs inside a heterogeneous `Queue<DynamicPayload>`), implement `Sizeable`. Negative returns and panics inside `size()` are safely caught and converted into `QueueError::InvalidPayloadSize`:

```rust
use mpmc_queue::{DynamicPayload, Queue, QueueError, Sizeable, SizeableBox};

#[derive(Clone, Debug)]
struct Blob(Vec<u8>);

impl Sizeable for Blob {
    fn size(&self) -> i64 {
        self.0.capacity() as i64
    }
}

fn demo() -> Result<(), QueueError> {
    // Typed queue via SizeableBox<Blob>
    let typed: Queue<SizeableBox<Blob>> = Queue::new("blobs");
    typed.try_enqueue(SizeableBox::new(Blob(vec![0; 256])))?;
    typed.close();

    // Heterogeneous queue via DynamicPayload::custom
    let dynamic: Queue = Queue::new("mixed");
    dynamic.try_enqueue(DynamicPayload::custom(Blob(vec![0; 256])))?;
    dynamic.close();
    Ok(())
}
```

---

## 10. `QueueConfig` Normalization Rules

When you pass a `QueueConfig` to `Queue::with_config`, invalid or zero values are normalized rather than panicking:

| Field | Input | Normalized Behavior |
| :--- | :--- | :--- |
| `ttl` | `Duration::ZERO` | `expiration_enabled = false`; expiration worker does not reclaim items until enabled with a positive TTL. |
| `ttl` | `> Duration::ZERO` | `expiration_enabled = true`. |
| `max_memory` | `<= 0` | Normalized to `MAX_QUEUE_MEMORY` (`1 MiB`). |
| `max_items` | `<= 0` | Unlimited (`None`). |
| `expiration_check_interval` | `Duration::ZERO` | Normalized to `DEFAULT_EXPIRATION_CHECK_INTERVAL` (`30 s`). |
| `consumer_eviction_timeout` | `Duration::ZERO` | Automatic inactivity eviction disabled (`None`). |
| `max_consumer_history` | `<= 0` | `0` (disables per-consumer `DequeueRecord` ring buffer). |

---

## 11. Production Readiness Checklist

Before deploying a service backed by `mpmc-queue`:

- [ ] **Memory budget sized**: `max_memory` accommodates peak ingress × `ttl` plus `default_chunk_overhead_bytes::<T>()` per `1,000` retained items.
- [ ] **Payload sizing audited**: Every custom payload implements `PayloadSize` (or `Sizeable`) accurately and returns non-negative dynamic heap bytes without panicking.
- [ ] **Expiration tuned**: `ttl` and `expiration_check_interval` balance retention needs against reclamation latency; if blocking `enqueue*` is used, confirm expiration is enabled with `ttl > 0`.
- [ ] **Inactive consumer cleanup configured**: Set `with_consumer_eviction_timeout(...)` or call `remove_consumer` / `clean_inactive_consumers` so abandoned consumers do not linger in the registry.
- [ ] **Bounded blocking calls**: All production blocking calls use `CancelContext` tied to service shutdown signals (`CancelSource::cancel()`).
- [ ] **Graceful teardown wired**: Service shutdown calls `queue.close()` or `queue.close_with_context(&ctx)` and joins consumer threads cleanly.
- [ ] **Prometheus wired**: `queue.get_prometheus_metrics()` is exposed to your metrics scraper with alerts on `memory_percent`, `memory_limit_hits`, and `enqueue_errors`.
- [ ] **Verified under `lock-check`**: Integration tests pass under `cargo test --release --features lock-check`.

---

## 12. Quick Reference Card & Next Steps

```rust
// Construction
let q: Queue<String> = Queue::new("name");
let q: Queue<String> = Queue::with_ttl("name", Duration::from_secs(60));
let q: Queue<String> = Queue::with_config("name", QueueConfig::default().with_max_items(1000));

// Producing
q.try_enqueue(val)?;                         // Non-blocking
q.enqueue(val)?;                             // Blocking (waits only if expiration can reclaim)
q.enqueue_with_context(&ctx, val)?;          // Cancellable blocking
q.try_enqueue_batch(vec![v1, v2])?;          // Atomic non-blocking batch

// Consuming (Independent Broadcast)
let c = q.try_add_consumer()?;
let item = c.try_read();                     // Option<QueueData<T>>
let item = c.read();                         // Option<QueueData<T>>
let item = c.read_with_context(&ctx)?;       // Result<Option<QueueData<T>>>
let batch = c.try_read_batch(64);            // Vec<QueueData<T>>
let filtered = c.try_read_where(|d| ...)?;   // Result<Option<QueueData<T>>>
let cp = c.cursor()?;                        // ConsumerCursor
c.restore_cursor(&cp)?;                      // Result<()>

// Consuming (Competing Group)
let g = q.try_add_consumer_group("workers")?;
let member = g.add_consumer()?;              // Shares cursor with other group members

// Lifecycle & Metrics
let stats = q.get_queue_stats();             // QueueStats
let snap = q.get_metrics();                  // QueueMetricsSnapshot
let prom = q.get_prometheus_metrics();       // Prometheus 0.0.4 text
q.close();                                   // Idempotent shutdown
```

### Next Steps

- **[Usage Guide](USAGE_GUIDE.md)** — Deep cookbook covering `ReadySignal`, `native_channel`, `notification_channel`, `BatchRead<T>`, dynamic TTL, migrations, and deterministic testing.
- **[API Reference](API.md)** — Exhaustive contract for every public type, method, and error.
- **[Examples Catalog](../examples/README.md)** — Run all 6 sample programs with `./scripts/run_examples_smoke.sh`.
- **[Operations Guide](OPERATIONS.md)** — Capacity sizing math, Prometheus catalog, and runbooks.
- **[`qctl` Interactive CLI](QCTL.md)** — Explore live queues from the terminal.
