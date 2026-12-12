# Operations Guide

System administration, capacity planning, Prometheus 0.0.4 observability, lifecycle management, and incident runbooks for `mpmc-queue` (Rust).

## Table of Contents

- [Deployment and Runtime Profile](#deployment-and-runtime-profile)
- [Capacity Planning and Memory Sizing](#capacity-planning-and-memory-sizing)
- [Prometheus Metrics Catalog](#prometheus-metrics-catalog)
- [Consumer and Group Lifecycle Operations](#consumer-and-group-lifecycle-operations)
- [Graceful Shutdown and Incident Runbooks](#graceful-shutdown-and-incident-runbooks)
- [See Also](#see-also)

---

## Deployment and Runtime Profile

`mpmc-queue` is an in-process Rust library (Edition 2024, `#![forbid(unsafe_code)]`), not a standalone broker or network daemon. Keep these runtime properties in mind when operating services that embed it:

- **In-process, ephemeral storage:** All retained items, consumer cursors, and metrics reside in host process RAM. Process exit or crash discards queue state.
- **Minimal dependency footprint:** The crate declares only two direct runtime dependencies (`arc-swap` and `uuid` with feature `v4`) and uses `std::sync` primitives with zero async runtime requirement (compatible with sync thread pools, Tokio `spawn_blocking`, or dedicated worker threads).
- **OS threads spawned:**
  - **One background expiration thread per active queue** (`mpmc-exp-<name>`), ticking on `expiration_check_interval` (default `30s`) until `close()`, `close_with_context(&ctx)`, or final RAII `Drop` completes.
  - **Optional helper threads:** Calling `Consumer::native_channel(ctx)` spawns one feeder thread per receiver until the context ends, the consumer/queue closes, or the receiver drops. Calling `Queue::close_with_context(&ctx)` with a cancellable/deadline context spawns one short-lived teardown thread (`mpmc-close-<name>`) so the caller can return on deadline while teardown finishes once in the background.
- **Interactive diagnostics:** For local or ad-hoc inspection of queue behavior, see the `qctl` CLI guide in [QCTL.md](./QCTL.md).

---

## Capacity Planning and Memory Sizing

### Tracked Memory Budget Formula

`mpmc-queue` enforces an explicit tracked admission budget configured via `QueueConfig::max_memory` (default `MAX_QUEUE_MEMORY` = `1 MiB` / `1,048,576` bytes):

```text
tracked_bytes = (allocated_chunks * default_chunk_overhead_bytes::<T>())
              + sum(admitted_dynamic_item_bytes)
```

1. **Per-chunk structural overhead (`default_chunk_overhead_bytes::<T>()`):** Charged once when a `1,000`-slot `ChunkNode<T>` (`CHUNK_SIZE = 1000`) is allocated and released when the entire chunk is tombstoned and detached. Static inline `QueueData<T>` bytes are never double-counted per item. Because `default_chunk_overhead_bytes::<T>()` is a `pub const fn`, it adapts automatically to `T` and target pointer width:

   | Queue Payload Type `T` | `size_of::<Option<QueueData<T>>>()` (64-bit) | `default_chunk_overhead_bytes::<T>()` (64-bit) | Structural Overhead for 5,000 Items (5 Chunks) |
   | :--- | :---: | :---: | :---: |
   | `u64` | `120` B | `120,384` B (~117.6 KiB) | `601,920` B (~587.8 KiB) |
   | `Arc<[u8]>` | `128` B | `128,384` B (~125.4 KiB) | `641,920` B (~626.9 KiB) |
   | `String` | `136` B | `136,384` B (~133.2 KiB) | `681,920` B (~665.9 KiB) |
   | `DynamicPayload` | `144` B | `144,384` B (~141.0 KiB) | `721,920` B (~705.0 KiB) |

2. **Dynamic retained item bytes:** Computed strictly outside all locks before admission as:
   - `QueueEvent` metadata backing strings (`queue_name.len() + "enqueue".len()`), plus
   - `PayloadSize::payload_size_bytes()` (heap backing capacities for `String`/`Vec`/`HashMap`/`BTreeMap`, boxed/shared `Arc` allocations, bounded `DynamicPayload` traversal, or root `Sizeable::size()` reports).

Always provision `max_memory` with headroom for at least `ceil(peak_retained_items / 1000) + 1` chunks (the `+ 1` covers rollover while the oldest chunk awaits full expiration) plus peak dynamic payload bytes.

### Tracked Budget vs. System Allocator RSS

`get_memory_usage()` and `max_memory` enforce a **bounded tracked admission budget**, not exact process RSS or an OS OOM guarantee:

- System allocator (`glibc malloc`, `jemalloc`, `mimalloc`, macOS `libmalloc`) size-class rounding, thread-local caches, and page retention are outside tracked accounting.
- Under the shallow ownership contract ([ADR 0004](./adr/0004-queuedata-ownership-contract.md)), `T` is shallow-cloned via `T::clone`. Post-enqueue mutations through interior mutability (`Arc<Mutex<Vec<u8>>>`) are not re-measured, and dishonestly low `Sizeable::size()` estimates under-report heap usage.
- `QueueError::MemoryLimit` means the tracked admission cap was reached — not that the host is out of RAM. Monitor container cgroup RSS and allocator stats alongside queue metrics.

### `MaxItems` vs. `MaxMemory` Precedence

Both limits can be enabled simultaneously in `QueueConfig`:

- `max_items` is always evaluated **before** `max_memory` (including for impossible-request checks on blocking `enqueue*` and `enqueue_batch*`).
- When an admission violates both limits, the queue returns `QueueError::QueueFull { max_items }` rather than `QueueError::MemoryLimit { .. }`.
- Setting `max_items <= 0` disables the item-count limit; `max_memory` is always enforced.

### `QueueConfig` Normalization Reference

Passing custom or zeroed fields to `Queue::with_config(name, config)` normalizes according to `QueueConfig::normalize()`:

| Field / Builder | `QueueConfig::default()` | Zero / Negative Input Normalization | Operational Impact |
| :--- | :--- | :--- | :--- |
| `ttl` (`with_ttl`) | `DEFAULT_TTL` (`10m`) | `Duration::ZERO` sets `expiration_enabled = false` | Expiration is **off**; blocking `enqueue*` fails fast on capacity errors instead of waiting. |
| `max_memory` (`with_max_memory`) | `MAX_QUEUE_MEMORY` (`1 MiB`) | `<= 0` normalizes to `MAX_QUEUE_MEMORY` (`1 MiB`) | Size explicitly for production chunk + payload headroom. |
| `max_items` (`with_max_items`) | `0` (disabled) | `<= 0` normalizes to `None` (unlimited) | Only `max_memory` bounds capacity unless `max_items > 0`. |
| `expiration_check_interval` (`with_expiration_check_interval`) | `DEFAULT_EXPIRATION_CHECK_INTERVAL` (`30s`) | `Duration::ZERO` normalizes to `30s` | Expired items remain retained until the next tick or `force_expiration()`. |
| `consumer_eviction_timeout` (`with_consumer_eviction_timeout`) | `Duration::ZERO` (disabled) | `Duration::ZERO` normalizes to `None` | Inactive consumers stay registered unless `clean_inactive_consumers` is called. |
| `max_consumer_history` (`with_max_consumer_history`) | `DEFAULT_MAX_CONSUMER_HISTORY` (`1000`) | `<= 0` normalizes to `0` | `0` disables per-consumer `DequeueRecord` ring retention, saving memory and writes. |

---

## Prometheus Metrics Catalog

### HTTP `/metrics` Exposition Entrypoint

Call `queue.get_prometheus_metrics()` directly on any `Queue<T>` (or on `Arc<Metrics>` from `queue.metrics()`) to obtain Prometheus 0.0.4 text exposition. A minimal standard-library HTTP endpoint requires no external web framework:

```rust,no_run
use std::io::Write;
use std::net::TcpListener;
use mpmc_queue::Queue;

fn serve_metrics<T: mpmc_queue::PayloadSize>(queue: Queue<T>, bind_addr: &str) -> std::io::Result<()> {
    let listener = TcpListener::bind(bind_addr)?;
    for stream in listener.incoming().flatten() {
        let mut stream = stream;
        let body = queue.get_prometheus_metrics();
        let response = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: text/plain; version=0.0.4; charset=utf-8\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            body.len(),
            body
        );
        let _ = stream.write_all(response.as_bytes());
    }
    Ok(())
}
```

For structured in-process inspection without text parsing, call `queue.get_metrics()` (`QueueMetricsSnapshot`).

### Complete 22-Metric Prometheus 0.0.4 Table

Every metric emitted by `queue.get_prometheus_metrics()` includes a single `queue="<escaped-name>"` label. Backslashes (`\`), double quotes (`"`), and newlines (`\n`) in queue names are escaped as `\\`, `\"`, and `\n`. Non-finite floats (`NaN`, `+Inf`, `-Inf`) are sanitized to `0`.

| Metric | Type | Description |
| :--- | :--- | :--- |
| `mpmc_queue_depth` | gauge | Currently retained queue items (`total_items`). |
| `mpmc_queue_memory_bytes` | gauge | Currently tracked queue memory in bytes (`memory_usage`). |
| `mpmc_queue_memory_percent` | gauge | Percentage of the configured `max_memory` limit currently in use (`memory_percent`). |
| `mpmc_queue_consumers` | gauge | Current active registered consumers across independent and grouped handles (`consumer_count`). |
| `mpmc_queue_enqueue_latency_avg_seconds` | gauge | Average successful enqueue call latency in seconds over up to 1,000 recent samples in the current window. |
| `mpmc_queue_enqueue_latency_p95_seconds` | gauge | 95th percentile (nearest-rank `ceil(0.95*N)`) successful enqueue call latency in seconds. |
| `mpmc_queue_dequeue_latency_avg_seconds` | gauge | Average successful dequeue call latency in seconds over up to 1,000 recent samples in the current window. |
| `mpmc_queue_dequeue_latency_p95_seconds` | gauge | 95th percentile (nearest-rank `ceil(0.95*N)`) successful dequeue call latency in seconds. |
| `mpmc_queue_enqueue_rate` | gauge | Cumulative-average successfully enqueued items per second since construction or last `reset_metrics()`. |
| `mpmc_queue_dequeue_rate` | gauge | Cumulative-average consumed items per second since construction or last `reset_metrics()`. |
| `mpmc_queue_enqueue_attempts_total` | counter | Lifetime enqueue calls attempted (single and batch). |
| `mpmc_queue_enqueue_successes_total` | counter | Lifetime successful enqueue calls (single and batch). |
| `mpmc_queue_enqueued_items_total` | counter | Lifetime successfully admitted individual items. |
| `mpmc_queue_enqueue_errors_total` | counter | Lifetime failed enqueue calls. |
| `mpmc_queue_dequeue_attempts_total` | counter | Lifetime dequeue calls attempted (including empty misses and errors). |
| `mpmc_queue_dequeue_successes_total` | counter | Lifetime successful dequeue calls. |
| `mpmc_queue_dequeued_items_total` | counter | Lifetime consumed items, including non-matching filter skips. |
| `mpmc_queue_dequeue_errors_total` | counter | Lifetime failed dequeue calls. |
| `mpmc_queue_expired_total` | counter | Lifetime expired items reclaimed by TTL sweeps. |
| `mpmc_queue_memory_limit_hits_total` | counter | Lifetime `QueueError::MemoryLimit` rejections. |
| `mpmc_queue_enqueued_total` | counter | Deprecated compatibility counter mirroring `mpmc_queue_enqueued_items_total`. |
| `mpmc_queue_dequeued_total` | counter | Deprecated compatibility counter mirroring `mpmc_queue_dequeued_items_total`. |

### Latency, Rate, and `reset_metrics()` Semantics

- **Lock-free 1,000-sample `LatencyRing`:** Enqueue and dequeue latency gauges summarize at most the 1,000 most recent successful calls (`MAX_LATENCY_SAMPLES = 1000`) in the active window. Each successful call (single or batch) contributes one sample; P95 uses exact nearest-rank `ceil(0.95 * N)`.
- **Window rates vs. PromQL rates:** `mpmc_queue_enqueue_rate` and `mpmc_queue_dequeue_rate` are cumulative averages over `[window_start, now]` using monotonic `Instant`. In Prometheus dashboards, prefer `rate(mpmc_queue_enqueued_items_total[5m])` and `rate(mpmc_queue_dequeued_items_total[5m])` for sliding windows.
- **Window-vs-lifetime boundary on `reset_metrics()`:** Calling `queue.reset_metrics()` swaps in a fresh `MetricsWindow` (zeroing since-reset counts in `QueueMetricsSnapshot`, emptying both latency rings, and restarting the rate window). Live queue gauges (`mpmc_queue_depth`, `mpmc_queue_memory_bytes`, `mpmc_queue_memory_percent`, `mpmc_queue_consumers`) and all 12 monotonic lifetime Prometheus `*_total` counters are **never reset**, keeping Prometheus `rate()` and `increase()` queries accurate.

### Starter Prometheus Alerting Rules

```yaml
groups:
  - name: mpmc-queue-alerts
    rules:
      - alert: MpmcQueueHighMemoryUsage
        expr: mpmc_queue_memory_percent > 85
        for: 5m
        labels:
          severity: warning
        annotations:
          summary: "Queue {{ $labels.queue }} tracked memory exceeds 85%"

      - alert: MpmcQueueMemoryLimitHits
        expr: increase(mpmc_queue_memory_limit_hits_total[5m]) > 0
        for: 1m
        labels:
          severity: critical
        annotations:
          summary: "Queue {{ $labels.queue }} rejecting admissions with MemoryLimit"

      - alert: MpmcQueueEnqueueErrors
        expr: rate(mpmc_queue_enqueue_errors_total[5m]) > 0
        for: 2m
        labels:
          severity: warning
        annotations:
          summary: "Queue {{ $labels.queue }} recording enqueue errors"

      - alert: MpmcQueueHighEnqueueP95Latency
        expr: mpmc_queue_enqueue_latency_p95_seconds > 0.05
        for: 5m
        labels:
          severity: warning
        annotations:
          summary: "Queue {{ $labels.queue }} P95 enqueue latency exceeds 50ms"

      - alert: MpmcQueueNoConsumersWithBacklog
        expr: mpmc_queue_depth > 0 and mpmc_queue_consumers == 0
        for: 5m
        labels:
          severity: warning
        annotations:
          summary: "Queue {{ $labels.queue }} holds retained items with zero active consumers"
```

---

## Consumer and Group Lifecycle Operations

### Inactive Consumer Eviction

Abandoned consumers retain registration entries and can distort lag metrics. Evict them via either mechanism:

- **Automatic background eviction:** Set `QueueConfig::with_consumer_eviction_timeout(timeout)` to a positive `Duration`. Each expiration worker tick evicts consumers idle longer than `timeout`.
- **On-demand eviction:** Call `queue.clean_inactive_consumers(timeout) -> usize`.

Both paths execute under the non-widening lock path (`L0 -> L2 -> L3/L4` without acquiring `L1`), removing inactive independent consumers and inactive group members. When all members of a `ConsumerGroup` are evicted, the emptied group is automatically closed and removed.

### Lag and Expiration Gap Monitoring (`NotificationReceiver`)

When TTL expiration advances past items a slow consumer or group has not yet read, Phase 2 of the expiration wave delivers the missed-item count to `consumer.notification_channel()` (or `group.notification_channel()`):

- Capacity is bounded at `NOTIFICATION_CHANNEL_CAPACITY` (`100`) per independent consumer and per shared `ConsumerGroup` hub.
- Delivery is **strictly non-blocking**: if the 100-slot ring is full, newer notifications are dropped rather than stalling expiration or queue admissions.
- Drain notifications periodically with `try_recv()` or on a dedicated monitoring thread with `recv_with_context(&ctx)` to log or count consumer gaps.

### Observing Consumers and Groups

- `queue.get_consumer_stats() -> Vec<ConsumerStats>`: Inspect `id`, `group_name`, `last_read_time`, `unread_count`, `history_len`, `total_items_read`, and `closed` for every registered consumer.
- `queue.get_group_stats() -> Vec<ConsumerGroupStats>`: Inspect `name`, `member_count`, `unread_count`, and `closed` for every registered competing consumer group.

---

## Graceful Shutdown and Incident Runbooks

### Shutdown Procedure

1. **Signal producers to stop:** Cancel producer `CancelContext` tokens or watch `queue.done()` (`DoneHandle::is_done()` / `wait()`), which signals immediately when shutdown begins.
2. **Drain backlog if required:** Wait until consumers report `!consumer.has_more_data()` (note that `close()` clears all retained chunks once teardown runs).
3. **Close with a deadline or unconditionally:**
   ```rust,no_run
   use std::time::Duration;
   use mpmc_queue::{CancelContext, Queue};

   fn shutdown_queue<T: mpmc_queue::PayloadSize>(queue: &Queue<T>) {
       let ctx = CancelContext::with_timeout(Duration::from_secs(10));
       if let Err(err) = queue.close_with_context(&ctx) {
           eprintln!(
               "queue {} cleanup continuing in background: {err}",
               queue.name()
           );
       }
   }
   ```
4. **Coalesced single teardown & RAII fallback:** Concurrent `close()` and `close_with_context()` calls coalesce onto the single linearized shutdown sequence, joining `mpmc-exp-<name>`, clearing retained chunks, waking blocked producers/consumers, and closing all consumers/groups. Even if `close()` is never called explicitly, dropping the final `Queue<T>` clone triggers RAII teardown via `QueueGuard::drop` so background threads are never leaked. Once shutdown is initiated, `queue.force_expiration()` returns `0`.

### Incident Runbooks

#### 1. `QueueError::MemoryLimit` (Tracked Budget Exceeded)

- **Symptom:** Producers receive `QueueError::MemoryLimit { current, max, needed }`; `mpmc_queue_memory_limit_hits_total` rises; `mpmc_queue_memory_percent` approaches `100`.
- **Diagnosis:** Call `queue.get_queue_stats()` and compare `max_memory` against `ceil(total_items / 1000) * default_chunk_overhead_bytes::<T>()` plus dynamic payload bytes. Verify expiration is active (`get_ttl() > Duration::ZERO` and not disabled) and check whether `String`/`Vec` payloads carry excessive spare `capacity()`.
- **Action:** Run `queue.force_expiration()` to reclaim already-aged items; shorten retention with `queue.set_ttl(...)`; call `.shrink_to_fit()` or switch to `Arc<[u8]>` / `Arc<str>` for large payloads; increase `max_memory` on next deploy; or shard traffic across multiple queues.

#### 2. `QueueError::QueueFull` (Item Limit Reached)

- **Symptom:** Producers receive `QueueError::QueueFull { max_items }`; `mpmc_queue_depth` is pinned at `max_items`.
- **Diagnosis:** Confirm `max_items` in `QueueConfig` and check whether TTL expiration is active. Remember `max_items` is checked before `max_memory`.
- **Action:** Trigger `queue.force_expiration()` if retained items are past TTL; shorten `ttl` or `expiration_check_interval`; raise `max_items` (or set `0` to bound purely by `max_memory`); or apply upstream backpressure.

#### 3. `QueueError::InvalidPayloadSize` (Rejected Payload)

- **Symptom:** Producers fail with `QueueError::InvalidPayloadSize { reason }`; `mpmc_queue_enqueue_errors_total` increases while `mpmc_queue_memory_limit_hits_total` stays flat.
- **Diagnosis:** Inspect `reason`. Common causes are a custom `Sizeable::size()` returning a negative `i64` or panicking, `DynamicPayload::Unsupported(_)`, traversal budget exhaustion (`MAX_PAYLOAD_DEPTH = 1_000`, `MAX_PAYLOAD_IDENTITIES = 10_000`, `MAX_PAYLOAD_VISITS = 1_000_000`), or checked `i64` arithmetic overflow.
- **Action:** Fix custom `Sizeable::size()` to return a non-negative `i64` without panicking, flatten deep `DynamicPayload` graphs, or migrate hot schemas to concrete typed `Queue<T>` structs implementing `PayloadSize`.

#### 4. `QueueError::QueueClosed` (Operations After Shutdown)

- **Symptom:** Admissions or `try_add_consumer` / `try_add_consumer_group` return `QueueError::QueueClosed { operation }`.
- **Diagnosis:** `queue.is_closed()` or `queue.done().is_done()` is `true` because shutdown was initiated.
- **Action:** Coordinate producer teardown ahead of `close()` and treat `err.is_closed()` as a normal exit signal in worker loops.

#### 5. Consumer Lag and Expiration Gaps

- **Symptom:** `ConsumerStats::unread_count` or `ConsumerGroupStats::unread_count` climbs steadily, or `NotificationReceiver::try_recv()` reports positive expired-item counts.
- **Diagnosis:** Compare `rate(mpmc_queue_enqueued_items_total[5m])` against `rate(mpmc_queue_dequeued_items_total[5m])` and inspect `get_consumer_stats()` for stale `last_read_time` values.
- **Action:** Switch readers to `try_read_batch` / `read_batch_with_context`, scale competing workers inside a `ConsumerGroup`, increase `ttl` if retention is too tight, or evict dead consumers with `clean_inactive_consumers` / `consumer_eviction_timeout`.

#### 6. Blocked Producers

- **Symptom:** Producer threads stall inside `enqueue` or `enqueue_batch`; `mpmc_queue_enqueue_latency_p95_seconds` spikes.
- **Diagnosis:** Blocking enqueue waits on `CapacityState` whenever `expiration_enabled && ttl > 0 && expiration_worker_running && expiration_check_interval > 0` and the request fits total caps. Long `ttl` or `expiration_check_interval` delays wakeup until a sweep frees capacity.
- **Action:** Use `enqueue_with_context` / `enqueue_batch_with_context` with bounded timeouts, or switch to `try_enqueue` / `try_enqueue_batch` for immediate backpressure. Calling `queue.disable_expiration()` wakes blocked producers so they fail fast with `QueueFull` or `MemoryLimit`.

---

## See Also

- [Performance Guide](./PERFORMANCE.md)
- [Troubleshooting Guide](./TROUBLESHOOTING.md)
- [Internals](./INTERNALS.md)
- [Benchmarking Guide](./BENCHMARKING.md)
- [`qctl` Interactive CLI](./QCTL.md)
- [API Reference](./API.md)
