# Comparison with Other Queue Implementations

This guide compares `mpmc-queue` against standard Rust in-process concurrency primitives and external message brokers so you can choose the right tool for your workload.

## Summary Matrix

| Feature | `std::sync::mpsc` | `crossbeam-channel` | `tokio::sync::broadcast` | `Mutex<VecDeque<T>>` | `mpmc-queue` | External Brokers (Redis Streams / Kafka / RabbitMQ / NATS) |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **Deployment** | Stdlib (in-process) | Crate (in-process) | Async crate (in-process) | Stdlib (in-process) | Crate (in-process, `#![forbid(unsafe_code)]`) | External service / cluster |
| **Producers** | Multi | Multi | Multi | Multi | **Multi** | Multi |
| **Consumers** | Single | Competing (MPMC) | Broadcast (ring) | Custom | **Broadcast + Competing Groups (simultaneously)** | Broadcast & Competing Groups |
| **Retention Semantics** | Destructive pop | Destructive pop | Fixed ring (overwrites lagged receivers) | Custom | **Retained log (TTL + memory/item bounds)** | Persistent log / broker queue |
| **Capacity Accounting** | Unbounded or fixed item count | Unbounded or fixed item count | Fixed item count | Manual | **Tracked byte cap (`max_memory`) + optional `max_items`** | RAM / Disk |
| **TTL Expiration** | No | No | No | Manual | **Built-in background worker + `force_expiration()`** | Yes (broker-dependent) |
| **Atomic Batch Enqueue** | No | No | No | Manual | **Yes (`enqueue_batch` / `try_enqueue_batch`)** | Yes (pipelines / batches) |
| **Predicate Filtering** | No | No | No | Manual | **Yes (independent consumers, outside locks)** | Broker-dependent |
| **Cursor Checkpoints** | No | No | No | Manual | **Yes (`cursor()` / `restore_cursor()`)** | Offsets / consumer group commits |
| **Cancellation / Timeouts** | `recv_timeout` only | `recv_timeout` / `select!` | Async `tokio::select!` | Manual `Condvar` | **`CancelContext` / `CancelToken` / `ReadySignal`** | Client SDK contexts |
| **Built-in Metrics & Prometheus** | No | No | No | Manual | **Yes (lock-free `LatencyRing` + Prometheus 0.0.4)** | Broker exporters |
| **Persistence Across Restarts** | No | No | No | No | **No (in-memory only)** | Yes |
| **Latency Profile** | In-process | In-process | In-process (async) | In-process | In-process (measure via [BENCHMARKING.md](BENCHMARKING.md)) | Network-bound (cross-host) |

---

## 1. `std::sync::mpsc`

Rust's standard library channel (`std::sync::mpsc::channel` and `sync_channel`) is a zero-dependency, single-consumer FIFO pipe.

- **Strengths**: Built into `std`, minimal overhead, simple mental model for one consumer.
- **Limitations**:
  - **Single consumer only** (`Receiver<T>` is not `Sync` or `Clone`).
  - **Destructive reads**: Once received, an item is gone—late joiners and fan-out subscribers cannot share the stream.
  - **Item-count bounds only**: `sync_channel(n)` caps item count, not heap bytes held by variable-sized strings or buffers.
  - **No TTL, batching, checkpoints, or observability**.
- **Choose `std::sync::mpsc` when**: You have one consumer, no retention requirement, and uniform small messages.

## 2. `crossbeam-channel`

`crossbeam-channel` is the de facto synchronous MPMC channel in Rust, supporting `select!`, bounded/unbounded buffers, and work-stealing dispatch.

- **Strengths**: Very fast point-to-point handoff, ergonomic `select!` macro, mature ecosystem adoption.
- **Limitations**:
  - **Competing-only consumption**: Cloning a `Receiver<T>` splits items among workers; it does not provide broadcast fan-out or hybrid broadcast + competing-group topologies on the same stream.
  - **Destructive reads**: No retained log for replay, checkpoints, or late-joining observers.
  - **No byte-based memory caps or TTL**: A single 50 MiB payload counts as "1 item" against a bounded slot limit.
  - **Uses `unsafe` internally** for lock-free ring buffers (whereas `mpmc-queue` enforces `#![forbid(unsafe_code)]`).
- **Choose `crossbeam-channel` when**: You need pure competing worker handoff with `select!` and do not need retained-log broadcast, TTL eviction, byte accounting, or replayable cursors.

## 3. `tokio::sync::broadcast`

`tokio::sync::broadcast` provides async multi-producer, multi-consumer fan-out backed by a fixed-size ring buffer.

- **Strengths**: Native `async`/`.await` integration with Tokio, lightweight broadcast cloning.
- **Limitations**:
  - **Slow consumers silently lose data via ring wrap-around (`RecvError::Lagged(n)`)**: Capacity is strictly slot-based, and new sends immediately overwrite old slots without TTL retention semantics.
  - **No competing consumer groups**: Every subscriber receives every message; you cannot pair a competing worker group with an independent audit subscriber on the same buffer.
  - **Requires an async runtime** (`tokio`) and does not account for variable payload byte sizes or expose Prometheus metrics.
- **Choose `tokio::sync::broadcast` when**: You are inside a Tokio runtime, want fire-and-forget live fan-out where dropping old events for slow receivers is acceptable, and do not need byte caps or competing groups.

## 4. `Mutex<VecDeque<T>>` (Hand-Rolled Bounded Queue)

Many applications start with `Arc<(Mutex<VecDeque<T>>, Condvar)>` and gradually bolt on limits, fan-out, and cleanup.

- **Strengths**: Full control over data layout, zero extra dependencies.
- **Limitations**:
  - **Coarse lock contention**: A single mutex serializes producers, readers, expiration sweeps, and metrics snapshots.
  - **Hidden complexity**: Adding independent cursors, competing groups, non-destructive TTL reclamation, memory rollback on batch failure, race-free readiness signals, and safe callback execution outside locks quickly becomes subtle and deadlock-prone.
  - **No built-in observability**: Latency percentiles, rates, and Prometheus exposition must be designed and maintained from scratch.
- **Choose `Mutex<VecDeque<T>>` when**: You need a trivial single-consumer FIFO buffer under low contention and none of the retained-log or multi-topology semantics.

## 5. `mpmc-queue` (This Crate)

`mpmc-queue` is a pure-Rust (`#![forbid(unsafe_code)]`), synchronous, in-memory retained-log MPMC queue engineered for predictable memory bounds and rich consumer topologies.

- **Strengths**:
  - **Hybrid topologies on one log**: Run independent broadcast `Consumer<T>` instances (audit, metrics, replay) alongside competing `ConsumerGroup<T>` worker pools simultaneously.
  - **Memory-bounded & TTL-retained**: Tracks structural chunk overhead plus dynamic payload bytes (`PayloadSize` / `Sizeable`), enforces `max_items` before `max_memory`, and reclaims expired chunks in two phases outside the spine lock.
  - **Atomic batches & checkpoints**: All-or-nothing multi-chunk batch admission (`try_enqueue_batch` / `enqueue_batch`), bounded batch reads (`BatchRead<T>`), and validated opaque checkpoints (`cursor()` / `restore_cursor()`).
  - **Predictable concurrency**: Mechanically verified 6-level lock hierarchy (`L0`–`L5` + `MetricsLeaf`), lock-free RCU readiness snapshots (`arc-swap`), and zero caller callbacks or blocking waits under locks.
  - **Built-in observability**: Lock-free 1,000-sample `LatencyRing`, resettable window metrics, lifetime Prometheus 0.0.4 exposition, and the `qctl` CLI.
- **Limitations**:
  - **In-memory only**: Data is lost if the process crashes or exits.
  - **Single-process scope**: Producers and consumers must live in the same OS process.
  - **Synchronous blocking API**: Blocking calls park OS threads (wrap in `spawn_blocking` or bridge via `ReadySignal` / `try_read` when integrating with async runtimes).

## 6. External Brokers (Redis Streams, Apache Kafka, RabbitMQ, NATS JetStream)

Distributed message brokers provide cross-process, cross-machine, durable messaging.

- **Strengths**: Disk persistence, replication, crash recovery, horizontal partitioning across machines, language-agnostic clients.
- **Limitations**:
  - **Operational overhead**: Requires deploying, securing, upgrading, and monitoring separate infrastructure.
  - **Network & serialization cost**: Every message incurs serialization, TCP/TLS framing, and network round-trips.
- **Choose an external broker when**: Messages must survive process restarts, span multiple services/hosts, or scale beyond a single machine's RAM.

---

## Decision Guide

| If your primary requirement is... | Recommended Choice |
| :--- | :--- |
| One producer/multi-producer -> single consumer, no retention | `std::sync::mpsc` |
| High-speed competing worker handoff with `select!` | `crossbeam-channel` |
| Tokio async live pub/sub where slow receivers can lag/skip | `tokio::sync::broadcast` |
| In-process retained log, broadcast + competing groups, byte caps, TTL, checkpoints, Prometheus metrics, zero `unsafe` | **`mpmc-queue`** |
| Durability across restarts or cross-service messaging | **Redis Streams / Kafka / RabbitMQ / NATS** |

## Related Documentation

- [Project Overview](../README.md) — quickstarts and defaults
- [Usage Guide](USAGE_GUIDE.md) — migration recipes from `std::sync::mpsc`, `crossbeam-channel`, `tokio::sync::broadcast`, and `Mutex<VecDeque<T>>`
- [Benchmarking Guide](BENCHMARKING.md) — measuring local latency and throughput with Criterion
- [Architecture Overview](ARCHITECTURE.md) — how `mpmc-queue` achieves bounded memory and lock-free fan-out
