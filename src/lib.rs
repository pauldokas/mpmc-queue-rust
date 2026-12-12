#![forbid(unsafe_code)]
#![warn(missing_docs)]

//! Bounded, TTL-retained, in-memory multi-producer multi-consumer (MPMC) log queue.
//!
//! `mpmc_queue` implements a concurrent in-memory retained log supporting
//! independent broadcast consumers, competing consumer groups, tracked memory
//! and item-count limits, cooperative OS-thread cancellation, built-in
//! Prometheus metrics, and linearized shutdown in pure safe Rust
//! (`#![forbid(unsafe_code)]`).
//!
//! # Retained-Log MPMC Semantics
//!
//! Producers append items with [`Queue::enqueue`], [`Queue::enqueue_with_context`],
//! [`Queue::enqueue_batch`], [`Queue::enqueue_batch_with_context`],
//! [`Queue::try_enqueue`], or [`Queue::try_enqueue_batch`]. Reading never
//! destructively removes items from the log; retained entries leave the queue
//! only through TTL expiration, tombstone chunk reclamation, or queue shutdown.
//!
//! - **Independent broadcast consumers** created with [`Queue::try_add_consumer`]
//!   each maintain an independent cursor starting at the oldest currently
//!   retained item and receive every retained item from that point onward.
//!   Independent consumers also support opaque validated checkpoints
//!   ([`Consumer::cursor`] / [`Consumer::restore_cursor`]) and predicate scans
//!   ([`Consumer::try_read_where`] / [`Consumer::read_where`]).
//! - **Competing consumer groups** created with
//!   [`Queue::try_add_consumer_group`] likewise start at the oldest currently
//!   retained item and share a single group cursor across all member consumers
//!   added via [`ConsumerGroup::add_consumer`], so each retained item is
//!   delivered to at most one worker in the group.
//!
//! # Quick Start
//!
//! ## Typed Broadcast Consumers
//!
//! Every independent [`Consumer`] observes the full retained stream from the
//! point it joined:
//!
//! ```
//! use mpmc_queue::Queue;
//!
//! let queue: Queue<String> = Queue::new("telemetry");
//! let audit = queue.try_add_consumer().unwrap();
//! let analytics = queue.try_add_consumer().unwrap();
//!
//! queue.try_enqueue("login".to_owned()).unwrap();
//! queue
//!     .try_enqueue_batch(vec!["click".to_owned(), "logout".to_owned()])
//!     .unwrap();
//!
//! let audit_items: Vec<String> = audit
//!     .try_read_batch(10)
//!     .into_iter()
//!     .map(|item| item.payload)
//!     .collect();
//! let analytics_items: Vec<String> = analytics
//!     .try_read_batch(10)
//!     .into_iter()
//!     .map(|item| item.payload)
//!     .collect();
//!
//! assert_eq!(audit_items, vec!["login", "click", "logout"]);
//! assert_eq!(analytics_items, audit_items);
//!
//! queue.close();
//! ```
//!
//! ## Competing Consumer Groups
//!
//! Workers attached to the same [`ConsumerGroup`] compete on a single shared
//! cursor so each item is processed by at most one member:
//!
//! ```
//! use mpmc_queue::Queue;
//!
//! let queue: Queue<u64> = Queue::new("jobs");
//! let group = queue.try_add_consumer_group("workers").unwrap();
//! let worker_1 = group.add_consumer().unwrap();
//! let worker_2 = group.add_consumer().unwrap();
//!
//! queue.try_enqueue_batch(vec![101, 102, 103, 104]).unwrap();
//!
//! let mut delivered = Vec::new();
//! delivered.push(worker_1.try_read().unwrap().payload);
//! delivered.push(worker_2.try_read().unwrap().payload);
//! delivered.push(worker_1.try_read().unwrap().payload);
//! delivered.push(worker_2.try_read().unwrap().payload);
//!
//! assert_eq!(delivered, vec![101, 102, 103, 104]);
//! assert!(worker_1.try_read().is_none());
//! assert!(worker_2.try_read().is_none());
//!
//! queue.close();
//! ```
//!
//! ## Cooperative Cancellation and Timeouts
//!
//! Blocking operations accept a [`CancelContext`] backed by a [`CancelToken`]
//! and/or a deadline so OS threads wake immediately without polling:
//!
//! ```
//! use std::thread;
//! use std::time::Duration;
//! use mpmc_queue::{CancelContext, CancelToken, Queue, QueueError};
//!
//! let queue: Queue<String> = Queue::new("notifications");
//! let consumer = queue.try_add_consumer().unwrap();
//!
//! // Cancel a blocked reader from another thread.
//! let (source, token) = CancelToken::new();
//! let reader_ctx = CancelContext::with_token(token);
//! let reader = consumer.clone();
//! let handle = thread::spawn(move || reader.read_with_context(&reader_ctx));
//! source.cancel();
//! assert_eq!(
//!     handle.join().unwrap().unwrap_err(),
//!     QueueError::Cancelled
//! );
//!
//! // Bound a blocking read with a deadline.
//! let timeout_ctx = CancelContext::with_timeout(Duration::from_millis(5));
//! assert_eq!(
//!     consumer.read_with_context(&timeout_ctx).unwrap_err(),
//!     QueueError::DeadlineExceeded
//! );
//!
//! queue.close();
//! ```
//!
//! # Shallow Ownership Contract
//!
//! [`QueueData`] metadata fields (`id`, `enqueue_event`, `created`, and
//! internal sizing) are value-cloned on admission and on read so consumers
//! cannot mutate each other's envelopes. The `payload: T` field is cloned via
//! `T::clone`, which is shallow for `Arc`-backed payloads and [`DynamicPayload`]
//! shared values. Callers sharing interior-mutable data across producers and
//! consumers must synchronize payload mutations externally.
//!
//! # Tracked Memory Limits & Sizing
//!
//! [`QueueConfig::max_items`] (when positive) and [`QueueConfig::max_memory`]
//! (defaulting to [`MAX_QUEUE_MEMORY`], 1 MiB) bound queue admission. Tracked
//! memory is a deterministic admission estimate rather than exact allocator
//! RSS:
//! - Typed queues (`Queue<T>`) use [`PayloadSize`] to report dynamic retained
//!   heap bytes; inline slot storage is charged once per [`CHUNK_SIZE`]-slot
//!   chunk as structural overhead.
//! - Custom types implementing [`Sizeable`] can be wrapped in [`SizeableBox`]
//!   or [`DynamicPayload::custom`]; negative or panicking root sizers are
//!   rejected outside locks with [`QueueError::InvalidPayloadSize`].
//! - Heterogeneous queues (`Queue<DynamicPayload>`, the default type parameter)
//!   use iterative bounded traversal (depth, visit, and shared-identity
//!   budgets) with checked `i64` arithmetic.
//! - Batch admissions are staged and atomic: on any pre-publication failure,
//!   zero items are published and all reserved bytes are refunded.
//!
//! # Conditional Blocking on Full Queues
//!
//! Blocking enqueue methods ([`Queue::enqueue`], [`Queue::enqueue_batch`],
//! [`Queue::enqueue_with_context`], and [`Queue::enqueue_batch_with_context`])
//! wait for capacity **only** while expiration is enabled with a positive TTL
//! and a running expiration worker (and the request can fit within the
//! configured limits). Otherwise—including when `ttl == Duration::ZERO` or
//! after [`Queue::disable_expiration`]—blocking enqueues fail fast with
//! [`QueueError::QueueFull`] or [`QueueError::MemoryLimit`] rather than
//! waiting indefinitely. Non-blocking [`Queue::try_enqueue`] and
//! [`Queue::try_enqueue_batch`] always return immediately.
//!
//! # Consumer Readiness vs. Blocking Reads
//!
//! [`Consumer::ready`] returns a level-triggered [`ReadySignal`] that is
//! signaled while readable backlog exists or permanently once the consumer,
//! group, or queue closes. Observing readiness never consumes unread items or
//! starves direct reads. Direct blocking and cancellable reads are provided by
//! [`Consumer::read`], [`Consumer::read_with_context`],
//! [`Consumer::read_batch`], [`Consumer::read_batch_with_context`], and
//! [`Consumer::native_channel`].
//!
//! # Metrics and Prometheus Exposition
//!
//! Queue operations record lock-free counters and nearest-rank P95 latencies
//! (over a bounded [`MAX_LATENCY_SAMPLES`]-sample ring) automatically.
//! [`Queue::get_metrics`] returns a [`QueueMetricsSnapshot`] combining live
//! queue gauges with since-reset counters and rates; [`Queue::reset_metrics`]
//! resets window counters and latency samples while preserving live gauges and
//! lifetime totals. Prometheus 0.0.4 text exposition is available directly via
//! [`Queue::get_prometheus_metrics`] or [`Metrics::get_prometheus_metrics`].
//!
//! # Shutdown Lifecycle
//!
//! [`Queue::done`] returns a [`DoneHandle`] signaled immediately when shutdown
//! begins. [`Queue::close`] and [`Queue::close_with_context`] initiate or join
//! a single linearized, idempotent shutdown that wakes blocked producers and
//! consumers, stops and joins the expiration worker, closes registered
//! consumers and groups, and clears retained chunks. Dropping the final
//! [`Queue`] handle automatically triggers the same RAII shutdown.
//!
//! # Architectural Invariants
//!
//! - **100% Safe Rust**: `#![forbid(unsafe_code)]` across the entire crate.
//! - **Strict Lock Hierarchy (ADR-0003)**: Every queue lock obeys one strict
//!   top-down partial order (`L0`–`L5`, see [`LockLevel`]) plus an orthogonal
//!   `MetricsLeaf` lock, verified at runtime in tests, debug builds, and with
//!   the `lock-check` Cargo feature. User callbacks, sizing, and blocking waits
//!   never execute while holding any lock.
//! - **Lock-Free RCU Snapshots (ADR-0006)**: Enqueue hot paths publish
//!   readiness via immutable `ArcSwap` consumer snapshots and packed 64-bit
//!   atomic readiness state.
//! - **Acyclic Ownership**: Internal back-references from consumers, groups,
//!   and metrics hooks use `Weak` pointers so dropping a [`Queue`] leaves zero
//!   reference cycles.
//!
//! # Primary Modules & Re-Exports
//!
//! Most applications only need the top-level re-exports (`Queue`,
//! `QueueConfig`, `Consumer`, `ConsumerGroup`, `QueueData`, `QueueError`,
//! `CancelContext`, `CancelToken`, `PayloadSize`, `Sizeable`, `DynamicPayload`).
//! Lower-level modules are also exposed for inspection and advanced usage:
//! - [`queue`] & [`config`]: queue coordinator, configuration, and defaults.
//! - [`consumer`], [`consumer_group`], & [`consumer_manager`]: broadcast
//!   consumers, competing groups, checkpoints, streaming, and stats.
//! - [`data`] & [`payload`]: shallow item envelopes and tracked memory sizing.
//! - [`cancel`] & [`readiness`]: cooperative cancellation, readiness signals,
//!   shutdown handles, and expiration notifications.
//! - [`memory`], [`metrics`], & [`error`]: memory accounting, Prometheus
//!   exposition, and typed errors.
//! - [`chunk`] & [`sync_order`]: chunked storage primitives, [`CachePadded`],
//!   and ADR-0003 ordered lock wrappers.

pub mod cancel;
pub mod chunk;
pub mod config;
pub mod consumer;
pub mod consumer_group;
pub mod consumer_manager;
pub mod data;
pub mod error;
pub mod memory;
pub mod metrics;
pub mod payload;
pub mod queue;
pub mod readiness;
pub mod sync_order;

pub use cancel::{CancelContext, CancelSource, CancelToken, WakeGuard};
pub use chunk::{
    ChunkExpiredSummary, ChunkNode, ChunkRemovalInfo, ChunkedList, ConsumerCursor,
    ExpirationSweepSummary, has_backlog_from,
};
pub use config::{
    CHUNK_SIZE, DEFAULT_EXPIRATION_CHECK_INTERVAL, DEFAULT_MAX_CONSUMER_HISTORY, DEFAULT_TTL,
    MAX_QUEUE_MEMORY, NormalizedQueueConfig, QueueConfig,
};
pub use consumer::{BatchRead, Consumer, DequeueRecord, NativeReceiver, NativeTryRecvError};
pub use consumer_group::ConsumerGroup;
pub use consumer_manager::{ConsumerGroupStats, ConsumerStats};
pub use data::{QueueData, QueueEvent};
pub use error::{QueueError, Result};
pub use memory::{
    BASE_QUEUE_DATA_SIZE, BASE_QUEUE_EVENT_SIZE, MemoryStats, MemoryTracker,
    default_chunk_overhead_bytes,
};
pub use metrics::{
    MAX_LATENCY_SAMPLES, Metrics, MetricsSnapshot, QueueMetricsSnapshot, QueueStats,
};
pub use payload::{
    DynamicPayload, MAX_PAYLOAD_DEPTH, MAX_PAYLOAD_IDENTITIES, MAX_PAYLOAD_VISITS, PayloadSize,
    Sizeable, SizeableBox, add_i64, checked_sizeable_bytes, mul_i64, usize_to_i64,
};
pub use queue::Queue;
pub use readiness::{
    DoneHandle, NOTIFICATION_CHANNEL_CAPACITY, NotificationReceiver, NotificationTryRecvError,
    ReadySignal,
};
pub use sync_order::{
    CachePadded, L0Mutex, L1RwLock, L2RwLock, L3Mutex, L4Mutex, L5RwLock, LockLevel, MetricsMutex,
    MetricsRwLock, OrderedMutex, OrderedRwLock,
};
