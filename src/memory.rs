//! Bounded atomic memory tracking and staged reservation/rollback accounting.
//!
//! Implements ADR-0005:
//! - Default cap is [`MAX_QUEUE_MEMORY`] (`1 MiB`).
//! - Structural chunk overhead is charged once per allocated chunk and released
//!   when the chunk is reclaimed or cleared.
//! - Item dynamic bytes are estimated strictly outside all queue locks via
//!   [`MemoryTracker::estimate_queue_data_size_checked`].
//! - Batch and single-item admissions atomically reserve `dynamic_bytes +
//!   new_chunks * chunk_overhead_bytes` before committing, and roll back the
//!   exact reserved byte count on pre-publication failure.

use std::mem::size_of;
use std::sync::atomic::{AtomicI64, Ordering};

use crate::config::{CHUNK_SIZE, MAX_QUEUE_MEMORY};
use crate::data::{QueueData, QueueEvent};
use crate::error::{QueueError, Result};
use crate::payload::{DynamicPayload, PayloadSize, add_i64, mul_i64};
use crate::sync_order::{CachePadded, assert_no_locks_held};

/// Baseline structural byte size of a `QueueData<DynamicPayload>` slot.
pub const BASE_QUEUE_DATA_SIZE: i64 = size_of::<QueueData<DynamicPayload>>() as i64;
/// Baseline structural byte size of a `QueueEvent`.
pub const BASE_QUEUE_EVENT_SIZE: i64 = size_of::<QueueEvent>() as i64;

/// Computes the default structural overhead charged once per chunk for a
/// payload type `T`.
///
/// Accounts for the inline `CHUNK_SIZE` option-wrapped `QueueData<T>` array
/// plus fixed chunk metadata and spine node bookkeeping.
pub const fn default_chunk_overhead_bytes<T>() -> i64 {
    let slot_array = size_of::<[Option<QueueData<T>>; CHUNK_SIZE]>();
    // Conservative fixed metadata allowance matching ChunkNode atomics, L5 RwLock,
    // cache-line padding, Arc control block, and VecDeque spine entry.
    let metadata_and_spine = 384;
    (slot_array + metadata_and_spine) as i64
}

/// Point-in-time snapshot of tracked memory usage.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct MemoryStats {
    /// Currently tracked bytes (chunks + admitted dynamic item bytes).
    pub used_bytes: i64,
    /// Configured maximum tracked memory cap in bytes.
    pub max_bytes: i64,
    /// Percentage of `max_bytes` currently used (`0.0..=100.0+`).
    pub usage_percent: f64,
    /// `true` when `usage_percent > 90.0`.
    pub is_near_limit: bool,
}

/// Lock-free atomic memory tracker for a queue instance.
#[derive(Debug)]
pub struct MemoryTracker {
    total_memory: CachePadded<AtomicI64>,
    max_memory: i64,
    chunk_overhead_bytes: i64,
}

impl MemoryTracker {
    /// Creates a tracker with the given maximum memory limit (defaulting to
    /// [`MAX_QUEUE_MEMORY`] if `max_memory <= 0`) using the default chunk
    /// overhead for [`DynamicPayload`].
    pub fn new(max_memory: i64) -> Self {
        Self::with_chunk_overhead(max_memory, default_chunk_overhead_bytes::<DynamicPayload>())
    }

    /// Creates a tracker parameterized with an exact `chunk_overhead_bytes` for
    /// a concrete `ChunkNode<T>` layout.
    pub fn with_chunk_overhead(max_memory: i64, chunk_overhead_bytes: i64) -> Self {
        let effective_max = if max_memory <= 0 {
            MAX_QUEUE_MEMORY
        } else {
            max_memory
        };
        let effective_overhead = chunk_overhead_bytes.max(0);
        Self {
            total_memory: CachePadded::new(AtomicI64::new(0)),
            max_memory: effective_max,
            chunk_overhead_bytes: effective_overhead,
        }
    }

    /// Returns the configured maximum memory cap in bytes.
    #[inline]
    pub fn max_memory(&self) -> i64 {
        self.max_memory
    }

    /// Returns the structural byte overhead charged per allocated chunk.
    #[inline]
    pub fn chunk_overhead_bytes(&self) -> i64 {
        self.chunk_overhead_bytes
    }

    /// Estimates dynamic-retained payload storage and enqueue-event string
    /// backing bytes strictly outside all queue locks.
    ///
    /// Static `QueueData<T>` / `QueueEvent` inline storage is excluded because
    /// it is already charged once per allocated chunk.
    pub fn estimate_queue_data_size_checked<T: PayloadSize>(
        &self,
        data: &QueueData<T>,
    ) -> Result<i64> {
        assert_no_locks_held("MemoryTracker::estimate_queue_data_size_checked");
        let metadata = data.event_metadata_bytes()?;
        let payload = data.payload.payload_size_bytes()?;
        add_i64(metadata, payload)
    }

    /// Compatibility wrapper returning `i64::MAX` when sizing fails.
    #[deprecated(
        note = "Use estimate_queue_data_size_checked to distinguish invalid payload sizes."
    )]
    pub fn estimate_queue_data_size<T: PayloadSize>(&self, data: &QueueData<T>) -> i64 {
        self.estimate_queue_data_size_checked(data)
            .unwrap_or(i64::MAX)
    }

    /// Estimates dynamic bytes for a raw payload outside all queue locks.
    pub fn estimate_payload_size<T: PayloadSize>(&self, payload: &T) -> Result<i64> {
        assert_no_locks_held("MemoryTracker::estimate_payload_size");
        payload.payload_size_bytes()
    }

    /// Computes total reservation bytes for `dynamic_bytes` plus `new_chunks`
    /// newly allocated chunks using checked `i64` arithmetic.
    pub fn reservation_bytes(&self, dynamic_bytes: i64, new_chunks: i64) -> Result<i64> {
        let structural = mul_i64(new_chunks, self.chunk_overhead_bytes)?;
        add_i64(dynamic_bytes, structural)
    }

    /// Atomically reserves `bytes` against `max_memory`.
    ///
    /// Returns:
    /// - `Err(QueueError::InvalidPayloadSize)` if `bytes < 0` or addition
    ///   overflows `i64::MAX`.
    /// - `Err(QueueError::MemoryLimit)` if `current + bytes > max_memory`.
    pub fn reserve(&self, bytes: i64) -> Result<()> {
        if bytes < 0 {
            return Err(QueueError::InvalidPayloadSize {
                reason: "reservation bytes cannot be negative".to_string(),
            });
        }
        loop {
            let current = self.total_memory.load(Ordering::Acquire);
            let next = add_i64(current, bytes)?;
            if next > self.max_memory {
                return Err(QueueError::MemoryLimit {
                    current,
                    max: self.max_memory,
                    needed: bytes,
                });
            }
            if self
                .total_memory
                .compare_exchange_weak(current, next, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                return Ok(());
            }
        }
    }

    /// Refunds `bytes` previously reserved for an aborted staged admission.
    #[inline]
    pub fn rollback(&self, bytes: i64) {
        self.release_bytes(bytes);
    }

    /// Returns `true` if `data`'s stored size fits within remaining capacity.
    pub fn can_add_data<T>(&self, data: &QueueData<T>) -> bool {
        let size = data.size();
        if size < 0 {
            return false;
        }
        let current = self.total_memory.load(Ordering::Acquire);
        current <= self.max_memory - size
    }

    /// Adds `data.size()` bytes if positive.
    pub fn add_data<T>(&self, data: &QueueData<T>) {
        let size = data.size();
        if size > 0 {
            self.total_memory.fetch_add(size, Ordering::AcqRel);
        }
    }

    /// Subtracts `data.size()` bytes, saturating at `0`.
    pub fn remove_data<T>(&self, data: &QueueData<T>) {
        self.release_bytes(data.size());
    }

    /// Charges structural overhead for one allocated chunk.
    pub fn add_chunk(&self) {
        if self.chunk_overhead_bytes > 0 {
            self.total_memory
                .fetch_add(self.chunk_overhead_bytes, Ordering::AcqRel);
        }
    }

    /// Releases structural overhead for one reclaimed chunk, saturating at `0`.
    pub fn remove_chunk(&self) {
        self.release_bytes(self.chunk_overhead_bytes);
    }

    /// Releases `bytes` from tracked memory, saturating at `0`.
    pub fn release_bytes(&self, bytes: i64) {
        if bytes <= 0 {
            return;
        }
        loop {
            let current = self.total_memory.load(Ordering::Acquire);
            let next = (current - bytes).max(0);
            if self
                .total_memory
                .compare_exchange_weak(current, next, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                return;
            }
        }
    }

    /// Releases `removed_item_bytes + removed_chunks * chunk_overhead_bytes`
    /// in a single atomic saturation update.
    pub fn release_expired(&self, removed_item_bytes: i64, removed_chunks: i64) {
        let chunk_bytes = removed_chunks
            .max(0)
            .saturating_mul(self.chunk_overhead_bytes);
        let total = removed_item_bytes.max(0).saturating_add(chunk_bytes);
        self.release_bytes(total);
    }

    /// Returns currently tracked bytes.
    #[inline]
    pub fn memory_usage(&self) -> i64 {
        self.total_memory.load(Ordering::Acquire)
    }

    /// Returns tracked memory usage as a percentage of `max_memory`.
    #[inline]
    pub fn memory_usage_percent(&self) -> f64 {
        (self.total_memory.load(Ordering::Acquire) as f64) / (self.max_memory as f64) * 100.0
    }

    /// Returns `true` when tracked usage exceeds `90.0%` of `max_memory`.
    #[inline]
    pub fn is_near_limit(&self) -> bool {
        self.memory_usage_percent() > 90.0
    }

    /// Captures a point-in-time [`MemoryStats`] snapshot.
    pub fn stats(&self) -> MemoryStats {
        let used = self.memory_usage();
        let pct = (used as f64) / (self.max_memory as f64) * 100.0;
        MemoryStats {
            used_bytes: used,
            max_bytes: self.max_memory,
            usage_percent: pct,
            is_near_limit: pct > 90.0,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::thread;

    #[test]
    fn tracker_defaults_and_stats() {
        let mt = MemoryTracker::new(0);
        assert_eq!(mt.max_memory(), MAX_QUEUE_MEMORY);
        assert_eq!(mt.memory_usage(), 0);
        assert_eq!(mt.memory_usage_percent(), 0.0);
        assert!(!mt.is_near_limit());

        let neg = MemoryTracker::new(-100);
        assert_eq!(neg.max_memory(), MAX_QUEUE_MEMORY);
    }

    #[test]
    fn estimate_includes_event_strings_and_payload_bytes() {
        let mt = MemoryTracker::new(1024 * 1024);
        let qd = QueueData::new(DynamicPayload::String("hello".to_string()), "orders");
        // metadata = len("orders") [6] + len("enqueue") [7] = 13
        // payload  = capacity("hello") [5]
        let bytes = mt.estimate_queue_data_size_checked(&qd).unwrap();
        assert_eq!(bytes, 13 + 5);

        let typed_qd = QueueData::new(123_i64, "q");
        // metadata = len("q") [1] + len("enqueue") [7] = 8; primitive i64 dynamic bytes = 0
        assert_eq!(mt.estimate_queue_data_size_checked(&typed_qd).unwrap(), 8);
    }

    #[test]
    fn deprecated_estimate_returns_max_on_invalid_payload() {
        let mt = MemoryTracker::new(1024 * 1024);
        let bad = QueueData::new(DynamicPayload::Unsupported("func()"), "q");
        #[allow(deprecated)]
        let est = mt.estimate_queue_data_size(&bad);
        assert_eq!(est, i64::MAX);
    }

    #[test]
    fn reserve_rollback_and_limit_enforcement() {
        let mt = MemoryTracker::with_chunk_overhead(1000, 200);
        assert_eq!(mt.reservation_bytes(150, 2).unwrap(), 550);

        mt.reserve(600).unwrap();
        assert_eq!(mt.memory_usage(), 600);

        let err = mt.reserve(401).unwrap_err();
        assert!(err.is_memory_limit());
        assert_eq!(
            err,
            QueueError::MemoryLimit {
                current: 600,
                max: 1000,
                needed: 401
            }
        );

        mt.reserve(350).unwrap();
        assert_eq!(mt.memory_usage(), 950);
        assert!(mt.is_near_limit());

        mt.rollback(350);
        assert_eq!(mt.memory_usage(), 600);
        assert!(!mt.is_near_limit());

        // Over-releasing saturates cleanly at 0.
        mt.release_bytes(9999);
        assert_eq!(mt.memory_usage(), 0);
    }

    #[test]
    fn add_remove_chunks_and_expired_batch_release() {
        let mt = MemoryTracker::with_chunk_overhead(10_000, 1_000);
        mt.add_chunk();
        mt.add_chunk();
        assert_eq!(mt.memory_usage(), 2_000);

        let mut d = QueueData::new(1_i64, "q");
        d.set_trusted_size(250);
        assert!(mt.can_add_data(&d));
        mt.add_data(&d);
        assert_eq!(mt.memory_usage(), 2_250);

        mt.release_expired(250, 1);
        assert_eq!(mt.memory_usage(), 1_000);

        mt.remove_chunk();
        assert_eq!(mt.memory_usage(), 0);
    }

    #[test]
    fn concurrent_reserve_never_exceeds_max_memory() {
        let mt = Arc::new(MemoryTracker::with_chunk_overhead(500, 50));
        let mut handles = Vec::new();
        let successes = Arc::new(AtomicI64::new(0));

        for _ in 0..8 {
            let mt = Arc::clone(&mt);
            let successes = Arc::clone(&successes);
            handles.push(thread::spawn(move || {
                for _ in 0..100 {
                    if mt.reserve(10).is_ok() {
                        successes.fetch_add(1, Ordering::Relaxed);
                    }
                }
            }));
        }

        for h in handles {
            h.join().unwrap();
        }

        assert_eq!(successes.load(Ordering::Relaxed), 50);
        assert_eq!(mt.memory_usage(), 500);
    }

    #[test]
    #[should_panic(expected = "ADR-0003 lock isolation violation")]
    fn estimate_under_lock_panics() {
        let mt = MemoryTracker::new(1024);
        let l1 = crate::sync_order::L1RwLock::new(());
        let _guard = l1.write();
        let d = QueueData::new(DynamicPayload::Int(1), "q");
        let _ = mt.estimate_queue_data_size_checked(&d);
    }
}
