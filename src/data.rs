//! Queue item envelope (`QueueData<T>`) and `QueueEvent` metadata.
//!
//! Implements ADR-0004 (Shallow Ownership Contract):
//! - The metadata envelope (`id`, `enqueue_event`, `created`, `created_instant`,
//!   internal `size`) is value-cloned on admission and on read, isolating storage
//!   and independent/grouped consumers from caller metadata mutations.
//! - The payload `T` is shallow-cloned via `T::clone` (e.g., `Arc`-backed data
//!   remains shared and caller-synchronized).
//! - Checked admission always overwrites internal `size` with trusted dynamic
//!   bytes so caller-supplied sizes cannot falsify memory accounting.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime};

use crate::error::Result;
use crate::payload::{DynamicPayload, add_i64, usize_to_i64};

static DATA_ID_SEQUENCE: AtomicU64 = AtomicU64::new(0);

/// Records an enqueue or dequeue lifecycle event for an item.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueueEvent {
    /// Wall-clock timestamp when the event occurred.
    pub timestamp: SystemTime,
    /// Name of the queue that produced this event.
    pub queue_name: String,
    /// Event kind (`"enqueue"` or `"dequeue"`).
    pub event_type: String,
}

impl QueueEvent {
    /// Creates an `"enqueue"` event stamped with `timestamp`.
    pub fn enqueue(queue_name: impl Into<String>, timestamp: SystemTime) -> Self {
        Self {
            timestamp,
            queue_name: queue_name.into(),
            event_type: "enqueue".to_string(),
        }
    }

    /// Creates a `"dequeue"` event stamped with `timestamp`.
    pub fn dequeue(queue_name: impl Into<String>, timestamp: SystemTime) -> Self {
        Self {
            timestamp,
            queue_name: queue_name.into(),
            event_type: "dequeue".to_string(),
        }
    }

    /// Returns the dynamic backing bytes of the event's `queue_name` and
    /// `event_type` strings.
    pub(crate) fn metadata_bytes(&self) -> Result<i64> {
        add_i64(
            usize_to_i64(self.queue_name.len())?,
            usize_to_i64(self.event_type.len())?,
        )
    }
}

/// A single item stored in the queue under the ADR-0004 shallow ownership
/// contract.
///
/// Cloning a `QueueData<T>` value-copies its metadata envelope while cloning
/// `payload` using `T::clone`.
#[derive(Debug, Clone)]
pub struct QueueData<T = DynamicPayload> {
    /// Monotonically increasing sequence ID assigned at construction.
    pub id: u64,
    /// User payload (shallow-cloned on admission and read).
    pub payload: T,
    /// Value-copied enqueue event metadata.
    pub enqueue_event: QueueEvent,
    /// Wall-clock creation timestamp.
    pub created: SystemTime,
    /// Monotonic creation instant used for clock-jump-safe TTL expiration.
    created_instant: Instant,
    /// Trusted dynamic byte count recorded at checked admission.
    size: i64,
}

impl<T> QueueData<T> {
    /// Creates a new `QueueData<T>` with a fresh monotonic sequence ID and an
    /// `"enqueue"` event for `queue_name`.
    pub fn new(payload: T, queue_name: impl Into<String>) -> Self {
        let now_wall = SystemTime::now();
        let now_mono = Instant::now();
        let id = DATA_ID_SEQUENCE.fetch_add(1, Ordering::Relaxed) + 1;

        Self {
            id,
            payload,
            enqueue_event: QueueEvent::enqueue(queue_name, now_wall),
            created: now_wall,
            created_instant: now_mono,
            size: 0,
        }
    }

    /// Sets local size metadata on a standalone `QueueData`.
    ///
    /// Checked queue and chunked-list admission always ignore and overwrite
    /// caller-supplied sizes with trusted bytes computed via
    /// `MemoryTracker::estimate_queue_data_size_checked`.
    #[deprecated(
        note = "Caller-supplied sizes are ignored and overwritten by checked queue admission."
    )]
    pub fn set_size(&mut self, size: i64) {
        self.size = size;
    }

    /// Internal setter used by checked admission after computing trusted bytes.
    #[inline]
    #[allow(dead_code)]
    pub(crate) fn set_trusted_size(&mut self, size: i64) {
        self.size = size;
    }

    /// Returns the stored dynamic byte size metadata.
    #[inline]
    pub fn size(&self) -> i64 {
        self.size
    }

    /// Returns a reference to the enqueue event metadata.
    #[inline]
    pub fn enqueue_event(&self) -> &QueueEvent {
        &self.enqueue_event
    }

    /// Returns the monotonic creation instant used for TTL evaluation.
    #[inline]
    pub fn created_instant(&self) -> Instant {
        self.created_instant
    }

    /// Returns `true` if this item has exceeded `ttl` strictly (`elapsed > ttl`).
    #[inline]
    pub fn is_expired(&self, ttl: Duration) -> bool {
        self.created_instant.elapsed() > ttl
    }

    /// Returns `true` if this item has exceeded `ttl` as of monotonic instant `now`.
    #[inline]
    pub fn is_expired_at(&self, ttl: Duration, now: Instant) -> bool {
        now.saturating_duration_since(self.created_instant) > ttl
    }

    /// Shifts this item's creation timestamps backward by `age`.
    ///
    /// Useful for constructing pre-aged or expired items deterministically in
    /// tests without sleeping.
    pub fn backdate(&mut self, age: Duration) {
        if let Some(earlier) = self.created_instant.checked_sub(age) {
            self.created_instant = earlier;
        }
        if let Some(earlier_wall) = self.created.checked_sub(age) {
            self.created = earlier_wall;
            self.enqueue_event.timestamp = earlier_wall;
        }
    }

    /// Returns the dynamic backing bytes of the enqueue event strings.
    #[inline]
    pub(crate) fn event_metadata_bytes(&self) -> Result<i64> {
        self.enqueue_event.metadata_bytes()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[test]
    fn sequence_ids_are_strictly_increasing_and_nonzero() {
        let a = QueueData::new(1_i64, "q");
        let b = QueueData::new(2_i64, "q");
        let c = QueueData::new(3_i64, "q");
        assert!(a.id >= 1);
        assert!(b.id > a.id);
        assert!(c.id > b.id);
        assert_eq!(a.enqueue_event.queue_name, "q");
        assert_eq!(a.enqueue_event.event_type, "enqueue");
        assert_eq!(a.size(), 0);
    }

    #[test]
    fn shallow_ownership_isolates_envelope_while_sharing_arc_payload() {
        let shared_counter = Arc::new(AtomicUsize::new(1));
        let mut original = QueueData::new(
            DynamicPayload::opaque(Arc::clone(&shared_counter), 8),
            "orders",
        );
        #[allow(deprecated)]
        original.set_size(-999);
        assert_eq!(original.size(), -999);

        let mut cloned = original.clone();
        cloned.id = 42;
        cloned.enqueue_event.queue_name = "mutated".to_string();
        cloned.set_trusted_size(256);

        // Envelope mutations do not leak back to original.
        assert_ne!(original.id, 42);
        assert_eq!(original.enqueue_event.queue_name, "orders");
        assert_eq!(original.size(), -999);

        // Reference-counted payload remains shared (shallow ownership).
        let counter_ref = cloned
            .payload
            .downcast_opaque::<Arc<AtomicUsize>>()
            .expect("opaque Arc<AtomicUsize>");
        counter_ref.fetch_add(1, Ordering::SeqCst);
        assert_eq!(shared_counter.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn monotonic_expiration_checks_and_backdate() {
        let mut item = QueueData::new("hello", "q");
        let now = item.created_instant();
        assert!(!item.is_expired_at(Duration::from_secs(10), now));
        assert!(item.is_expired_at(
            Duration::from_secs(10),
            now + Duration::from_secs(10) + Duration::from_nanos(1)
        ));
        assert!(!item.is_expired_at(Duration::from_secs(10), now + Duration::from_secs(10)));

        item.backdate(Duration::from_secs(5));
        assert!(item.is_expired(Duration::from_secs(1)));
    }
}
