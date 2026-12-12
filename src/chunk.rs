//! Cache-friendly chunked storage, tombstone reclamation, and cursor mapping.
//!
//! Implements ADR-0002 (fixed-capacity value chunks with atomic `head`-before-drop
//! clearing, tombstone reclamation, and severed `next` links so stale cursors never
//! pin downstream chains) and ADR-0005 (staged atomic batch admission with rollback).

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicI64, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant, SystemTime};

use arc_swap::ArcSwapOption;
use uuid::Uuid;

use crate::config::CHUNK_SIZE;
use crate::data::QueueData;
use crate::error::{QueueError, Result};
use crate::memory::MemoryTracker;
use crate::payload::{PayloadSize, add_i64, mul_i64, usize_to_i64};
use crate::sync_order::{CachePadded, L5RwLock, LockLevel, assert_no_locks_held};

/// Global monotonic identifier generator for [`ChunkNode`] instances.
static NEXT_CHUNK_ID: AtomicU64 = AtomicU64::new(1);

const RECLAIMED_DIRECT_PRUNE_LIMIT: usize = 4;
const RECLAIMED_SHRINK_THRESHOLD: usize = 4096;

/// Allocates a boxed fixed-size slot array directly on the heap without placing
/// `[Option<QueueData<T>>; CHUNK_SIZE]` on the call stack.
fn alloc_empty_slots<T>() -> Box<[Option<QueueData<T>>; CHUNK_SIZE]> {
    let mut vec = Vec::with_capacity(CHUNK_SIZE);
    vec.resize_with(CHUNK_SIZE, || None);
    let boxed_slice: Box<[Option<QueueData<T>>]> = vec.into_boxed_slice();
    match boxed_slice.try_into() {
        Ok(boxed_array) => boxed_array,
        Err(_) => unreachable!("Vec allocated with exact CHUNK_SIZE length"),
    }
}

/// Summary returned by [`ChunkNode::remove_expired_summary`] during Phase 1 expiration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChunkExpiredSummary {
    /// Number of expired items removed from this chunk.
    pub removed: usize,
    /// Total admitted dynamic bytes freed from this chunk.
    pub removed_bytes: i64,
    /// Chunk `head` index prior to removal.
    pub old_head: usize,
    /// Chunk `head` index after removal.
    pub new_head: usize,
    /// Whether all appended slots in this chunk have now been expired (`new_head == size`).
    pub is_empty: bool,
}

/// Fixed-capacity chunk storing up to [`CHUNK_SIZE`] (1,000) [`QueueData`] items.
///
/// Lock rank: `slots` uses [`LockLevel::L5ChunkNode`] (leaf lock; never acquires
/// another lock while held). Hot atomic counters (`size`, `head`, `reclaimed`) are
/// 64-byte cache-line padded to avoid false sharing under MPMC contention.
pub struct ChunkNode<T> {
    id: u64,
    slots: L5RwLock<Box<[Option<QueueData<T>>; CHUNK_SIZE]>>,
    size: CachePadded<AtomicUsize>,
    head: CachePadded<AtomicUsize>,
    next: ArcSwapOption<ChunkNode<T>>,
    reclaimed: CachePadded<AtomicBool>,
}

impl<T> std::fmt::Debug for ChunkNode<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ChunkNode")
            .field("id", &self.id)
            .field("head", &self.head())
            .field("size", &self.size())
            .field("reclaimed", &self.is_reclaimed())
            .field("has_next", &self.has_next())
            .finish()
    }
}

impl<T> ChunkNode<T> {
    /// Creates a new empty [`ChunkNode`] wrapped in an [`Arc`].
    #[must_use]
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            id: NEXT_CHUNK_ID.fetch_add(1, Ordering::Relaxed),
            slots: L5RwLock::new(alloc_empty_slots()),
            size: CachePadded::new(AtomicUsize::new(0)),
            head: CachePadded::new(AtomicUsize::new(0)),
            next: ArcSwapOption::const_empty(),
            reclaimed: CachePadded::new(AtomicBool::new(false)),
        })
    }

    /// Returns the chunk's unique monotonic identifier.
    #[inline]
    #[must_use]
    pub fn id(&self) -> u64 {
        self.id
    }

    /// Returns the atomic append watermark (`0..=CHUNK_SIZE`).
    #[inline]
    #[must_use]
    pub fn size(&self) -> usize {
        self.size.load(Ordering::Acquire)
    }

    /// Returns the atomic index of the first live (non-expired) slot (`0..=size`).
    #[inline]
    #[must_use]
    pub fn head(&self) -> usize {
        self.head.load(Ordering::Acquire)
    }

    /// Returns `true` if the chunk has reached [`CHUNK_SIZE`].
    #[inline]
    #[must_use]
    pub fn is_full(&self) -> bool {
        self.size() >= CHUNK_SIZE
    }

    /// Returns `true` if all appended slots have been expired or cleared (`head == size`).
    #[inline]
    #[must_use]
    pub fn is_empty(&self) -> bool {
        let head = self.head();
        head == self.size()
    }

    /// Returns `true` if the chunk has been detached from the spine and tombstoned.
    #[inline]
    #[must_use]
    pub fn is_reclaimed(&self) -> bool {
        self.reclaimed.load(Ordering::Acquire)
    }

    /// Marks the chunk as reclaimed (tombstoned) and severs its `next` pointer so
    /// stale cursors holding an `Arc<ChunkNode<T>>` cannot pin downstream chunks.
    pub(crate) fn mark_reclaimed(&self) {
        self.reclaimed.store(true, Ordering::Release);
        self.next.store(None);
    }

    /// Sets the atomic `next` chunk pointer.
    #[inline]
    pub(crate) fn set_next(&self, next: Option<Arc<ChunkNode<T>>>) {
        self.next.store(next);
    }

    /// Loads a strong reference to the next chunk in the chain, if any.
    #[inline]
    #[must_use]
    pub fn next(&self) -> Option<Arc<ChunkNode<T>>> {
        self.next.load_full()
    }

    /// Reports whether a successor chunk is linked without bumping its refcount.
    #[inline]
    #[must_use]
    pub fn has_next(&self) -> bool {
        self.next.load().is_some()
    }

    /// Appends a single item if the chunk has capacity. Returns `false` if full.
    pub fn add(&self, data: QueueData<T>) -> bool {
        let mut slots = self.slots.write();
        let current_size = self.size.load(Ordering::Relaxed);
        if current_size >= CHUNK_SIZE {
            return false;
        }
        slots[current_size] = Some(data);
        self.size.store(current_size + 1, Ordering::Release);
        true
    }

    /// Appends one item to a chunk known by the caller to have free capacity.
    pub(crate) fn append_one(&self, data: QueueData<T>) {
        let mut slots = self.slots.write();
        let start = self.size.load(Ordering::Relaxed);
        debug_assert!(start < CHUNK_SIZE, "append_one called on full ChunkNode");
        slots[start] = Some(data);
        self.size.store(start + 1, Ordering::Release);
    }

    /// Appends a batch of items to a chunk known by the caller to have capacity.
    pub(crate) fn append_items(&self, items: impl IntoIterator<Item = QueueData<T>>) {
        let mut slots = self.slots.write();
        let mut idx = self.size.load(Ordering::Relaxed);
        for item in items {
            debug_assert!(idx < CHUNK_SIZE, "append_items overflowed ChunkNode");
            slots[idx] = Some(item);
            idx += 1;
        }
        self.size.store(idx, Ordering::Release);
    }

    /// Retrieves a cloned copy of the slot at `index`, returning `None` if the
    /// chunk is reclaimed or `index` lies outside `[head, size)`.
    ///
    /// Checks the `reclaimed` tombstone both before and after acquiring `L5` so
    /// readers waiting on concurrent reclamation never observe cleared slots.
    #[must_use]
    pub fn get_slot_value(&self, index: usize) -> Option<QueueData<T>>
    where
        T: Clone,
    {
        if index >= CHUNK_SIZE || self.reclaimed.load(Ordering::Acquire) {
            return None;
        }
        let slots = self.slots.read();
        if self.reclaimed.load(Ordering::Acquire) {
            return None;
        }
        let head = self.head.load(Ordering::Acquire);
        let size = self.size.load(Ordering::Acquire);
        if index < head || index >= size {
            return None;
        }
        slots[index].clone()
    }

    /// Test-only helper to backdate all currently retained items in this chunk.
    #[cfg(test)]
    pub(crate) fn backdate_slots(&self, delta: Duration) {
        let mut slots = self.slots.write();
        for item in slots.iter_mut().flatten() {
            item.backdate(delta);
        }
    }

    /// Direct slot read for callers that already hold `L1` and verified the chunk
    /// is live on the spine.
    #[must_use]
    #[allow(dead_code)]
    pub(crate) fn get_slot_value_direct(&self, index: usize) -> Option<QueueData<T>>
    where
        T: Clone,
    {
        if index >= CHUNK_SIZE {
            return None;
        }
        let slots = self.slots.read();
        let head = self.head.load(Ordering::Acquire);
        let size = self.size.load(Ordering::Acquire);
        if index < head || index >= size {
            return None;
        }
        slots[index].clone()
    }

    /// Removes expired prefix items from the chunk, advancing `head` before
    /// clearing each slot, and returns `(removed_count, removed_items)`.
    pub fn remove_expired(&self, ttl: Duration) -> (usize, Vec<QueueData<T>>) {
        let now = Instant::now();
        let mut slots = self.slots.write();
        let size = self.size.load(Ordering::Relaxed);
        let head = self.head.load(Ordering::Relaxed);
        let mut removed = 0usize;
        let mut removed_items = Vec::new();

        for i in head..size {
            let expired = slots[i]
                .as_ref()
                .is_some_and(|data| data.is_expired_at(ttl, now));
            if expired {
                self.head.store(i + 1, Ordering::Release);
                if let Some(item) = slots[i].take() {
                    removed_items.push(item);
                }
                removed += 1;
            } else {
                break; // Items are ordered by creation time.
            }
        }

        (removed, removed_items)
    }

    /// Fast-path expiration trim used by Phase 1 expiration: scans expired prefix,
    /// stores `new_head` with `Release` ordering *before* dropping expired slots,
    /// and accumulates freed bytes without allocating a `Vec<QueueData<T>>`.
    pub fn remove_expired_summary(&self, ttl: Duration, now: Instant) -> ChunkExpiredSummary {
        let mut slots = self.slots.write();
        let size = self.size.load(Ordering::Relaxed);
        let head = self.head.load(Ordering::Relaxed);
        let mut new_head = head;
        let mut removed_bytes: i64 = 0;

        while new_head < size {
            match slots[new_head].as_ref() {
                Some(data) if data.is_expired_at(ttl, now) => {
                    let sz = data.size();
                    if sz > 0 {
                        removed_bytes = removed_bytes.saturating_add(sz);
                    }
                    new_head += 1;
                }
                _ => break,
            }
        }

        let removed = new_head - head;
        if removed > 0 {
            // Advance head BEFORE dropping slots so concurrent readers checking
            // head never observe cleared slots.
            self.head.store(new_head, Ordering::Release);
            for slot in &mut slots[head..new_head] {
                *slot = None;
            }
        }

        ChunkExpiredSummary {
            removed,
            removed_bytes,
            old_head: head,
            new_head,
            is_empty: new_head == size,
        }
    }

    /// Returns the wall-clock creation timestamp of the earliest live item in this chunk.
    #[must_use]
    pub fn earliest_expiry(&self) -> Option<SystemTime> {
        let slots = self.slots.read();
        let size = self.size.load(Ordering::Acquire);
        let head = self.head.load(Ordering::Acquire);
        if head >= size {
            return None;
        }
        slots[head].as_ref().map(|d| d.created)
    }

    /// Returns the monotonic creation instant of the earliest live item in this chunk.
    #[must_use]
    pub fn earliest_expiry_instant(&self) -> Option<Instant> {
        let slots = self.slots.read();
        let size = self.size.load(Ordering::Acquire);
        let head = self.head.load(Ordering::Acquire);
        if head >= size {
            return None;
        }
        slots[head].as_ref().map(QueueData::created_instant)
    }

    /// Advances `head` to `size`, then drops every live slot `[head..size)` while
    /// reporting freed item bytes. Calls `on_slot_clear` (if provided) before
    /// clearing each slot to support deterministic concurrency barrier tests.
    fn clear_slots_with_hook<F>(&self, memory_tracker: &MemoryTracker, mut on_slot_clear: F)
    where
        F: FnMut(),
    {
        let mut slots = self.slots.write();
        let size = self.size.load(Ordering::Relaxed);
        let head = self.head.load(Ordering::Relaxed);
        // Advance head before clearing slots so no reader observes a zeroed slot.
        self.head.store(size, Ordering::Release);
        for slot in &mut slots[head..size] {
            if let Some(data) = slot.as_ref() {
                memory_tracker.remove_data(data);
            }
            on_slot_clear();
            *slot = None;
        }
    }
}

/// Per-chunk expiration delta passed from Phase 1 (`L1`) to Phase 2 (`L2 -> L3 -> L4`).
#[derive(Debug, Clone)]
pub struct ChunkRemovalInfo<T> {
    /// The chunk from which items were expired.
    pub chunk: Arc<ChunkNode<T>>,
    /// Number of items removed from this chunk.
    pub removed_count: usize,
    /// Chunk `head` prior to removal.
    pub old_head: usize,
    /// Chunk `head` after removal.
    pub new_head: usize,
}

/// Result of a Phase 1 expiration sweep over a [`ChunkedList`].
#[derive(Debug, Clone)]
pub struct ExpirationSweepSummary<T> {
    /// Total expired items removed across all visited chunks.
    pub total_removed: usize,
    /// Total admitted item bytes freed (excluding chunk structural overhead).
    pub total_removed_bytes: i64,
    /// Number of completely drained chunks detached and tombstoned.
    pub removed_chunks: i64,
    /// New front chunk remaining on the spine after expiration, if any.
    pub new_first_chunk: Option<Arc<ChunkNode<T>>>,
}

/// Opaque validated checkpoint for an independent consumer's next unread record.
///
/// The [`Default`] (zero) value is unissued and invalid. A checkpoint does not
/// retain any chunk or payload memory and cannot prevent TTL expiration.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ConsumerCursor {
    pub(crate) queue_id: u64,
    pub(crate) consumer_id: Uuid,
    pub(crate) offset: u64,
    pub(crate) clear_generation: u64,
    pub(crate) issued: bool,
}

impl ConsumerCursor {
    /// Creates an issued checkpoint. Internal to the crate.
    #[inline]
    #[must_use]
    #[allow(dead_code)]
    pub(crate) const fn new_issued(
        queue_id: u64,
        consumer_id: Uuid,
        offset: u64,
        clear_generation: u64,
    ) -> Self {
        Self {
            queue_id,
            consumer_id,
            offset,
            clear_generation,
            issued: true,
        }
    }

    /// Returns `true` if this cursor was issued by a live consumer rather than
    /// constructed via [`Default::default`].
    #[inline]
    #[must_use]
    pub const fn is_issued(&self) -> bool {
        self.issued
    }

    /// Returns the monotonic stream offset captured by this checkpoint.
    #[inline]
    #[must_use]
    pub const fn offset(&self) -> u64 {
        self.offset
    }
}

/// Lock-free backlog check starting from `(chunk, index_in_chunk)`.
///
/// Reads **only** atomic chunk state (`reclaimed`, `head`, `size`, `next`) and
/// the shared atomic `total_items` counter — never acquires `L1` or `L5`, making
/// it safe to invoke while holding `L3` (`ConsumerGroup`) or `L4` (`Consumer`).
#[must_use]
pub fn has_backlog_from<T>(
    total_items: &AtomicI64,
    chunk: Option<&Arc<ChunkNode<T>>>,
    index_in_chunk: usize,
) -> bool {
    let Some(chunk) = chunk else {
        return total_items.load(Ordering::Acquire) > 0;
    };
    if chunk.is_reclaimed() {
        return total_items.load(Ordering::Acquire) > 0;
    }
    let effective_index = index_in_chunk.max(chunk.head());
    if effective_index < chunk.size() {
        return true;
    }
    chunk.has_next()
}

/// Doubly-ended spine of fixed-capacity [`ChunkNode`]s with atomic item count,
/// stream offsets, staged batch admission, and weak reclaimed-chunk tracking.
///
/// When owned by `Queue`, all structural mutations and cursor offset mappings
/// require holding `L1` (`Queue.spine_lock`).
pub struct ChunkedList<T> {
    chunks: VecDeque<Arc<ChunkNode<T>>>,
    tail_chunk: Option<Arc<ChunkNode<T>>>,
    memory_tracker: Arc<MemoryTracker>,
    total_items: Arc<CachePadded<AtomicI64>>,
    commit_failure_step: Arc<AtomicI32>,
    raw_elements_exposed: AtomicBool,
    clear_generation: u64,
    base_offset: u64,
    next_offset: u64,
    reclaimed_chunks: HashMap<u64, Weak<ChunkNode<T>>>,
}

impl<T> std::fmt::Debug for ChunkedList<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ChunkedList")
            .field("chunk_count", &self.chunks.len())
            .field("total_items", &self.total_items())
            .field("base_offset", &self.base_offset)
            .field("next_offset", &self.next_offset)
            .field("clear_generation", &self.clear_generation)
            .finish()
    }
}

impl<T> ChunkedList<T> {
    /// Creates a new empty `ChunkedList` backed by the provided [`MemoryTracker`].
    #[must_use]
    pub fn new(memory_tracker: Arc<MemoryTracker>) -> Self {
        Self::with_shared_counter(memory_tracker, Arc::new(CachePadded::new(AtomicI64::new(0))))
    }

    /// Creates a `ChunkedList` sharing an external `total_items` atomic counter so
    /// `Queue` can run lock-free [`has_backlog_from`] checks without acquiring `L1`.
    #[must_use]
    pub(crate) fn with_shared_counter(
        memory_tracker: Arc<MemoryTracker>,
        total_items: Arc<CachePadded<AtomicI64>>,
    ) -> Self {
        Self {
            chunks: VecDeque::new(),
            tail_chunk: None,
            memory_tracker,
            total_items,
            commit_failure_step: Arc::new(AtomicI32::new(0)),
            raw_elements_exposed: AtomicBool::new(false),
            clear_generation: 0,
            base_offset: 0,
            next_offset: 0,
            reclaimed_chunks: HashMap::new(),
        }
    }

    /// Returns a handle to the shared atomic item counter.
    #[inline]
    #[must_use]
    #[allow(dead_code)]
    pub(crate) fn total_items_counter(&self) -> Arc<CachePadded<AtomicI64>> {
        Arc::clone(&self.total_items)
    }

    /// Returns the current live item count across all chunks.
    #[inline]
    #[must_use]
    pub fn total_items(&self) -> i64 {
        self.total_items.load(Ordering::Acquire)
    }

    /// Returns `true` if the list contains zero live items.
    #[inline]
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.total_items() == 0
    }

    /// Returns the number of live chunks currently attached to the spine.
    #[inline]
    #[must_use]
    pub fn chunk_count(&self) -> usize {
        self.chunks.len()
    }

    /// Returns the monotonic stream offset of the oldest live item.
    #[inline]
    #[must_use]
    pub const fn base_offset(&self) -> u64 {
        self.base_offset
    }

    /// Returns the monotonic stream offset of the next item to be appended.
    #[inline]
    #[must_use]
    pub const fn next_offset(&self) -> u64 {
        self.next_offset
    }

    /// Returns the monotonic `clear()` generation counter.
    #[inline]
    #[must_use]
    pub const fn clear_generation(&self) -> u64 {
        self.clear_generation
    }

    /// Returns current tracked memory usage in bytes.
    #[inline]
    #[must_use]
    pub fn memory_usage(&self) -> i64 {
        self.memory_tracker.memory_usage()
    }

    /// Returns a reference to the backing [`MemoryTracker`].
    #[inline]
    #[must_use]
    pub fn memory_tracker(&self) -> &Arc<MemoryTracker> {
        &self.memory_tracker
    }

    /// Returns the first (oldest) chunk, marking raw chunks as externally exposed.
    #[must_use]
    pub fn first_chunk(&self) -> Option<Arc<ChunkNode<T>>> {
        self.mark_elements_exposed();
        self.front_chunk()
    }

    /// Returns the last (newest) chunk, marking raw chunks as externally exposed.
    #[must_use]
    pub fn last_chunk(&self) -> Option<Arc<ChunkNode<T>>> {
        self.mark_elements_exposed();
        self.back_chunk()
    }

    /// Internal front chunk accessor that does not mark raw elements exposed.
    #[inline]
    #[must_use]
    pub(crate) fn front_chunk(&self) -> Option<Arc<ChunkNode<T>>> {
        self.chunks.front().cloned()
    }

    /// Internal back chunk accessor that does not mark raw elements exposed.
    #[inline]
    #[must_use]
    pub(crate) fn back_chunk(&self) -> Option<Arc<ChunkNode<T>>> {
        self.chunks.back().cloned()
    }

    /// Reports whether unread data remains from `(chunk, index_in_chunk)` using
    /// only atomic chunk state.
    #[inline]
    #[must_use]
    pub fn has_backlog_from(&self, chunk: Option<&Arc<ChunkNode<T>>>, index_in_chunk: usize) -> bool {
        has_backlog_from(&self.total_items, chunk, index_in_chunk)
    }

    /// Returns how many free slots remain in the current tail chunk (`0` if empty).
    #[must_use]
    pub fn tail_free_slots(&self) -> usize {
        let Some(tail) = self.chunks.back() else {
            return 0;
        };
        CHUNK_SIZE.saturating_sub(tail.size())
    }

    /// Returns how many new chunks appending `item_count` items will allocate.
    #[must_use]
    pub fn required_new_chunks(&self, item_count: usize) -> i64 {
        if item_count == 0 {
            return 0;
        }
        let remaining = item_count.saturating_sub(self.tail_free_slots());
        if remaining == 0 {
            return 0;
        }
        ((remaining - 1) / CHUNK_SIZE + 1) as i64
    }

    /// Computes total reservation bytes (admitted dynamic bytes + new chunk overhead).
    pub fn reservation_bytes(&self, dynamic_bytes: i64, item_count: usize) -> Result<i64> {
        let new_chunks = self.required_new_chunks(item_count);
        let structural = mul_i64(new_chunks, self.memory_tracker.chunk_overhead_bytes())?;
        add_i64(dynamic_bytes, structural)
    }

    /// Fast-path single validated item append when the cached tail chunk has space
    /// and no commit-failure seam is armed.
    pub fn enqueue_one_validated(&mut self, mut data: QueueData<T>, size: i64) -> Result<()> {
        data.set_trusted_size(size);
        if self.commit_failure_step.load(Ordering::Relaxed) == 0
            && let Some(tail) = self.tail_chunk.as_ref()
            && tail.size() < CHUNK_SIZE
        {
            self.memory_tracker.reserve(size)?;
            tail.append_one(data);
            self.total_items.fetch_add(1, Ordering::Release);
            self.next_offset = self.next_offset.wrapping_add(1);
            return Ok(());
        }
        self.enqueue_batch_validated(vec![data])
    }

    /// Staged, all-or-nothing batch admission of pre-validated items whose
    /// `size()` has already been populated outside all locks.
    ///
    /// All fallible checks (overflow, atomic byte reservation, injected commit
    /// failures) complete before the published tail, `next` links, `chunks`
    /// spine, `total_items`, or `next_offset` are mutated.
    pub fn enqueue_batch_validated(&mut self, items: Vec<QueueData<T>>) -> Result<()> {
        if items.is_empty() {
            return Ok(());
        }

        let item_count = items.len();
        let item_count_i64 = usize_to_i64(item_count)?;
        let mut dynamic_bytes: i64 = 0;
        for item in &items {
            dynamic_bytes = add_i64(dynamic_bytes, item.size())?;
        }
        let reserved_bytes = self.reservation_bytes(dynamic_bytes, item_count)?;
        self.memory_tracker.reserve(reserved_bytes)?;

        if let Err(err) = self.check_commit_failure(1) {
            self.rollback_admission(reserved_bytes, Vec::new());
            return Err(err);
        }

        let orig_tail = self.chunks.back().cloned();
        let tail_count = self.tail_free_slots().min(item_count);
        let new_chunks_needed = self.required_new_chunks(item_count) as usize;
        let mut staged: Vec<Arc<ChunkNode<T>>> = Vec::with_capacity(new_chunks_needed);

        let mut iter = items.into_iter();
        let mut head_for_orig_tail: Vec<QueueData<T>> = Vec::with_capacity(tail_count);
        for _ in 0..tail_count {
            if let Some(item) = iter.next() {
                head_for_orig_tail.push(item);
            }
        }

        let mut step: i32 = 2;
        let mut remaining = item_count - tail_count;
        while remaining > 0 {
            let chunk = ChunkNode::new();
            staged.push(Arc::clone(&chunk));
            if let Err(err) = self.check_commit_failure(step) {
                self.rollback_admission(reserved_bytes, staged);
                return Err(err);
            }
            step += 1;

            let take = CHUNK_SIZE.min(remaining);
            chunk.append_items(iter.by_ref().take(take));
            if staged.len() > 1 {
                let prev = &staged[staged.len() - 2];
                prev.set_next(Some(Arc::clone(&chunk)));
            }
            remaining -= take;
        }

        if let Err(err) = self.check_commit_failure(step) {
            self.rollback_admission(reserved_bytes, staged);
            return Err(err);
        }

        // Commit point: no fallible operations remain.
        if let Some(tail) = orig_tail.as_ref() {
            if !head_for_orig_tail.is_empty() {
                tail.append_items(head_for_orig_tail);
            }
            if let Some(first_staged) = staged.first() {
                tail.set_next(Some(Arc::clone(first_staged)));
            }
        }

        if let Some(last_staged) = staged.last() {
            self.tail_chunk = Some(Arc::clone(last_staged));
            for chunk in staged {
                self.chunks.push_back(chunk);
            }
        } else if let Some(tail) = orig_tail {
            self.tail_chunk = Some(tail);
        }

        self.total_items.fetch_add(item_count_i64, Ordering::Release);
        self.next_offset = self.next_offset.wrapping_add(item_count as u64);
        Ok(())
    }

    fn rollback_admission(&self, reserved_bytes: i64, staged: Vec<Arc<ChunkNode<T>>>) {
        for chunk in staged {
            chunk.mark_reclaimed();
        }
        self.memory_tracker.rollback(reserved_bytes);
    }

    /// Fault-injection seam matching Go's `commitFailureStep`:
    /// - `0`: disabled (production default).
    /// - `> 0`: fails immediately when `step` matches, resetting to `0`.
    /// - `< 0`: transitions `-step` -> `-1000 - step` and yields until released by test,
    ///   allowing lockless-observer tests to inspect state mid-staging.
    fn check_commit_failure(&self, step: i32) -> Result<()> {
        if self.commit_failure_step.load(Ordering::Acquire) == 0 {
            return Ok(());
        }
        let paused = -1000 - step;
        if self
            .commit_failure_step
            .compare_exchange(-step, paused, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            while self.commit_failure_step.load(Ordering::Acquire) == paused {
                std::thread::yield_now();
            }
            return Err(QueueError::other("injected admission commit failure"));
        }
        if self
            .commit_failure_step
            .compare_exchange(step, 0, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            return Err(QueueError::other("injected admission commit failure"));
        }
        Ok(())
    }

    /// Arms or inspects the commit failure injection seam (for white-box tests).
    #[doc(hidden)]
    pub fn set_commit_failure_step(&self, step: i32) {
        self.commit_failure_step.store(step, Ordering::Release);
    }

    /// Reads the current commit failure seam value (for paused-observer tests).
    #[doc(hidden)]
    #[must_use]
    pub fn commit_failure_step(&self) -> i32 {
        self.commit_failure_step.load(Ordering::Acquire)
    }

    /// Returns a shared handle to the commit failure seam for paused-observer tests.
    #[doc(hidden)]
    #[must_use]
    pub fn commit_failure_handle(&self) -> Arc<AtomicI32> {
        Arc::clone(&self.commit_failure_step)
    }

    /// Removes expired prefix items across chunks and returns `(total_removed, removal_info)`.
    pub fn remove_expired_data(&mut self, ttl: Duration) -> (usize, Vec<ChunkRemovalInfo<T>>) {
        self.mark_elements_exposed();
        let now = Instant::now();
        let mut removal_info = Vec::new();
        let summary = self.remove_expired_summary_into(ttl, now, &mut removal_info);
        (summary.total_removed, removal_info)
    }

    /// Phase-1 expiration sweep reusing `removal_buf` for zero steady-state heap
    /// allocations. Detaches completely drained chunks, tombstones them, severs
    /// their `next` links, and frees exact admitted bytes + chunk overhead.
    pub fn remove_expired_summary_into(
        &mut self,
        ttl: Duration,
        now: Instant,
        removal_buf: &mut Vec<ChunkRemovalInfo<T>>,
    ) -> ExpirationSweepSummary<T> {
        removal_buf.clear();
        let exposed = self.raw_elements_exposed.load(Ordering::Acquire);

        let mut total_removed = 0usize;
        let mut total_removed_bytes: i64 = 0;
        let mut removed_chunks: i64 = 0;

        while let Some(chunk) = self.chunks.front().cloned() {
            let summary = chunk.remove_expired_summary(ttl, now);
            if summary.removed > 0 {
                total_removed += summary.removed;
                total_removed_bytes = total_removed_bytes.saturating_add(summary.removed_bytes);
                self.base_offset = self.base_offset.wrapping_add(summary.removed as u64);
                removal_buf.push(ChunkRemovalInfo {
                    chunk: Arc::clone(&chunk),
                    removed_count: summary.removed,
                    old_head: summary.old_head,
                    new_head: summary.new_head,
                });
            }

            if summary.is_empty {
                if let Some(detached) = self.chunks.pop_front() {
                    if exposed {
                        self.record_reclaimed_chunk(&detached);
                    }
                    removed_chunks += 1;
                    detached.mark_reclaimed();
                }
            } else {
                break;
            }
        }

        if self.chunks.is_empty() {
            self.tail_chunk = None;
        }

        if total_removed > 0 {
            self.total_items
                .fetch_sub(total_removed as i64, Ordering::Release);
        }
        if total_removed_bytes > 0 || removed_chunks > 0 {
            self.memory_tracker
                .release_expired(total_removed_bytes, removed_chunks);
        }

        ExpirationSweepSummary {
            total_removed,
            total_removed_bytes,
            removed_chunks,
            new_first_chunk: self.chunks.front().cloned(),
        }
    }

    /// Removes all items and chunks from the list, advancing `clear_generation`
    /// and resetting stream offsets to `0`.
    pub fn clear(&mut self) {
        self.clear_with_slot_hook(|| {});
    }

    /// Internal/testable `clear()` variant allowing a hook between reading item
    /// bytes and zeroing each slot to verify head-before-drop reader safety.
    pub(crate) fn clear_with_slot_hook<F>(&mut self, mut on_slot_clear: F)
    where
        F: FnMut(),
    {
        self.clear_generation = self.clear_generation.wrapping_add(1);
        self.base_offset = 0;
        self.next_offset = 0;
        self.tail_chunk = None;
        let exposed = self.raw_elements_exposed.load(Ordering::Acquire);

        while let Some(chunk) = self.chunks.pop_front() {
            if exposed {
                self.record_reclaimed_chunk(&chunk);
            }
            self.memory_tracker.remove_chunk();
            chunk.mark_reclaimed();
            chunk.clear_slots_with_hook(&self.memory_tracker, &mut on_slot_clear);
        }

        if exposed {
            self.prune_reclaimed_chunks();
        }
        self.total_items.store(0, Ordering::Release);
    }

    /// Maps a `(chunk, index)` cursor to its logical stream offset in `[base_offset, next_offset]`.
    ///
    /// Matches ADR-0002 / Go `offsetAtPosition` semantics:
    /// - `None` requires `index == 0` and maps to `base_offset`.
    /// - `index > chunk.size()` returns [`QueueError::InvalidPosition`].
    /// - Reclaimed chunks heal to `base_offset` when owned (either `trusted_owner`
    ///   or tracked in the reclaimed weak registry), otherwise return `InvalidPosition`.
    pub fn offset_at_position(
        &self,
        chunk: Option<&Arc<ChunkNode<T>>>,
        index: usize,
        trusted_owner: bool,
    ) -> Result<u64> {
        let Some(target) = chunk else {
            if index != 0 {
                return Err(QueueError::InvalidPosition {
                    position: index as i64,
                    reason: Some("nil chunk element requires zero index".into()),
                });
            }
            return Ok(self.base_offset);
        };

        if index > target.size() {
            return Err(QueueError::InvalidPosition {
                position: index as i64,
                reason: Some("position outside chunk range".into()),
            });
        }

        if target.is_reclaimed() {
            if !trusted_owner && !self.was_owned_reclaimed_chunk(target) {
                return Err(QueueError::InvalidPosition {
                    position: 0,
                    reason: Some("reclaimed element does not belong to the queue".into()),
                });
            }
            return Ok(self.base_offset);
        }

        let mut offset = self.base_offset;
        for live in &self.chunks {
            let head = live.head();
            if Arc::ptr_eq(live, target) {
                let clamped = index.max(head);
                return Ok(offset.wrapping_add((clamped - head) as u64));
            }
            let live_count = live.size().saturating_sub(head);
            offset = offset.wrapping_add(live_count as u64);
        }

        Err(QueueError::InvalidPosition {
            position: 0,
            reason: Some("position does not belong to the queue".into()),
        })
    }

    /// Maps a stream offset in `[base_offset, next_offset]` to `(chunk, index)`.
    ///
    /// Normalizes interior chunk-end boundaries to the successor chunk's `head`,
    /// keeping the final tail boundary at `(tail_chunk, tail.size())`.
    #[must_use]
    pub fn position_at_offset(&self, offset: u64) -> (Option<Arc<ChunkNode<T>>>, usize) {
        let mut remaining = offset.saturating_sub(self.base_offset);
        let len = self.chunks.len();

        for (i, chunk) in self.chunks.iter().enumerate() {
            let head = chunk.head();
            let size = chunk.size();
            let live = size.saturating_sub(head) as u64;
            if remaining < live {
                return (Some(Arc::clone(chunk)), head + remaining as usize);
            }
            let is_last = i + 1 == len;
            if remaining == live && is_last {
                return (Some(Arc::clone(chunk)), size);
            }
            remaining -= live;
        }

        (None, 0)
    }

    /// Counts unread items from `(chunk, index_in_chunk)` to the end of the spine.
    #[must_use]
    pub fn count_items_from(
        &self,
        chunk: Option<&Arc<ChunkNode<T>>>,
        index_in_chunk: usize,
    ) -> i64 {
        let start_chunk = match chunk {
            None => self.chunks.front(),
            Some(c) if c.is_reclaimed() => self.chunks.front(),
            Some(c) => Some(c),
        };
        let Some(start) = start_chunk else {
            return 0;
        };

        let mut total: i64 = 0;
        let mut counting = false;
        let initial_index = match chunk {
            Some(c) if !c.is_reclaimed() => index_in_chunk,
            _ => 0,
        };

        for live in &self.chunks {
            if !counting {
                if Arc::ptr_eq(live, start) {
                    counting = true;
                } else {
                    continue;
                }
            }
            let head = live.head();
            let size = live.size();
            let from = if Arc::ptr_eq(live, start) {
                initial_index.max(head)
            } else {
                head
            };
            if from < size {
                total += (size - from) as i64;
            }
        }
        total
    }

    /// Iterates live items starting at `(start_chunk, start_index)` by walking
    /// atomic `next` links and releasing `L5` before invoking `callback`.
    ///
    /// ADR-0003: must only be called when no queue locks are held so user
    /// `callback` executes outside all `L0`–`L5` locks.
    pub fn iterate_from_unlocked<F>(
        start_chunk: Option<Arc<ChunkNode<T>>>,
        start_index: usize,
        mut callback: F,
    ) where
        T: Clone,
        F: FnMut(&QueueData<T>, &Arc<ChunkNode<T>>, usize) -> bool,
    {
        assert_no_locks_held("ChunkedList::iterate_from callback");
        let mut current = start_chunk;
        let mut current_index = start_index;

        while let Some(chunk) = current {
            if chunk.is_reclaimed() {
                return;
            }
            let chunk_size = chunk.size();
            let from = current_index.max(chunk.head());
            for i in from..chunk_size {
                if let Some(data) = chunk.get_slot_value(i)
                    && !callback(&data, &chunk, i)
                {
                    return;
                }
            }
            current = chunk.next();
            current_index = 0;
        }
    }

    /// Standalone iteration helper for callers with exclusive/unlocked access to
    /// a `ChunkedList`. Heals reclaimed starting chunks to the current front.
    pub fn iterate_from<F>(
        &self,
        start_chunk: Option<Arc<ChunkNode<T>>>,
        start_index: usize,
        callback: F,
    ) where
        T: Clone,
        F: FnMut(&QueueData<T>, &Arc<ChunkNode<T>>, usize) -> bool,
    {
        assert_no_locks_held("ChunkedList::iterate_from");
        self.mark_elements_exposed();
        let (chunk, index) = match start_chunk {
            None => (self.front_chunk(), 0),
            Some(c) if c.is_reclaimed() => (self.front_chunk(), 0),
            Some(c) => (Some(c), start_index),
        };
        Self::iterate_from_unlocked(chunk, index, callback);
    }

    fn mark_elements_exposed(&self) {
        if !self.raw_elements_exposed.load(Ordering::Relaxed) {
            self.raw_elements_exposed.store(true, Ordering::Release);
        }
    }

    fn record_reclaimed_chunk(&mut self, chunk: &Arc<ChunkNode<T>>) {
        if self.reclaimed_chunks.len() <= RECLAIMED_DIRECT_PRUNE_LIMIT
            || self.reclaimed_chunks.len() > RECLAIMED_SHRINK_THRESHOLD
        {
            self.prune_reclaimed_chunks();
        }
        if Arc::strong_count(chunk) > 1 {
            self.reclaimed_chunks
                .insert(chunk.id(), Arc::downgrade(chunk));
        }
    }

    fn prune_reclaimed_chunks(&mut self) {
        let had_oversized = self.reclaimed_chunks.len() > RECLAIMED_SHRINK_THRESHOLD;
        self.reclaimed_chunks.retain(|_, weak| weak.strong_count() > 0);
        if had_oversized && self.reclaimed_chunks.is_empty() {
            self.reclaimed_chunks.shrink_to_fit();
        }
    }

    #[must_use]
    pub(crate) fn was_owned_reclaimed_chunk(&self, chunk: &Arc<ChunkNode<T>>) -> bool {
        self.reclaimed_chunks
            .get(&chunk.id())
            .and_then(Weak::upgrade)
            .is_some_and(|owned| Arc::ptr_eq(&owned, chunk))
    }

    /// Returns the number of tracked weak reclaimed chunk entries (for tests).
    #[cfg(test)]
    #[must_use]
    fn reclaimed_registry_len(&self) -> usize {
        self.reclaimed_chunks.len()
    }
}

impl<T: PayloadSize> ChunkedList<T> {
    /// Estimates `data`'s dynamic byte size outside all locks and appends it to
    /// the chunked list, matching Go's `ChunkedList.Enqueue`.
    pub fn enqueue(&mut self, data: QueueData<T>) -> Result<()> {
        let size = self.memory_tracker.estimate_queue_data_size_checked(&data)?;
        self.enqueue_one_validated(data, size)
    }

    /// Estimates each item's dynamic byte size outside all locks and performs an
    /// all-or-nothing staged batch append, matching Go's `ChunkedList.EnqueueBatch`.
    pub fn enqueue_batch(&mut self, mut items: Vec<QueueData<T>>) -> Result<()> {
        if items.is_empty() {
            return Ok(());
        }
        for item in &mut items {
            let size = self.memory_tracker.estimate_queue_data_size_checked(item)?;
            item.set_trusted_size(size);
        }
        self.enqueue_batch_validated(items)
    }
}

/// Asserts that `L5` is strictly the leaf lock level for [`ChunkNode`].
#[allow(dead_code)]
const _: LockLevel = LockLevel::L5ChunkNode;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::memory::default_chunk_overhead_bytes;
    use crate::payload::DynamicPayload;
    use std::sync::Barrier;
    use std::thread;

    fn make_tracker(max_memory: i64) -> Arc<MemoryTracker> {
        Arc::new(MemoryTracker::with_chunk_overhead(
            max_memory,
            default_chunk_overhead_bytes::<DynamicPayload>(),
        ))
    }

    fn make_item(text: &str) -> QueueData<DynamicPayload> {
        let mut data = QueueData::new(DynamicPayload::from(text), "test-q");
        data.set_trusted_size(text.len() as i64 + "test-q".len() as i64 + "ENQUEUE".len() as i64);
        data
    }

    fn as_str(payload: &DynamicPayload) -> &str {
        match payload {
            DynamicPayload::String(s) => s.as_str(),
            other => panic!("expected DynamicPayload::String, got {other:?}"),
        }
    }

    #[test]
    fn chunk_node_add_get_and_tombstone() {
        let chunk = ChunkNode::<DynamicPayload>::new();
        assert!(chunk.is_empty());
        assert!(!chunk.is_full());
        assert!(chunk.get_slot_value(0).is_none());

        assert!(chunk.add(make_item("alpha")));
        assert!(chunk.add(make_item("beta")));
        assert_eq!(chunk.size(), 2);
        assert_eq!(chunk.head(), 0);
        assert!(!chunk.is_empty());

        let v1 = chunk.get_slot_value(1).expect("slot 1 readable");
        assert_eq!(as_str(&v1.payload), "beta");
        assert!(chunk.get_slot_value(2).is_none());
        assert!(chunk.get_slot_value(CHUNK_SIZE).is_none());

        chunk.mark_reclaimed();
        assert!(chunk.is_reclaimed());
        assert!(chunk.get_slot_value(0).is_none());
        assert!(chunk.get_slot_value(1).is_none());
    }

    #[test]
    fn chunk_node_remove_expired_summary_advances_head_before_drop() {
        let chunk = ChunkNode::<DynamicPayload>::new();
        let mut d1 = make_item("old1");
        let mut d2 = make_item("old2");
        let d3 = make_item("fresh");
        d1.backdate(Duration::from_secs(60));
        d2.backdate(Duration::from_secs(30));
        let expected_bytes = d1.size() + d2.size();

        assert!(chunk.add(d1));
        assert!(chunk.add(d2));
        assert!(chunk.add(d3));

        let summary = chunk.remove_expired_summary(Duration::from_secs(10), Instant::now());
        assert_eq!(summary.removed, 2);
        assert_eq!(summary.removed_bytes, expected_bytes);
        assert_eq!(summary.old_head, 0);
        assert_eq!(summary.new_head, 2);
        assert!(!summary.is_empty);
        assert_eq!(chunk.head(), 2);
        assert!(chunk.get_slot_value(0).is_none());
        assert!(chunk.get_slot_value(1).is_none());
        assert_eq!(
            as_str(&chunk.get_slot_value(2).expect("fresh remains").payload),
            "fresh"
        );
    }

    #[test]
    fn enqueue_across_multiple_chunks_tracks_offsets_and_memory() {
        let overhead = default_chunk_overhead_bytes::<i64>();
        let tracker = Arc::new(MemoryTracker::with_chunk_overhead(
            overhead * 10 + 1_000_000,
            overhead,
        ));
        let mut list = ChunkedList::<i64>::new(Arc::clone(&tracker));

        let total = CHUNK_SIZE + 250;
        let items: Vec<_> = (0..total)
            .map(|i| {
                let mut d = QueueData::new(i as i64, "q");
                d.set_trusted_size(8);
                d
            })
            .collect();

        list.enqueue_batch_validated(items).expect("batch enqueue");
        assert_eq!(list.total_items(), total as i64);
        assert_eq!(list.chunk_count(), 2);
        assert_eq!(list.base_offset(), 0);
        assert_eq!(list.next_offset(), total as u64);
        assert_eq!(
            tracker.memory_usage(),
            2 * overhead + (total as i64) * 8
        );

        // Single fast-path append into second chunk
        let extra = QueueData::new(9999i64, "q");
        list.enqueue_one_validated(extra, 8).expect("fast-path append");
        assert_eq!(list.total_items(), (total + 1) as i64);
        assert_eq!(list.chunk_count(), 2);
        assert_eq!(
            tracker.memory_usage(),
            2 * overhead + ((total + 1) as i64) * 8
        );

        // Offset <-> position round-trip including interior chunk boundary normalization
        let (c_boundary, idx_boundary) = list.position_at_offset(CHUNK_SIZE as u64);
        let second = list.last_chunk().unwrap();
        assert!(Arc::ptr_eq(c_boundary.as_ref().unwrap(), &second));
        assert_eq!(idx_boundary, 0);
        assert_eq!(
            list.offset_at_position(c_boundary.as_ref(), idx_boundary, true)
                .unwrap(),
            CHUNK_SIZE as u64
        );

        // Tail boundary stays at (tail, tail.size())
        let (c_end, idx_end) = list.position_at_offset((total + 1) as u64);
        assert!(Arc::ptr_eq(c_end.as_ref().unwrap(), &second));
        assert_eq!(idx_end, 251);
        assert_eq!(
            list.offset_at_position(c_end.as_ref(), idx_end, true)
                .unwrap(),
            (total + 1) as u64
        );
    }

    #[test]
    fn staged_batch_admission_rolls_back_atomically_on_every_failure_step() {
        let overhead = default_chunk_overhead_bytes::<i64>();
        let tracker = Arc::new(MemoryTracker::with_chunk_overhead(
            overhead * 20 + 1_000_000,
            overhead,
        ));
        let mut list = ChunkedList::<i64>::new(Arc::clone(&tracker));

        // Seed 5 items so orig_tail exists with free slots
        for i in 0..5 {
            list.enqueue_one_validated(QueueData::new(i, "q"), 10)
                .unwrap();
        }
        let baseline_mem = tracker.memory_usage();
        let baseline_items = list.total_items();
        let baseline_next = list.next_offset();
        let orig_tail = list.back_chunk().unwrap();

        // Fail at step 1 (after reserve), step 2 (1st new chunk), step 3 (2nd new chunk), step 4 (post-staging)
        for fail_step in 1..=4 {
            list.set_commit_failure_step(fail_step);
            let batch: Vec<_> = (0..(CHUNK_SIZE * 2))
                .map(|i| {
                    let mut d = QueueData::new(i as i64, "q");
                    d.set_trusted_size(10);
                    d
                })
                .collect();

            let err = list
                .enqueue_batch_validated(batch)
                .expect_err("injected failure must abort batch");
            assert!(
                err.to_string().contains("injected admission commit failure"),
                "unexpected error at step {fail_step}: {err}"
            );
            assert_eq!(tracker.memory_usage(), baseline_mem);
            assert_eq!(list.total_items(), baseline_items);
            assert_eq!(list.next_offset(), baseline_next);
            assert_eq!(list.chunk_count(), 1);
            assert_eq!(orig_tail.size(), 5);
            assert!(!orig_tail.has_next());
        }
    }

    #[test]
    fn expiration_severs_next_links_and_prevents_stale_cursor_chain_pinning() {
        let tracker = make_tracker(default_chunk_overhead_bytes::<DynamicPayload>() * 10 + 1_000_000);
        let mut list = ChunkedList::<DynamicPayload>::new(Arc::clone(&tracker));

        // Create 3 chunks: first 2 expired, 3rd fresh
        let mut items = Vec::with_capacity(CHUNK_SIZE * 2 + 5);
        for _ in 0..(CHUNK_SIZE * 2) {
            let mut d = make_item("expired");
            d.backdate(Duration::from_secs(120));
            items.push(d);
        }
        for _ in 0..5 {
            items.push(make_item("live"));
        }
        list.enqueue_batch_validated(items).unwrap();
        assert_eq!(list.chunk_count(), 3);

        // Stale consumer holds strong reference to chunk 0; watch weak ref to chunk 1
        let stale_chunk0 = list.first_chunk().unwrap();
        let weak_chunk1 = Arc::downgrade(&stale_chunk0.next().unwrap());

        let (removed, info) = list.remove_expired_data(Duration::from_secs(30));
        assert_eq!(removed, CHUNK_SIZE * 2);
        assert_eq!(info.len(), 2);
        assert_eq!(list.chunk_count(), 1);
        assert_eq!(list.total_items(), 5);
        assert_eq!(list.base_offset(), (CHUNK_SIZE * 2) as u64);

        // Drop local `info` holding temporary refs to detached chunks
        drop(info);

        // Stale chunk0 is tombstoned and its `next` pointer is severed, so chunk1 is freed immediately!
        assert!(stale_chunk0.is_reclaimed());
        assert!(!stale_chunk0.has_next());
        assert!(
            weak_chunk1.upgrade().is_none(),
            "chunk 1 must not be pinned by stale chunk 0"
        );

        // Owned reclaimed chunk heals to base_offset even for untrusted callers
        assert_eq!(
            list.offset_at_position(Some(&stale_chunk0), 0, false)
                .unwrap(),
            list.base_offset()
        );

        // Foreign reclaimed chunk is rejected for untrusted callers
        let foreign = ChunkNode::<DynamicPayload>::new();
        foreign.mark_reclaimed();
        let err = list
            .offset_at_position(Some(&foreign), 0, false)
            .expect_err("foreign reclaimed chunk must fail");
        assert!(matches!(err, QueueError::InvalidPosition { .. }));

        // Dropping stale_chunk0 allows dead weak entry pruning on next detachment
        drop(stale_chunk0);
        list.clear();
        assert_eq!(list.reclaimed_registry_len(), 0);
        assert_eq!(tracker.memory_usage(), 0);
    }

    #[test]
    fn clear_advances_head_before_slot_drop_under_concurrent_reader() {
        let tracker = make_tracker(default_chunk_overhead_bytes::<DynamicPayload>() * 4 + 100_000);
        let mut list = ChunkedList::<DynamicPayload>::new(Arc::clone(&tracker));
        list.enqueue_one_validated(make_item("payload"), 20).unwrap();
        let chunk = list.first_chunk().unwrap();

        let barrier = Arc::new(Barrier::new(2));
        let reader_chunk = Arc::clone(&chunk);
        let reader_barrier = Arc::clone(&barrier);

        let reader = thread::spawn(move || {
            reader_barrier.wait();
            // Reader must see None (because chunk is tombstoned and head == size)
            assert!(reader_chunk.get_slot_value(0).is_none());
            assert!(reader_chunk.get_slot_value_direct(0).is_none());
        });

        let hook_barrier = Arc::clone(&barrier);
        list.clear_with_slot_hook(move || {
            hook_barrier.wait();
        });

        reader.join().unwrap();
        assert_eq!(list.clear_generation(), 1);
        assert_eq!(list.total_items(), 0);
        assert_eq!(tracker.memory_usage(), 0);
    }

    #[test]
    fn has_backlog_from_and_count_and_iterate_from() {
        let tracker = make_tracker(default_chunk_overhead_bytes::<DynamicPayload>() * 4 + 100_000);
        let mut list = ChunkedList::<DynamicPayload>::new(Arc::clone(&tracker));

        assert!(!list.has_backlog_from(None, 0));
        list.enqueue_one_validated(make_item("a"), 10).unwrap();
        list.enqueue_one_validated(make_item("b"), 10).unwrap();
        list.enqueue_one_validated(make_item("c"), 10).unwrap();

        let c0 = list.first_chunk().unwrap();
        assert!(list.has_backlog_from(None, 0));
        assert!(list.has_backlog_from(Some(&c0), 0));
        assert!(list.has_backlog_from(Some(&c0), 2));
        assert!(!list.has_backlog_from(Some(&c0), 3));

        assert_eq!(list.count_items_from(None, 0), 3);
        assert_eq!(list.count_items_from(Some(&c0), 1), 2);
        assert_eq!(list.count_items_from(Some(&c0), 3), 0);

        let mut seen = Vec::new();
        list.iterate_from(Some(Arc::clone(&c0)), 1, |data, _chunk, idx| {
            seen.push((idx, as_str(&data.payload).to_string()));
            true
        });
        assert_eq!(seen, vec![(1, "b".to_string()), (2, "c".to_string())]);
    }

    #[test]
    fn paused_staging_is_invisible_to_lockless_observers() {
        let overhead = default_chunk_overhead_bytes::<i64>();
        let tracker = Arc::new(MemoryTracker::with_chunk_overhead(
            overhead * 10 + 1_000_000,
            overhead,
        ));
        let mut list = ChunkedList::<i64>::new(Arc::clone(&tracker));
        list.enqueue_one_validated(QueueData::new(1, "q"), 8)
            .unwrap();
        let baseline_mem = tracker.memory_usage();
        let orig_tail = list.back_chunk().unwrap();
        let total_counter = list.total_items_counter();
        let seam = list.commit_failure_handle();

        // Pause at step 2 (after staging first new chunk, before publishing orig_tail.next)
        seam.store(-2, Ordering::Release);
        let worker = thread::spawn(move || {
            let batch: Vec<_> = (0..CHUNK_SIZE)
                .map(|i| {
                    let mut d = QueueData::new(i as i64, "q");
                    d.set_trusted_size(8);
                    d
                })
                .collect();
            let res = list.enqueue_batch_validated(batch);
            (list, res)
        });

        // Wait until the staging seam enters paused state (-1002)
        while seam.load(Ordering::Acquire) != -1002 {
            thread::yield_now();
        }

        // Lockless observers must see zero backlog beyond orig_tail[0] and unchanged total_items
        assert!(!has_backlog_from(&total_counter, Some(&orig_tail), 1));
        assert!(!orig_tail.has_next());
        assert_eq!(orig_tail.size(), 1);
        assert_eq!(total_counter.load(Ordering::Acquire), 1);

        // Release seam to trigger rollback
        seam.store(0, Ordering::Release);
        let (list, res) = worker.join().unwrap();
        assert!(res.is_err());
        assert_eq!(tracker.memory_usage(), baseline_mem);
        assert_eq!(list.total_items(), 1);
        assert_eq!(list.chunk_count(), 1);
    }
}
