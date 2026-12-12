//! Payload sizing traits, checked arithmetic, and dynamic heterogeneous payloads.
//!
//! Implements ADR-0005 bounded tracked memory estimation:
//! - Static inline `QueueData<T>` / `QueueEvent` storage is charged once per
//!   chunk via chunk structural overhead and is never double-counted per item.
//! - [`PayloadSize`] accounts dynamic retained heap bytes (backing capacities,
//!   boxed/shared allocations, nested collections, and root [`Sizeable`] hooks).
//! - [`DynamicPayload`] supports heterogeneous Go-style values with iterative
//!   bounded traversal (depth, visit, and `Arc`-identity budgets), checked `i64`
//!   arithmetic, panic-safe root [`Sizeable`] evaluation, and rejection of
//!   unsupported payload kinds.

use std::any::Any;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt;
use std::hash::BuildHasher;
use std::mem::size_of;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;

use crate::error::{QueueError, Result};
use crate::sync_order::assert_no_locks_held;

/// Maximum nesting depth permitted during dynamic payload traversal.
pub const MAX_PAYLOAD_DEPTH: usize = 1_000;
/// Maximum unique shared-pointer identities tracked during a single traversal.
pub const MAX_PAYLOAD_IDENTITIES: usize = 10_000;
/// Maximum total nodes visited during a single dynamic payload traversal.
pub const MAX_PAYLOAD_VISITS: usize = 1_000_000;

/// Checked non-negative `i64` addition matching ADR-0005 overflow semantics.
#[inline]
pub fn add_i64(a: i64, b: i64) -> Result<i64> {
    if a < 0 || b < 0 {
        return Err(QueueError::InvalidPayloadSize {
            reason: "byte count addition overflow".to_string(),
        });
    }
    a.checked_add(b).ok_or_else(|| QueueError::InvalidPayloadSize {
        reason: "byte count addition overflow".to_string(),
    })
}

/// Checked non-negative `i64` multiplication matching ADR-0005 overflow semantics.
#[inline]
pub fn mul_i64(a: i64, b: i64) -> Result<i64> {
    if a < 0 || b < 0 {
        return Err(QueueError::InvalidPayloadSize {
            reason: "byte count multiplication overflow".to_string(),
        });
    }
    a.checked_mul(b).ok_or_else(|| QueueError::InvalidPayloadSize {
        reason: "byte count multiplication overflow".to_string(),
    })
}

/// Converts a `usize` byte count into a non-negative `i64`, rejecting overflow.
#[inline]
pub fn usize_to_i64(value: usize) -> Result<i64> {
    i64::try_from(value).map_err(|_| QueueError::InvalidPayloadSize {
        reason: "byte count exceeds i64::MAX".to_string(),
    })
}

/// Supplies a trusted dynamic byte count at the payload root.
///
/// Mirrors Go's `Sizeable` contract (ADR-0005):
/// - Non-negative root values are trusted directly.
/// - Negative values or panics return [`QueueError::InvalidPayloadSize`].
/// - Nested [`Sizeable`] values inside [`DynamicPayload`] containers are never
///   invoked.
///
/// # Examples
///
/// ```
/// use mpmc_queue::{Queue, Sizeable, SizeableBox};
///
/// #[derive(Clone, Debug)]
/// struct Packet {
///     bytes: Vec<u8>,
/// }
///
/// impl Sizeable for Packet {
///     fn size(&self) -> i64 {
///         self.bytes.capacity() as i64
///     }
/// }
///
/// let queue: Queue<SizeableBox<Packet>> = Queue::new("packets");
/// let consumer = queue.try_add_consumer().unwrap();
///
/// queue
///     .try_enqueue(SizeableBox::new(Packet {
///         bytes: vec![0u8; 256],
///     }))
///     .unwrap();
///
/// let item = consumer.try_read().unwrap();
/// assert_eq!(item.payload.inner().bytes.len(), 256);
/// assert!(item.size() >= 256);
///
/// queue.close();
/// ```
pub trait Sizeable: Send + Sync + fmt::Debug {
    /// Returns the dynamic retained memory size in bytes.
    fn size(&self) -> i64;
}

/// Evaluates a root [`Sizeable`] safely outside any queue lock, catching panics
/// and rejecting negative byte counts.
pub fn checked_sizeable_bytes(sizeable: &dyn Sizeable) -> Result<i64> {
    assert_no_locks_held("Sizeable::size");
    let result = catch_unwind(AssertUnwindSafe(|| sizeable.size()));
    match result {
        Err(_) => Err(QueueError::InvalidPayloadSize {
            reason: "Sizeable.Size panicked".to_string(),
        }),
        Ok(size) if size < 0 => Err(QueueError::InvalidPayloadSize {
            reason: "Sizeable.Size returned a negative count".to_string(),
        }),
        Ok(size) => Ok(size),
    }
}

/// Wrapper that turns any [`Sizeable`] type into a [`PayloadSize`] payload for
/// typed `Queue<SizeableBox<S>>` queues.
#[derive(Clone, Debug)]
pub struct SizeableBox<S: Sizeable + Clone + 'static>(pub S);

impl<S: Sizeable + Clone + 'static> SizeableBox<S> {
    /// Wraps a `Sizeable` value.
    pub fn new(inner: S) -> Self {
        Self(inner)
    }

    /// Returns a reference to the wrapped value.
    pub fn inner(&self) -> &S {
        &self.0
    }

    /// Consumes the wrapper and returns the inner value.
    pub fn into_inner(self) -> S {
        self.0
    }
}

impl<S: Sizeable + Clone + 'static> PayloadSize for SizeableBox<S> {
    fn payload_size_bytes(&self) -> Result<i64> {
        checked_sizeable_bytes(&self.0)
    }
}

/// Trait implemented by all payloads stored in [`crate::Queue`].
///
/// Implementations report **dynamic retained heap bytes** owned or retained by
/// the payload. Fixed inline bytes (`size_of::<Self>()`) are already charged
/// once per chunk via chunk structural overhead and must not be double-counted.
///
/// For heterogeneous dynamic values mirroring Go's `any`, use
/// [`DynamicPayload`], which is the default type parameter of [`crate::Queue`].
///
/// # Examples
///
/// ```
/// use mpmc_queue::{PayloadSize, Queue, Result, add_i64, usize_to_i64};
///
/// #[derive(Clone, Debug, PartialEq, Eq)]
/// struct Event {
///     topic: String,
///     body: Vec<u8>,
/// }
///
/// impl PayloadSize for Event {
///     fn payload_size_bytes(&self) -> Result<i64> {
///         let topic_bytes = usize_to_i64(self.topic.capacity())?;
///         let body_bytes = usize_to_i64(self.body.capacity())?;
///         add_i64(topic_bytes, body_bytes)
///     }
/// }
///
/// let queue: Queue<Event> = Queue::new("events");
/// let consumer = queue.try_add_consumer().unwrap();
///
/// queue
///     .try_enqueue(Event {
///         topic: "orders".to_owned(),
///         body: vec![1, 2, 3, 4],
///     })
///     .unwrap();
///
/// let item = consumer.try_read().unwrap();
/// assert_eq!(item.payload.topic, "orders");
/// assert_eq!(item.payload.body, vec![1, 2, 3, 4]);
///
/// queue.close();
/// ```
pub trait PayloadSize: Clone + Send + Sync + 'static {
    /// Estimates the dynamic retained heap bytes for this payload.
    fn payload_size_bytes(&self) -> Result<i64>;
}

macro_rules! impl_zero_dynamic_payload_size {
    ($($ty:ty),* $(,)?) => {
        $(
            impl PayloadSize for $ty {
                #[inline]
                fn payload_size_bytes(&self) -> Result<i64> {
                    Ok(0)
                }
            }
        )*
    };
}

impl_zero_dynamic_payload_size!(
    (),
    bool,
    char,
    i8,
    i16,
    i32,
    i64,
    i128,
    isize,
    u8,
    u16,
    u32,
    u64,
    u128,
    usize,
    f32,
    f64,
    &'static str,
    &'static [u8],
);

impl PayloadSize for String {
    #[inline]
    fn payload_size_bytes(&self) -> Result<i64> {
        usize_to_i64(self.capacity())
    }
}

impl PayloadSize for Box<str> {
    #[inline]
    fn payload_size_bytes(&self) -> Result<i64> {
        usize_to_i64(self.len())
    }
}

impl PayloadSize for Arc<str> {
    #[inline]
    fn payload_size_bytes(&self) -> Result<i64> {
        usize_to_i64(self.len())
    }
}

impl PayloadSize for Box<[u8]> {
    #[inline]
    fn payload_size_bytes(&self) -> Result<i64> {
        usize_to_i64(self.len())
    }
}

impl PayloadSize for Arc<[u8]> {
    #[inline]
    fn payload_size_bytes(&self) -> Result<i64> {
        usize_to_i64(self.len())
    }
}

impl<T: PayloadSize> PayloadSize for Option<T> {
    #[inline]
    fn payload_size_bytes(&self) -> Result<i64> {
        match self {
            Some(inner) => inner.payload_size_bytes(),
            None => Ok(0),
        }
    }
}

impl<T: PayloadSize> PayloadSize for Box<T> {
    fn payload_size_bytes(&self) -> Result<i64> {
        let backing = usize_to_i64(size_of::<T>())?;
        let nested = (**self).payload_size_bytes()?;
        add_i64(backing, nested)
    }
}

impl<T: PayloadSize> PayloadSize for Arc<T> {
    fn payload_size_bytes(&self) -> Result<i64> {
        let backing = usize_to_i64(size_of::<T>())?;
        let nested = (**self).payload_size_bytes()?;
        add_i64(backing, nested)
    }
}

impl<T: PayloadSize> PayloadSize for Vec<T> {
    fn payload_size_bytes(&self) -> Result<i64> {
        let cap = usize_to_i64(self.capacity())?;
        let elem_size = usize_to_i64(size_of::<T>())?;
        let mut total = mul_i64(cap, elem_size)?;

        // Avoid O(N) element scan for common zero-dynamic element types.
        if !is_zero_dynamic_primitive::<T>() {
            for item in self {
                total = add_i64(total, item.payload_size_bytes()?)?;
            }
        }
        Ok(total)
    }
}

impl<T: PayloadSize, const N: usize> PayloadSize for [T; N] {
    fn payload_size_bytes(&self) -> Result<i64> {
        if is_zero_dynamic_primitive::<T>() {
            return Ok(0);
        }
        let mut total = 0_i64;
        for item in self {
            total = add_i64(total, item.payload_size_bytes()?)?;
        }
        Ok(total)
    }
}

impl<K: PayloadSize, V: PayloadSize> PayloadSize for BTreeMap<K, V> {
    fn payload_size_bytes(&self) -> Result<i64> {
        let mut total = map_backing_bytes(self.len(), size_of::<K>(), size_of::<V>())?;
        let skip_k = is_zero_dynamic_primitive::<K>();
        let skip_v = is_zero_dynamic_primitive::<V>();
        if !skip_k || !skip_v {
            for (k, v) in self {
                if !skip_k {
                    total = add_i64(total, k.payload_size_bytes()?)?;
                }
                if !skip_v {
                    total = add_i64(total, v.payload_size_bytes()?)?;
                }
            }
        }
        Ok(total)
    }
}

impl<K: PayloadSize, V: PayloadSize, S: BuildHasher + Clone + Send + Sync + 'static> PayloadSize
    for HashMap<K, V, S>
{
    fn payload_size_bytes(&self) -> Result<i64> {
        let len_for_backing = self.len().max(self.capacity());
        let mut total = map_backing_bytes(len_for_backing, size_of::<K>(), size_of::<V>())?;
        let skip_k = is_zero_dynamic_primitive::<K>();
        let skip_v = is_zero_dynamic_primitive::<V>();
        if !skip_k || !skip_v {
            for (k, v) in self {
                if !skip_k {
                    total = add_i64(total, k.payload_size_bytes()?)?;
                }
                if !skip_v {
                    total = add_i64(total, v.payload_size_bytes()?)?;
                }
            }
        }
        Ok(total)
    }
}

impl PayloadSize for Arc<dyn Sizeable> {
    fn payload_size_bytes(&self) -> Result<i64> {
        checked_sizeable_bytes(self.as_ref())
    }
}

#[inline]
fn is_zero_dynamic_primitive<T: 'static>() -> bool {
    let id = std::any::TypeId::of::<T>();
    id == std::any::TypeId::of::<u8>()
        || id == std::any::TypeId::of::<u16>()
        || id == std::any::TypeId::of::<u32>()
        || id == std::any::TypeId::of::<u64>()
        || id == std::any::TypeId::of::<u128>()
        || id == std::any::TypeId::of::<usize>()
        || id == std::any::TypeId::of::<i8>()
        || id == std::any::TypeId::of::<i16>()
        || id == std::any::TypeId::of::<i32>()
        || id == std::any::TypeId::of::<i64>()
        || id == std::any::TypeId::of::<i128>()
        || id == std::any::TypeId::of::<isize>()
        || id == std::any::TypeId::of::<f32>()
        || id == std::any::TypeId::of::<f64>()
        || id == std::any::TypeId::of::<bool>()
        || id == std::any::TypeId::of::<char>()
        || id == std::any::TypeId::of::<()>()
}

/// Estimates map bucket/node backing storage matching Go's `mapBackingBytes`
/// power-of-two slot formula (`2 * slots * (key_size + val_size + 16)`).
pub(crate) fn map_backing_bytes(len: usize, key_size: usize, val_size: usize) -> Result<i64> {
    if len == 0 {
        return Ok(0);
    }
    let len_i64 = usize_to_i64(len)?;
    let mut slots: i64 = 8;
    while slots < len_i64 {
        slots = mul_i64(slots, 2)?;
    }
    let total_slots = mul_i64(slots, 2)?;
    let entry = add_i64(usize_to_i64(key_size)?, usize_to_i64(val_size)?)?;
    let entry = add_i64(entry, 16)?;
    mul_i64(total_slots, entry)
}

/// Heterogeneous runtime payload type mirroring Go's `any` payloads with
/// bounded iterative traversal, `Arc` identity deduplication, root-only
/// [`Sizeable`] support, and rejection of unsupported kinds.
///
/// Cloning is shallow for [`DynamicPayload::Shared`], [`DynamicPayload::Custom`],
/// and [`DynamicPayload::Opaque`] (shared via `Arc`), matching ADR-0004.
#[derive(Clone, Debug)]
pub enum DynamicPayload {
    /// Empty / nil payload (`0` dynamic bytes).
    Null,
    /// Boolean scalar.
    Bool(bool),
    /// Signed 64-bit integer.
    Int(i64),
    /// Unsigned 64-bit integer.
    Uint(u64),
    /// 64-bit floating-point number.
    Float(f64),
    /// Heap-owned UTF-8 string.
    String(String),
    /// Heap-owned raw bytes.
    Bytes(Vec<u8>),
    /// Nested heterogeneous list.
    List(Vec<DynamicPayload>),
    /// Nested string-keyed map.
    Map(BTreeMap<String, DynamicPayload>),
    /// Shallow-shared payload node; identical `Arc` pointers are deduplicated
    /// once per traversal up to [`MAX_PAYLOAD_IDENTITIES`].
    Shared(Arc<DynamicPayload>),
    /// Custom [`Sizeable`] payload evaluated only when at the root (`depth == 0`).
    Custom(Arc<dyn Sizeable>),
    /// Shared opaque payload with an explicit caller-provided dynamic byte size.
    Opaque {
        /// Shared arbitrary value.
        value: Arc<dyn Any + Send + Sync>,
        /// Dynamic byte count reported for this opaque value (must be `>= 0`).
        bytes: i64,
    },
    /// Sentinel representing an unsupported dynamic payload kind (e.g.,
    /// closure, channel, or raw pointer), always rejected with
    /// [`QueueError::InvalidPayloadSize`].
    Unsupported(&'static str),
}

impl DynamicPayload {
    /// Constructs a [`DynamicPayload::Custom`] from any [`Sizeable`] value.
    pub fn custom<S: Sizeable + 'static>(sizeable: S) -> Self {
        Self::Custom(Arc::new(sizeable))
    }

    /// Constructs a [`DynamicPayload::Shared`] node.
    pub fn shared(inner: DynamicPayload) -> Self {
        Self::Shared(Arc::new(inner))
    }

    /// Constructs an [`DynamicPayload::Opaque`] carrying an arbitrary `Arc` value
    /// and its dynamic byte count.
    pub fn opaque<T: Any + Send + Sync + 'static>(value: T, bytes: i64) -> Self {
        Self::Opaque {
            value: Arc::new(value),
            bytes,
        }
    }

    /// Returns `Some(&str)` if this is a [`DynamicPayload::String`].
    pub fn as_str(&self) -> Option<&str> {
        match self {
            Self::String(s) => Some(s.as_str()),
            _ => None,
        }
    }

    /// Returns `Some(&[u8])` if this is a [`DynamicPayload::Bytes`].
    pub fn as_bytes(&self) -> Option<&[u8]> {
        match self {
            Self::Bytes(b) => Some(b.as_slice()),
            _ => None,
        }
    }

    /// Returns `Some(i64)` if this is a [`DynamicPayload::Int`].
    pub fn as_i64(&self) -> Option<i64> {
        match self {
            Self::Int(v) => Some(*v),
            _ => None,
        }
    }

    /// Returns `Some(u64)` if this is a [`DynamicPayload::Uint`].
    pub fn as_u64(&self) -> Option<u64> {
        match self {
            Self::Uint(v) => Some(*v),
            _ => None,
        }
    }

    /// Returns `Some(f64)` if this is a [`DynamicPayload::Float`].
    pub fn as_f64(&self) -> Option<f64> {
        match self {
            Self::Float(v) => Some(*v),
            _ => None,
        }
    }

    /// Returns `Some(bool)` if this is a [`DynamicPayload::Bool`].
    pub fn as_bool(&self) -> Option<bool> {
        match self {
            Self::Bool(v) => Some(*v),
            _ => None,
        }
    }

    /// Downcasts an [`DynamicPayload::Opaque`] payload to `&T`.
    pub fn downcast_opaque<T: Any + Send + Sync + 'static>(&self) -> Option<&T> {
        match self {
            Self::Opaque { value, .. } => value.downcast_ref::<T>(),
            _ => None,
        }
    }
}

impl From<()> for DynamicPayload {
    fn from(_: ()) -> Self {
        Self::Null
    }
}

impl From<bool> for DynamicPayload {
    fn from(v: bool) -> Self {
        Self::Bool(v)
    }
}

impl From<i32> for DynamicPayload {
    fn from(v: i32) -> Self {
        Self::Int(i64::from(v))
    }
}

impl From<i64> for DynamicPayload {
    fn from(v: i64) -> Self {
        Self::Int(v)
    }
}

impl From<u32> for DynamicPayload {
    fn from(v: u32) -> Self {
        Self::Uint(u64::from(v))
    }
}

impl From<u64> for DynamicPayload {
    fn from(v: u64) -> Self {
        Self::Uint(v)
    }
}

impl From<f64> for DynamicPayload {
    fn from(v: f64) -> Self {
        Self::Float(v)
    }
}

impl From<String> for DynamicPayload {
    fn from(v: String) -> Self {
        Self::String(v)
    }
}

impl From<&str> for DynamicPayload {
    fn from(v: &str) -> Self {
        Self::String(v.to_owned())
    }
}

impl From<Vec<u8>> for DynamicPayload {
    fn from(v: Vec<u8>) -> Self {
        Self::Bytes(v)
    }
}

impl From<&[u8]> for DynamicPayload {
    fn from(v: &[u8]) -> Self {
        Self::Bytes(v.to_vec())
    }
}

impl From<Vec<DynamicPayload>> for DynamicPayload {
    fn from(v: Vec<DynamicPayload>) -> Self {
        Self::List(v)
    }
}

impl From<BTreeMap<String, DynamicPayload>> for DynamicPayload {
    fn from(v: BTreeMap<String, DynamicPayload>) -> Self {
        Self::Map(v)
    }
}

impl From<Arc<DynamicPayload>> for DynamicPayload {
    fn from(v: Arc<DynamicPayload>) -> Self {
        Self::Shared(v)
    }
}

impl From<Arc<dyn Sizeable>> for DynamicPayload {
    fn from(v: Arc<dyn Sizeable>) -> Self {
        Self::Custom(v)
    }
}

impl PayloadSize for DynamicPayload {
    fn payload_size_bytes(&self) -> Result<i64> {
        estimate_dynamic_payload_size(self)
    }
}

/// Iterative bounded traversal estimator for [`DynamicPayload`].
fn estimate_dynamic_payload_size(root: &DynamicPayload) -> Result<i64> {
    assert_no_locks_held("estimate_dynamic_payload_size");

    // Fast paths for common leaf variants (zero heap allocations).
    match root {
        DynamicPayload::Null => return Ok(0),
        DynamicPayload::Bool(_) => return Ok(size_of::<bool>() as i64),
        DynamicPayload::Int(_) => return Ok(size_of::<i64>() as i64),
        DynamicPayload::Uint(_) => return Ok(size_of::<u64>() as i64),
        DynamicPayload::Float(_) => return Ok(size_of::<f64>() as i64),
        DynamicPayload::String(s) => return usize_to_i64(s.capacity()),
        DynamicPayload::Bytes(b) => return usize_to_i64(b.capacity()),
        DynamicPayload::Custom(s) => return checked_sizeable_bytes(s.as_ref()),
        DynamicPayload::Opaque { bytes, .. } => {
            if *bytes < 0 {
                return Err(QueueError::InvalidPayloadSize {
                    reason: "opaque payload size cannot be negative".to_string(),
                });
            }
            return Ok(*bytes);
        }
        DynamicPayload::Unsupported(kind) => {
            return Err(QueueError::InvalidPayloadSize {
                reason: format!("unsupported payload type: {kind}"),
            });
        }
        DynamicPayload::List(_) | DynamicPayload::Map(_) | DynamicPayload::Shared(_) => {}
    }

    let mut stack: Vec<(&DynamicPayload, usize)> = Vec::with_capacity(16);
    stack.push((root, 0));

    let mut visited: Option<HashSet<usize>> = None;
    let mut visits: usize = 0;
    let mut total: i64 = 0;

    while let Some((node, depth)) = stack.pop() {
        visits += 1;
        if depth > MAX_PAYLOAD_DEPTH || visits > MAX_PAYLOAD_VISITS {
            return Err(QueueError::InvalidPayloadSize {
                reason: "payload traversal budget exceeded".to_string(),
            });
        }

        match node {
            DynamicPayload::Null => {}
            DynamicPayload::Bool(_) => {
                if depth == 0 {
                    total = add_i64(total, size_of::<bool>() as i64)?;
                }
            }
            DynamicPayload::Int(_) => {
                if depth == 0 {
                    total = add_i64(total, size_of::<i64>() as i64)?;
                }
            }
            DynamicPayload::Uint(_) => {
                if depth == 0 {
                    total = add_i64(total, size_of::<u64>() as i64)?;
                }
            }
            DynamicPayload::Float(_) => {
                if depth == 0 {
                    total = add_i64(total, size_of::<f64>() as i64)?;
                }
            }
            DynamicPayload::String(s) => {
                total = add_i64(total, usize_to_i64(s.capacity())?)?;
            }
            DynamicPayload::Bytes(b) => {
                total = add_i64(total, usize_to_i64(b.capacity())?)?;
            }
            DynamicPayload::List(items) => {
                let backing = mul_i64(
                    usize_to_i64(items.capacity())?,
                    usize_to_i64(size_of::<DynamicPayload>())?,
                )?;
                total = add_i64(total, backing)?;
                let child_depth = depth + 1;
                for item in items.iter().rev() {
                    stack.push((item, child_depth));
                }
            }
            DynamicPayload::Map(map) => {
                let backing = map_backing_bytes(
                    map.len(),
                    size_of::<String>(),
                    size_of::<DynamicPayload>(),
                )?;
                total = add_i64(total, backing)?;
                let child_depth = depth + 1;
                for (k, v) in map.iter().rev() {
                    total = add_i64(total, usize_to_i64(k.capacity())?)?;
                    stack.push((v, child_depth));
                }
            }
            DynamicPayload::Shared(arc) => {
                let addr = Arc::as_ptr(arc) as usize;
                let set = visited.get_or_insert_with(HashSet::new);
                if set.contains(&addr) {
                    continue;
                }
                if set.len() == MAX_PAYLOAD_IDENTITIES {
                    return Err(QueueError::InvalidPayloadSize {
                        reason: "payload identity budget exceeded".to_string(),
                    });
                }
                set.insert(addr);
                total = add_i64(total, usize_to_i64(size_of::<DynamicPayload>())?)?;
                stack.push((arc.as_ref(), depth + 1));
            }
            DynamicPayload::Custom(_) => {
                // ADR-0005: nested Sizeable methods are never invoked.
            }
            DynamicPayload::Opaque { bytes, .. } => {
                if *bytes < 0 {
                    return Err(QueueError::InvalidPayloadSize {
                        reason: "opaque payload size cannot be negative".to_string(),
                    });
                }
                total = add_i64(total, *bytes)?;
            }
            DynamicPayload::Unsupported(kind) => {
                return Err(QueueError::InvalidPayloadSize {
                    reason: format!("unsupported payload type: {kind}"),
                });
            }
        }
    }

    Ok(total)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};

    #[derive(Debug, Clone)]
    struct GoodSizeable(i64);
    impl Sizeable for GoodSizeable {
        fn size(&self) -> i64 {
            self.0
        }
    }

    #[derive(Debug, Clone)]
    struct PanickingSizeable;
    impl Sizeable for PanickingSizeable {
        fn size(&self) -> i64 {
            panic!("boom from sizeable");
        }
    }

    #[derive(Debug, Clone)]
    struct SpySizeable(Arc<AtomicBool>);
    impl Sizeable for SpySizeable {
        fn size(&self) -> i64 {
            self.0.store(true, Ordering::SeqCst);
            123
        }
    }

    #[test]
    fn checked_arithmetic_overflow_and_negatives() {
        assert_eq!(add_i64(10, 20).unwrap(), 30);
        assert!(add_i64(-1, 5).unwrap_err().is_invalid_payload_size());
        assert!(add_i64(5, -1).unwrap_err().is_invalid_payload_size());
        assert!(add_i64(i64::MAX, 1).unwrap_err().is_invalid_payload_size());

        assert_eq!(mul_i64(10, 20).unwrap(), 200);
        assert_eq!(mul_i64(0, i64::MAX).unwrap(), 0);
        assert!(mul_i64(-1, 2).unwrap_err().is_invalid_payload_size());
        assert!(mul_i64(i64::MAX, 2).unwrap_err().is_invalid_payload_size());
    }

    #[test]
    fn sizeable_root_trusted_negative_and_panic_rejected() {
        let good = DynamicPayload::custom(GoodSizeable(4096));
        assert_eq!(good.payload_size_bytes().unwrap(), 4096);

        let zero = DynamicPayload::custom(GoodSizeable(0));
        assert_eq!(zero.payload_size_bytes().unwrap(), 0);

        let negative = DynamicPayload::custom(GoodSizeable(-1));
        assert!(negative.payload_size_bytes().unwrap_err().is_invalid_payload_size());

        let panicking = DynamicPayload::custom(PanickingSizeable);
        assert!(panicking.payload_size_bytes().unwrap_err().is_invalid_payload_size());

        let boxed = SizeableBox::new(GoodSizeable(777));
        assert_eq!(boxed.payload_size_bytes().unwrap(), 777);
    }

    #[test]
    fn nested_sizeable_is_never_invoked() {
        let called = Arc::new(AtomicBool::new(false));
        let nested = DynamicPayload::List(vec![DynamicPayload::custom(SpySizeable(Arc::clone(
            &called,
        )))]);

        let _ = nested.payload_size_bytes().unwrap();
        assert!(
            !called.load(Ordering::SeqCst),
            "nested Sizeable::size must never be called"
        );
    }

    #[test]
    fn unsupported_payload_rejected_at_root_and_nested() {
        let root = DynamicPayload::Unsupported("chan int");
        assert!(root.payload_size_bytes().unwrap_err().is_invalid_payload_size());

        let nested = DynamicPayload::List(vec![
            DynamicPayload::String("ok".into()),
            DynamicPayload::Unsupported("func()"),
        ]);
        assert!(nested.payload_size_bytes().unwrap_err().is_invalid_payload_size());
    }

    #[test]
    fn shared_dag_deduplicates_arc_identities() {
        // Build a depth-30 diamond DAG: without Arc deduplication, traversal
        // would visit 2^30 > 1e9 nodes and fail MAX_PAYLOAD_VISITS.
        let mut node = Arc::new(DynamicPayload::Bytes(vec![0u8; 64]));
        for _ in 0..30 {
            node = Arc::new(DynamicPayload::List(vec![
                DynamicPayload::Shared(Arc::clone(&node)),
                DynamicPayload::Shared(Arc::clone(&node)),
            ]));
        }
        let root = DynamicPayload::Shared(node);
        let bytes = root.payload_size_bytes().unwrap();
        assert!(bytes > 64);
    }

    #[test]
    fn depth_budget_exceeded_returns_invalid_payload_size() {
        let mut current = DynamicPayload::Null;
        for _ in 0..=MAX_PAYLOAD_DEPTH {
            current = DynamicPayload::List(vec![current]);
        }
        let err = current.payload_size_bytes().unwrap_err();
        assert!(err.is_invalid_payload_size());
        assert!(err.to_string().contains("budget exceeded"));
    }

    #[test]
    fn identity_budget_exceeded_returns_invalid_payload_size() {
        let items: Vec<DynamicPayload> = (0..=MAX_PAYLOAD_IDENTITIES)
            .map(|i| DynamicPayload::shared(DynamicPayload::Int(i as i64)))
            .collect();
        let root = DynamicPayload::List(items);
        let err = root.payload_size_bytes().unwrap_err();
        assert!(err.is_invalid_payload_size());
        assert!(err.to_string().contains("identity budget exceeded"));
    }

    #[test]
    fn typed_rust_payload_sizes_avoid_double_counting_primitives() {
        assert_eq!(42_i64.payload_size_bytes().unwrap(), 0);
        assert_eq!(true.payload_size_bytes().unwrap(), 0);
        assert_eq!("static".payload_size_bytes().unwrap(), 0);

        let s = String::with_capacity(128);
        assert_eq!(s.payload_size_bytes().unwrap(), 128);

        let v: Vec<u8> = Vec::with_capacity(256);
        assert_eq!(v.payload_size_bytes().unwrap(), 256);

        let vec_str = vec![String::from("abc"), String::from("defgh")];
        let expected = (vec_str.capacity() * size_of::<String>() + 3 + 5) as i64;
        assert_eq!(vec_str.payload_size_bytes().unwrap(), expected);

        let mut map = BTreeMap::new();
        map.insert(String::from("k1"), vec![1_u8, 2, 3]);
        assert!(map.payload_size_bytes().unwrap() > 0);
    }

    #[test]
    #[should_panic(expected = "ADR-0003 lock isolation violation")]
    fn dynamic_sizing_panics_if_called_under_queue_lock() {
        let l1 = crate::sync_order::L1RwLock::new(());
        let _guard = l1.read();
        let p = DynamicPayload::String("hello".into());
        let _ = p.payload_size_bytes();
    }
}
