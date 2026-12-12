//! Error types and [`Result`] alias for queue, consumer, sizing, and cancellation operations.

use std::fmt;

/// Convenience result alias for queue operations.
pub type Result<T> = std::result::Result<T, QueueError>;

/// Typed error set for all queue, consumer, consumer-group, payload-sizing,
/// cancellation, and capacity operations.
///
/// Mirrors the Go reference error taxonomy (`InvalidPredicateError`,
/// `InvalidPayloadSizeError`, `QueueClosedError`, `ConsumerNotFoundError`,
/// `InvalidPositionError`, `MemoryLimitError`, `QueueFullError`,
/// `FilterNotSupportedError`, `QueueError`) plus cooperative cancellation
/// (`Cancelled`, `DeadlineExceeded`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum QueueError {
    /// Missing or invalid filter predicate on an independent consumer.
    InvalidPredicate {
        /// Human-readable explanation of why the predicate was rejected.
        reason: String,
    },

    /// Unsupported storage, traversal-budget exhaustion, arithmetic overflow,
    /// or a panicking/negative custom `Sizeable` result.
    InvalidPayloadSize {
        /// Human-readable explanation of why payload sizing failed.
        reason: String,
    },

    /// Operation attempted on a closed or shutting-down queue or consumer.
    QueueClosed {
        /// Optional name of the operation rejected because the queue or consumer closed.
        operation: Option<String>,
    },

    /// Consumer with the requested ID was not found.
    ConsumerNotFound {
        /// Identifier of the consumer that could not be found.
        id: String,
    },

    /// Consumer position or checkpoint cursor is invalid.
    InvalidPosition {
        /// Numeric position or offset associated with the invalid cursor operation.
        position: i64,
        /// Optional human-readable explanation of why the position was rejected.
        reason: Option<String>,
    },

    /// Tracked memory limit exceeded during admission.
    MemoryLimit {
        /// Currently tracked memory usage in bytes at the time of rejection.
        current: i64,
        /// Configured maximum tracked memory limit in bytes.
        max: i64,
        /// Additional tracked bytes required by the rejected admission.
        needed: i64,
    },

    /// Maximum configured item count reached during admission.
    QueueFull {
        /// Configured maximum retained item count (`max_items`).
        max_items: i64,
    },

    /// Filtering operations are not supported for consumer groups or group members.
    FilterNotSupported,

    /// Operation cancelled cooperatively via a `CancelContext` / `CancelToken`.
    Cancelled,

    /// Operation timed out because its `CancelContext` deadline expired.
    DeadlineExceeded,

    /// General queue error message.
    Other {
        /// Human-readable error message.
        message: String,
    },
}

impl QueueError {
    /// Constructs an `InvalidPredicate` error.
    pub fn invalid_predicate(reason: impl Into<String>) -> Self {
        Self::InvalidPredicate {
            reason: reason.into(),
        }
    }

    /// Constructs an `InvalidPayloadSize` error.
    pub fn invalid_payload_size(reason: impl Into<String>) -> Self {
        Self::InvalidPayloadSize {
            reason: reason.into(),
        }
    }

    /// Constructs a `QueueClosed` error with an optional operation label.
    pub fn queue_closed(operation: impl Into<String>) -> Self {
        let op = operation.into();
        Self::QueueClosed {
            operation: if op.is_empty() { None } else { Some(op) },
        }
    }

    /// Constructs a `QueueClosed` error without an operation label.
    pub fn closed() -> Self {
        Self::QueueClosed { operation: None }
    }

    /// Constructs a `ConsumerNotFound` error.
    pub fn consumer_not_found(id: impl Into<String>) -> Self {
        Self::ConsumerNotFound { id: id.into() }
    }

    /// Constructs an `InvalidPosition` error with a reason.
    pub fn invalid_position(position: i64, reason: impl Into<String>) -> Self {
        let reason = reason.into();
        Self::InvalidPosition {
            position,
            reason: if reason.is_empty() {
                None
            } else {
                Some(reason)
            },
        }
    }

    /// Constructs a `MemoryLimit` error.
    pub fn memory_limit(current: i64, max: i64, needed: i64) -> Self {
        Self::MemoryLimit {
            current,
            max,
            needed,
        }
    }

    /// Constructs a `QueueFull` error.
    pub fn queue_full(max_items: i64) -> Self {
        Self::QueueFull { max_items }
    }

    /// Constructs a general `Other` queue error.
    pub fn other(message: impl Into<String>) -> Self {
        Self::Other {
            message: message.into(),
        }
    }

    /// Returns `true` if this error represents a closed queue or consumer.
    pub fn is_closed(&self) -> bool {
        matches!(self, Self::QueueClosed { .. })
    }

    /// Returns `true` if this error represents a cooperative cancellation.
    pub fn is_cancelled(&self) -> bool {
        matches!(self, Self::Cancelled)
    }

    /// Returns `true` if this error represents an expired deadline.
    pub fn is_deadline_exceeded(&self) -> bool {
        matches!(self, Self::DeadlineExceeded)
    }

    /// Returns `true` if this error represents either cancellation or deadline expiration.
    pub fn is_context_error(&self) -> bool {
        matches!(self, Self::Cancelled | Self::DeadlineExceeded)
    }

    /// Returns `true` if this error represents an item-count or memory capacity rejection.
    pub fn is_capacity_error(&self) -> bool {
        matches!(self, Self::QueueFull { .. } | Self::MemoryLimit { .. })
    }

    /// Returns `true` if this error represents a memory-limit rejection.
    pub fn is_memory_limit(&self) -> bool {
        matches!(self, Self::MemoryLimit { .. })
    }

    /// Returns `true` if this error represents a max-items rejection.
    pub fn is_queue_full(&self) -> bool {
        matches!(self, Self::QueueFull { .. })
    }

    /// Returns `true` if this error represents an invalid payload size failure.
    pub fn is_invalid_payload_size(&self) -> bool {
        matches!(self, Self::InvalidPayloadSize { .. })
    }
}

impl fmt::Display for QueueError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidPredicate { reason } => write!(f, "invalid predicate: {reason}"),
            Self::InvalidPayloadSize { reason } => write!(f, "invalid payload size: {reason}"),
            Self::QueueClosed {
                operation: Some(op),
            } if !op.is_empty() => {
                write!(f, "queue closed: cannot perform {op} operation")
            }
            Self::QueueClosed { .. } => write!(f, "queue closed"),
            Self::ConsumerNotFound { id } => write!(f, "consumer not found: {id}"),
            Self::InvalidPosition {
                position,
                reason: Some(reason),
            } if !reason.is_empty() => {
                write!(f, "invalid position {position}: {reason}")
            }
            Self::InvalidPosition { position, .. } => {
                write!(f, "invalid position: {position}")
            }
            Self::MemoryLimit {
                current,
                max,
                needed,
            } => {
                write!(
                    f,
                    "memory limit exceeded: current={current}, max={max}, needed={needed}"
                )
            }
            Self::QueueFull { max_items } => {
                write!(f, "queue item limit reached: max={max_items}")
            }
            Self::FilterNotSupported => {
                write!(f, "filtering operations are not supported for consumer groups")
            }
            Self::Cancelled => write!(f, "operation cancelled"),
            Self::DeadlineExceeded => write!(f, "operation deadline exceeded"),
            Self::Other { message } => write!(f, "{message}"),
        }
    }
}

impl std::error::Error for QueueError {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn display_messages_match_go_reference_contracts() {
        assert_eq!(
            QueueError::invalid_predicate("nil predicate").to_string(),
            "invalid predicate: nil predicate"
        );
        assert_eq!(
            QueueError::invalid_payload_size("negative size").to_string(),
            "invalid payload size: negative size"
        );
        assert_eq!(
            QueueError::queue_closed("enqueue").to_string(),
            "queue closed: cannot perform enqueue operation"
        );
        assert_eq!(QueueError::closed().to_string(), "queue closed");
        assert_eq!(
            QueueError::queue_closed("").to_string(),
            "queue closed"
        );
        assert_eq!(
            QueueError::consumer_not_found("abc-123").to_string(),
            "consumer not found: abc-123"
        );
        assert_eq!(
            QueueError::invalid_position(-1, "out of range").to_string(),
            "invalid position -1: out of range"
        );
        assert_eq!(
            QueueError::invalid_position(42, "").to_string(),
            "invalid position: 42"
        );
        assert_eq!(
            QueueError::memory_limit(100, 128, 64).to_string(),
            "memory limit exceeded: current=100, max=128, needed=64"
        );
        assert_eq!(
            QueueError::queue_full(500).to_string(),
            "queue item limit reached: max=500"
        );
        assert_eq!(
            QueueError::FilterNotSupported.to_string(),
            "filtering operations are not supported for consumer groups"
        );
        assert_eq!(QueueError::Cancelled.to_string(), "operation cancelled");
        assert_eq!(
            QueueError::DeadlineExceeded.to_string(),
            "operation deadline exceeded"
        );
        assert_eq!(QueueError::other("custom failure").to_string(), "custom failure");
    }

    #[test]
    fn classification_predicates_are_accurate() {
        assert!(QueueError::closed().is_closed());
        assert!(QueueError::Cancelled.is_cancelled());
        assert!(QueueError::Cancelled.is_context_error());
        assert!(QueueError::DeadlineExceeded.is_deadline_exceeded());
        assert!(QueueError::DeadlineExceeded.is_context_error());
        assert!(QueueError::queue_full(10).is_capacity_error());
        assert!(QueueError::memory_limit(10, 10, 1).is_capacity_error());
        assert!(QueueError::invalid_payload_size("overflow").is_invalid_payload_size());
        assert!(!QueueError::FilterNotSupported.is_capacity_error());
    }
}
