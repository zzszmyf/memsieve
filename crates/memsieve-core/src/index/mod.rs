//! Secondary data structures maintained alongside the row store.

pub mod bitmap;
pub mod cluster;
pub mod primary;

pub use bitmap::BitmapIndex;
pub use cluster::ClusterIndex;
pub use primary::{EncodedKey, PrimaryIndex};

use crate::schema::ColumnType;
use crate::value::RowId;

/// Errors produced by index operations.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum IndexError {
    /// A primary-key insert collided with an existing key.
    #[error("duplicate primary key")]
    DuplicateKey,
    /// Key slice has the wrong number of values.
    #[error("key width mismatch: expected {expected}, got {got}")]
    KeyWidthMismatch {
        /// Expected number of key values.
        expected: usize,
        /// Provided number of key values.
        got: usize,
    },
    /// Key value type does not match the key column type.
    #[error("key type mismatch at key column {col}: expected {expected}, got {got}")]
    KeyTypeMismatch {
        /// Position within the key.
        col: usize,
        /// Expected type.
        expected: ColumnType,
        /// Provided type.
        got: ColumnType,
    },
    /// Index entry expected for `row` is missing.
    #[error("row {0} not found in index")]
    MissingRow(RowId),
    /// Internal consistency violation.
    #[error("index invariant violated: {0}")]
    Invariant(String),
}
