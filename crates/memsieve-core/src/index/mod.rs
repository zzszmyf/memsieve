//! Secondary data structures maintained alongside the row store.

pub mod bitmap;
pub mod cluster;
pub mod primary;

pub use bitmap::BitmapIndex;
pub use cluster::ClusterIndex;
pub use primary::{EncodedKey, PrimaryIndex};

use crate::schema::ColumnType;
use crate::value::RowId;

/// Fast non-cryptographic hash used to pick copy-on-write index shards.
///
/// FNV-1a followed by a SplitMix-style avalanche; deterministic across runs
/// and processes (unlike `RandomState`), so shard placement is stable.
#[inline]
pub(crate) fn mix_hash(bytes: &[u8]) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for &b in bytes {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    h ^= h >> 33;
    h = h.wrapping_mul(0xff51_afd7_ed55_8ccd);
    h ^= h >> 33;
    h = h.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
    h ^ (h >> 33)
}

/// Number of shards to use for `len` entries so each shard holds roughly
/// `entries_per_shard` entries; returns the shard bit count (0 => 1 shard).
pub(crate) fn shard_bits_for(len: usize, entries_per_shard: usize) -> u32 {
    let mut bits = 0u32;
    while (1usize << bits).saturating_mul(entries_per_shard) < len {
        bits += 1;
    }
    bits
}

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
