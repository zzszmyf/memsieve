//! Cluster sorted index: hash key + ordered cluster key, optional reversal.
//!
//! Implementation choice: a `BTreeMap<Vec<u8>, BTreeSet<RowId>>` keyed by the
//! concatenated fixed-width sortable encoding of the hash and cluster columns
//! (cluster bytes bitwise-complemented when `reversed`). This gives O(log n)
//! insert/erase, exact ordered iteration and range queries, and stable `RowId`
//! tie-breaking inside duplicate keys. BTreeMap nodes allocate per entry; a
//! sorted-vector or persistent-tree representation can replace the internals
//! later without changing the public API.

use super::{mix_hash, shard_bits_for, IndexError};
use crate::schema::{ClusterKey, ColumnType, SchemaError, TableSchema};
use crate::snapshot::codec::{BinReader, BinWriter};
use crate::snapshot::SnapshotError;
use crate::store::RowStore;
use crate::value::{RowId, Value};
use std::io::{Read, Write};
use std::ops::Bound;
use std::sync::Arc;

const CLUSTER_LEAF: usize = 16;

#[inline]
fn cmp_entry(a_key: &[u8], a_row: RowId, b_key: &[u8], b_row: RowId) -> std::cmp::Ordering {
    a_key.cmp(b_key).then(a_row.cmp(&b_row))
}

/// One persistent sorted leaf chunk storing fixed-width keys in a flat byte
/// buffer plus row ids. Cloning allocates only two contiguous buffers (no
/// per-key allocations) with one spare slot so a copy-then-insert does not
/// reallocate.
#[derive(Debug, Default)]
struct ClusterChunk {
    keys: Vec<u8>,
    rows: Vec<RowId>,
    key_width: usize,
}

impl Clone for ClusterChunk {
    fn clone(&self) -> Self {
        let cap = self.rows.len() + 1;
        let mut keys = Vec::with_capacity(cap * self.key_width);
        keys.extend_from_slice(&self.keys);
        let mut rows = Vec::with_capacity(cap);
        rows.extend_from_slice(&self.rows);
        ClusterChunk {
            keys,
            rows,
            key_width: self.key_width,
        }
    }
}

impl ClusterChunk {
    fn new(key_width: usize) -> Self {
        Self {
            keys: Vec::new(),
            rows: Vec::new(),
            key_width,
        }
    }

    fn len(&self) -> usize {
        self.rows.len()
    }

    #[inline]
    fn key_at(&self, idx: usize) -> &[u8] {
        let w = self.key_width;
        &self.keys[idx * w..(idx + 1) * w]
    }

    fn push(&mut self, key: &[u8], row: RowId) {
        debug_assert_eq!(key.len(), self.key_width);
        self.keys.extend_from_slice(key);
        self.rows.push(row);
    }

    fn insert(&mut self, pos: usize, key: &[u8], row: RowId) {
        debug_assert_eq!(key.len(), self.key_width);
        let w = self.key_width;
        let byte_pos = pos * w;
        if pos == self.rows.len() {
            self.keys.extend_from_slice(key);
            self.rows.push(row);
            return;
        }
        let old_len = self.keys.len();
        self.keys.resize(old_len + w, 0);
        self.keys.copy_within(byte_pos..old_len, byte_pos + w);
        self.keys[byte_pos..byte_pos + w].copy_from_slice(key);
        self.rows.insert(pos, row);
    }

    fn remove(&mut self, pos: usize) {
        let w = self.key_width;
        self.keys.drain(pos * w..(pos + 1) * w);
        self.rows.remove(pos);
    }

    fn search(&self, key: &[u8], row: RowId) -> Result<usize, usize> {
        let mut lo = 0usize;
        let mut hi = self.rows.len();
        while lo < hi {
            let mid = (lo + hi) / 2;
            match cmp_entry(self.key_at(mid), self.rows[mid], key, row) {
                std::cmp::Ordering::Less => lo = mid + 1,
                std::cmp::Ordering::Greater => hi = mid,
                std::cmp::Ordering::Equal => return Ok(mid),
            }
        }
        Err(lo)
    }

    /// First index whose key is `> bound` (skip_equal) or `>= bound`.
    fn lower_bound(&self, bound: &[u8], skip_equal: bool) -> usize {
        let mut lo = 0usize;
        let mut hi = self.rows.len();
        while lo < hi {
            let mid = (lo + hi) / 2;
            let k = self.key_at(mid);
            let less = if skip_equal { k <= bound } else { k < bound };
            if less {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        lo
    }

    fn last(&self) -> Option<(&[u8], RowId)> {
        let n = self.rows.len();
        if n == 0 {
            None
        } else {
            Some((self.key_at(n - 1), self.rows[n - 1]))
        }
    }

    fn memory_usage(&self) -> usize {
        self.keys.capacity() + self.rows.capacity() * std::mem::size_of::<RowId>()
    }
}

/// Persistent chunked sorted array of `(full_key, RowId)` for one shard.
///
/// Maintains the exact BTreeMap+BTreeSet iteration order (key ascending, then
/// row id) while cloning shares all chunks and one insert/erase copies only a
/// single small leaf chunk.
#[derive(Debug, Default)]
struct ClusterShard {
    chunks: Vec<Arc<ClusterChunk>>,
    len: usize,
    key_width: usize,
    /// Cached logical heap bytes of this shard's chunks and chunk vector.
    memory_bytes: usize,
}

impl Clone for ClusterShard {
    fn clone(&self) -> Self {
        let mut chunks = Vec::with_capacity(self.chunks.len() + 4);
        chunks.extend(self.chunks.iter().cloned());
        let memory_bytes = chunks.iter().map(|c| c.memory_usage()).sum::<usize>()
            + chunks.capacity() * std::mem::size_of::<Arc<ClusterChunk>>();
        ClusterShard {
            chunks,
            len: self.len,
            key_width: self.key_width,
            memory_bytes,
        }
    }
}

impl ClusterShard {
    fn new(key_width: usize) -> Self {
        Self {
            chunks: Vec::new(),
            len: 0,
            key_width,
            memory_bytes: 0,
        }
    }

    fn refresh_memory(&mut self) {
        self.memory_bytes = self.chunks.iter().map(|c| c.memory_usage()).sum::<usize>()
            + self.chunks.capacity() * std::mem::size_of::<Arc<ClusterChunk>>();
    }

    fn len(&self) -> usize {
        self.len
    }

    fn memory_usage(&self) -> usize {
        self.memory_bytes
    }

    fn memory_pair(&self) -> (usize, usize) {
        let vec_bytes = self.chunks.capacity() * std::mem::size_of::<Arc<ClusterChunk>>();
        let data: usize = self
            .chunks
            .iter()
            .filter(|c| Arc::strong_count(c) == 1)
            .map(|c| c.memory_usage())
            .sum();
        (self.memory_bytes, data + vec_bytes)
    }

    fn split_if_needed(&mut self, ci: usize) {
        let len = self.chunks[ci].len();
        if len > 2 * CLUSTER_LEAF {
            let split = len / 2;
            let right = {
                let chunk = Arc::make_mut(&mut self.chunks[ci]);
                let w = chunk.key_width;
                let mut right = ClusterChunk::new(w);
                right.keys.extend_from_slice(&chunk.keys[split * w..]);
                right.rows.extend_from_slice(&chunk.rows[split..]);
                chunk.keys.truncate(split * w);
                chunk.rows.truncate(split);
                right
            };
            self.chunks.insert(ci + 1, Arc::new(right));
        }
    }

    /// Inserts `(key, row)`; returns false if the exact entry exists.
    fn insert(&mut self, key: &[u8], row: RowId) -> bool {
        if self.chunks.is_empty() {
            let mut chunk = ClusterChunk::new(self.key_width);
            chunk.push(key, row);
            self.chunks.push(Arc::new(chunk));
            self.len += 1;
            self.refresh_memory();
            return true;
        }
        let ci = self.chunks.partition_point(|c| match c.last() {
            Some((lk, lr)) => cmp_entry(lk, lr, key, row) == std::cmp::Ordering::Less,
            None => true,
        });
        if ci == self.chunks.len() {
            let last = ci - 1;
            Arc::make_mut(&mut self.chunks[last]).push(key, row);
            self.split_if_needed(last);
        } else {
            let found = {
                let chunk = Arc::make_mut(&mut self.chunks[ci]);
                match chunk.search(key, row) {
                    Ok(_) => true,
                    Err(pos) => {
                        chunk.insert(pos, key, row);
                        false
                    }
                }
            };
            if found {
                return false;
            }
            self.split_if_needed(ci);
        }
        self.len += 1;
        self.refresh_memory();
        true
    }

    fn remove(&mut self, key: &[u8], row: RowId) -> bool {
        if self.chunks.is_empty() {
            return false;
        }
        let ci = self.chunks.partition_point(|c| match c.last() {
            Some((lk, lr)) => cmp_entry(lk, lr, key, row) == std::cmp::Ordering::Less,
            None => true,
        });
        if ci >= self.chunks.len() {
            return false;
        }
        let pos = {
            let chunk = &self.chunks[ci];
            match chunk.search(key, row) {
                Ok(pos) => pos,
                Err(_) => return false,
            }
        };
        let empty = {
            let chunk = Arc::make_mut(&mut self.chunks[ci]);
            chunk.remove(pos);
            chunk.len() == 0
        };
        if empty {
            self.chunks.remove(ci);
        }
        self.len -= 1;
        self.refresh_memory();
        true
    }

    fn contains(&self, key: &[u8], row: RowId) -> bool {
        if self.chunks.is_empty() {
            return false;
        }
        let ci = self.chunks.partition_point(|c| match c.last() {
            Some((lk, lr)) => cmp_entry(lk, lr, key, row) == std::cmp::Ordering::Less,
            None => true,
        });
        if ci >= self.chunks.len() {
            return false;
        }
        self.chunks[ci].search(key, row).is_ok()
    }

    /// Position of the first entry with `key >= bound` (or `> bound` when
    /// `skip_equal`).
    fn lower_bound(&self, bound: &[u8], skip_equal: bool) -> (usize, usize) {
        let ci = self.chunks.partition_point(|c| match c.last() {
            Some((lk, _)) => {
                if skip_equal {
                    lk <= bound
                } else {
                    lk < bound
                }
            }
            None => true,
        });
        if ci >= self.chunks.len() {
            return (self.chunks.len(), 0);
        }
        let off = self.chunks[ci].lower_bound(bound, skip_equal);
        (ci, off)
    }

    fn deep_clone(&self) -> Self {
        let chunks: Vec<Arc<ClusterChunk>> = self
            .chunks
            .iter()
            .map(|c| Arc::new((**c).clone()))
            .collect();
        let memory_bytes = chunks.iter().map(|c| c.memory_usage()).sum::<usize>()
            + chunks.capacity() * std::mem::size_of::<Arc<ClusterChunk>>();
        Self {
            chunks,
            len: self.len,
            key_width: self.key_width,
            memory_bytes,
        }
    }
}

/// Ordered row iterator over a slice of persistent chunks.
struct ClusterIter<'a> {
    chunks: &'a [Arc<ClusterChunk>],
    ci: usize,
    off: usize,
    stop_prefix: Option<Vec<u8>>,
    upper: Option<(Vec<u8>, bool)>,
}

impl<'a> ClusterIter<'a> {
    fn new(
        chunks: &'a [Arc<ClusterChunk>],
        start: (usize, usize),
        stop_prefix: Option<Vec<u8>>,
        upper: Option<(Vec<u8>, bool)>,
    ) -> Self {
        Self {
            chunks,
            ci: start.0,
            off: start.1,
            stop_prefix,
            upper,
        }
    }
}

impl Iterator for ClusterIter<'_> {
    type Item = RowId;

    fn next(&mut self) -> Option<RowId> {
        loop {
            if self.ci >= self.chunks.len() {
                return None;
            }
            let chunks: &[Arc<ClusterChunk>] = self.chunks;
            let chunk = chunks[self.ci].as_ref();
            if self.off >= chunk.len() {
                self.ci += 1;
                self.off = 0;
                continue;
            }
            let key = chunk.key_at(self.off);
            if let Some(prefix) = &self.stop_prefix {
                if !key.starts_with(prefix.as_slice()) {
                    return None;
                }
            }
            if let Some((upper_key, inclusive)) = &self.upper {
                match key.cmp(upper_key.as_slice()) {
                    std::cmp::Ordering::Greater => return None,
                    std::cmp::Ordering::Equal if !*inclusive => return None,
                    _ => {}
                }
            }
            let row = chunk.rows[self.off];
            self.off += 1;
            return Some(row);
        }
    }
}

/// Copy-on-write sharded cluster sorted index for one declared cluster key.
///
/// Entries are `(hash_key, cluster_key) -> RowId` sorted by encoded key and
/// row id, sharded by a hash of the encoded hash-key prefix so all groups
/// sharing a hash key live in one shard. `seek_group`/`range` touch a single
/// shard; updates clone only the touched shard and leaf chunks. Shard count
/// grows automatically so sparse batches copy a small fraction of the index.
#[derive(Debug, Clone)]
pub struct ClusterIndex {
    hash_cols: Vec<usize>,
    cluster_cols: Vec<usize>,
    hash_types: Vec<ColumnType>,
    cluster_types: Vec<ColumnType>,
    hash_width: usize,
    cluster_width: usize,
    reversed: bool,
    shard_bits: u32,
    shards: Vec<Option<Arc<ClusterShard>>>,
    len: usize,
}

/// Target number of entries per shard before rehashing.
pub const CLUSTER_ENTRIES_PER_SHARD: usize = 32;

impl Default for ClusterIndex {
    fn default() -> Self {
        Self {
            hash_cols: Vec::new(),
            cluster_cols: Vec::new(),
            hash_types: Vec::new(),
            cluster_types: Vec::new(),
            hash_width: 0,
            cluster_width: 0,
            reversed: false,
            shard_bits: 0,
            shards: vec![None],
            len: 0,
        }
    }
}

impl ClusterIndex {
    /// Builds an index for `key` declared in `schema`.
    pub fn new(schema: &TableSchema, key: &ClusterKey) -> Result<Self, SchemaError> {
        let context = "cluster key";
        let hash_cols = schema.resolve_columns(&key.hash_columns, context)?;
        let cluster_cols = schema.resolve_columns(&key.cluster_columns, context)?;
        Self::from_indices(schema, hash_cols, cluster_cols, key.reversed)
    }

    /// Builds an index from resolved column indices.
    pub fn from_indices(
        schema: &TableSchema,
        hash_cols: Vec<usize>,
        cluster_cols: Vec<usize>,
        reversed: bool,
    ) -> Result<Self, SchemaError> {
        if hash_cols.is_empty() && cluster_cols.is_empty() {
            return Err(SchemaError::EmptyClusterKey);
        }
        let ncols = schema.column_count();
        let types_of = |cols: &[usize], context: &str| -> Result<Vec<ColumnType>, SchemaError> {
            cols.iter()
                .map(|&c| {
                    schema
                        .column_type_at(c)
                        .ok_or_else(|| SchemaError::UnknownColumn {
                            column: format!("#{c}"),
                            context: context.to_string(),
                        })
                })
                .collect()
        };
        let hash_types = types_of(&hash_cols, "cluster key hash columns")?;
        let cluster_types = types_of(&cluster_cols, "cluster key cluster columns")?;
        if hash_cols
            .iter()
            .chain(cluster_cols.iter())
            .any(|&c| c >= ncols)
        {
            return Err(SchemaError::UnknownColumn {
                column: "out of range".to_string(),
                context: "cluster key".to_string(),
            });
        }
        let hash_width = hash_types.iter().map(|t| t.encoded_width()).sum();
        let cluster_width = cluster_types.iter().map(|t| t.encoded_width()).sum();
        Ok(Self {
            hash_cols,
            cluster_cols,
            hash_types,
            cluster_types,
            hash_width,
            cluster_width,
            reversed,
            shard_bits: 0,
            shards: vec![None],
            len: 0,
        })
    }

    /// Whether cluster ordering is reversed.
    pub fn reversed(&self) -> bool {
        self.reversed
    }

    /// Resolved hash-column indices.
    pub fn hash_columns(&self) -> &[usize] {
        &self.hash_cols
    }

    /// Resolved cluster-column indices.
    pub fn cluster_columns(&self) -> &[usize] {
        &self.cluster_cols
    }

    /// Number of indexed rows.
    pub fn len(&self) -> usize {
        self.len
    }

    /// True when no rows are indexed.
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Removes all entries.
    pub fn clear(&mut self) {
        self.shard_bits = 0;
        self.shards = vec![None];
        self.len = 0;
    }

    /// Pre-grows the shard table for `additional` more entries so bulk
    /// preloads avoid repeated rehash cascades.
    pub fn reserve(&mut self, additional: usize) {
        if self.hash_width == 0 {
            return;
        }
        let target = shard_bits_for(
            self.len.saturating_add(additional),
            CLUSTER_ENTRIES_PER_SHARD,
        );
        if target > self.shard_bits {
            self.rehash(target);
        }
    }

    #[inline]
    fn shard_index_prefix(&self, prefix: &[u8]) -> usize {
        if self.hash_width == 0 {
            return 0;
        }
        let mask = (1usize << self.shard_bits) - 1;
        (mix_hash(prefix) as usize) & mask
    }

    #[inline]
    fn shard_index_key(&self, key: &[u8]) -> usize {
        let prefix_len = self.hash_width.min(key.len());
        self.shard_index_prefix(&key[..prefix_len])
    }

    fn ensure_shard(&mut self, idx: usize) -> &mut ClusterShard {
        let width = self.hash_width + self.cluster_width;
        let slot = self.shards[idx].get_or_insert_with(|| Arc::new(ClusterShard::new(width)));
        Arc::make_mut(slot)
    }

    fn maybe_grow(&mut self) {
        if self.hash_width == 0 {
            return;
        }
        let needed_shards = (self.len + 1).div_ceil(CLUSTER_ENTRIES_PER_SHARD);
        if needed_shards > (1usize << self.shard_bits) {
            self.rehash(shard_bits_for(self.len + 1, CLUSTER_ENTRIES_PER_SHARD));
        }
    }

    fn rehash(&mut self, new_bits: u32) {
        let new_len = 1usize << new_bits;
        let mask = new_len - 1;
        let hash_width = self.hash_width;
        let key_width = self.hash_width + self.cluster_width;
        let mut new_shards: Vec<Option<Arc<ClusterShard>>> = vec![None; new_len];
        let old = std::mem::take(&mut self.shards);
        self.shard_bits = new_bits;
        for shard in old.into_iter().flatten() {
            let shard = Arc::try_unwrap(shard).unwrap_or_else(|arc| (*arc).clone());
            for chunk in shard.chunks {
                let chunk = Arc::try_unwrap(chunk).unwrap_or_else(|arc| (*arc).clone());
                for i in 0..chunk.rows.len() {
                    let key = chunk.key_at(i);
                    let row = chunk.rows[i];
                    let idx = (mix_hash(&key[..hash_width]) as usize) & mask;
                    match &mut new_shards[idx] {
                        None => {
                            let mut s = ClusterShard::new(key_width);
                            s.insert(key, row);
                            new_shards[idx] = Some(Arc::new(s));
                        }
                        Some(existing) => {
                            Arc::make_mut(existing).insert(key, row);
                        }
                    }
                }
            }
        }
        self.shards = new_shards;
    }

    fn validate_part(values: &[Value], types: &[ColumnType]) -> Result<(), IndexError> {
        if values.len() != types.len() {
            return Err(IndexError::KeyWidthMismatch {
                expected: types.len(),
                got: values.len(),
            });
        }
        for (col, (value, expected)) in values.iter().zip(types).enumerate() {
            if value.ty() != *expected {
                return Err(IndexError::KeyTypeMismatch {
                    col,
                    expected: *expected,
                    got: value.ty(),
                });
            }
        }
        Ok(())
    }

    fn encode_hash(&self, hash_key: &[Value]) -> Result<Vec<u8>, IndexError> {
        Self::validate_part(hash_key, &self.hash_types)?;
        let mut out = Vec::with_capacity(self.hash_width);
        for v in hash_key {
            v.encode_sortable(&mut out);
        }
        Ok(out)
    }

    fn encode_cluster(&self, cluster_key: &[Value]) -> Result<Vec<u8>, IndexError> {
        Self::validate_part(cluster_key, &self.cluster_types)?;
        let mut out = Vec::with_capacity(self.cluster_width);
        if self.reversed {
            for v in cluster_key {
                v.encode_sortable_reversed(&mut out);
            }
        } else {
            for v in cluster_key {
                v.encode_sortable(&mut out);
            }
        }
        Ok(out)
    }

    fn encode_cluster_bound(&self, bound: Bound<&[Value]>) -> Result<Bound<Vec<u8>>, IndexError> {
        match bound {
            Bound::Unbounded => Ok(Bound::Unbounded),
            Bound::Included(v) => Ok(Bound::Included(self.encode_cluster(v)?)),
            Bound::Excluded(v) => Ok(Bound::Excluded(self.encode_cluster(v)?)),
        }
    }

    fn encode_row_key(&self, row_values: &[Value]) -> Result<Vec<u8>, IndexError> {
        let mut out = vec![0u8; self.hash_width + self.cluster_width];
        self.encode_row_key_to(row_values, &mut out)?;
        Ok(out)
    }

    /// Writes the encoded row key into `out` (exact key width) without
    /// allocating.
    fn encode_row_key_to(&self, row_values: &[Value], out: &mut [u8]) -> Result<(), IndexError> {
        fn write_one(value: Value, reversed: bool, out: &mut [u8]) {
            let key = value.sort_key();
            match value.ty().encoded_width() {
                1 => out[0] = key as u8,
                4 => out[..4].copy_from_slice(&(key as u32).to_be_bytes()),
                _ => out[..8].copy_from_slice(&key.to_be_bytes()),
            }
            if reversed {
                for b in out {
                    *b = !*b;
                }
            }
        }
        let mut pos = 0usize;
        for (col, (slot, expected)) in self
            .hash_cols
            .iter()
            .zip(self.hash_types.iter())
            .enumerate()
        {
            let value = row_values.get(*slot).copied().ok_or_else(|| {
                IndexError::Invariant(format!("row missing column {slot} for hash key"))
            })?;
            if value.ty() != *expected {
                return Err(IndexError::KeyTypeMismatch {
                    col,
                    expected: *expected,
                    got: value.ty(),
                });
            }
            let w = expected.encoded_width();
            write_one(value, false, &mut out[pos..pos + w]);
            pos += w;
        }
        for (col, (slot, expected)) in self
            .cluster_cols
            .iter()
            .zip(self.cluster_types.iter())
            .enumerate()
        {
            let value = row_values.get(*slot).copied().ok_or_else(|| {
                IndexError::Invariant(format!("row missing column {slot} for cluster key"))
            })?;
            if value.ty() != *expected {
                return Err(IndexError::KeyTypeMismatch {
                    col,
                    expected: *expected,
                    got: value.ty(),
                });
            }
            let w = expected.encoded_width();
            write_one(value, self.reversed, &mut out[pos..pos + w]);
            pos += w;
        }
        debug_assert_eq!(pos, out.len());
        Ok(())
    }

    /// Inserts `row_id` under `(hash_key, cluster_key)`.
    ///
    /// Returns `true` if the entry was newly added, `false` if the same row
    /// was already present under this key.
    pub fn insert(
        &mut self,
        hash_key: &[Value],
        cluster_key: &[Value],
        row_id: RowId,
    ) -> Result<bool, IndexError> {
        let mut key = self.encode_hash(hash_key)?;
        key.extend_from_slice(&self.encode_cluster(cluster_key)?);
        Ok(self.insert_encoded(&key, row_id))
    }

    fn insert_encoded(&mut self, key: &[u8], row_id: RowId) -> bool {
        self.maybe_grow();
        let idx = self.shard_index_key(key);
        let added = self.ensure_shard(idx).insert(key, row_id);
        if added {
            self.len += 1;
        }
        added
    }

    /// Inserts a row using values from a full row slice.
    pub fn insert_row(&mut self, row_id: RowId, row_values: &[Value]) -> Result<bool, IndexError> {
        let width = self.hash_width + self.cluster_width;
        if width <= 64 {
            let mut buf = [0u8; 64];
            self.encode_row_key_to(row_values, &mut buf[..width])?;
            Ok(self.insert_encoded(&buf[..width], row_id))
        } else {
            let key = self.encode_row_key(row_values)?;
            Ok(self.insert_encoded(&key, row_id))
        }
    }

    /// Removes `row_id` from `(hash_key, cluster_key)`; returns whether it
    /// existed.
    pub fn erase(
        &mut self,
        hash_key: &[Value],
        cluster_key: &[Value],
        row_id: RowId,
    ) -> Result<bool, IndexError> {
        let mut key = self.encode_hash(hash_key)?;
        key.extend_from_slice(&self.encode_cluster(cluster_key)?);
        Ok(self.erase_encoded(&key, row_id))
    }

    /// Removes a row using values from a full row slice.
    pub fn erase_row(&mut self, row_id: RowId, row_values: &[Value]) -> Result<bool, IndexError> {
        let key = self.encode_row_key(row_values)?;
        Ok(self.erase_encoded(&key, row_id))
    }

    fn erase_encoded(&mut self, key: &[u8], row_id: RowId) -> bool {
        let idx = self.shard_index_key(key);
        let Some(shard) = self.shards[idx].as_ref() else {
            return false;
        };
        if !shard.contains(key, row_id) {
            return false;
        }
        let (removed, empty) = {
            let shard = self.ensure_shard(idx);
            let removed = shard.remove(key, row_id);
            (removed, shard.len() == 0)
        };
        if empty {
            self.shards[idx] = None;
        }
        if removed {
            self.len -= 1;
        }
        removed
    }

    /// Iterates all rows sharing `hash_key` in cluster-key order (forward or
    /// reversed according to the index configuration).
    pub fn seek_group<'a>(
        &'a self,
        hash_key: &[Value],
    ) -> Result<impl Iterator<Item = RowId> + 'a, IndexError> {
        let prefix = self.encode_hash(hash_key)?;
        let idx = self.shard_index_prefix(&prefix);
        let shard = self.shards[idx].as_deref();
        let (chunks, start) = match shard {
            Some(s) => (s.chunks.as_slice(), s.lower_bound(&prefix, false)),
            None => (&[][..], (0, 0)),
        };
        Ok(ClusterIter::new(chunks, start, Some(prefix), None))
    }

    /// Number of rows in the group for `hash_key`.
    pub fn group_cardinality(&self, hash_key: &[Value]) -> Result<usize, IndexError> {
        Ok(self.seek_group(hash_key)?.count())
    }

    /// Range query inside one hash group. Bounds refer to full cluster-key
    /// values in logical (un-reversed) order; results are yielded in the
    /// index's configured cluster order.
    pub fn range<'a>(
        &'a self,
        hash_key: &[Value],
        lo: Bound<&[Value]>,
        hi: Bound<&[Value]>,
    ) -> Result<impl Iterator<Item = RowId> + 'a, IndexError> {
        let prefix = self.encode_hash(hash_key)?;
        let enc_lo = self.encode_cluster_bound(lo)?;
        let enc_hi = self.encode_cluster_bound(hi)?;
        let (lower, upper) = if self.reversed {
            (enc_hi, enc_lo)
        } else {
            (enc_lo, enc_hi)
        };
        let full = |b: Bound<Vec<u8>>| -> Bound<Vec<u8>> {
            match b {
                Bound::Unbounded => Bound::Unbounded,
                Bound::Included(v) => {
                    let mut k = prefix.clone();
                    k.extend_from_slice(&v);
                    Bound::Included(k)
                }
                Bound::Excluded(v) => {
                    let mut k = prefix.clone();
                    k.extend_from_slice(&v);
                    Bound::Excluded(k)
                }
            }
        };
        let full_lower = match lower {
            Bound::Unbounded => Bound::Included(prefix.clone()),
            other => full(other),
        };
        let full_upper = full(upper);
        let idx = self.shard_index_prefix(&prefix);
        let (chunks, start, upper_bound) = match self.shards[idx].as_deref() {
            Some(shard) => {
                let start = match &full_lower {
                    Bound::Included(k) => shard.lower_bound(k, false),
                    Bound::Excluded(k) => shard.lower_bound(k, true),
                    Bound::Unbounded => (0, 0),
                };
                let upper_bound = match full_upper {
                    Bound::Included(k) => Some((k, true)),
                    Bound::Excluded(k) => Some((k, false)),
                    Bound::Unbounded => None,
                };
                (shard.chunks.as_slice(), start, upper_bound)
            }
            None => (&[][..], (0, 0), None),
        };
        Ok(ClusterIter::new(chunks, start, Some(prefix), upper_bound))
    }

    /// Global ordered scan over all groups (hash key ascending, then cluster
    /// order, then `RowId`).
    ///
    /// Shards partition the key space by hash, so this collects entries and
    /// sorts them by encoded key to preserve the global order.
    pub fn scan_all(&self) -> impl Iterator<Item = RowId> + '_ {
        let mut pairs: Vec<(Vec<u8>, RowId)> = Vec::with_capacity(self.len);
        for shard in self.shards.iter().flatten() {
            for chunk in &shard.chunks {
                for i in 0..chunk.rows.len() {
                    pairs.push((chunk.key_at(i).to_vec(), chunk.rows[i]));
                }
            }
        }
        pairs.sort_unstable_by(|a, b| a.0.cmp(&b.0).then(a.1.cmp(&b.1)));
        pairs.into_iter().map(|(_, row)| row)
    }

    /// Rebuilds the index from the live rows of `store`.
    pub fn rebuild_from_store(&mut self, store: &RowStore) -> Result<(), IndexError> {
        self.clear();
        for row in store.iter_live() {
            let vals = store
                .get_row(row)
                .map_err(|e| IndexError::Invariant(e.to_string()))?;
            self.insert_row(row, &vals)?;
        }
        Ok(())
    }

    /// Verifies the index agrees with `store`: every live row appears exactly
    /// once under its current key and every entry points at a matching live
    /// row.
    pub fn check_invariants(&self, store: &RowStore) -> Result<(), String> {
        if self.len != store.live_count() {
            return Err(format!(
                "cluster index has {} entries but store has {} live rows",
                self.len,
                store.live_count()
            ));
        }
        let mut total = 0usize;
        let mut seen = std::collections::HashSet::new();
        for shard in self.shards.iter().flatten() {
            for chunk in &shard.chunks {
                for i in 0..chunk.rows.len() {
                    let row = chunk.rows[i];
                    let key = chunk.key_at(i);
                    total += 1;
                    if !store.is_alive(row) {
                        return Err(format!("cluster index entry points at dead row {row}"));
                    }
                    if !seen.insert(row) {
                        return Err(format!("row {row} appears in multiple cluster entries"));
                    }
                    let vals = store.get_row(row).map_err(|e| e.to_string())?;
                    let expected = self.encode_row_key(&vals).map_err(|e| e.to_string())?;
                    if expected.as_slice() != key {
                        return Err(format!("cluster index entry for row {row} has wrong key"));
                    }
                }
            }
        }
        if total != self.len {
            return Err(format!(
                "cluster index entry counter {} disagrees with stored entries {total}",
                self.len
            ));
        }
        for row in store.iter_live() {
            let vals = store.get_row(row).map_err(|e| e.to_string())?;
            let key = self.encode_row_key(&vals).map_err(|e| e.to_string())?;
            let idx = self.shard_index_key(&key);
            let found = self.shards[idx]
                .as_ref()
                .is_some_and(|shard| shard.contains(&key, row));
            if !found {
                return Err(format!("live row {row} missing from cluster index"));
            }
        }
        Ok(())
    }

    /// Approximate heap usage in bytes (sharing counted in full).
    pub fn memory_usage(&self) -> usize {
        let shards: usize = self
            .shards
            .iter()
            .filter_map(|s| s.as_ref())
            .map(|s| s.memory_usage())
            .sum();
        shards
            + self.shards.capacity() * std::mem::size_of::<Option<Arc<ClusterShard>>>()
            + std::mem::size_of::<Self>()
    }

    /// Logical and unique heap usage computed in one pass over shards.
    pub(crate) fn memory_usage_pair(&self) -> (usize, usize) {
        let meta = self.shards.capacity() * std::mem::size_of::<Option<Arc<ClusterShard>>>()
            + std::mem::size_of::<Self>();
        let mut logical = meta;
        let mut unique = meta;
        for shard in self.shards.iter().flatten() {
            let (l, u) = shard.memory_pair();
            logical += l;
            if Arc::strong_count(shard) == 1 {
                unique += u;
            }
        }
        (logical, unique)
    }

    /// Heap bytes exclusively owned by this index instance.
    pub fn unique_memory_usage(&self) -> usize {
        self.memory_usage_pair().1
    }

    /// Deep copy that unshares every shard and chunk.
    pub fn deep_clone(&self) -> Self {
        Self {
            hash_cols: self.hash_cols.clone(),
            cluster_cols: self.cluster_cols.clone(),
            hash_types: self.hash_types.clone(),
            cluster_types: self.cluster_types.clone(),
            hash_width: self.hash_width,
            cluster_width: self.cluster_width,
            reversed: self.reversed,
            shard_bits: self.shard_bits,
            shards: self
                .shards
                .iter()
                .map(|s| s.as_ref().map(|shard| Arc::new(shard.deep_clone())))
                .collect(),
            len: self.len,
        }
    }

    /// Writes the shard/chunk layout, flat encoded keys and row ids directly
    /// (no sorting or re-encoding on load).
    pub(crate) fn write_snapshot<W: Write>(
        &self,
        w: &mut BinWriter<W>,
    ) -> Result<(), SnapshotError> {
        w.u32(self.hash_cols.len() as u32)?;
        for &c in &self.hash_cols {
            w.u32(c as u32)?;
        }
        w.u32(self.cluster_cols.len() as u32)?;
        for &c in &self.cluster_cols {
            w.u32(c as u32)?;
        }
        w.u8(u8::from(self.reversed))?;
        w.u32(self.shard_bits)?;
        w.u64(self.len as u64)?;
        w.u32((self.hash_width + self.cluster_width) as u32)?;
        let shard_count = 1usize << self.shard_bits;
        w.u32(shard_count as u32)?;
        for shard in &self.shards {
            match shard {
                None => w.u8(0)?,
                Some(shard) => {
                    w.u8(1)?;
                    w.u32(shard.chunks.len() as u32)?;
                    for chunk in &shard.chunks {
                        w.u32(chunk.rows.len() as u32)?;
                        w.bytes(&chunk.keys)?;
                        for &row in &chunk.rows {
                            w.u32(row)?;
                        }
                    }
                }
            }
        }
        Ok(())
    }

    fn read_u32_list<R: Read>(
        r: &mut BinReader<R>,
        ctx: &str,
    ) -> Result<Vec<usize>, SnapshotError> {
        let n = r.u32(ctx)? as usize;
        if (n as u64).saturating_mul(4) > r.remaining() {
            return Err(SnapshotError::Corrupt(format!(
                "{ctx}: length {n} exceeds remaining snapshot bytes"
            )));
        }
        let mut out = Vec::with_capacity(n);
        for _ in 0..n {
            out.push(r.u32(ctx)? as usize);
        }
        Ok(out)
    }

    /// Reads a cluster index written by [`write_snapshot`](Self::write_snapshot),
    /// validating its declared columns/reversal against the schema and
    /// reconstructing shards/chunks directly.
    pub(crate) fn read_snapshot<R: Read>(
        r: &mut BinReader<R>,
        schema: &TableSchema,
        key: &ClusterKey,
        store: &RowStore,
    ) -> Result<Self, SnapshotError> {
        let ctx = format!("table '{}' cluster index", schema.name());
        let hash_cols = Self::read_u32_list(r, &ctx)?;
        let cluster_cols = Self::read_u32_list(r, &ctx)?;
        let reversed_byte = r.u8(&ctx)?;
        let reversed = match reversed_byte {
            0 => false,
            1 => true,
            other => {
                return Err(SnapshotError::Corrupt(format!(
                    "{ctx}: invalid reversed flag byte {other}"
                )))
            }
        };
        let shard_bits = r.u32(&ctx)?;
        let len_u64 = r.u64(&ctx)?;
        if len_u64 > u64::from(u32::MAX) {
            return Err(SnapshotError::Corrupt(format!(
                "{ctx}: entry count {len_u64} exceeds row-id space"
            )));
        }
        let len = len_u64 as usize;
        let key_width = r.u32(&ctx)? as usize;
        let shard_count = r.u32(&ctx)? as usize;

        let expected_hash = schema
            .resolve_columns(&key.hash_columns, "cluster key")
            .map_err(|e| SnapshotError::Schema(e.to_string()))?;
        let expected_cluster = schema
            .resolve_columns(&key.cluster_columns, "cluster key")
            .map_err(|e| SnapshotError::Schema(e.to_string()))?;
        if hash_cols != expected_hash
            || cluster_cols != expected_cluster
            || reversed != key.reversed
        {
            return Err(SnapshotError::Schema(format!(
                "{ctx}: stored cluster key metadata does not match schema declaration"
            )));
        }
        let mut idx = Self::from_indices(schema, hash_cols, cluster_cols, reversed)
            .map_err(|e| SnapshotError::Schema(e.to_string()))?;
        let expected_width = idx.hash_width + idx.cluster_width;
        if key_width != expected_width {
            return Err(SnapshotError::Schema(format!(
                "{ctx}: stored key width {key_width} does not match schema width {expected_width}"
            )));
        }
        if len != store.live_count() {
            return Err(SnapshotError::Corrupt(format!(
                "{ctx}: has {len} entries but store has {} live rows",
                store.live_count()
            )));
        }
        if idx.hash_width == 0 && shard_bits != 0 {
            return Err(SnapshotError::Corrupt(format!(
                "{ctx}: index without hash columns has nonzero shard bits {shard_bits}"
            )));
        }
        if shard_bits > 24
            || shard_count != 1usize << shard_bits
            || shard_count as u64 > r.remaining()
            || shard_count > (len.max(1).next_power_of_two().saturating_mul(2)).max(64)
        {
            return Err(SnapshotError::Corrupt(format!(
                "{ctx}: invalid shard layout shard_bits={shard_bits} shard_count={shard_count}"
            )));
        }
        let mask = shard_count - 1;
        let mut shards: Vec<Option<Arc<ClusterShard>>> = Vec::with_capacity(shard_count);
        let mut total = 0usize;
        for shard_idx in 0..shard_count {
            match r.u8(&ctx)? {
                0 => shards.push(None),
                1 => {
                    let chunk_count = r.u32(&ctx)? as usize;
                    let min_chunk_bytes = expected_width.saturating_add(4) as u64;
                    if (chunk_count as u64).saturating_mul(min_chunk_bytes) > r.remaining() {
                        return Err(SnapshotError::Corrupt(format!(
                            "{ctx}: shard {shard_idx} chunk count {chunk_count} exceeds remaining snapshot bytes"
                        )));
                    }
                    let mut shard = ClusterShard::new(expected_width);
                    for _ in 0..chunk_count {
                        let chunk_len = r.u32(&ctx)? as usize;
                        if chunk_len == 0 || chunk_len > 1024 {
                            return Err(SnapshotError::Corrupt(format!(
                                "{ctx}: invalid cluster chunk length {chunk_len}"
                            )));
                        }
                        let key_bytes_len =
                            chunk_len.checked_mul(expected_width).ok_or_else(|| {
                                SnapshotError::Corrupt(format!(
                                    "{ctx}: cluster chunk size overflow"
                                ))
                            })?;
                        let row_bytes = chunk_len.checked_mul(4).ok_or_else(|| {
                            SnapshotError::Corrupt(format!("{ctx}: cluster chunk size overflow"))
                        })?;
                        if (key_bytes_len + row_bytes) as u64 > r.remaining() {
                            return Err(SnapshotError::Corrupt(format!(
                                "{ctx}: cluster chunk exceeds remaining snapshot bytes"
                            )));
                        }
                        let keys = r.bytes(key_bytes_len, &ctx)?;
                        if idx.hash_width > 0 {
                            let expected_shard =
                                (mix_hash(&keys[..idx.hash_width]) as usize) & mask;
                            if expected_shard != shard_idx {
                                return Err(SnapshotError::Corrupt(format!(
                                    "{ctx}: cluster entry stored in shard {shard_idx}, expected shard {expected_shard}"
                                )));
                            }
                        }
                        let mut rows = Vec::with_capacity(chunk_len);
                        for _ in 0..chunk_len {
                            let row = r.u32(&ctx)?;
                            if row as usize >= store.row_count() || !store.is_alive(row) {
                                return Err(SnapshotError::Corrupt(format!(
                                    "{ctx}: cluster index entry points at non-live row {row}"
                                )));
                            }
                            rows.push(row);
                        }
                        shard.len += chunk_len;
                        shard.chunks.push(Arc::new(ClusterChunk {
                            keys,
                            rows,
                            key_width: expected_width,
                        }));
                    }
                    shard.refresh_memory();
                    total += shard.len;
                    shards.push(Some(Arc::new(shard)));
                }
                other => {
                    return Err(SnapshotError::Corrupt(format!(
                        "{ctx}: invalid shard presence byte {other}"
                    )))
                }
            }
        }
        if total != len {
            return Err(SnapshotError::Corrupt(format!(
                "{ctx}: shard entries {total} disagree with entry count {len}"
            )));
        }
        idx.shard_bits = shard_bits;
        idx.shards = shards;
        idx.len = len;
        Ok(idx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::{ClusterKey, ColumnType, TableSchema};
    use crate::store::RowStore;
    use crate::value::Value;
    use proptest::prelude::*;
    use std::ops::Bound;
    use std::sync::Arc;

    fn schema() -> TableSchema {
        TableSchema::builder("t")
            .columns([
                ("h", ColumnType::U32),
                ("h2", ColumnType::U32),
                ("c1", ColumnType::U32),
                ("c2", ColumnType::I64),
                ("v", ColumnType::U64),
            ])
            .primary_key(["v"])
            .cluster_key(ClusterKey::new(["h"], ["c1", "c2"], false))
            .cluster_key(ClusterKey::new(["h"], ["c1", "c2"], true))
            .build()
            .unwrap()
    }

    fn h(x: u32) -> [Value; 1] {
        [Value::U32(x)]
    }

    fn c(a: u32, b: i64) -> [Value; 2] {
        [Value::U32(a), Value::I64(b)]
    }

    #[test]
    fn seek_group_forward_and_reversed_with_duplicates() {
        let s = schema();
        let mut fwd = ClusterIndex::new(&s, &s.cluster_keys()[0]).unwrap();
        let mut rev = ClusterIndex::new(&s, &s.cluster_keys()[1]).unwrap();
        if fwd.reversed() || !rev.reversed() {
            // sanity check constructor
            assert!(!fwd.reversed());
            assert!(rev.reversed());
        }
        let rows: Vec<(u32, u32, i64, RowId)> = vec![
            (1, 5, 2, 0),
            (1, 5, 1, 1),
            (1, 5, 2, 2), // duplicate cluster key, higher row id
            (1, 2, 9, 3),
            (2, 7, 0, 4),
            (1, 4, 1, 5),
        ];
        for &(hh, a, b, r) in &rows {
            fwd.insert(&h(hh), &c(a, b), r).unwrap();
            rev.insert(&h(hh), &c(a, b), r).unwrap();
        }
        assert_eq!(fwd.len(), 6);
        assert_eq!(
            fwd.seek_group(&h(1)).unwrap().collect::<Vec<_>>(),
            vec![3, 5, 1, 0, 2]
        );
        assert_eq!(
            rev.seek_group(&h(1)).unwrap().collect::<Vec<_>>(),
            vec![0, 2, 1, 5, 3]
        );
        assert_eq!(fwd.seek_group(&h(2)).unwrap().collect::<Vec<_>>(), vec![4]);
        assert_eq!(fwd.seek_group(&h(99)).unwrap().count(), 0);
        assert_eq!(fwd.scan_all().collect::<Vec<_>>(), vec![3, 5, 1, 0, 2, 4]);
        assert_eq!(rev.scan_all().collect::<Vec<_>>(), vec![0, 2, 1, 5, 3, 4]);
        fwd.erase(&h(1), &c(5, 2), 0).unwrap();
        assert_eq!(
            fwd.seek_group(&h(1)).unwrap().collect::<Vec<_>>(),
            vec![3, 5, 1, 2]
        );
        assert!(!fwd.erase(&h(1), &c(5, 2), 0).unwrap());
    }

    #[test]
    fn range_bounds_forward() {
        let s = schema();
        let mut idx = ClusterIndex::new(&s, &s.cluster_keys()[0]).unwrap();
        for (r, (a, b)) in [(0, (1, 1)), (1, (2, 1)), (2, (2, 2)), (3, (3, 1))] {
            idx.insert(&h(1), &c(a, b), r).unwrap();
        }
        idx.insert(&h(2), &c(0, 0), 9).unwrap();
        let collect = |lo: Bound<&[Value]>, hi: Bound<&[Value]>| -> Vec<RowId> {
            idx.range(&h(1), lo, hi).unwrap().collect()
        };
        let lo = c(2, 1);
        let hi = c(2, 2);
        let zero = c(0, 0);
        // inclusive both
        assert_eq!(
            collect(Bound::Included(&lo), Bound::Included(&hi)),
            vec![1, 2]
        );
        // exclusive lower / inclusive upper
        assert_eq!(collect(Bound::Excluded(&lo), Bound::Included(&hi)), vec![2]);
        // inclusive lower / exclusive upper
        assert_eq!(collect(Bound::Included(&lo), Bound::Excluded(&hi)), vec![1]);
        // unbounded both
        assert_eq!(
            collect(Bound::Unbounded, Bound::Unbounded),
            vec![0, 1, 2, 3]
        );
        // unbounded lower, exclusive upper
        assert_eq!(
            collect(Bound::Unbounded, Bound::Excluded(&zero)),
            Vec::<RowId>::new()
        );
        // empty range where lo > hi
        assert_eq!(
            collect(Bound::Included(&hi), Bound::Included(&lo)),
            Vec::<RowId>::new()
        );
        // missing group
        assert_eq!(
            idx.range(&h(7), Bound::Unbounded, Bound::Unbounded)
                .unwrap()
                .count(),
            0
        );
        // group isolation for hash 2
        assert_eq!(
            idx.range(&h(2), Bound::Unbounded, Bound::Unbounded)
                .unwrap()
                .collect::<Vec<_>>(),
            vec![9]
        );
    }

    #[test]
    fn range_bounds_reversed() {
        let s = schema();
        let mut idx = ClusterIndex::new(&s, &s.cluster_keys()[1]).unwrap();
        // logical cluster keys ascending: (1,1)=r0, (2,1)=r1, (2,2)=r2, (3,1)=r3
        for (r, (a, b)) in [(0, (1, 1)), (1, (2, 1)), (2, (2, 2)), (3, (3, 1))] {
            idx.insert(&h(1), &c(a, b), r).unwrap();
        }
        // reversed iteration order: r3, r2, r1, r0
        assert_eq!(
            idx.seek_group(&h(1)).unwrap().collect::<Vec<_>>(),
            vec![3, 2, 1, 0]
        );
        let lo = c(2, 1);
        let hi = c(3, 1);
        // logical range [lo, hi] contains r1,r2,r3; returned in reversed order
        assert_eq!(
            idx.range(&h(1), Bound::Included(&lo), Bound::Included(&hi))
                .unwrap()
                .collect::<Vec<_>>(),
            vec![3, 2, 1]
        );
        // exclusive bounds
        assert_eq!(
            idx.range(&h(1), Bound::Excluded(&lo), Bound::Included(&hi))
                .unwrap()
                .collect::<Vec<_>>(),
            vec![3, 2]
        );
        assert_eq!(
            idx.range(&h(1), Bound::Included(&lo), Bound::Excluded(&hi))
                .unwrap()
                .collect::<Vec<_>>(),
            vec![2, 1]
        );
        // unbounded
        assert_eq!(
            idx.range(&h(1), Bound::Unbounded, Bound::Unbounded)
                .unwrap()
                .collect::<Vec<_>>(),
            vec![3, 2, 1, 0]
        );
        // empty logical range
        assert_eq!(
            idx.range(&h(1), Bound::Included(&hi), Bound::Included(&lo))
                .unwrap()
                .count(),
            0
        );
    }

    #[test]
    fn composite_hash_and_hash_only_and_cluster_only() {
        let s = schema();
        let mut idx = ClusterIndex::from_indices(&s, vec![0, 1], vec![2], false).unwrap();
        idx.insert(&[Value::U32(1), Value::U32(2)], &[Value::U32(9)], 0)
            .unwrap();
        idx.insert(&[Value::U32(1), Value::U32(2)], &[Value::U32(1)], 1)
            .unwrap();
        idx.insert(&[Value::U32(1), Value::U32(3)], &[Value::U32(5)], 2)
            .unwrap();
        assert_eq!(
            idx.seek_group(&[Value::U32(1), Value::U32(2)])
                .unwrap()
                .collect::<Vec<_>>(),
            vec![1, 0]
        );
        assert_eq!(idx.scan_all().collect::<Vec<_>>(), vec![1, 0, 2]);

        // cluster-only: empty hash, ordered by cluster globally
        let mut g = ClusterIndex::from_indices(&s, vec![], vec![2, 3], false).unwrap();
        g.insert(&[], &c(2, 0), 0).unwrap();
        g.insert(&[], &c(1, 0), 1).unwrap();
        g.insert(&[], &c(2, 0), 2).unwrap();
        assert_eq!(
            g.seek_group(&[]).unwrap().collect::<Vec<_>>(),
            vec![1, 0, 2]
        );

        // hash-only: empty cluster columns, deterministic rowid order inside group
        let mut honly = ClusterIndex::from_indices(&s, vec![0], vec![], false).unwrap();
        assert!(honly.insert(&h(1), &[], 5).unwrap());
        assert!(honly.insert(&h(1), &[], 2).unwrap());
        assert!(!honly.insert(&h(1), &[], 2).unwrap());
        assert_eq!(
            honly.seek_group(&h(1)).unwrap().collect::<Vec<_>>(),
            vec![2, 5]
        );
    }

    #[test]
    fn key_validation_errors() {
        let s = schema();
        let mut idx = ClusterIndex::new(&s, &s.cluster_keys()[0]).unwrap();
        assert!(matches!(
            idx.insert(&[], &c(1, 1), 0),
            Err(IndexError::KeyWidthMismatch {
                expected: 1,
                got: 0
            })
        ));
        assert!(matches!(
            idx.insert(&[Value::U64(1)], &c(1, 1), 0),
            Err(IndexError::KeyTypeMismatch { col: 0, .. })
        ));
        assert!(matches!(
            idx.insert(&h(1), &[Value::U32(1)], 0),
            Err(IndexError::KeyWidthMismatch {
                expected: 2,
                got: 1
            })
        ));
        assert!(matches!(
            idx.seek_group(&[Value::U64(1)]),
            Err(IndexError::KeyTypeMismatch { col: 0, .. })
        ));
        assert_eq!(idx.len(), 0);
    }

    #[test]
    fn rebuild_from_store_and_invariants_catch_corruption() {
        let s = Arc::new(schema());
        let mut store = RowStore::new(Arc::clone(&s));
        let mut idx = ClusterIndex::new(&s, &s.cluster_keys()[0]).unwrap();
        for i in 0..30u32 {
            let vals = vec![
                Value::U32(i % 3),
                Value::U32(i % 5),
                Value::U32((i * 7) % 11),
                Value::I64((i as i64) % 4),
                Value::U64(i as u64),
            ];
            let row = store.insert_row(&vals).unwrap();
            idx.insert_row(row, &vals).unwrap();
        }
        store.delete_row(5).unwrap();
        let vals5 = vec![
            Value::U32(5 % 3),
            Value::U32(5 % 5),
            Value::U32((5 * 7) % 11),
            Value::I64(5 % 4),
            Value::U64(5),
        ];
        // remove row 5 via row values
        idx.erase_row(5, &vals5).unwrap();
        idx.check_invariants(&store).unwrap();
        let mut rebuilt = ClusterIndex::new(&s, &s.cluster_keys()[0]).unwrap();
        rebuilt.rebuild_from_store(&store).unwrap();
        assert_eq!(
            rebuilt.scan_all().collect::<Vec<_>>(),
            idx.scan_all().collect::<Vec<_>>()
        );
        rebuilt.check_invariants(&store).unwrap();
        // corruption: remove a live row's entry
        let victim = store.iter_live().next().unwrap();
        let vals = store.get_row(victim).unwrap();
        rebuilt.erase_row(victim, &vals).unwrap();
        assert!(rebuilt.check_invariants(&store).is_err());
    }

    proptest! {
        #![proptest_config(ProptestConfig { cases: crate::proptest_cases(), ..ProptestConfig::default() })]
        #[test]
        fn differential_vs_btreemap_oracle(
            rows in prop::collection::vec((0u32..4, 0u32..4, 0i64..4), 0..30),
            query_hash in 0u32..5,
            lo_in in 0u32..4,
            lo_c in 0i64..4,
            hi_in in 0u32..4,
            hi_c in 0i64..4,
            lo_kind in 0u8..3,
            hi_kind in 0u8..3,
            reversed in any::<bool>(),
        ) {
            let s = schema();
            let spec = if reversed { &s.cluster_keys()[1] } else { &s.cluster_keys()[0] };
            let mut idx = ClusterIndex::new(&s, spec).unwrap();
            // rowid is insertion index; duplicate cluster keys allowed
            let mut entries: Vec<(u32, u32, i64, RowId)> = Vec::new();
            for (r, (hh, a, b)) in rows.into_iter().enumerate() {
                let r = r as RowId;
                idx.insert(&h(hh), &c(a, b), r).unwrap();
                entries.push((hh, a, b, r));
            }
            let mut sorted = entries.clone();
            sorted.sort_by(|x, y| {
                x.0.cmp(&y.0)
                    .then_with(|| {
                        let ord = (x.1, x.2).cmp(&(y.1, y.2));
                        if reversed { ord.reverse() } else { ord }
                    })
                    .then(x.3.cmp(&y.3))
            });
            // seek_group
            let expected: Vec<RowId> = sorted.iter().filter(|e| e.0 == query_hash).map(|e| e.3).collect();
            let got: Vec<RowId> = idx.seek_group(&h(query_hash)).unwrap().collect();
            prop_assert_eq!(got, expected.clone());
            // scan_all
            let got_all: Vec<RowId> = idx.scan_all().collect();
            prop_assert_eq!(got_all, sorted.iter().map(|e| e.3).collect::<Vec<_>>());
            // range
            let lo = c(lo_in, lo_c);
            let hi = c(hi_in, hi_c);
            let lo_bound = match lo_kind { 0 => Bound::Unbounded, 1 => Bound::Included(&lo[..]), _ => Bound::Excluded(&lo[..]) };
            let hi_bound = match hi_kind { 0 => Bound::Unbounded, 1 => Bound::Included(&hi[..]), _ => Bound::Excluded(&hi[..]) };
            let got_range: Vec<RowId> = idx.range(&h(query_hash), lo_bound, hi_bound).unwrap().collect();
            let in_lo = |e: &(u32,u32,i64,RowId)| match lo_bound {
                Bound::Included(_) => (e.1, e.2) >= (lo_in, lo_c),
                Bound::Excluded(_) => (e.1, e.2) > (lo_in, lo_c),
                Bound::Unbounded => true,
            };
            let in_hi = |e: &(u32,u32,i64,RowId)| match hi_bound {
                Bound::Included(_) => (e.1, e.2) <= (hi_in, hi_c),
                Bound::Excluded(_) => (e.1, e.2) < (hi_in, hi_c),
                Bound::Unbounded => true,
            };
            let expected_range: Vec<RowId> = sorted.iter().filter(|e| e.0 == query_hash && in_lo(e) && in_hi(e)).map(|e| e.3).collect();
            prop_assert_eq!(got_range, expected_range);
            // erase a deterministic subset (every 3rd row) and verify again
            for e in entries.iter().step_by(3) {
                prop_assert!(idx.erase(&h(e.0), &c(e.1, e.2), e.3).unwrap());
            }
            let remaining: Vec<RowId> = sorted.iter().filter(|e| e.3 % 3 != 0).map(|e| e.3).collect();
            prop_assert_eq!(idx.scan_all().collect::<Vec<_>>(), remaining);
        }
    }

    #[test]
    fn snapshot_round_trip_restores_chunk_memory_accounting() {
        use crate::snapshot::codec::{BinReader, BinWriter};
        let s = schema();
        let key = &s.cluster_keys()[0];
        let store_schema = Arc::new(s.clone());
        let mut store = RowStore::new(Arc::clone(&store_schema));
        let mut idx = ClusterIndex::new(&s, key).unwrap();
        for i in 0..90u32 {
            let vals = vec![
                Value::U32(i % 5),
                Value::U32(i % 3),
                Value::U32((i * 7) % 11),
                Value::I64(i as i64 - 30),
                Value::U64(i as u64),
            ];
            let row = store.insert_row(&vals).unwrap();
            idx.insert_row(row, &vals).unwrap();
        }
        let mut bytes = Vec::new();
        {
            let mut w = BinWriter::new(&mut bytes);
            idx.write_snapshot(&mut w).unwrap();
        }
        let mut r = BinReader::new(&bytes[..], bytes.len() as u64);
        let mut loaded = ClusterIndex::read_snapshot(&mut r, &s, key, &store).unwrap();
        fn recompute(idx: &ClusterIndex) -> usize {
            let shards: usize = idx
                .shards
                .iter()
                .flatten()
                .map(|shard| {
                    shard.chunks.iter().map(|c| c.memory_usage()).sum::<usize>()
                        + shard.chunks.capacity() * std::mem::size_of::<Arc<ClusterChunk>>()
                })
                .sum();
            shards
                + idx.shards.capacity() * std::mem::size_of::<Option<Arc<ClusterShard>>>()
                + std::mem::size_of::<ClusterIndex>()
        }
        assert_eq!(loaded.len(), 90);
        assert_eq!(loaded.memory_usage(), recompute(&loaded));
        assert_eq!(
            loaded.scan_all().collect::<Vec<_>>(),
            idx.scan_all().collect::<Vec<_>>()
        );
        // Mutating the restored index keeps cached accounting in sync.
        let first = store.get_row(0).unwrap();
        loaded.erase_row(0, &first).unwrap();
        assert_eq!(loaded.memory_usage(), recompute(&loaded));
        assert_eq!(loaded.len(), 89);

        // Wrong declared reversal is rejected as a schema mismatch.
        let mut wrong = key.clone();
        wrong.reversed = !wrong.reversed;
        let mut r = BinReader::new(&bytes[..], bytes.len() as u64);
        assert!(matches!(
            ClusterIndex::read_snapshot(&mut r, &s, &wrong, &store),
            Err(SnapshotError::Schema(_))
        ));
    }

    #[test]
    fn cluster_shard_cached_memory_matches_chunks() {
        fn recompute(shard: &ClusterShard) -> usize {
            shard.chunks.iter().map(|c| c.memory_usage()).sum::<usize>()
                + shard.chunks.capacity() * std::mem::size_of::<Arc<ClusterChunk>>()
        }
        let mut shard = ClusterShard::new(12);
        assert_eq!(shard.memory_usage(), recompute(&shard));
        for i in 0..200u32 {
            let mut key = [0u8; 12];
            key[0..4].copy_from_slice(&(i % 7).to_be_bytes());
            key[4..12].copy_from_slice(&(i as u64).to_be_bytes());
            assert!(shard.insert(&key, i));
            assert_eq!(shard.memory_usage(), recompute(&shard));
        }
        for i in (0..200u32).step_by(3) {
            let mut key = [0u8; 12];
            key[0..4].copy_from_slice(&(i % 7).to_be_bytes());
            key[4..12].copy_from_slice(&(i as u64).to_be_bytes());
            assert!(shard.remove(&key, i));
            assert_eq!(shard.memory_usage(), recompute(&shard));
        }
        let cloned = shard.clone();
        assert_eq!(cloned.memory_usage(), recompute(&cloned));
        let deep = shard.deep_clone();
        assert_eq!(deep.memory_usage(), recompute(&deep));
    }
}
