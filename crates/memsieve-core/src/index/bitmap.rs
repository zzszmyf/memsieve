//! Roaring bitmap index for indexed columns.
//!
//! Each distinct value maps to a copy-on-write [`Posting`]: an immutable
//! `RoaringBitmap` base plus a small added/removed delta (materialized lazily
//! on the first query that needs the full bitmap). Equality and `IN` lookups
//! hit the posting map directly; range queries and range cardinality estimates
//! union/sum the matching distinct values' postings. The `dirty` flag preserves
//! the legacy rebuild contract (`rebuild_sorted` clears it); posting lists are
//! always accurate.

use super::IndexError;
use crate::schema::ColumnType;
use crate::snapshot::codec::{self, BinReader, BinWriter};
use crate::snapshot::SnapshotError;
use crate::store::RowStore;
use crate::value::{RowId, Value};
use hashbrown::HashMap;
use roaring::RoaringBitmap;
use std::io::{Read, Write};
use std::ops::Bound;
use std::sync::{Arc, OnceLock};

/// Copy-on-write posting list with an optional small delta.
///
/// Untouched postings share their `Arc<RoaringBitmap>` base across snapshots.
/// When a shared posting is modified, only a tiny `added`/`removed` delta is
/// recorded (no full posting clone); the merged bitmap is materialized lazily
/// the first time a query needs a `&RoaringBitmap`. Deltas are compacted into
/// a fresh base when they grow large.
#[derive(Debug)]
enum Posting {
    Base(Arc<RoaringBitmap>),
    Delta(DeltaPosting),
}

#[derive(Debug)]
struct DeltaPosting {
    base: Arc<RoaringBitmap>,
    added: RoaringBitmap,
    removed: RoaringBitmap,
    materialized: OnceLock<RoaringBitmap>,
}

impl Clone for Posting {
    fn clone(&self) -> Self {
        match self {
            Posting::Base(base) => Posting::Base(Arc::clone(base)),
            Posting::Delta(delta) => Posting::Delta(DeltaPosting {
                base: Arc::clone(&delta.base),
                added: delta.added.clone(),
                removed: delta.removed.clone(),
                materialized: OnceLock::new(),
            }),
        }
    }
}

impl Posting {
    fn from_base(base: RoaringBitmap) -> Self {
        Posting::Base(Arc::new(base))
    }

    fn len(&self) -> usize {
        match self {
            Posting::Base(base) => base.len() as usize,
            Posting::Delta(delta) => {
                delta.base.len() as usize - delta.removed.len() as usize
                    + delta.added.len() as usize
            }
        }
    }

    fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Returns the effective posting list, materializing a delta on first use.
    fn effective(&self) -> &RoaringBitmap {
        match self {
            Posting::Base(base) => base.as_ref(),
            Posting::Delta(delta) => delta.materialized.get_or_init(|| {
                let mut bm = (*delta.base).clone();
                if !delta.removed.is_empty() {
                    bm -= &delta.removed;
                }
                if !delta.added.is_empty() {
                    bm |= &delta.added;
                }
                bm
            }),
        }
    }

    fn convert_to_delta(&mut self) -> Option<&mut DeltaPosting> {
        match self {
            Posting::Delta(delta) => Some(delta),
            Posting::Base(base) => {
                if Arc::get_mut(base).is_some() {
                    return None;
                }
                let base_arc = Arc::clone(base);
                *self = Posting::Delta(DeltaPosting {
                    base: base_arc,
                    added: RoaringBitmap::new(),
                    removed: RoaringBitmap::new(),
                    materialized: OnceLock::new(),
                });
                match self {
                    Posting::Delta(delta) => Some(delta),
                    Posting::Base(_) => unreachable!(),
                }
            }
        }
    }

    fn insert(&mut self, row: RowId) -> bool {
        let added = match self {
            Posting::Base(base) => {
                if let Some(bm) = Arc::get_mut(base) {
                    bm.insert(row)
                } else {
                    let already_in_base = base.contains(row);
                    let delta = self.convert_to_delta().expect("converted to delta");
                    if already_in_base {
                        delta.removed.remove(row)
                    } else {
                        delta.added.insert(row)
                    }
                }
            }
            Posting::Delta(delta) => {
                if delta.base.contains(row) {
                    delta.removed.remove(row)
                } else {
                    delta.added.insert(row)
                }
            }
        };
        if let Posting::Delta(delta) = self {
            delta.materialized = OnceLock::new();
        }
        self.compact_if_needed();
        added
    }

    fn remove(&mut self, row: RowId) -> bool {
        let removed = match self {
            Posting::Base(base) => {
                if let Some(bm) = Arc::get_mut(base) {
                    bm.remove(row)
                } else {
                    if !base.contains(row) {
                        false
                    } else {
                        let delta = self.convert_to_delta().expect("converted to delta");
                        delta.removed.insert(row)
                    }
                }
            }
            Posting::Delta(delta) => {
                if delta.added.remove(row) {
                    true
                } else if delta.base.contains(row) {
                    delta.removed.insert(row)
                } else {
                    false
                }
            }
        };
        if let Posting::Delta(delta) = self {
            delta.materialized = OnceLock::new();
        }
        self.compact_if_needed();
        removed
    }

    fn compact_if_needed(&mut self) {
        let Posting::Delta(delta) = self else {
            return;
        };
        let delta_len = delta.added.len() + delta.removed.len();
        if delta_len == 0 {
            let base = match self {
                Posting::Delta(d) => Arc::clone(&d.base),
                Posting::Base(_) => unreachable!(),
            };
            *self = Posting::Base(base);
            return;
        }
        if delta_len > 4096 || delta_len * 2 > delta.base.len() {
            let mut bm = (*delta.base).clone();
            if !delta.removed.is_empty() {
                bm -= &delta.removed;
            }
            if !delta.added.is_empty() {
                bm |= &delta.added;
            }
            *self = Posting::Base(Arc::new(bm));
        }
    }

    fn memory_pair(&self) -> (usize, usize) {
        match self {
            Posting::Base(base) => {
                let bytes = base.serialized_size() + 16;
                let unique = if Arc::strong_count(base) == 1 {
                    bytes
                } else {
                    0
                };
                (bytes, unique)
            }
            Posting::Delta(delta) => {
                let base_bytes = delta.base.serialized_size() + 16;
                let added = delta.added.serialized_size();
                let removed = delta.removed.serialized_size();
                let logical = base_bytes + added + removed + 32;
                let base_unique = if Arc::strong_count(&delta.base) == 1 {
                    base_bytes
                } else {
                    0
                };
                (logical, base_unique + added + removed + 32)
            }
        }
    }

    fn deep_clone(&self) -> Self {
        Posting::Base(Arc::new(self.effective().clone()))
    }

    #[cfg(test)]
    fn inject_row(&mut self, row: RowId) {
        match self {
            Posting::Base(base) => {
                Arc::make_mut(base).insert(row);
            }
            Posting::Delta(delta) => {
                if !delta.base.contains(row) {
                    delta.added.insert(row);
                }
            }
        }
    }
}

/// Per-column copy-on-write bitmap index.
///
/// Each value maps to an `Arc<RoaringBitmap>` posting list; unchanged posting
/// lists are shared between snapshots and updates clone only touched values.
/// The sorted range array is stored as persistent [`SortedChunks`] maintained
/// incrementally on every insert/erase (the `dirty` flag preserves the legacy
/// fallback contract; `rebuild_sorted` simply clears it because the chunks are
/// already in sync).
#[derive(Debug, Clone)]
pub struct BitmapIndex {
    col: usize,
    ty: ColumnType,
    maps: HashMap<Value, Posting>,
    dirty: bool,
}

impl BitmapIndex {
    /// Creates an empty index for column `col` of type `ty`.
    pub fn new(col: usize, ty: ColumnType) -> Self {
        Self {
            col,
            ty,
            maps: HashMap::new(),
            dirty: false,
        }
    }

    /// Indexed column index.
    pub fn column(&self) -> usize {
        self.col
    }

    /// Indexed column type.
    pub fn ty(&self) -> ColumnType {
        self.ty
    }

    /// Number of distinct values with a posting list.
    pub fn distinct_count(&self) -> usize {
        self.maps.len()
    }

    /// Total number of postings across all values.
    pub fn total_cardinality(&self) -> u64 {
        self.maps.values().map(|b| b.len() as u64).sum()
    }

    /// True when the legacy sorted-array rebuild flag is set.
    pub fn is_dirty(&self) -> bool {
        self.dirty
    }

    /// Removes all postings and clears the sorted array.
    pub fn clear(&mut self) {
        self.maps.clear();
        self.dirty = false;
    }

    fn check_type(&self, value: Value) -> Result<(), IndexError> {
        if value.ty() != self.ty {
            return Err(IndexError::KeyTypeMismatch {
                col: self.col,
                expected: self.ty,
                got: value.ty(),
            });
        }
        Ok(())
    }

    /// Adds `row_id` to the posting list of `value`.
    pub fn insert(&mut self, row_id: RowId, value: Value) -> Result<(), IndexError> {
        self.check_type(value)?;
        let added = {
            let entry = self
                .maps
                .entry(value)
                .or_insert_with(|| Posting::from_base(RoaringBitmap::new()));
            entry.insert(row_id)
        };
        if added {
            self.dirty = true;
        }
        Ok(())
    }

    /// Removes `row_id` from the posting list of `value`.
    ///
    /// Removes the posting list entirely once its last row is erased.
    pub fn erase(&mut self, row_id: RowId, value: Value) -> Result<bool, IndexError> {
        self.check_type(value)?;
        let removed = match self.maps.get_mut(&value) {
            Some(posting) => posting.remove(row_id),
            None => false,
        };
        if removed {
            let empty = self.maps.get(&value).is_some_and(|p| p.is_empty());
            if empty {
                self.maps.remove(&value);
            }
            self.dirty = true;
        }
        Ok(removed)
    }

    /// Marks the sorted range array clean.
    ///
    /// The persistent chunked array is maintained incrementally by
    /// `insert`/`erase`, so no rebuild allocation is required.
    pub fn rebuild_sorted(&mut self) {
        self.dirty = false;
    }

    /// Rebuilds the index from the live rows of `store`.
    pub fn rebuild_from_column(&mut self, store: &RowStore) -> Result<(), IndexError> {
        let actual = store
            .schema()
            .column_type_at(self.col)
            .ok_or_else(|| IndexError::Invariant(format!("column {} out of range", self.col)))?;
        if actual != self.ty {
            return Err(IndexError::KeyTypeMismatch {
                col: self.col,
                expected: self.ty,
                got: actual,
            });
        }
        self.clear();
        for row in store.iter_live() {
            let value = store
                .get_value_checked(row, self.col)
                .map_err(|e| IndexError::Invariant(e.to_string()))?;
            self.insert(row, value)?;
        }
        self.rebuild_sorted();
        Ok(())
    }

    /// Posting list for `value`, if any.
    pub fn eq_bitmap(&self, value: Value) -> Option<&RoaringBitmap> {
        if value.ty() != self.ty {
            return None;
        }
        self.maps.get(&value).map(|p| p.effective())
    }

    /// Union of posting lists for all given values.
    pub fn in_bitmap(&self, values: &[Value]) -> RoaringBitmap {
        let mut out = RoaringBitmap::new();
        for &v in values {
            if v.ty() == self.ty {
                if let Some(posting) = self.maps.get(&v) {
                    out |= posting.effective();
                }
            }
        }
        out
    }

    fn bounds_valid(&self, lo: Bound<Value>, hi: Bound<Value>) -> bool {
        let ok = |b: Bound<Value>| match b {
            Bound::Unbounded => true,
            Bound::Included(v) | Bound::Excluded(v) => v.ty() == self.ty,
        };
        ok(lo) && ok(hi)
    }

    fn in_range(value: Value, lo: Bound<Value>, hi: Bound<Value>) -> bool {
        let a = match lo {
            Bound::Included(x) => value >= x,
            Bound::Excluded(x) => value > x,
            Bound::Unbounded => true,
        };
        let b = match hi {
            Bound::Included(x) => value <= x,
            Bound::Excluded(x) => value < x,
            Bound::Unbounded => true,
        };
        a && b
    }

    /// Rows whose value lies within the given bounds.
    pub fn range_bitmap(&self, lo: Bound<Value>, hi: Bound<Value>) -> RoaringBitmap {
        if !self.bounds_valid(lo, hi) {
            return RoaringBitmap::new();
        }
        // Union the posting lists of matching distinct values. This avoids
        // maintaining a second sorted row array: the posting bitmaps are
        // copy-on-write and Roaring union is vectorized.
        let mut out = RoaringBitmap::new();
        for (value, posting) in &self.maps {
            if Self::in_range(*value, lo, hi) {
                out |= posting.effective();
            }
        }
        out
    }

    /// Effective posting lists for the given values (wrong-typed or missing
    /// values are skipped).
    pub fn postings_for_values(&self, values: &[Value]) -> Vec<&RoaringBitmap> {
        let mut out = Vec::new();
        for &v in values {
            if v.ty() == self.ty {
                if let Some(posting) = self.maps.get(&v) {
                    out.push(posting.effective());
                }
            }
        }
        out
    }

    /// Effective posting lists for distinct values matching the bounds.
    pub fn range_postings(&self, lo: Bound<Value>, hi: Bound<Value>) -> Vec<&RoaringBitmap> {
        let mut out = Vec::new();
        if self.bounds_valid(lo, hi) {
            for (value, posting) in &self.maps {
                if Self::in_range(*value, lo, hi) {
                    out.push(posting.effective());
                }
            }
        }
        out
    }

    /// Lazily iterates rows in a value range in ascending row-id order.
    ///
    /// Merges the sorted posting-list iterators of matching distinct values
    /// with a binary heap instead of materializing and unioning a full bitmap.
    /// Useful when a query has a small `limit` and only needs the first few
    /// rows. Duplicate row ids (impossible for a single column) are skipped.
    pub fn range_iter(&self, lo: Bound<Value>, hi: Bound<Value>) -> RangeMergeIter<'_> {
        RangeMergeIter::new(
            self.range_postings(lo, hi)
                .into_iter()
                .map(|posting| posting.iter())
                .collect(),
        )
    }

    /// Lazily iterates rows whose value is one of `values` in ascending
    /// row-id order, merging the per-value posting iterators without
    /// materializing a union bitmap.
    pub fn in_iter(&self, values: &[Value]) -> RangeMergeIter<'_> {
        RangeMergeIter::new(
            self.postings_for_values(values)
                .into_iter()
                .map(|posting| posting.iter())
                .collect(),
        )
    }

    /// Row count for `value`.
    pub fn cardinality(&self, value: Value) -> u64 {
        if value.ty() != self.ty {
            return 0;
        }
        self.maps.get(&value).map_or(0, |p| p.len() as u64)
    }

    /// Exact row count within range bounds (sum of matching posting lengths).
    pub fn estimate_range(&self, lo: Bound<Value>, hi: Bound<Value>) -> u64 {
        if !self.bounds_valid(lo, hi) {
            return 0;
        }
        let mut total = 0u64;
        for (value, posting) in &self.maps {
            if Self::in_range(*value, lo, hi) {
                total += posting.len() as u64;
            }
        }
        total
    }

    /// Verifies postings, stats and sorted array agree with `store`.
    pub fn check_invariants(&self, store: &RowStore) -> Result<(), String> {
        if store.schema().column_type_at(self.col) != Some(self.ty) {
            return Err(format!(
                "bitmap index type {} does not match column {} schema",
                self.ty, self.col
            ));
        }
        if self.dirty {
            return Err("bitmap index sorted array is dirty; call rebuild_sorted".to_string());
        }
        let mut expected: HashMap<Value, RoaringBitmap> = HashMap::new();
        let mut total = 0usize;
        for row in store.iter_live() {
            let value = store
                .get_value_checked(row, self.col)
                .map_err(|e| e.to_string())?;
            expected.entry(value).or_default().insert(row);
            total += 1;
        }
        if self.maps.len() != expected.len() {
            return Err(format!(
                "bitmap index has {} distinct values but store has {}",
                self.maps.len(),
                expected.len()
            ));
        }
        for (value, posting) in &self.maps {
            let bm = posting.effective();
            if bm.is_empty() {
                return Err(format!("posting list for {value} is empty"));
            }
            if posting.len() != bm.len() as usize {
                return Err(format!("posting delta length for {value} is inconsistent"));
            }
            for row in bm.iter() {
                if !store.is_alive(row) {
                    return Err(format!("posting list for {value} contains dead row {row}"));
                }
                let actual = store
                    .get_value_checked(row, self.col)
                    .map_err(|e| e.to_string())?;
                if actual != *value {
                    return Err(format!(
                        "posting list for {value} contains row {row} with value {actual}"
                    ));
                }
            }
            match expected.get(value) {
                Some(eb) if eb == bm => {}
                _ => return Err(format!("posting list for {value} disagrees with store")),
            }
        }
        for value in expected.keys() {
            if !self.maps.contains_key(value) {
                return Err(format!("missing posting list for value {value}"));
            }
        }
        if self.total_cardinality() as usize != total {
            return Err("total cardinality disagrees with live row count".to_string());
        }
        Ok(())
    }

    /// Logical and unique heap usage computed in one pass over postings.
    pub(crate) fn memory_usage_pair(&self) -> (usize, usize) {
        let entry = std::mem::size_of::<Value>() + std::mem::size_of::<Posting>() + 8;
        let meta = self.maps.capacity() * entry;
        let (mut logical, mut unique) = (meta, meta);
        for posting in self.maps.values() {
            let (l, u) = posting.memory_pair();
            logical += l;
            unique += u;
        }
        (logical, unique)
    }

    /// Approximate heap usage in bytes.
    pub fn memory_usage(&self) -> usize {
        self.memory_usage_pair().0
    }

    /// Heap bytes exclusively owned by this index (unshared posting bases,
    /// private deltas and sorted chunks plus metadata).
    pub fn unique_memory_usage(&self) -> usize {
        self.memory_usage_pair().1
    }

    /// Deep copy that unshares posting lists and sorted chunks.
    pub fn deep_clone(&self) -> Self {
        Self {
            col: self.col,
            ty: self.ty,
            maps: self
                .maps
                .iter()
                .map(|(&v, posting)| (v, posting.deep_clone()))
                .collect(),
            dirty: self.dirty,
        }
    }

    /// Writes every distinct value and its effective (delta-materialized)
    /// roaring bitmap posting using the roaring crate's native serialization.
    pub(crate) fn write_snapshot<W: Write>(
        &self,
        w: &mut BinWriter<W>,
    ) -> Result<(), SnapshotError> {
        w.u32(self.col as u32)?;
        w.u8(codec::type_tag(self.ty))?;
        w.u32(self.maps.len() as u32)?;
        for (value, posting) in &self.maps {
            codec::write_value(w, *value)?;
            let bm = posting.effective();
            let size = bm.serialized_size();
            let size_u32 = u32::try_from(size).map_err(|_| {
                SnapshotError::Corrupt(format!("posting list for {value} is too large"))
            })?;
            w.u32(size_u32)?;
            bm.serialize_into(&mut *w)?;
        }
        Ok(())
    }

    /// Reads a bitmap index written by [`write_snapshot`](Self::write_snapshot),
    /// validating its column/type against the schema and rebuilding every
    /// posting as a base `Arc<RoaringBitmap>` (deltas are not restored).
    pub(crate) fn read_snapshot<R: Read>(
        r: &mut BinReader<R>,
        expected_col: usize,
        expected_ty: ColumnType,
        store: &RowStore,
    ) -> Result<Self, SnapshotError> {
        let col = r.u32("bitmap index column")? as usize;
        let tag = r.u8("bitmap index type")?;
        let ty = codec::type_from_tag(tag).ok_or_else(|| {
            SnapshotError::Corrupt(format!("unknown bitmap column type tag {tag}"))
        })?;
        if col != expected_col || ty != expected_ty {
            return Err(SnapshotError::Schema(format!(
                "bitmap index metadata mismatch: snapshot has column {col} type {ty}, schema expects column {expected_col} type {expected_ty}"
            )));
        }
        let distinct = r.u32("bitmap distinct value count")? as usize;
        if (distinct as u64).saturating_mul(12) > r.remaining() {
            return Err(SnapshotError::Corrupt(format!(
                "bitmap index column {col}: distinct value count {distinct} exceeds remaining snapshot bytes"
            )));
        }
        let mut maps: HashMap<Value, Posting> = HashMap::with_capacity(distinct);
        let mut total = 0u64;
        for _ in 0..distinct {
            let value = codec::read_value(r, ty)?;
            let len = r.u32("bitmap posting length")? as usize;
            if len == 0 || len as u64 > r.remaining() {
                return Err(SnapshotError::Corrupt(format!(
                    "bitmap posting for {value} has invalid length {len}"
                )));
            }
            let mut take = (&mut *r).take(len as u64);
            let bm = RoaringBitmap::deserialize_from(&mut take).map_err(|e| {
                SnapshotError::Corrupt(format!("invalid roaring posting for {value}: {e}"))
            })?;
            if take.limit() != 0 {
                return Err(SnapshotError::Corrupt(format!(
                    "roaring posting for {value} has {} trailing bytes",
                    take.limit()
                )));
            }
            if bm.is_empty() {
                return Err(SnapshotError::Corrupt(format!(
                    "bitmap index column {col} has an empty posting list for {value}"
                )));
            }
            if let Some(max) = bm.iter().max() {
                if max as usize >= store.row_count() || !store.is_alive(max) {
                    return Err(SnapshotError::Corrupt(format!(
                        "posting list for {value} contains invalid row {max}"
                    )));
                }
            }
            if maps.contains_key(&value) {
                return Err(SnapshotError::Corrupt(format!(
                    "duplicate bitmap index value {value}"
                )));
            }
            total += bm.len();
            maps.insert(value, Posting::from_base(bm));
        }
        if total != store.live_count() as u64 {
            return Err(SnapshotError::Corrupt(format!(
                "bitmap index column {col} covers {total} rows but store has {} live rows",
                store.live_count()
            )));
        }
        Ok(Self {
            col,
            ty,
            maps,
            dirty: false,
        })
    }
}

/// K-way merge over sorted per-value posting-list iterators.
///
/// Yields row ids in ascending order without building an intermediate
/// [`RoaringBitmap`].
pub struct RangeMergeIter<'a> {
    iters: Vec<roaring::bitmap::Iter<'a>>,
    heap: std::collections::BinaryHeap<std::cmp::Reverse<(RowId, usize)>>,
    /// Current head per iterator when merging a small number of streams
    /// (linear scan is cheaper than a binary heap for k <= 8).
    heads: Vec<Option<RowId>>,
    linear: bool,
    last: Option<RowId>,
}

impl<'a> RangeMergeIter<'a> {
    fn new(mut iters: Vec<roaring::bitmap::Iter<'a>>) -> Self {
        let linear = iters.len() <= 8;
        if linear {
            let heads = iters.iter_mut().map(|it| it.next()).collect();
            Self {
                iters,
                heap: std::collections::BinaryHeap::new(),
                heads,
                linear,
                last: None,
            }
        } else {
            let mut heap = std::collections::BinaryHeap::with_capacity(iters.len());
            for (i, it) in iters.iter_mut().enumerate() {
                if let Some(row) = it.next() {
                    heap.push(std::cmp::Reverse((row, i)));
                }
            }
            Self {
                iters,
                heap,
                heads: Vec::new(),
                linear,
                last: None,
            }
        }
    }
}

impl Iterator for RangeMergeIter<'_> {
    type Item = RowId;

    #[inline]
    fn next(&mut self) -> Option<RowId> {
        loop {
            let row = if self.linear {
                let mut best: Option<(RowId, usize)> = None;
                for (i, head) in self.heads.iter().enumerate() {
                    if let Some(r) = *head {
                        if best.is_none_or(|(br, _)| r < br) {
                            best = Some((r, i));
                        }
                    }
                }
                let (row, i) = best?;
                self.heads[i] = self.iters[i].next();
                row
            } else {
                let std::cmp::Reverse((row, i)) = self.heap.pop()?;
                if let Some(next) = self.iters[i].next() {
                    self.heap.push(std::cmp::Reverse((next, i)));
                }
                row
            };
            if self.last == Some(row) {
                continue;
            }
            self.last = Some(row);
            return Some(row);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::{ColumnType, TableSchema};
    use crate::store::RowStore;
    use crate::value::Value;
    use proptest::prelude::*;
    use std::ops::Bound;
    use std::sync::Arc;

    fn ids(rb: &RoaringBitmap) -> Vec<u32> {
        rb.iter().collect()
    }

    #[test]
    fn eq_in_range_and_posting_removal() {
        let mut idx = BitmapIndex::new(0, ColumnType::U32);
        for (row, v) in [(0, 1), (1, 2), (2, 1), (3, 3), (4, 2)] {
            idx.insert(row, Value::U32(v)).unwrap();
        }
        idx.rebuild_sorted();
        assert_eq!(ids(idx.eq_bitmap(Value::U32(1)).unwrap()), vec![0, 2]);
        assert!(idx.eq_bitmap(Value::U32(9)).is_none());
        assert_eq!(
            ids(&idx.in_bitmap(&[Value::U32(1), Value::U32(3)])),
            vec![0, 2, 3]
        );
        assert_eq!(ids(&idx.in_bitmap(&[Value::U32(99)])), Vec::<u32>::new());
        assert_eq!(
            ids(&idx.range_bitmap(
                Bound::Included(Value::U32(1)),
                Bound::Included(Value::U32(2))
            )),
            vec![0, 1, 2, 4]
        );
        assert_eq!(
            ids(&idx.range_bitmap(
                Bound::Excluded(Value::U32(1)),
                Bound::Excluded(Value::U32(3))
            )),
            vec![1, 4]
        );
        assert_eq!(
            ids(&idx.range_bitmap(Bound::Unbounded, Bound::Unbounded)),
            vec![0, 1, 2, 3, 4]
        );
        assert_eq!(idx.distinct_count(), 3);
        assert_eq!(idx.total_cardinality(), 5);
        assert_eq!(idx.cardinality(Value::U32(1)), 2);
        assert_eq!(idx.cardinality(Value::U32(9)), 0);
        assert_eq!(
            idx.estimate_range(
                Bound::Included(Value::U32(1)),
                Bound::Included(Value::U32(2))
            ),
            4
        );
        // erase one of two row ids in value 1: posting list remains
        assert!(idx.erase(0, Value::U32(1)).unwrap());
        assert_eq!(ids(idx.eq_bitmap(Value::U32(1)).unwrap()), vec![2]);
        assert_eq!(idx.distinct_count(), 3);
        // erase last row in value 1: posting list is removed
        assert!(idx.erase(2, Value::U32(1)).unwrap());
        assert!(idx.eq_bitmap(Value::U32(1)).is_none());
        assert_eq!(idx.distinct_count(), 2);
        assert!(!idx.erase(2, Value::U32(1)).unwrap());
        assert_eq!(idx.total_cardinality(), 3);
        // stats remain consistent
        assert_eq!(
            idx.estimate_range(
                Bound::Included(Value::U32(1)),
                Bound::Included(Value::U32(2))
            ),
            2
        );
    }

    #[test]
    fn wrong_type_values_are_rejected_or_ignored() {
        let mut idx = BitmapIndex::new(0, ColumnType::I64);
        assert!(matches!(
            idx.insert(0, Value::U32(1)),
            Err(IndexError::KeyTypeMismatch { .. })
        ));
        assert_eq!(idx.eq_bitmap(Value::U32(1)), None);
        assert_eq!(idx.cardinality(Value::U32(1)), 0);
        assert!(idx.in_bitmap(&[Value::U32(1)]).is_empty());
        assert!(idx
            .range_bitmap(
                Bound::Included(Value::U32(1)),
                Bound::Included(Value::U32(2))
            )
            .is_empty());
        assert_eq!(
            idx.estimate_range(
                Bound::Included(Value::U32(1)),
                Bound::Included(Value::U32(2))
            ),
            0
        );
    }

    #[test]
    fn dirty_fallback_matches_rebuilt_result() {
        let mut idx = BitmapIndex::new(0, ColumnType::I64);
        for (row, v) in [(0, -5i64), (1, 0), (2, 5), (3, i64::MIN), (4, i64::MAX)] {
            idx.insert(row, Value::I64(v)).unwrap();
        }
        assert!(idx.is_dirty());
        assert!(idx.eq_bitmap(Value::I64(0)).is_some());
        let lo = Bound::Included(Value::I64(-5));
        let hi = Bound::Excluded(Value::I64(5));
        let dirty_range = ids(&idx.range_bitmap(lo, hi));
        assert_eq!(dirty_range, vec![0, 1]);
        assert_eq!(idx.estimate_range(lo, hi), 2);
        idx.rebuild_sorted();
        assert!(!idx.is_dirty());
        assert_eq!(ids(&idx.range_bitmap(lo, hi)), dirty_range);
        assert_eq!(idx.estimate_range(lo, hi), 2);
    }

    #[test]
    fn rebuild_from_column_and_invariants() {
        let schema = Arc::new(
            TableSchema::builder("t")
                .columns([("k", ColumnType::U32), ("v", ColumnType::I64)])
                .primary_key(["k"])
                .bitmap_columns(["v"])
                .build()
                .unwrap(),
        );
        let mut store = RowStore::new(Arc::clone(&schema));
        for i in 0..40u32 {
            store
                .insert_row(&[Value::U32(i), Value::I64(((i * 7) % 9) as i64 - 4)])
                .unwrap();
        }
        store.delete_row(3).unwrap();
        let mut idx = BitmapIndex::new(1, ColumnType::I64);
        idx.rebuild_from_column(&store).unwrap();
        idx.check_invariants(&store).unwrap();
        assert_eq!(idx.total_cardinality() as usize, store.live_count());
        assert_eq!(idx.estimate_range(Bound::Unbounded, Bound::Unbounded), 39);
        // corruption: extra row in a posting list
        let victim = store.iter_live().next().unwrap();
        let val = store.get_value_checked(victim, 1).unwrap();
        idx.maps.get_mut(&val).unwrap().inject_row(9999);
        idx.dirty = true;
        idx.rebuild_sorted();
        assert!(idx.check_invariants(&store).is_err());
    }

    #[test]
    fn empty_index_is_consistent() {
        let schema = Arc::new(
            TableSchema::builder("t")
                .columns([("k", ColumnType::U32), ("v", ColumnType::Bool)])
                .primary_key(["k"])
                .build()
                .unwrap(),
        );
        let store = RowStore::new(schema);
        let idx = BitmapIndex::new(1, ColumnType::Bool);
        idx.check_invariants(&store).unwrap();
        assert_eq!(idx.distinct_count(), 0);
        assert_eq!(idx.total_cardinality(), 0);
    }

    #[derive(Debug, Clone)]
    enum Col {
        U32(Vec<u32>),
        U64(Vec<u64>),
        I64(Vec<i64>),
        F64(Vec<f64>),
        Bool(Vec<bool>),
        Tag32(Vec<u32>),
    }

    fn small_f64() -> impl Strategy<Value = f64> {
        prop_oneof![
            Just(-0.0f64),
            Just(0.0f64),
            Just(f64::NAN),
            Just(f64::INFINITY),
            Just(f64::NEG_INFINITY),
            (-4.0f64..4.0f64),
        ]
    }

    fn col_strategy() -> impl Strategy<Value = Col> {
        prop_oneof![
            prop::collection::vec(0u32..8, 0..40).prop_map(Col::U32),
            prop::collection::vec(0u64..8, 0..40).prop_map(Col::U64),
            prop::collection::vec(-4i64..4, 0..40).prop_map(Col::I64),
            prop::collection::vec(small_f64(), 0..40).prop_map(Col::F64),
            prop::collection::vec(any::<bool>(), 0..40).prop_map(Col::Bool),
            prop::collection::vec(0u32..8, 0..40).prop_map(Col::Tag32),
        ]
    }

    fn col_type(c: &Col) -> ColumnType {
        match c {
            Col::U32(_) => ColumnType::U32,
            Col::U64(_) => ColumnType::U64,
            Col::I64(_) => ColumnType::I64,
            Col::F64(_) => ColumnType::F64,
            Col::Bool(_) => ColumnType::Bool,
            Col::Tag32(_) => ColumnType::Tag32,
        }
    }

    fn col_values(c: &Col) -> Vec<Value> {
        match c {
            Col::U32(v) => v.iter().map(|&x| Value::U32(x)).collect(),
            Col::U64(v) => v.iter().map(|&x| Value::U64(x)).collect(),
            Col::I64(v) => v.iter().map(|&x| Value::I64(x)).collect(),
            Col::F64(v) => v.iter().map(|&x| Value::F64(x)).collect(),
            Col::Bool(v) => v.iter().map(|&x| Value::Bool(x)).collect(),
            Col::Tag32(v) => v.iter().map(|&x| Value::Tag32(x)).collect(),
        }
    }

    fn naive_eq(values: &[Value], target: Value) -> Vec<u32> {
        values
            .iter()
            .enumerate()
            .filter(|(_, v)| **v == target)
            .map(|(i, _)| i as u32)
            .collect()
    }

    fn naive_range(values: &[Value], lo: Bound<Value>, hi: Bound<Value>) -> Vec<u32> {
        values
            .iter()
            .enumerate()
            .filter(|(_, v)| {
                let a = match lo {
                    Bound::Included(x) => **v >= x,
                    Bound::Excluded(x) => **v > x,
                    Bound::Unbounded => true,
                };
                let b = match hi {
                    Bound::Included(x) => **v <= x,
                    Bound::Excluded(x) => **v < x,
                    Bound::Unbounded => true,
                };
                a && b
            })
            .map(|(i, _)| i as u32)
            .collect()
    }

    proptest! {
        #![proptest_config(ProptestConfig { cases: crate::proptest_cases(), ..ProptestConfig::default() })]
        #[test]
        fn differential_vs_naive_scan(
            col in col_strategy(),
            pick in 0usize..16,
            lo_pick in 0usize..16,
            hi_pick in 0usize..16,
            lo_kind in 0u8..3,
            hi_kind in 0u8..3,
            in_mask in any::<u16>(),
        ) {
            let ty = col_type(&col);
            let vals = col_values(&col);
            let mut idx = BitmapIndex::new(0, ty);
            for (row, v) in vals.iter().enumerate() {
                idx.insert(row as u32, *v).unwrap();
            }
            idx.rebuild_sorted();
            // choose probe values from generated values, or synthesized ones per type
            let synth = |n: usize| -> Value {
                match ty {
                    ColumnType::U32 => Value::U32((n % 9) as u32),
                    ColumnType::U64 => Value::U64((n % 9) as u64),
                    ColumnType::I64 => Value::I64((n % 9) as i64 - 4),
                    ColumnType::F64 => Value::F64(match n % 6 { 0 => -0.0, 1 => 0.0, 2 => 5.0, 3 => -5.0, 4 => f64::NAN, _ => 1.25 }),
                    ColumnType::Bool => Value::Bool(n.is_multiple_of(2)),
                    ColumnType::Tag32 => Value::Tag32((n % 9) as u32),
                }
            };
            let get_probe = |n: usize| -> Value {
                if !vals.is_empty() && n.is_multiple_of(2) {
                    vals[(n / 2) % vals.len()]
                } else {
                    synth(n)
                }
            };
            // eq
            let target = get_probe(pick);
            let got: Vec<u32> = idx.eq_bitmap(target).map(ids).unwrap_or_default();
            prop_assert_eq!(got.clone(), naive_eq(&vals, target));
            prop_assert_eq!(idx.cardinality(target), got.len() as u64);
            prop_assert_eq!(
                idx.estimate_range(Bound::Included(target), Bound::Included(target)),
                got.len() as u64
            );
            // in
            let mut in_vals = Vec::new();
            let mut expected_in = std::collections::BTreeSet::new();
            for bit in 0..16 {
                if in_mask & (1 << bit) != 0 {
                    let v = get_probe(bit);
                    in_vals.push(v);
                    expected_in.extend(naive_eq(&vals, v));
                }
            }
            let got_in: Vec<u32> = ids(&idx.in_bitmap(&in_vals));
            prop_assert_eq!(got_in, expected_in.into_iter().collect::<Vec<_>>());
            // range
            let lo_v = get_probe(lo_pick);
            let hi_v = get_probe(hi_pick);
            let lo = match lo_kind { 0 => Bound::Unbounded, 1 => Bound::Included(lo_v), _ => Bound::Excluded(lo_v) };
            let hi = match hi_kind { 0 => Bound::Unbounded, 1 => Bound::Included(hi_v), _ => Bound::Excluded(hi_v) };
            let got_range = ids(&idx.range_bitmap(lo, hi));
            let expected_range = naive_range(&vals, lo, hi);
            prop_assert_eq!(got_range.clone(), expected_range.clone());
            prop_assert_eq!(idx.estimate_range(lo, hi), expected_range.len() as u64);
            // stats
            let mut distinct = std::collections::HashSet::new();
            for v in &vals { distinct.insert(*v); }
            prop_assert_eq!(idx.distinct_count(), distinct.len());
            prop_assert_eq!(idx.total_cardinality(), vals.len() as u64);
            // erase every 3rd row and recheck totals
            for (row, v) in vals.iter().enumerate() {
                if row.is_multiple_of(3) {
                    prop_assert!(idx.erase(row as u32, *v).unwrap());
                }
            }
            idx.rebuild_sorted();
            prop_assert_eq!(idx.total_cardinality(), (vals.len() - vals.iter().enumerate().filter(|(i, _)| i.is_multiple_of(3)).count()) as u64);
            let expected_remaining: Vec<u32> = (0..vals.len() as u32).filter(|i| i % 3 != 0).collect();
            prop_assert_eq!(ids(&idx.range_bitmap(Bound::Unbounded, Bound::Unbounded)), expected_remaining);
        }
    }

    /// Measured once: ~4.9 MiB for 1M rows / 10k distinct values (roaring
    /// postings plus map overhead; the sorted row array was removed in #15).
    #[test]
    #[ignore = "documents 1M-row / 10k-distinct footprint; run with --ignored"]
    fn memory_footprint_1m_rows_10k_distinct() {
        let mut idx = BitmapIndex::new(0, ColumnType::U32);
        for row in 0..1_000_000u32 {
            idx.insert(row, Value::U32(row % 10_000)).unwrap();
        }
        idx.rebuild_sorted();
        let mem = idx.memory_usage();
        eprintln!("BitmapIndex 1M rows / 10k distinct: {} bytes", mem);
        assert!(mem < 64 * 1024 * 1024, "footprint too large: {mem}");
    }
}
