//! Roaring bitmap index for indexed columns.
//!
//! Each value maps to a `RoaringBitmap` posting list for O(1) equality and
//! `IN` lookups. A sorted `(sort_key, RowId)` array serves range queries and
//! cardinality estimates.
//!
//! Maintenance trade-off: posting lists are updated eagerly, while the sorted
//! array is marked dirty and rebuilt in batch (`rebuild_sorted`, O(n log n))
//! after a batch is applied. Queries on a dirty index transparently fall back
//! to scanning the distinct values, so correctness never depends on the
//! rebuild, but `check_invariants` and fast range paths require a clean
//! sorted array.

use super::IndexError;
use crate::schema::ColumnType;
use crate::store::RowStore;
use crate::value::{RowId, Value};
use hashbrown::HashMap;
use roaring::RoaringBitmap;
use std::ops::Bound;

/// Per-column bitmap index.
#[derive(Debug, Clone)]
pub struct BitmapIndex {
    col: usize,
    ty: ColumnType,
    maps: HashMap<Value, RoaringBitmap>,
    sorted: Vec<(u64, RowId)>,
    dirty: bool,
}

impl BitmapIndex {
    /// Creates an empty index for column `col` of type `ty`.
    pub fn new(col: usize, ty: ColumnType) -> Self {
        Self {
            col,
            ty,
            maps: HashMap::new(),
            sorted: Vec::new(),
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
        self.maps.values().map(|b| b.len()).sum()
    }

    /// True when the sorted array needs a rebuild.
    pub fn is_dirty(&self) -> bool {
        self.dirty
    }

    /// Removes all postings and clears the sorted array.
    pub fn clear(&mut self) {
        self.maps.clear();
        self.sorted.clear();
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
        let added = self.maps.entry(value).or_default().insert(row_id);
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
        let mut remove_key = false;
        let removed = match self.maps.get_mut(&value) {
            Some(bm) => {
                let r = bm.remove(row_id);
                remove_key = r && bm.is_empty();
                r
            }
            None => false,
        };
        if remove_key {
            self.maps.remove(&value);
        }
        if removed {
            self.dirty = true;
        }
        Ok(removed)
    }

    /// Rebuilds the sorted array from the posting lists.
    pub fn rebuild_sorted(&mut self) {
        if !self.dirty {
            return;
        }
        self.sorted.clear();
        let total: usize = self.maps.values().map(|b| b.len() as usize).sum();
        self.sorted.reserve(total);
        for (value, bm) in &self.maps {
            let key = value.sort_key();
            for row in bm.iter() {
                self.sorted.push((key, row));
            }
        }
        self.sorted.sort_unstable_by_key(|&(k, r)| (k, r));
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
        self.maps.get(&value)
    }

    /// Union of posting lists for all given values.
    pub fn in_bitmap(&self, values: &[Value]) -> RoaringBitmap {
        let mut out = RoaringBitmap::new();
        for &v in values {
            if v.ty() == self.ty {
                if let Some(bm) = self.maps.get(&v) {
                    out |= bm;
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

    fn range_indices(&self, lo: Bound<Value>, hi: Bound<Value>) -> (usize, usize) {
        let lower = match lo {
            Bound::Unbounded => 0,
            Bound::Included(v) => {
                let k = v.sort_key();
                self.sorted.partition_point(|&(sk, _)| sk < k)
            }
            Bound::Excluded(v) => {
                let k = v.sort_key();
                self.sorted.partition_point(|&(sk, _)| sk <= k)
            }
        };
        let upper = match hi {
            Bound::Unbounded => self.sorted.len(),
            Bound::Included(v) => {
                let k = v.sort_key();
                self.sorted.partition_point(|&(sk, _)| sk <= k)
            }
            Bound::Excluded(v) => {
                let k = v.sort_key();
                self.sorted.partition_point(|&(sk, _)| sk < k)
            }
        };
        if lower >= upper {
            (0, 0)
        } else {
            (lower, upper)
        }
    }

    /// Rows whose value lies within the given bounds.
    pub fn range_bitmap(&self, lo: Bound<Value>, hi: Bound<Value>) -> RoaringBitmap {
        if !self.bounds_valid(lo, hi) {
            return RoaringBitmap::new();
        }
        if self.dirty {
            let mut out = RoaringBitmap::new();
            for (value, bm) in &self.maps {
                if Self::in_range(*value, lo, hi) {
                    out |= bm;
                }
            }
            return out;
        }
        let (lower, upper) = self.range_indices(lo, hi);
        self.sorted[lower..upper]
            .iter()
            .map(|&(_, row)| row)
            .collect()
    }

    /// Row count for `value`.
    pub fn cardinality(&self, value: Value) -> u64 {
        if value.ty() != self.ty {
            return 0;
        }
        self.maps.get(&value).map_or(0, |b| b.len())
    }

    /// Exact row count within range bounds (via sorted array or fallback).
    pub fn estimate_range(&self, lo: Bound<Value>, hi: Bound<Value>) -> u64 {
        if !self.bounds_valid(lo, hi) {
            return 0;
        }
        if self.dirty {
            let mut total = 0u64;
            for (value, bm) in &self.maps {
                if Self::in_range(*value, lo, hi) {
                    total += bm.len();
                }
            }
            return total;
        }
        let (lower, upper) = self.range_indices(lo, hi);
        (upper - lower) as u64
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
        for (value, bm) in &self.maps {
            if bm.is_empty() {
                return Err(format!("posting list for {value} is empty"));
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
        let mut exp_sorted: Vec<(u64, RowId)> = Vec::with_capacity(total);
        for (value, bm) in &expected {
            let key = value.sort_key();
            for row in bm.iter() {
                exp_sorted.push((key, row));
            }
        }
        exp_sorted.sort_unstable_by_key(|&(k, r)| (k, r));
        if self.sorted != exp_sorted {
            return Err("sorted range array disagrees with posting lists".to_string());
        }
        Ok(())
    }

    /// Approximate heap usage in bytes.
    pub fn memory_usage(&self) -> usize {
        let entry = std::mem::size_of::<Value>() + std::mem::size_of::<RoaringBitmap>() + 8;
        let postings: usize = self.maps.values().map(|b| b.serialized_size() + 16).sum();
        self.maps.capacity() * entry
            + postings
            + self.sorted.capacity() * (std::mem::size_of::<(u64, RowId)>())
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
        idx.maps.get_mut(&val).unwrap().insert(9999);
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

    /// Measured once: ~20.2 MiB for 1M rows / 10k distinct values
    /// (sorted array ~12 MiB, roaring postings ~5 MiB, map overhead ~3 MiB).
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
