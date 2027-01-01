//! Cluster sorted index: hash key + ordered cluster key, optional reversal.
//!
//! Implementation choice: a `BTreeMap<Vec<u8>, BTreeSet<RowId>>` keyed by the
//! concatenated fixed-width sortable encoding of the hash and cluster columns
//! (cluster bytes bitwise-complemented when `reversed`). This gives O(log n)
//! insert/erase, exact ordered iteration and range queries, and stable `RowId`
//! tie-breaking inside duplicate keys. BTreeMap nodes allocate per entry; a
//! sorted-vector or persistent-tree representation can replace the internals
//! later without changing the public API.

use super::IndexError;
use crate::schema::{ClusterKey, ColumnType, SchemaError, TableSchema};
use crate::store::RowStore;
use crate::value::{RowId, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;

/// Cluster sorted index for one declared cluster key.
#[derive(Debug, Clone, Default)]
pub struct ClusterIndex {
    hash_cols: Vec<usize>,
    cluster_cols: Vec<usize>,
    hash_types: Vec<ColumnType>,
    cluster_types: Vec<ColumnType>,
    hash_width: usize,
    cluster_width: usize,
    reversed: bool,
    map: BTreeMap<Vec<u8>, BTreeSet<RowId>>,
    len: usize,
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
            map: BTreeMap::new(),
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
        self.map.clear();
        self.len = 0;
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
        let mut out = Vec::with_capacity(self.hash_width + self.cluster_width);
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
            value.encode_sortable(&mut out);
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
            if self.reversed {
                value.encode_sortable_reversed(&mut out);
            } else {
                value.encode_sortable(&mut out);
            }
        }
        Ok(out)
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
        Ok(self.insert_encoded(key, row_id))
    }

    fn insert_encoded(&mut self, key: Vec<u8>, row_id: RowId) -> bool {
        let added = self.map.entry(key).or_default().insert(row_id);
        if added {
            self.len += 1;
        }
        added
    }

    /// Inserts a row using values from a full row slice.
    pub fn insert_row(&mut self, row_id: RowId, row_values: &[Value]) -> Result<bool, IndexError> {
        let key = self.encode_row_key(row_values)?;
        Ok(self.insert_encoded(key, row_id))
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
        let mut remove_entry = false;
        let removed = match self.map.get_mut(key) {
            Some(set) => {
                let r = set.remove(&row_id);
                remove_entry = set.is_empty();
                r
            }
            None => false,
        };
        if remove_entry {
            self.map.remove(key);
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
        let range = self
            .map
            .range::<[u8], _>((Bound::Included(prefix.as_slice()), Bound::Unbounded));
        Ok(range
            .take_while(move |(k, _)| k.starts_with(prefix.as_slice()))
            .flat_map(|(_, set)| set.iter().copied()))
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
        let empty =
            match (&full_lower, &full_upper) {
                (Bound::Included(a), Bound::Included(b))
                | (Bound::Excluded(a), Bound::Included(b)) => a > b,
                (Bound::Included(a), Bound::Excluded(b))
                | (Bound::Excluded(a), Bound::Excluded(b)) => a >= b,
                _ => false,
            };
        let range = if empty {
            None
        } else {
            Some(self.map.range((full_lower, full_upper)))
        };
        Ok(range
            .into_iter()
            .flatten()
            .take_while(move |(k, _)| k.starts_with(prefix.as_slice()))
            .flat_map(|(_, set)| set.iter().copied()))
    }

    /// Global ordered scan over all groups (hash key ascending, then cluster
    /// order, then `RowId`).
    pub fn scan_all(&self) -> impl Iterator<Item = RowId> + '_ {
        self.map.values().flat_map(|set| set.iter().copied())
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
        for (key, set) in &self.map {
            if set.is_empty() {
                return Err("cluster index contains an empty posting set".to_string());
            }
            total += set.len();
            for &row in set {
                if !store.is_alive(row) {
                    return Err(format!("cluster index entry points at dead row {row}"));
                }
                if !seen.insert(row) {
                    return Err(format!("row {row} appears in multiple cluster entries"));
                }
                let vals = store.get_row(row).map_err(|e| e.to_string())?;
                let expected = self.encode_row_key(&vals).map_err(|e| e.to_string())?;
                if &expected != key {
                    return Err(format!("cluster index entry for row {row} has wrong key"));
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
            let found = self.map.get(&key).is_some_and(|set| set.contains(&row));
            if !found {
                return Err(format!("live row {row} missing from cluster index"));
            }
        }
        Ok(())
    }

    /// Approximate heap usage in bytes.
    pub fn memory_usage(&self) -> usize {
        let key_bytes: usize = self.map.keys().map(|k| k.len() + 24).sum();
        let row_bytes: usize = self.map.values().map(|s| s.len() * 8).sum();
        key_bytes + row_bytes + self.map.len() * 48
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
}
