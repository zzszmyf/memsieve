//! In-memory table combining the row store with indexes.

use crate::batch::WriteOp;
use crate::batch::{ApplyStats, WriteBatch};
use crate::index::{BitmapIndex, ClusterIndex, IndexError, PrimaryIndex};
use crate::schema::{ColumnType, TableSchema};
use crate::snapshot::codec::{BinReader, BinWriter};
use crate::snapshot::SnapshotError;
use crate::store::{RowStore, StoreError};
use crate::value::{Dictionary, RowId, Value, ValueError, ValueRef};
use serde_json::Value as JsonValue;
use std::io::{Read, Write};
use std::sync::Arc;

/// Errors produced by table operations.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum TableError {
    /// Row-store error.
    #[error(transparent)]
    Store(#[from] StoreError),
    /// A key slice has the wrong number of values.
    #[error("primary key expects {expected} values, got {got}")]
    KeyWidthMismatch {
        /// Number of key columns.
        expected: usize,
        /// Provided key width.
        got: usize,
    },
    /// A key value has the wrong type for its column.
    #[error("type mismatch for key column {col}: expected {expected}, got {got}")]
    KeyTypeMismatch {
        /// Schema column index.
        col: usize,
        /// Expected column type.
        expected: ColumnType,
        /// Provided value type.
        got: ColumnType,
    },
    /// Primary key already exists (plain inserts reject duplicates).
    #[error("duplicate primary key")]
    DuplicateKey,
    /// Column name not found in the schema.
    #[error("unknown column: {0}")]
    UnknownColumn(String),
    /// Value conversion error.
    #[error(transparent)]
    Value(#[from] ValueError),
    /// Index error.
    #[error(transparent)]
    Index(#[from] IndexError),
}

fn map_cluster_error(pk_cols: &[usize], e: IndexError) -> TableError {
    match e {
        IndexError::DuplicateKey => TableError::DuplicateKey,
        IndexError::KeyWidthMismatch { expected, got } => {
            TableError::KeyWidthMismatch { expected, got }
        }
        IndexError::KeyTypeMismatch { col, expected, got } => {
            let schema_col = pk_cols.get(col).copied().unwrap_or(col);
            TableError::KeyTypeMismatch {
                col: schema_col,
                expected,
                got,
            }
        }
        other => TableError::Index(other),
    }
}

fn map_index_error_plain(e: IndexError) -> TableError {
    match e {
        IndexError::DuplicateKey => TableError::DuplicateKey,
        IndexError::KeyWidthMismatch { expected, got } => {
            TableError::KeyWidthMismatch { expected, got }
        }
        IndexError::KeyTypeMismatch { col, expected, got } => {
            TableError::KeyTypeMismatch { col, expected, got }
        }
        other => TableError::Index(other),
    }
}

/// Result of an upsert.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UpsertOutcome {
    /// A new row was inserted with the given id.
    Inserted(RowId),
    /// An existing row with the same primary key was updated.
    Updated(RowId),
}

/// Batches whose operation count exceeds this fraction of live rows fall back
/// to a full deep clone instead of copy-on-write update (issue #15).
pub const FULL_CLONE_THRESHOLD_NUMERATOR: usize = 1;
/// Denominator of the full-clone fallback threshold (1/4 of live rows).
pub const FULL_CLONE_THRESHOLD_DENOMINATOR: usize = 4;

/// In-memory table: columnar store plus (incrementally maintained) indexes.
#[derive(Debug, Clone)]
pub struct Table {
    schema: Arc<TableSchema>,
    store: RowStore,
    primary: PrimaryIndex,
    clusters: Vec<ClusterIndex>,
    bitmaps: Vec<BitmapIndex>,
}

impl Table {
    /// Creates an empty table for `schema`.
    pub fn new(schema: TableSchema) -> Self {
        Self::from_shared(Arc::new(schema))
    }

    /// Creates an empty table from a shared schema handle.
    pub fn from_shared(schema: Arc<TableSchema>) -> Self {
        let store = RowStore::new(Arc::clone(&schema));
        let key_types = schema
            .primary_key_columns()
            .iter()
            .map(|&col| schema.columns()[col].ty)
            .collect();
        let clusters = schema
            .cluster_keys()
            .iter()
            .map(|key| ClusterIndex::new(&schema, key).expect("validated schema cluster key"))
            .collect();
        let bitmaps = schema
            .bitmap_columns()
            .iter()
            .map(|&col| BitmapIndex::new(col, schema.columns()[col].ty))
            .collect();
        Self {
            schema,
            store,
            primary: PrimaryIndex::new(key_types),
            clusters,
            bitmaps,
        }
    }

    /// Primary-key hash index.
    pub fn primary_index(&self) -> &PrimaryIndex {
        &self.primary
    }

    /// Cluster indexes in schema declaration order.
    pub fn cluster_indexes(&self) -> &[ClusterIndex] {
        &self.clusters
    }

    /// Bitmap indexes in schema declaration order.
    pub fn bitmap_indexes(&self) -> &[BitmapIndex] {
        &self.bitmaps
    }

    /// Bitmap index for a column, if declared.
    pub fn bitmap_index_for_column(&self, col: usize) -> Option<&BitmapIndex> {
        self.bitmaps.iter().find(|b| b.column() == col)
    }

    /// Rebuilds dirty sorted arrays for all bitmap indexes.
    pub fn rebuild_dirty_indexes(&mut self) {
        for b in &mut self.bitmaps {
            b.rebuild_sorted();
        }
    }

    /// Hints that roughly `additional` more rows will be inserted (for
    /// example by a bulk NDJSON preload). Pre-sizes primary and cluster index
    /// shard tables so inserts avoid repeated rehash cascades; correctness and
    /// memory accounting are unaffected.
    pub fn reserve_rows(&mut self, additional: usize) {
        self.primary.reserve(additional);
        for cluster in &mut self.clusters {
            cluster.reserve(additional);
        }
    }

    fn map_index_error(&self, e: IndexError) -> TableError {
        match e {
            IndexError::DuplicateKey => TableError::DuplicateKey,
            IndexError::KeyWidthMismatch { expected, got } => {
                TableError::KeyWidthMismatch { expected, got }
            }
            IndexError::KeyTypeMismatch { col, expected, got } => {
                let schema_col = self
                    .schema
                    .primary_key_columns()
                    .get(col)
                    .copied()
                    .unwrap_or(col);
                TableError::KeyTypeMismatch {
                    col: schema_col,
                    expected,
                    got,
                }
            }
            other => TableError::Index(other),
        }
    }

    /// Table schema.
    pub fn schema(&self) -> &TableSchema {
        &self.schema
    }

    /// Shared schema handle.
    pub fn schema_arc(&self) -> &Arc<TableSchema> {
        &self.schema
    }

    /// Underlying row store.
    pub fn store(&self) -> &RowStore {
        &self.store
    }

    /// Mutable row store access (bypasses index maintenance; for tests only).
    #[doc(hidden)]
    pub fn store_mut(&mut self) -> &mut RowStore {
        &mut self.store
    }

    /// Number of live rows.
    pub fn live_count(&self) -> usize {
        self.store.live_count()
    }

    /// Number of allocated row slots.
    pub fn row_count(&self) -> usize {
        self.store.row_count()
    }

    /// Column index by name.
    pub fn column_index(&self, name: &str) -> Option<usize> {
        self.schema.column_index(name)
    }

    /// Column type by name.
    pub fn column_type(&self, name: &str) -> Option<ColumnType> {
        self.schema.column_type(name)
    }

    /// Resolves a JSON literal for a column using the schema and dictionary.
    pub fn resolve_value(
        &self,
        column: &str,
        json: &JsonValue,
        dict: &Dictionary,
    ) -> Result<Value, TableError> {
        let idx = self
            .schema
            .column_index(column)
            .ok_or_else(|| TableError::UnknownColumn(column.to_string()))?;
        let ty = self.schema.columns()[idx].ty;
        Value::from_json(ty, json, Some(dict)).map_err(TableError::Value)
    }

    /// Extracts and validates the primary key from a full row.
    pub fn extract_key(&self, values: &[Value]) -> Result<Vec<Value>, TableError> {
        if values.len() != self.schema.column_count() {
            return Err(StoreError::ValueCountMismatch {
                expected: self.schema.column_count(),
                got: values.len(),
            }
            .into());
        }
        let mut key = Vec::with_capacity(self.schema.primary_key_columns().len());
        for &col in self.schema.primary_key_columns() {
            let expected = self.schema.columns()[col].ty;
            let got = values[col].ty();
            if got != expected {
                return Err(TableError::KeyTypeMismatch { col, expected, got });
            }
            key.push(values[col]);
        }
        Ok(key)
    }

    fn validate_key(&self, key: &[Value]) -> Result<(), TableError> {
        let pk = self.schema.primary_key_columns();
        if key.len() != pk.len() {
            return Err(TableError::KeyWidthMismatch {
                expected: pk.len(),
                got: key.len(),
            });
        }
        for (&col, value) in pk.iter().zip(key) {
            let expected = self.schema.columns()[col].ty;
            let got = value.ty();
            if got != expected {
                return Err(TableError::KeyTypeMismatch { col, expected, got });
            }
        }
        Ok(())
    }

    /// Looks up a row by primary key, returning `None` if absent or invalid.
    pub fn lookup_key(&self, key: &[Value]) -> Option<RowId> {
        self.lookup_key_checked(key).ok().flatten()
    }

    /// Looks up a row by primary key with structured key validation errors.
    pub fn lookup_key_checked(&self, key: &[Value]) -> Result<Option<RowId>, TableError> {
        self.validate_key(key)?;
        self.primary.get(key).map_err(|e| self.map_index_error(e))
    }

    /// True if a row with this primary key exists.
    pub fn contains_key(&self, key: &[Value]) -> bool {
        self.lookup_key(key).is_some()
    }

    /// Inserts a new row; rejects duplicate primary keys.
    pub fn insert_row(&mut self, values: &[Value]) -> Result<RowId, TableError> {
        let row = self.insert_row_deferred(values)?;
        self.rebuild_dirty_indexes();
        Ok(row)
    }

    /// Like [`insert_row`](Self::insert_row) but leaves bitmap sorted arrays
    /// dirty for a later [`rebuild_dirty_indexes`](Self::rebuild_dirty_indexes)
    /// call (used by bulk loader and batch apply).
    pub fn insert_row_deferred(&mut self, values: &[Value]) -> Result<RowId, TableError> {
        let pk = self.schema.primary_key_columns();
        if pk.len() == 1 {
            let ncols = self.schema.column_count();
            if values.len() != ncols {
                return Err(StoreError::ValueCountMismatch {
                    expected: ncols,
                    got: values.len(),
                }
                .into());
            }
            let col = pk[0];
            let expected = self.schema.columns()[col].ty;
            let key_value = values[col];
            if key_value.ty() != expected {
                return Err(TableError::KeyTypeMismatch {
                    col,
                    expected,
                    got: key_value.ty(),
                });
            }
            let predicted = self.store.next_row_id()?;
            if !self
                .primary
                .try_insert_single(key_value, predicted)
                .map_err(|e| self.map_index_error(e))?
            {
                return Err(TableError::DuplicateKey);
            }
            let row = match self.store.insert_row(values) {
                Ok(row) => row,
                Err(e) => {
                    let _ = self.primary.erase(&[key_value]);
                    return Err(e.into());
                }
            };
            debug_assert_eq!(row, predicted);
            let clusters = &mut self.clusters;
            for cluster in clusters {
                cluster
                    .insert_row(row, values)
                    .map_err(|e| map_cluster_error(pk, e))?;
            }
            for idx in &mut self.bitmaps {
                let value = values[idx.column()];
                idx.insert(row, value).map_err(map_index_error_plain)?;
            }
            return Ok(row);
        }
        let key = self.extract_key(values)?;
        if self
            .primary
            .get(&key)
            .map_err(|e| self.map_index_error(e))?
            .is_some()
        {
            return Err(TableError::DuplicateKey);
        }
        let row = self.store.insert_row(values)?;
        self.primary
            .insert(&key, row)
            .map_err(|e| self.map_index_error(e))?;
        for cluster in &mut self.clusters {
            cluster
                .insert_row(row, values)
                .map_err(|e| map_cluster_error(pk, e))?;
        }
        for idx in &mut self.bitmaps {
            let value = values[idx.column()];
            idx.insert(row, value).map_err(map_index_error_plain)?;
        }
        Ok(row)
    }

    /// Inserts a new row or updates the existing row with the same key.
    pub fn upsert_row(&mut self, values: &[Value]) -> Result<UpsertOutcome, TableError> {
        let outcome = self.upsert_row_deferred(values)?;
        self.rebuild_dirty_indexes();
        Ok(outcome)
    }

    /// Deferred variant of [`upsert_row`](Self::upsert_row).
    pub fn upsert_row_deferred(&mut self, values: &[Value]) -> Result<UpsertOutcome, TableError> {
        let key = self.extract_key(values)?;
        if let Some(row) = self
            .primary
            .get(&key)
            .map_err(|e| self.map_index_error(e))?
        {
            let old_values = self.store.get_row(row)?;
            self.store.update_row(row, values)?;
            let pk_cols = self.schema.primary_key_columns().to_vec();
            for cluster in &mut self.clusters {
                cluster
                    .erase_row(row, &old_values)
                    .map_err(|e| map_cluster_error(&pk_cols, e))?;
                cluster
                    .insert_row(row, values)
                    .map_err(|e| map_cluster_error(&pk_cols, e))?;
            }
            for idx in &mut self.bitmaps {
                let col = idx.column();
                let old_v = old_values[col];
                let new_v = values[col];
                if old_v != new_v {
                    idx.erase(row, old_v).map_err(map_index_error_plain)?;
                    idx.insert(row, new_v).map_err(map_index_error_plain)?;
                }
            }
            Ok(UpsertOutcome::Updated(row))
        } else {
            let row = self.store.insert_row(values)?;
            self.primary
                .insert(&key, row)
                .map_err(|e| self.map_index_error(e))?;
            let pk_cols = self.schema.primary_key_columns().to_vec();
            for cluster in &mut self.clusters {
                cluster
                    .insert_row(row, values)
                    .map_err(|e| map_cluster_error(&pk_cols, e))?;
            }
            for idx in &mut self.bitmaps {
                let value = values[idx.column()];
                idx.insert(row, value).map_err(map_index_error_plain)?;
            }
            Ok(UpsertOutcome::Inserted(row))
        }
    }

    /// Deletes the row with this primary key; returns whether it existed.
    pub fn delete_by_key(&mut self, key: &[Value]) -> Result<bool, TableError> {
        let deleted = self.delete_by_key_deferred(key)?;
        if deleted {
            self.rebuild_dirty_indexes();
        }
        Ok(deleted)
    }

    /// Deferred variant of [`delete_by_key`](Self::delete_by_key).
    pub fn delete_by_key_deferred(&mut self, key: &[Value]) -> Result<bool, TableError> {
        self.validate_key(key)?;
        let Some(row) = self
            .primary
            .erase(key)
            .map_err(|e| self.map_index_error(e))?
        else {
            return Ok(false);
        };
        let old_values = self.store.get_row(row)?;
        let pk_cols = self.schema.primary_key_columns().to_vec();
        for cluster in &mut self.clusters {
            cluster
                .erase_row(row, &old_values)
                .map_err(|e| map_cluster_error(&pk_cols, e))?;
        }
        for idx in &mut self.bitmaps {
            let value = old_values[idx.column()];
            idx.erase(row, value).map_err(map_index_error_plain)?;
        }
        self.store.delete_row(row)?;
        Ok(true)
    }

    /// Applies a batch of upserts/deletes, rebuilding bitmap sorted arrays
    /// once at the end.
    pub fn apply_batch(&mut self, batch: &WriteBatch) -> Result<ApplyStats, TableError> {
        let mut stats = ApplyStats::default();
        let mut result = Ok(());
        for op in &batch.ops {
            let step = match op {
                WriteOp::Upsert(values) => self.upsert_row_deferred(values).map(|o| match o {
                    UpsertOutcome::Inserted(_) => stats.inserted += 1,
                    UpsertOutcome::Updated(_) => stats.updated += 1,
                }),
                WriteOp::Delete(key) => self.delete_by_key_deferred(key).map(|deleted| {
                    if deleted {
                        stats.deleted += 1;
                    }
                }),
            };
            if let Err(e) = step {
                result = Err(e);
                break;
            }
        }
        self.rebuild_dirty_indexes();
        result.map(|_| stats)
    }

    /// Applies `batch` to a copy-on-write clone of this table and returns the
    /// new table plus stats, without mutating `self`.
    ///
    /// Small sparse batches clone only the touched column chunks and index
    /// shards (`Arc::make_mut`); when the batch touches more than
    /// [`FULL_CLONE_THRESHOLD_NUMERATOR`]/[`FULL_CLONE_THRESHOLD_DENOMINATOR`]
    /// of live rows the fallback path takes a full deep clone up front.
    /// Errors discard the partially modified clone, so `self` is untouched.
    pub fn apply_batch_cow(&self, batch: &WriteBatch) -> Result<(Table, ApplyStats), TableError> {
        let live = self.live_count();
        let fallback = batch.len().saturating_mul(FULL_CLONE_THRESHOLD_DENOMINATOR)
            > live.saturating_mul(FULL_CLONE_THRESHOLD_NUMERATOR);
        let mut next = if fallback {
            self.deep_clone()
        } else {
            self.clone()
        };
        let stats = next.apply_batch(batch)?;
        Ok((next, stats))
    }

    /// Returns a copy of all values of a live row.
    pub fn get_row(&self, row: RowId) -> Result<Vec<Value>, StoreError> {
        self.store.get_row(row)
    }

    /// Returns a cell value for a live row.
    pub fn get_value(&self, row: RowId, col: usize) -> ValueRef<'_> {
        self.store.get_value(row, col)
    }

    /// Returns a cell value for a live row with structured errors.
    pub fn get_value_checked(&self, row: RowId, col: usize) -> Result<Value, StoreError> {
        self.store.get_value_checked(row, col)
    }

    /// Logical and unique heap usage computed in one pass over the store and
    /// indexes.
    pub(crate) fn memory_usage_pair(&self) -> (usize, usize) {
        let meta = std::mem::size_of::<Self>();
        let (mut logical, mut unique) = (meta, meta);
        let (l, u) = self.store.memory_usage_pair();
        logical += l;
        unique += u;
        let (l, u) = self.primary.memory_usage_pair();
        logical += l;
        unique += u;
        for cluster in &self.clusters {
            let (l, u) = cluster.memory_usage_pair();
            logical += l;
            unique += u;
        }
        for bitmap in &self.bitmaps {
            let (l, u) = bitmap.memory_usage_pair();
            logical += l;
            unique += u;
        }
        (logical, unique)
    }

    /// Approximate logical heap usage in bytes (all storage, indexes and
    /// bitmaps; chunks shared with other snapshots are counted in full).
    pub fn memory_usage(&self) -> usize {
        self.memory_usage_pair().0
    }

    /// Heap bytes exclusively owned by this table, excluding storage and
    /// index chunks shared copy-on-write with other snapshots.
    pub fn unique_memory_usage(&self) -> usize {
        self.memory_usage_pair().1
    }

    /// Deep copy that unshares every chunk and index shard so mutating the
    /// copy allocates no copy-on-write churn.
    pub fn deep_clone(&self) -> Self {
        Self {
            schema: Arc::clone(&self.schema),
            store: self.store.deep_clone(),
            primary: self.primary.deep_clone(),
            clusters: self.clusters.iter().map(ClusterIndex::deep_clone).collect(),
            bitmaps: self.bitmaps.iter().map(BitmapIndex::deep_clone).collect(),
        }
    }

    /// Verifies store and index invariants.
    pub fn check_invariants(&self) -> Result<(), String> {
        self.store.check_invariants()?;
        self.primary
            .check_invariants(&self.store, self.schema.primary_key_columns())?;
        for cluster in &self.clusters {
            cluster.check_invariants(&self.store)?;
        }
        for bitmap in &self.bitmaps {
            bitmap.check_invariants(&self.store)?;
        }
        Ok(())
    }

    /// Writes one table block: schema JSON, row store columns/liveness/free
    /// list, primary index shards, cluster index chunks and bitmap postings.
    pub(crate) fn write_snapshot<W: Write>(
        &self,
        w: &mut BinWriter<W>,
    ) -> Result<(), SnapshotError> {
        let schema_json = serde_json::to_string(self.schema.as_ref())
            .map_err(|e| SnapshotError::Schema(format!("serialize schema: {e}")))?;
        w.str(&schema_json)?;
        self.store.write_snapshot(w)?;
        self.primary.write_snapshot(w)?;
        w.u32(self.clusters.len() as u32)?;
        for cluster in &self.clusters {
            cluster.write_snapshot(w)?;
        }
        w.u32(self.bitmaps.len() as u32)?;
        for bitmap in &self.bitmaps {
            bitmap.write_snapshot(w)?;
        }
        Ok(())
    }

    /// Reads and validates a table block written by [`write_snapshot`].
    pub(crate) fn read_snapshot<R: Read>(r: &mut BinReader<R>) -> Result<Self, SnapshotError> {
        let schema_json = r.string("table schema JSON")?;
        let schema: TableSchema = serde_json::from_str(&schema_json)
            .map_err(|e| SnapshotError::Schema(format!("invalid embedded schema JSON: {e}")))?;
        let schema = Arc::new(schema);
        let name = schema.name().to_string();
        let store = RowStore::read_snapshot(r, Arc::clone(&schema))?;
        let key_types: Vec<ColumnType> = schema
            .primary_key_columns()
            .iter()
            .map(|&c| schema.columns()[c].ty)
            .collect();
        let primary = PrimaryIndex::read_snapshot(r, key_types, &store)?;
        let cluster_count = r.u32("cluster index count")? as usize;
        if cluster_count != schema.cluster_keys().len() {
            return Err(SnapshotError::Schema(format!(
                "table '{name}': snapshot has {cluster_count} cluster indexes, schema declares {}",
                schema.cluster_keys().len()
            )));
        }
        let mut clusters = Vec::with_capacity(cluster_count);
        for key in schema.cluster_keys() {
            clusters.push(ClusterIndex::read_snapshot(r, &schema, key, &store)?);
        }
        let bitmap_count = r.u32("bitmap index count")? as usize;
        if bitmap_count != schema.bitmap_columns().len() {
            return Err(SnapshotError::Schema(format!(
                "table '{name}': snapshot has {bitmap_count} bitmap indexes, schema declares {}",
                schema.bitmap_columns().len()
            )));
        }
        let mut bitmaps = Vec::with_capacity(bitmap_count);
        for &col in schema.bitmap_columns() {
            let ty = schema.columns()[col].ty;
            bitmaps.push(BitmapIndex::read_snapshot(r, col, ty, &store)?);
        }
        Ok(Self {
            schema,
            store,
            primary,
            clusters,
            bitmaps,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::{ColumnType, TableSchema};
    use crate::value::{Dictionary, Value, ValueError};

    fn schema() -> TableSchema {
        TableSchema::builder("t")
            .columns([
                ("k", ColumnType::U32),
                ("v", ColumnType::U64),
                ("tag", ColumnType::Tag32),
            ])
            .primary_key(["k"])
            .bitmap_columns(["tag"])
            .build()
            .unwrap()
    }

    fn row(k: u32, v: u64, tag: u32) -> Vec<Value> {
        vec![Value::U32(k), Value::U64(v), Value::Tag32(tag)]
    }

    #[test]
    fn insert_lookup_delete_by_key() {
        let mut t = Table::new(schema());
        let r0 = t.insert_row(&row(1, 10, 0)).unwrap();
        let r1 = t.insert_row(&row(2, 20, 1)).unwrap();
        assert_eq!(t.lookup_key(&[Value::U32(1)]), Some(r0));
        assert_eq!(t.lookup_key(&[Value::U32(2)]), Some(r1));
        assert_eq!(t.lookup_key(&[Value::U32(3)]), None);
        assert!(t.contains_key(&[Value::U32(1)]));
        assert_eq!(t.live_count(), 2);
        assert_eq!(t.row_count(), 2);
        assert_eq!(t.get_row(r0).unwrap(), row(1, 10, 0));
        assert!(matches!(
            t.insert_row(&row(1, 99, 0)),
            Err(TableError::DuplicateKey)
        ));
        assert!(t.delete_by_key(&[Value::U32(1)]).unwrap());
        assert!(!t.delete_by_key(&[Value::U32(1)]).unwrap());
        assert_eq!(t.live_count(), 1);
        assert_eq!(t.lookup_key(&[Value::U32(1)]), None);
        t.check_invariants().unwrap();
    }

    #[test]
    fn composite_key_validation_errors() {
        let mut t = Table::new(schema());
        assert!(matches!(
            t.lookup_key_checked(&[]),
            Err(TableError::KeyWidthMismatch {
                expected: 1,
                got: 0
            })
        ));
        assert!(matches!(
            t.lookup_key_checked(&[Value::U64(1)]),
            Err(TableError::KeyTypeMismatch { col: 0, .. })
        ));
        assert!(matches!(
            t.insert_row(&[Value::U32(1)]),
            Err(TableError::Store(
                crate::store::StoreError::ValueCountMismatch { .. }
            ))
        ));
        assert!(matches!(
            t.delete_by_key(&[Value::U64(1)]),
            Err(TableError::KeyTypeMismatch { .. })
        ));
    }

    #[test]
    fn update_row_via_upsert() {
        let mut t = Table::new(schema());
        let r = t.insert_row(&row(1, 10, 0)).unwrap();
        let outcome = t.upsert_row(&row(1, 11, 1)).unwrap();
        assert_eq!(outcome, UpsertOutcome::Updated(r));
        assert_eq!(t.get_row(r).unwrap(), row(1, 11, 1));
        let outcome = t.upsert_row(&row(2, 22, 2)).unwrap();
        assert!(matches!(outcome, UpsertOutcome::Inserted(_)));
        assert_eq!(t.live_count(), 2);
    }

    #[test]
    fn resolves_literals_against_schema_and_dictionary() {
        let mut t = Table::new(schema());
        let mut d = Dictionary::new();
        let tag = d.intern("blue");
        t.insert_row(&row(1, 10, tag)).unwrap();
        assert_eq!(t.column_index("v"), Some(1));
        assert_eq!(t.column_type("v"), Some(ColumnType::U64));
        let v = t
            .resolve_value("tag", &serde_json::json!("blue"), &d)
            .unwrap();
        assert_eq!(v, Value::Tag32(tag));
        assert!(matches!(
            t.resolve_value("tag", &serde_json::json!("missing"), &d),
            Err(TableError::Value(ValueError::UnknownTag(_)))
        ));
        assert!(matches!(
            t.resolve_value("missing", &serde_json::json!(1), &d),
            Err(TableError::UnknownColumn(_))
        ));
        assert!(matches!(
            t.resolve_value("v", &serde_json::json!("x"), &d),
            Err(TableError::Value(ValueError::TypeMismatch { .. }))
        ));
    }

    #[test]
    fn indexes_follow_upsert_and_delete() {
        let schema = TableSchema::builder("t")
            .columns([
                ("k", ColumnType::U32),
                ("h", ColumnType::U32),
                ("c", ColumnType::U32),
                ("tag", ColumnType::Tag32),
            ])
            .primary_key(["k"])
            .cluster_key(crate::schema::ClusterKey::new(["h"], ["c"], false))
            .bitmap_columns(["tag", "c"])
            .build()
            .unwrap();
        let mut t = Table::new(schema);
        let r1 = t
            .insert_row(&[
                Value::U32(1),
                Value::U32(10),
                Value::U32(1),
                Value::Tag32(0),
            ])
            .unwrap();
        let r2 = t
            .insert_row(&[
                Value::U32(2),
                Value::U32(10),
                Value::U32(2),
                Value::Tag32(0),
            ])
            .unwrap();
        // update non-key columns: moves cluster and bitmap postings
        t.upsert_row(&[
            Value::U32(1),
            Value::U32(20),
            Value::U32(2),
            Value::Tag32(1),
        ])
        .unwrap();
        assert_eq!(
            t.get_row(r1).unwrap(),
            vec![
                Value::U32(1),
                Value::U32(20),
                Value::U32(2),
                Value::Tag32(1)
            ]
        );
        assert!(
            t.cluster_indexes()[0]
                .seek_group(&[Value::U32(10)])
                .unwrap()
                .collect::<Vec<_>>()
                == vec![r2]
        );
        assert!(
            t.cluster_indexes()[0]
                .seek_group(&[Value::U32(20)])
                .unwrap()
                .collect::<Vec<_>>()
                == vec![r1]
        );
        assert_eq!(
            t.bitmap_index_for_column(3)
                .unwrap()
                .cardinality(Value::Tag32(0)),
            1
        );
        assert_eq!(
            t.bitmap_index_for_column(3)
                .unwrap()
                .cardinality(Value::Tag32(1)),
            1
        );
        assert_eq!(
            t.bitmap_index_for_column(2)
                .unwrap()
                .cardinality(Value::U32(2)),
            2
        );
        t.delete_by_key(&[Value::U32(2)]).unwrap();
        assert_eq!(
            t.bitmap_index_for_column(3)
                .unwrap()
                .cardinality(Value::Tag32(0)),
            0
        );
        assert!(t
            .bitmap_index_for_column(3)
            .unwrap()
            .eq_bitmap(Value::Tag32(0))
            .is_none());
        t.check_invariants().unwrap();
    }
}
