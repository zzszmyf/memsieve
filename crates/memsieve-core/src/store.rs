//! Columnar row store with dense `RowId`s, liveness bitset and free list.

use crate::column::ColumnData;
use crate::schema::{ColumnType, TableSchema};
use crate::snapshot::codec::{BinReader, BinWriter};
use crate::snapshot::SnapshotError;
use crate::value::{RowId, Value, ValueRef};
use roaring::RoaringBitmap;
use std::collections::HashSet;
use std::io::{Read, Write};
use std::sync::Arc;

/// Row-chunk size used to define structural-sharing boundaries (issue #15).
pub const CHUNK_SIZE: usize = 8192;

/// Chunk index containing `row`.
#[inline]
pub fn row_chunk(row: RowId) -> usize {
    row as usize / CHUNK_SIZE
}

/// Offset of `row` within its chunk.
#[inline]
pub fn row_offset_within_chunk(row: RowId) -> usize {
    row as usize % CHUNK_SIZE
}

/// Errors produced by row-store operations.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum StoreError {
    /// Row id is beyond the allocated slots.
    #[error("row {0} out of range")]
    RowOutOfRange(RowId),
    /// Row exists but is a tombstone.
    #[error("row {0} is not alive")]
    DeadRow(RowId),
    /// Column index is out of range.
    #[error("column {col} out of range (schema has {ncols} columns)")]
    ColumnOutOfRange {
        /// Requested column index.
        col: usize,
        /// Number of columns in the schema.
        ncols: usize,
    },
    /// Row values do not cover all columns.
    #[error("value count {got} does not match column count {expected}")]
    ValueCountMismatch {
        /// Expected number of values.
        expected: usize,
        /// Provided number of values.
        got: usize,
    },
    /// Value type does not match its column.
    #[error("type mismatch for column {col}: expected {expected}, got {got}")]
    TypeMismatch {
        /// Column index.
        col: usize,
        /// Column type.
        expected: ColumnType,
        /// Provided value type.
        got: ColumnType,
    },
    /// Primary-key columns may not be changed in place.
    #[error("cannot change key column {col} via update_row; delete and re-insert")]
    KeyChangeNotAllowed {
        /// Key column index.
        col: usize,
    },
    /// Row-id space exhausted.
    #[error("row id space exhausted")]
    TooManyRows,
}

/// Dense liveness bitmap over row slots with copy-on-write word storage.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Bitset {
    words: Arc<Vec<u64>>,
    bit_len: usize,
}

impl Bitset {
    /// Creates an empty bitset.
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets bit `index`, growing as necessary.
    pub fn insert(&mut self, index: u32) {
        let word = (index as usize) / 64;
        let mask = 1u64 << (index % 64);
        if word < self.words.len() && (self.words[word] & mask) != 0 {
            self.bit_len = self.bit_len.max(index as usize + 1);
            return;
        }
        let words = Arc::make_mut(&mut self.words);
        if word >= words.len() {
            words.resize(word + 1, 0);
        }
        words[word] |= mask;
        self.bit_len = self.bit_len.max(index as usize + 1);
    }

    /// Clears bit `index`; returns whether it was set.
    pub fn remove(&mut self, index: u32) -> bool {
        let word = (index as usize) / 64;
        if word >= self.words.len() {
            return false;
        }
        let mask = 1u64 << (index % 64);
        if (self.words[word] & mask) == 0 {
            return false;
        }
        Arc::make_mut(&mut self.words)[word] &= !mask;
        true
    }

    /// Tests bit `index`.
    #[inline]
    pub fn contains(&self, index: u32) -> bool {
        let word = (index as usize) / 64;
        word < self.words.len() && (self.words[word] & (1u64 << (index % 64))) != 0
    }

    /// Number of set bits.
    pub fn count_ones(&self) -> usize {
        self.words.iter().map(|w| w.count_ones() as usize).sum()
    }

    /// Highest tracked slot index + 1.
    pub fn bit_len(&self) -> usize {
        self.bit_len
    }

    /// Iterates set bits in ascending order.
    pub fn iter(&self) -> impl Iterator<Item = RowId> + '_ {
        let words: &[u64] = &self.words;
        let mut word_idx = 0usize;
        let mut word = 0u64;
        let mut base = 0usize;
        std::iter::from_fn(move || loop {
            if word != 0 {
                let tz = word.trailing_zeros();
                word &= word - 1;
                return Some((base + tz as usize) as RowId);
            }
            if word_idx >= words.len() {
                return None;
            }
            base = word_idx * 64;
            word = words[word_idx];
            word_idx += 1;
        })
    }

    /// Approximate heap usage in bytes.
    pub fn memory_usage(&self) -> usize {
        self.words.capacity() * std::mem::size_of::<u64>()
    }

    /// Heap bytes exclusively owned by this bitset (unshared word buffer).
    pub fn unique_memory_usage(&self) -> usize {
        if Arc::strong_count(&self.words) == 1 {
            self.memory_usage()
        } else {
            0
        }
    }

    /// Forces the word buffer to be uniquely owned.
    pub fn deep_clone(&self) -> Self {
        Self {
            words: Arc::new((*self.words).clone()),
            bit_len: self.bit_len,
        }
    }

    /// Raw word storage (little-endian serialization).
    pub(crate) fn words(&self) -> &[u64] {
        &self.words
    }

    /// Rebuilds a bitset from validated words and bit length.
    pub(crate) fn from_parts(words: Vec<u64>, bit_len: usize) -> Self {
        Self {
            words: Arc::new(words),
            bit_len,
        }
    }
}

/// Columnar row store.
///
/// Row ids are dense `u32` slots. Deleted slots are pushed onto a LIFO free
/// list and reused by the next insert. Columns are stored as copy-on-write
/// leaf chunks (`Vec<Arc<Chunk>>`, see [`crate::column::ColumnData`]) and the
/// liveness bitmap is copy-on-write as well, so cloning a store shares all
/// untouched chunks and a recycled id is only ever reused in a newer snapshot;
/// an older snapshot keeps observing the old row.
#[derive(Debug, Clone)]
pub struct RowStore {
    schema: Arc<TableSchema>,
    columns: Vec<ColumnData>,
    alive: Bitset,
    free: Vec<RowId>,
    live: usize,
}

impl RowStore {
    /// Creates an empty store for `schema`.
    pub fn new(schema: Arc<TableSchema>) -> Self {
        let columns = schema
            .columns()
            .iter()
            .map(|c| ColumnData::new(c.ty))
            .collect();
        Self {
            schema,
            columns,
            alive: Bitset::new(),
            free: Vec::new(),
            live: 0,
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

    /// Number of allocated row slots (including tombstones).
    pub fn row_count(&self) -> usize {
        self.columns.first().map_or(0, ColumnData::len)
    }

    /// Number of live rows.
    pub fn live_count(&self) -> usize {
        self.live
    }

    /// Row id that the next [`insert_row`](Self::insert_row) will use.
    pub(crate) fn next_row_id(&self) -> Result<RowId, StoreError> {
        match self.free.last() {
            Some(&id) => Ok(id),
            None => u32::try_from(self.row_count()).map_err(|_| StoreError::TooManyRows),
        }
    }

    /// Number of tombstoned slots on the free list.
    pub fn free_count(&self) -> usize {
        self.free.len()
    }

    /// Number of columns.
    pub fn column_count(&self) -> usize {
        self.columns.len()
    }

    /// Number of stored slots in column `col`.
    pub fn column_len(&self, col: usize) -> Option<usize> {
        self.columns.get(col).map(ColumnData::len)
    }

    /// True if `row` is an allocated live slot.
    pub fn is_alive(&self, row: RowId) -> bool {
        self.alive.contains(row)
    }

    /// Inserts a complete row and returns its dense row id.
    ///
    /// Reuses the most recently freed row id (LIFO) if any, otherwise
    /// appends. All values are validated before any column is mutated.
    pub fn insert_row(&mut self, values: &[Value]) -> Result<RowId, StoreError> {
        self.validate_row(values)?;
        let row_count = self.row_count();
        let id = match self.free.pop() {
            Some(id) => id,
            None => {
                let id = u32::try_from(row_count).map_err(|_| StoreError::TooManyRows)?;
                for (col, value) in self.columns.iter_mut().zip(values.iter()) {
                    col.push(*value).map_err(|e| match e {
                        StoreError::TypeMismatch { expected, got, .. } => {
                            StoreError::TypeMismatch {
                                col: 0,
                                expected,
                                got,
                            }
                        }
                        other => other,
                    })?;
                }
                self.alive.insert(id);
                self.live += 1;
                return Ok(id);
            }
        };
        for (col, value) in self.columns.iter_mut().zip(values.iter()) {
            col.set(id as usize, *value)?;
        }
        self.alive.insert(id);
        self.live += 1;
        Ok(id)
    }

    /// Updates non-key columns of a live row, keeping its `RowId`.
    ///
    /// `values` is a full row; key columns must be unchanged, otherwise
    /// [`StoreError::KeyChangeNotAllowed`] is returned and nothing is modified.
    pub fn update_row(&mut self, row: RowId, values: &[Value]) -> Result<(), StoreError> {
        self.validate_row(values)?;
        self.check_row_alive(row)?;
        let idx = row as usize;
        for &key_col in self.schema.primary_key_columns() {
            let current = self.columns.get(key_col).and_then(|c| c.get(idx)).ok_or(
                StoreError::ColumnOutOfRange {
                    col: key_col,
                    ncols: self.columns.len(),
                },
            )?;
            if current != values[key_col] {
                return Err(StoreError::KeyChangeNotAllowed { col: key_col });
            }
        }
        for (col_idx, (col, value)) in self.columns.iter_mut().zip(values.iter()).enumerate() {
            col.set(idx, *value).map_err(|e| match e {
                StoreError::TypeMismatch { expected, got, .. } => StoreError::TypeMismatch {
                    col: col_idx,
                    expected,
                    got,
                },
                other => other,
            })?;
        }
        Ok(())
    }

    /// Marks a live row dead, pushes its id onto the free list and decrements
    /// the live count. Returns an error for out-of-range or dead rows.
    pub fn delete_row(&mut self, row: RowId) -> Result<(), StoreError> {
        if row as usize >= self.row_count() {
            return Err(StoreError::RowOutOfRange(row));
        }
        if !self.alive.remove(row) {
            return Err(StoreError::DeadRow(row));
        }
        self.free.push(row);
        self.live -= 1;
        Ok(())
    }

    /// Returns a non-allocating view of a cell. Dead or out-of-range slots
    /// yield [`ValueRef::Null`].
    #[inline]
    pub fn get_value(&self, row: RowId, col: usize) -> ValueRef<'_> {
        if !self.alive.contains(row) {
            return ValueRef::Null;
        }
        self.columns
            .get(col)
            .map_or(ValueRef::Null, |c| c.get_ref(row as usize))
    }

    /// Returns the value of a live cell, with structured errors.
    pub fn get_value_checked(&self, row: RowId, col: usize) -> Result<Value, StoreError> {
        self.check_row_alive(row)?;
        if col >= self.columns.len() {
            return Err(StoreError::ColumnOutOfRange {
                col,
                ncols: self.columns.len(),
            });
        }
        self.columns[col]
            .get(row as usize)
            .ok_or(StoreError::RowOutOfRange(row))
    }

    /// Returns a cell value looked up by column name.
    pub fn get_value_by_name(&self, row: RowId, name: &str) -> Option<Value> {
        let col = self.schema.column_index(name)?;
        self.get_value_checked(row, col).ok()
    }

    /// Materializes all values of a live row.
    pub fn get_row(&self, row: RowId) -> Result<Vec<Value>, StoreError> {
        self.check_row_alive(row)?;
        let idx = row as usize;
        self.columns
            .iter()
            .map(|c| c.get(idx).ok_or(StoreError::RowOutOfRange(row)))
            .collect()
    }

    /// Projects selected columns of a live row. Allocates only the returned
    /// vector; values themselves are copyable views.
    pub fn project(&self, row: RowId, cols: &[usize]) -> Result<Vec<ValueRef<'_>>, StoreError> {
        self.check_row_alive(row)?;
        let ncols = self.columns.len();
        let mut out = Vec::with_capacity(cols.len());
        for &col in cols {
            if col >= ncols {
                return Err(StoreError::ColumnOutOfRange { col, ncols });
            }
            out.push(self.columns[col].get_ref(row as usize));
        }
        Ok(out)
    }

    /// Iterates live row ids in ascending order.
    pub fn iter_live(&self) -> impl Iterator<Item = RowId> + '_ {
        self.alive.iter()
    }

    /// All live row ids as a roaring bitmap.
    pub fn live_roaring(&self) -> RoaringBitmap {
        self.alive.iter().collect()
    }

    /// Logical and unique heap usage computed in one pass over columns.
    pub(crate) fn memory_usage_pair(&self) -> (usize, usize) {
        let meta =
            self.free.capacity() * std::mem::size_of::<RowId>() + std::mem::size_of::<Self>();
        let (mut logical, mut unique) = (meta, meta);
        for col in &self.columns {
            let (l, u) = col.memory_usage_pair();
            logical += l;
            unique += u;
        }
        logical += self.alive.memory_usage();
        unique += self.alive.unique_memory_usage();
        (logical, unique)
    }

    /// Approximate heap memory held by the store in bytes.
    pub fn memory_usage(&self) -> usize {
        self.memory_usage_pair().0
    }

    /// Heap bytes exclusively owned by this store (unshared column chunks and
    /// bitset words plus private metadata).
    pub fn unique_memory_usage(&self) -> usize {
        self.memory_usage_pair().1
    }

    /// Deep copy that unshares every column chunk and the liveness bitset.
    pub fn deep_clone(&self) -> Self {
        Self {
            schema: Arc::clone(&self.schema),
            columns: self.columns.iter().map(ColumnData::deep_clone).collect(),
            alive: self.alive.deep_clone(),
            free: self.free.clone(),
            live: self.live,
        }
    }

    /// Writes the row store block: row/live counts, liveness bitset, free list
    /// and raw column chunks.
    pub(crate) fn write_snapshot<W: Write>(
        &self,
        w: &mut BinWriter<W>,
    ) -> Result<(), SnapshotError> {
        w.u64(self.row_count() as u64)?;
        w.u64(self.live as u64)?;
        w.u64(self.alive.bit_len() as u64)?;
        let words = self.alive.words();
        w.u32(words.len() as u32)?;
        for &word in words {
            w.u64(word)?;
        }
        w.u32(self.free.len() as u32)?;
        for &id in &self.free {
            w.u32(id)?;
        }
        w.u32(self.columns.len() as u32)?;
        for col in &self.columns {
            col.write_snapshot(w)?;
        }
        Ok(())
    }

    /// Reads and validates a row store block written by [`write_snapshot`].
    pub(crate) fn read_snapshot<R: Read>(
        r: &mut BinReader<R>,
        schema: Arc<TableSchema>,
    ) -> Result<Self, SnapshotError> {
        let table = schema.name().to_string();
        let row_count_u64 = r.u64("row count")?;
        if row_count_u64 > u64::from(u32::MAX) {
            return Err(SnapshotError::Corrupt(format!(
                "table '{table}': row count {row_count_u64} exceeds u32 row-id space"
            )));
        }
        let row_count = row_count_u64 as usize;
        let live_u64 = r.u64("live row count")?;
        if live_u64 > row_count_u64 {
            return Err(SnapshotError::Corrupt(format!(
                "table '{table}': live row count {live_u64} exceeds row count {row_count_u64}"
            )));
        }
        let live = live_u64 as usize;
        let bit_len_u64 = r.u64("alive bit length")?;
        if bit_len_u64 > row_count_u64 {
            return Err(SnapshotError::Corrupt(format!(
                "table '{table}': alive bitset tracks {bit_len_u64} slots but row count is {row_count_u64}"
            )));
        }
        let bit_len = bit_len_u64 as usize;
        let word_count = r.u32("alive word count")? as usize;
        let expected_words = bit_len.div_ceil(64);
        if word_count != expected_words {
            return Err(SnapshotError::Corrupt(format!(
                "table '{table}': alive bitset has {word_count} words, expected {expected_words}"
            )));
        }
        if (word_count as u64).saturating_mul(8) > r.remaining() {
            return Err(SnapshotError::Corrupt(format!(
                "table '{table}': alive bitset data exceeds remaining snapshot bytes"
            )));
        }
        let mut words = Vec::with_capacity(word_count);
        for _ in 0..word_count {
            words.push(r.u64("alive bitset word")?);
        }
        if let Some(&last) = words.last() {
            let stray = bit_len % 64;
            if stray != 0 && (last >> stray) != 0 {
                return Err(SnapshotError::Corrupt(format!(
                    "table '{table}': alive bitset has set bits beyond slot {bit_len}"
                )));
            }
        }
        let alive = Bitset::from_parts(words, bit_len);
        if alive.count_ones() != live {
            return Err(SnapshotError::Corrupt(format!(
                "table '{table}': live count {live} disagrees with alive bitset {}",
                alive.count_ones()
            )));
        }
        let free_count = r.u32("free list length")? as usize;
        if free_count + live != row_count {
            return Err(SnapshotError::Corrupt(format!(
                "table '{table}': free list {free_count} + live {live} != row count {row_count}"
            )));
        }
        if (free_count as u64).saturating_mul(4) > r.remaining() {
            return Err(SnapshotError::Corrupt(format!(
                "table '{table}': free list exceeds remaining snapshot bytes"
            )));
        }
        let mut free = Vec::with_capacity(free_count);
        let mut seen = HashSet::with_capacity(free_count);
        for _ in 0..free_count {
            let id = r.u32("free row id")?;
            if id as usize >= row_count {
                return Err(SnapshotError::Corrupt(format!(
                    "table '{table}': free row id {id} out of range (row_count {row_count})"
                )));
            }
            if alive.contains(id) {
                return Err(SnapshotError::Corrupt(format!(
                    "table '{table}': free row id {id} is alive"
                )));
            }
            if !seen.insert(id) {
                return Err(SnapshotError::Corrupt(format!(
                    "table '{table}': free row id {id} appears twice"
                )));
            }
            free.push(id);
        }
        let ncols = r.u32("column count")? as usize;
        if ncols != schema.column_count() {
            return Err(SnapshotError::Schema(format!(
                "table '{table}': snapshot has {ncols} columns, schema declares {}",
                schema.column_count()
            )));
        }
        let mut columns = Vec::with_capacity(ncols);
        for def in schema.columns() {
            let ctx = format!("table '{table}' column '{}'", def.name);
            columns.push(ColumnData::read_snapshot(r, def.ty, row_count, &ctx)?);
        }
        let store = Self {
            schema,
            columns,
            alive,
            free,
            live,
        };
        store
            .check_invariants()
            .map_err(|m| SnapshotError::Corrupt(format!("table '{table}': {m}")))?;
        Ok(store)
    }

    /// Verifies internal consistency; returns a description of the first
    /// violation found.
    pub fn check_invariants(&self) -> Result<(), String> {
        let n = self.row_count();
        if self.columns.iter().any(|c| c.len() != n) {
            return Err("column lengths differ".to_string());
        }
        if self.alive.bit_len() > n {
            return Err(format!(
                "alive bitmap tracks {} slots but store has {n}",
                self.alive.bit_len()
            ));
        }
        if self.live != self.alive.count_ones() {
            return Err(format!(
                "live counter {} disagrees with alive bitset {}",
                self.live,
                self.alive.count_ones()
            ));
        }
        let mut seen = std::collections::HashSet::new();
        for &id in &self.free {
            if id as usize >= n {
                return Err(format!("free id {id} out of range"));
            }
            if self.alive.contains(id) {
                return Err(format!("free id {id} is alive"));
            }
            if !seen.insert(id) {
                return Err(format!("free id {id} appears twice"));
            }
        }
        if self.free.len() + self.live != n {
            return Err(format!(
                "free {} + live {} != row_count {n}",
                self.free.len(),
                self.live
            ));
        }
        Ok(())
    }

    fn check_row_alive(&self, row: RowId) -> Result<(), StoreError> {
        if row as usize >= self.row_count() {
            return Err(StoreError::RowOutOfRange(row));
        }
        if !self.alive.contains(row) {
            return Err(StoreError::DeadRow(row));
        }
        Ok(())
    }

    fn validate_row(&self, values: &[Value]) -> Result<(), StoreError> {
        if values.len() != self.columns.len() {
            return Err(StoreError::ValueCountMismatch {
                expected: self.columns.len(),
                got: values.len(),
            });
        }
        for (col, (value, column)) in values.iter().zip(&self.columns).enumerate() {
            if value.ty() != column.ty() {
                return Err(StoreError::TypeMismatch {
                    col,
                    expected: column.ty(),
                    got: value.ty(),
                });
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::{ColumnType, TableSchema};
    use crate::value::Value;
    use proptest::prelude::*;
    use std::sync::Arc;

    fn schema() -> Arc<TableSchema> {
        Arc::new(
            TableSchema::builder("t")
                .columns([
                    ("k", ColumnType::U32),
                    ("a", ColumnType::U64),
                    ("b", ColumnType::I64),
                    ("c", ColumnType::F64),
                    ("d", ColumnType::Bool),
                    ("t", ColumnType::Tag32),
                ])
                .primary_key(["k"])
                .build()
                .unwrap(),
        )
    }

    fn row(k: u32, a: u64, b: i64, c: f64, d: bool, t: u32) -> Vec<Value> {
        vec![
            Value::U32(k),
            Value::U64(a),
            Value::I64(b),
            Value::F64(c),
            Value::Bool(d),
            Value::Tag32(t),
        ]
    }

    #[test]
    fn insert_get_project_and_counts() {
        let mut s = RowStore::new(schema());
        assert_eq!(s.live_count(), 0);
        assert_eq!(s.row_count(), 0);
        assert_eq!(s.schema().name(), "t");
        let r0 = s.insert_row(&row(1, 10, -5, 1.5, true, 7)).unwrap();
        let r1 = s.insert_row(&row(2, 20, 6, f64::NAN, false, 8)).unwrap();
        assert_eq!((r0, r1), (0, 1));
        assert_eq!(s.live_count(), 2);
        assert_eq!(s.row_count(), 2);
        assert_eq!(s.get_value(r0, 0), Value::U32(1));
        assert_eq!(s.get_value(r1, 3), Value::F64(f64::NAN));
        assert_eq!(s.get_value(r0, 1), Value::U64(10));
        assert_eq!(s.get_value(r0, 5), Value::Tag32(7));
        assert_eq!(s.get_value(r0, 1).to_value(), Some(Value::U64(10)));
        assert_eq!(
            s.project(r1, &[0, 2, 4, 5]).unwrap(),
            vec![
                crate::value::ValueRef::U32(2),
                crate::value::ValueRef::I64(6),
                crate::value::ValueRef::Bool(false),
                crate::value::ValueRef::Tag32(8),
            ]
        );
        assert_eq!(s.get_row(r0).unwrap(), row(1, 10, -5, 1.5, true, 7));
    }

    #[test]
    fn delete_frees_id_and_reinsert_reuses_lifo() {
        let mut s = RowStore::new(schema());
        let r0 = s.insert_row(&row(0, 0, 0, 0.0, false, 0)).unwrap();
        let r1 = s.insert_row(&row(1, 1, 1, 1.0, true, 1)).unwrap();
        let r2 = s.insert_row(&row(2, 2, 2, 2.0, false, 2)).unwrap();
        assert_eq!((r0, r1, r2), (0, 1, 2));
        s.delete_row(r1).unwrap();
        s.delete_row(r0).unwrap();
        assert_eq!(s.live_count(), 1);
        assert_eq!(s.row_count(), 3);
        assert_eq!(s.free_count(), 2);
        assert_eq!(s.get_value(r0, 0), crate::value::ValueRef::Null);
        assert_eq!(s.get_value(r1, 0), crate::value::ValueRef::Null);
        assert!(matches!(s.delete_row(r0), Err(StoreError::DeadRow(0))));
        assert!(matches!(
            s.delete_row(99),
            Err(StoreError::RowOutOfRange(99))
        ));
        // LIFO: last freed (0) is reused first.
        let r3 = s.insert_row(&row(3, 3, 3, 3.0, true, 3)).unwrap();
        assert_eq!(r3, 0);
        assert_eq!(s.get_value(r3, 0), Value::U32(3));
        assert_eq!(s.row_count(), 3);
        let r4 = s.insert_row(&row(4, 4, 4, 4.0, true, 4)).unwrap();
        assert_eq!(r4, 1);
        let r5 = s.insert_row(&row(5, 5, 5, 5.0, true, 5)).unwrap();
        assert_eq!(r5, 3);
        assert_eq!(s.live_count(), 4);
    }

    #[test]
    fn update_keeps_rowid_and_rejects_key_change() {
        let mut s = RowStore::new(schema());
        let r = s.insert_row(&row(1, 10, -5, 1.5, true, 7)).unwrap();
        s.update_row(r, &row(1, 11, 5, -2.5, false, 9)).unwrap();
        assert_eq!(r, 0);
        assert_eq!(s.get_row(r).unwrap(), row(1, 11, 5, -2.5, false, 9));
        let err = s.update_row(r, &row(2, 11, 5, -2.5, false, 9)).unwrap_err();
        assert!(matches!(err, StoreError::KeyChangeNotAllowed { col: 0 }));
        // failed update must not partially modify
        assert_eq!(s.get_row(r).unwrap(), row(1, 11, 5, -2.5, false, 9));
        s.delete_row(r).unwrap();
        assert!(matches!(
            s.update_row(r, &row(1, 0, 0, 0.0, false, 0)),
            Err(StoreError::DeadRow(0))
        ));
    }

    #[test]
    fn rejects_bad_widths_types_and_columns() {
        let mut s = RowStore::new(schema());
        assert!(matches!(
            s.insert_row(&[Value::U32(1)]),
            Err(StoreError::ValueCountMismatch {
                expected: 6,
                got: 1
            })
        ));
        let mut bad = row(1, 2, 3, 4.0, true, 5);
        bad[1] = Value::U32(2);
        assert!(matches!(
            s.insert_row(&bad),
            Err(StoreError::TypeMismatch { col: 1, .. })
        ));
        assert_eq!(s.live_count(), 0);
        assert_eq!(s.row_count(), 0);
        let r = s.insert_row(&row(1, 2, 3, 4.0, true, 5)).unwrap();
        assert!(matches!(
            s.get_value_checked(r, 9),
            Err(StoreError::ColumnOutOfRange { col: 9, ncols: 6 })
        ));
        assert!(matches!(
            s.project(r, &[0, 9]),
            Err(StoreError::ColumnOutOfRange { col: 9, ncols: 6 })
        ));
        assert!(!s.is_alive(1));
        assert!(s.is_alive(r));
        assert_eq!(s.get_value(r, 9), crate::value::ValueRef::Null);
    }

    #[test]
    fn get_value_by_name_and_column_order() {
        let mut s = RowStore::new(schema());
        let r = s.insert_row(&row(1, 2, 3, 4.0, true, 5)).unwrap();
        assert_eq!(s.get_value_by_name(r, "b"), Some(Value::I64(3)));
        assert_eq!(s.get_value_by_name(r, "missing"), None);
        assert_eq!(s.column_count(), 6);
        assert_eq!(s.column_len(0), Some(1));
    }

    #[test]
    fn memory_usage_is_positive_and_invariants_hold() {
        let mut s = RowStore::new(schema());
        for i in 0..100u32 {
            s.insert_row(&row(i, i as u64, i as i64, i as f64, i % 2 == 0, i))
                .unwrap();
        }
        s.delete_row(50).unwrap();
        assert!(s.memory_usage() > 0);
        s.check_invariants().unwrap();
        let live: Vec<RowId> = s.iter_live().collect();
        assert_eq!(live.len(), 99);
        assert!(!live.contains(&50));
        assert!(live.windows(2).all(|w| w[0] < w[1]));
        let rb = s.live_roaring();
        assert_eq!(rb.len() as usize, 99);
        assert!(!rb.contains(50));
        assert!(rb.contains(0));
    }

    #[test]
    fn chunk_helpers() {
        assert_eq!(CHUNK_SIZE, 8192);
        assert_eq!(row_chunk(0), 0);
        assert_eq!(row_chunk(CHUNK_SIZE as u32 - 1), 0);
        assert_eq!(row_chunk(CHUNK_SIZE as u32), 1);
        assert_eq!(row_offset_within_chunk(CHUNK_SIZE as u32 + 5), 5);
    }

    // ---- property test against a naive model ----

    #[derive(Debug, Clone)]
    enum Op {
        Insert(u32, u64, i64, f64, bool, u32),
        Update(usize, u64, i64, f64, bool, u32),
        Delete(usize),
    }

    fn op_strategy() -> impl Strategy<Value = Op> {
        prop_oneof![
            3 => any::<(u32, u64, i64, f64, bool, u32)>()
                .prop_map(|(k, a, b, c, d, t)| Op::Insert(k, a, b, c, d, t)),
            4 => any::<(u32, u64, i64, f64, bool, u32)>()
                .prop_map(|(w, a, b, c, d, t)| Op::Update(w as usize, a, b, c, d, t)),
            3 => any::<u32>().prop_map(|w| Op::Delete(w as usize)),
        ]
    }

    struct Model {
        rows: Vec<Option<Vec<Value>>>,
        free: Vec<RowId>,
    }

    impl Model {
        fn new() -> Self {
            Self {
                rows: Vec::new(),
                free: Vec::new(),
            }
        }
        fn live_ids(&self) -> Vec<RowId> {
            self.rows
                .iter()
                .enumerate()
                .filter_map(|(i, r)| r.as_ref().map(|_| i as RowId))
                .collect()
        }
        fn insert(&mut self, values: Vec<Value>) -> RowId {
            if let Some(id) = self.free.pop() {
                self.rows[id as usize] = Some(values);
                id
            } else {
                let id = self.rows.len() as RowId;
                self.rows.push(Some(values));
                id
            }
        }
        fn delete(&mut self, id: RowId) {
            self.rows[id as usize] = None;
            self.free.push(id);
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig { cases: crate::proptest_cases(), ..ProptestConfig::default() })]
        #[test]
        fn model_based_ops_match_naive_store(ops in prop::collection::vec(op_strategy(), 0..120)) {
            let mut s = RowStore::new(schema());
            let mut m = Model::new();
            for op in ops {
                match op {
                    Op::Insert(k, a, b, c, d, t) => {
                        let vals = row(k, a, b, c, d, t);
                        let got = s.insert_row(&vals).unwrap();
                        let want = m.insert(vals);
                        prop_assert_eq!(got, want);
                    }
                    Op::Update(w, a, b, c, d, t) => {
                        let live = m.live_ids();
                        if live.is_empty() { continue; }
                        let id = live[w % live.len()];
                        let key = m.rows[id as usize].as_ref().unwrap()[0];
                        let mut vals = row(0, a, b, c, d, t);
                        vals[0] = key;
                        s.update_row(id, &vals).unwrap();
                        m.rows[id as usize] = Some(vals);
                    }
                    Op::Delete(w) => {
                        let live = m.live_ids();
                        if live.is_empty() { continue; }
                        let id = live[w % live.len()];
                        s.delete_row(id).unwrap();
                        m.delete(id);
                    }
                }
                prop_assert_eq!(s.live_count(), m.live_ids().len());
                prop_assert_eq!(s.row_count(), m.rows.len());
                for (i, slot) in m.rows.iter().enumerate() {
                    let id = i as RowId;
                    match slot {
                        Some(vals) => {
                            prop_assert!(s.is_alive(id));
                            prop_assert_eq!(s.get_row(id).unwrap(), vals.clone());
                        }
                        None => {
                            prop_assert!(!s.is_alive(id));
                            prop_assert_eq!(s.get_value(id, 0), crate::value::ValueRef::Null);
                        }
                    }
                }
                s.check_invariants().unwrap();
            }
        }
    }
}
