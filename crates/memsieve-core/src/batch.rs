//! Write batches applied to a table.

use crate::table::{Table, TableError, UpsertOutcome};
use crate::value::Value;
use serde::{Deserialize, Serialize};

/// One operation in a [`WriteBatch`].
#[derive(Debug, Clone, PartialEq)]
pub enum WriteOp {
    /// Insert a new row or update the row with the same primary key.
    Upsert(Vec<Value>),
    /// Delete the row identified by primary-key values.
    Delete(Vec<Value>),
}

/// A sequence of upserts and deletes.
///
/// Operations are applied in order. Duplicate keys within a batch follow
/// last-wins semantics; deletes of missing keys are no-ops. Each operation is
/// applied atomically (a failing operation leaves the table unchanged), but a
/// batch is not rolled back as a whole if a later operation fails.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct WriteBatch {
    /// Ordered operations.
    pub ops: Vec<WriteOp>,
}

/// Counts of effects produced by applying a [`WriteBatch`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApplyStats {
    /// New rows inserted.
    pub inserted: usize,
    /// Existing rows updated.
    pub updated: usize,
    /// Existing rows deleted (missing keys are not counted).
    pub deleted: usize,
}

impl WriteBatch {
    /// Creates an empty batch.
    pub fn new() -> Self {
        Self::default()
    }

    /// Appends an upsert and returns the batch (builder style).
    pub fn upsert(mut self, values: Vec<Value>) -> Self {
        self.ops.push(WriteOp::Upsert(values));
        self
    }

    /// Appends a delete-by-key and returns the batch (builder style).
    pub fn delete(mut self, key: Vec<Value>) -> Self {
        self.ops.push(WriteOp::Delete(key));
        self
    }

    /// Appends an upsert in place.
    pub fn push_upsert(&mut self, values: Vec<Value>) {
        self.ops.push(WriteOp::Upsert(values));
    }

    /// Appends a delete-by-key in place.
    pub fn push_delete(&mut self, key: Vec<Value>) {
        self.ops.push(WriteOp::Delete(key));
    }

    /// Number of operations.
    pub fn len(&self) -> usize {
        self.ops.len()
    }

    /// True when there are no operations.
    pub fn is_empty(&self) -> bool {
        self.ops.is_empty()
    }

    /// Applies every operation in order and returns effect counts.
    pub fn apply(&self, table: &mut Table) -> Result<ApplyStats, TableError> {
        let mut stats = ApplyStats::default();
        for op in &self.ops {
            match op {
                WriteOp::Upsert(values) => match table.upsert_row(values)? {
                    UpsertOutcome::Inserted(_) => stats.inserted += 1,
                    UpsertOutcome::Updated(_) => stats.updated += 1,
                },
                WriteOp::Delete(key) => {
                    if table.delete_by_key(key)? {
                        stats.deleted += 1;
                    }
                }
            }
        }
        Ok(stats)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::{ColumnType, TableSchema};
    use crate::table::{Table, TableError};
    use crate::value::Value;

    fn schema() -> TableSchema {
        TableSchema::builder("t")
            .columns([("k", ColumnType::U32), ("v", ColumnType::U64)])
            .primary_key(["k"])
            .build()
            .unwrap()
    }

    fn row(k: u32, v: u64) -> Vec<Value> {
        vec![Value::U32(k), Value::U64(v)]
    }

    #[test]
    fn upsert_insert_update_delete_in_one_batch() {
        let mut t = Table::new(schema());
        t.insert_row(&row(1, 10)).unwrap();
        t.insert_row(&row(2, 20)).unwrap();
        t.insert_row(&row(3, 30)).unwrap();
        let batch = WriteBatch::new()
            .upsert(row(1, 11))
            .upsert(row(4, 40))
            .delete(vec![Value::U32(2)])
            .delete(vec![Value::U32(99)]);
        let stats = batch.apply(&mut t).unwrap();
        assert_eq!(
            stats,
            ApplyStats {
                inserted: 1,
                updated: 1,
                deleted: 1
            }
        );
        assert_eq!(t.live_count(), 3);
        assert_eq!(
            t.get_row(t.lookup_key(&[Value::U32(1)]).unwrap()).unwrap(),
            row(1, 11)
        );
        assert_eq!(
            t.get_row(t.lookup_key(&[Value::U32(4)]).unwrap()).unwrap(),
            row(4, 40)
        );
        assert_eq!(t.lookup_key(&[Value::U32(2)]), None);
        assert_eq!(
            t.get_row(t.lookup_key(&[Value::U32(3)]).unwrap()).unwrap(),
            row(3, 30)
        );
        t.check_invariants().unwrap();
    }

    #[test]
    fn duplicate_keys_within_batch_are_last_wins() {
        let mut t = Table::new(schema());
        let batch = WriteBatch::new()
            .upsert(row(1, 10))
            .upsert(row(1, 20))
            .delete(vec![Value::U32(1)])
            .upsert(row(1, 30));
        let stats = batch.apply(&mut t).unwrap();
        assert_eq!(
            stats,
            ApplyStats {
                inserted: 2,
                updated: 1,
                deleted: 1
            }
        );
        assert_eq!(t.live_count(), 1);
        assert_eq!(
            t.get_row(t.lookup_key(&[Value::U32(1)]).unwrap()).unwrap(),
            row(1, 30)
        );
    }

    #[test]
    fn batch_errors_are_structured_and_atomic_per_op() {
        let mut t = Table::new(schema());
        let batch = WriteBatch::new()
            .upsert(row(1, 10))
            .upsert(vec![Value::U32(2)]); // wrong width
                                          // first op applied, failing op returns error without corrupting table
        assert!(matches!(batch.apply(&mut t), Err(TableError::Store(_))));
        assert_eq!(t.live_count(), 1);
        t.check_invariants().unwrap();
    }

    #[test]
    fn empty_batch_and_accessors() {
        let b = WriteBatch::default();
        assert!(b.is_empty());
        assert_eq!(b.len(), 0);
        let mut t = Table::new(schema());
        assert_eq!(
            b.apply(&mut t).unwrap(),
            ApplyStats {
                inserted: 0,
                updated: 0,
                deleted: 0
            }
        );
        let b = WriteBatch::new()
            .upsert(row(1, 1))
            .delete(vec![Value::U32(1)]);
        assert_eq!(b.len(), 2);
        assert!(!b.is_empty());
    }
}
