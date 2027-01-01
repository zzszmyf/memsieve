//! Naive reference implementation used as a correctness oracle in tests.
//!
//! Deliberately simple and slow: rows are `BTreeMap<column name, Value>` and
//! filtering/joining use linear scans and nested loops. Every optimization in
//! the engine is expected to produce identical results to this module.

use crate::batch::{ApplyStats, WriteBatch, WriteOp};
use crate::query::predicate::Predicate;
use crate::query::{JoinKind, JoinSpec};
use crate::schema::TableSchema;
use crate::table::Table;
use crate::value::{RowId, Value};
use std::collections::BTreeMap;

/// Naive table: dense row-id slots containing column-name maps.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NaiveTable {
    schema: TableSchema,
    /// Row slots; `None` marks a deleted slot. Kept dense so naive results
    /// can be compared with engine `RowId` sets directly.
    rows: Vec<Option<BTreeMap<String, Value>>>,
}

fn unqualified(name: &str) -> &str {
    name.rsplit('.').next().unwrap_or(name)
}

impl NaiveTable {
    /// Creates an empty naive table.
    pub fn new(schema: TableSchema) -> Self {
        Self {
            schema,
            rows: Vec::new(),
        }
    }

    /// Builds a naive copy of the live rows of `table`, preserving row ids.
    pub fn from_table(table: &Table) -> Self {
        let schema = table.schema().clone();
        let mut rows = vec![None; table.row_count()];
        for row_id in table.store().iter_live() {
            let vals = table.get_row(row_id).expect("live row");
            let mut map = BTreeMap::new();
            for (col, value) in schema.columns().iter().zip(vals) {
                map.insert(col.name.clone(), value);
            }
            rows[row_id as usize] = Some(map);
        }
        Self { schema, rows }
    }

    /// Builds a naive table from ordered row values (row id = index).
    pub fn from_rows<I>(schema: TableSchema, rows: I) -> Self
    where
        I: IntoIterator<Item = Vec<Value>>,
    {
        let mut out = Vec::new();
        for vals in rows {
            let mut map = BTreeMap::new();
            for (col, value) in schema.columns().iter().zip(vals) {
                map.insert(col.name.clone(), value);
            }
            out.push(Some(map));
        }
        Self { schema, rows: out }
    }

    /// Table schema.
    pub fn schema(&self) -> &TableSchema {
        &self.schema
    }

    /// Number of live rows.
    pub fn live_count(&self) -> usize {
        self.rows.iter().filter(|r| r.is_some()).count()
    }

    /// Live rows in ascending row-id order.
    pub fn live_rows(&self) -> impl Iterator<Item = (RowId, &BTreeMap<String, Value>)> + '_ {
        self.rows
            .iter()
            .enumerate()
            .filter_map(|(i, slot)| slot.as_ref().map(|m| (i as RowId, m)))
    }

    /// Row map for a live row id.
    pub fn row(&self, row_id: RowId) -> Option<&BTreeMap<String, Value>> {
        self.rows.get(row_id as usize).and_then(|s| s.as_ref())
    }

    /// Evaluates one typed predicate against a row map.
    pub fn matches_row(pred: &Predicate, row: &BTreeMap<String, Value>) -> bool {
        match pred {
            Predicate::Eq { col, value } => row.get(col.as_str()) == Some(value),
            Predicate::Neq { col, value } => row.get(col.as_str()) != Some(value),
            Predicate::In { col, values } => row
                .get(col.as_str())
                .is_some_and(|v| values.iter().any(|x| x == v)),
            Predicate::Range {
                col,
                lo,
                hi,
                include_lo,
                include_hi,
            } => {
                let Some(v) = row.get(col.as_str()) else {
                    return false;
                };
                let lo_ok = match lo {
                    None => true,
                    Some(l) => {
                        if *include_lo {
                            v >= l
                        } else {
                            v > l
                        }
                    }
                };
                let hi_ok = match hi {
                    None => true,
                    Some(h) => {
                        if *include_hi {
                            v <= h
                        } else {
                            v < h
                        }
                    }
                };
                lo_ok && hi_ok
            }
            Predicate::CompositeEq { cols, values } => cols
                .iter()
                .zip(values)
                .all(|(c, val)| row.get(c.as_str()) == Some(val)),
        }
    }

    /// Linear-scan conjunction filter over live rows.
    pub fn filter(&self, preds: &[Predicate]) -> Vec<RowId> {
        self.live_rows()
            .filter(|(_, row)| preds.iter().all(|p| Self::matches_row(p, row)))
            .map(|(id, _)| id)
            .collect()
    }

    /// Nested-loop lookup join: for each surviving local row, scan every live
    /// remote row for the first matching key that passes `join.filters`.
    pub fn join(
        &self,
        remote: &NaiveTable,
        join: &JoinSpec,
        local_preds: &[Predicate],
    ) -> Vec<(RowId, Option<RowId>)> {
        let local_rows: Vec<(RowId, &BTreeMap<String, Value>)> = self
            .live_rows()
            .filter(|(_, row)| local_preds.iter().all(|p| Self::matches_row(p, row)))
            .collect();
        let remote_rows: Vec<(RowId, &BTreeMap<String, Value>)> = remote
            .live_rows()
            .filter(|(_, row)| join.filters.iter().all(|p| Self::matches_row(p, row)))
            .collect();
        let mut out = Vec::new();
        for (local_id, local_row) in local_rows {
            let mut found = None;
            for (remote_id, remote_row) in &remote_rows {
                let key_matches =
                    join.local_columns
                        .iter()
                        .zip(&join.remote_columns)
                        .all(|(lc, rc)| {
                            let l = local_row.get(unqualified(lc));
                            let r = remote_row.get(unqualified(rc));
                            l.is_some() && l == r
                        });
                if key_matches {
                    found = Some(*remote_id);
                    break;
                }
            }
            match found {
                Some(rid) => out.push((local_id, Some(rid))),
                None if join.kind == JoinKind::Left => out.push((local_id, None)),
                None => {}
            }
        }
        out
    }

    fn primary_key_of(&self, row: &BTreeMap<String, Value>) -> Vec<Value> {
        self.schema
            .primary_key()
            .iter()
            .map(|name| row[name])
            .collect()
    }

    fn find_by_key(&self, key: &[Value]) -> Option<RowId> {
        self.live_rows().find_map(|(id, row)| {
            if self.primary_key_of(row).as_slice() == key {
                Some(id)
            } else {
                None
            }
        })
    }

    fn row_map(&self, values: &[Value]) -> BTreeMap<String, Value> {
        self.schema
            .columns()
            .iter()
            .zip(values)
            .map(|(c, v)| (c.name.clone(), *v))
            .collect()
    }

    /// Applies a batch with the same sequential last-wins semantics as the
    /// engine, using linear scans for key resolution. Row ids are assigned by
    /// appending (no free-list reuse), so compare logical content by key when
    /// diffing against the engine after deletes.
    pub fn apply_batch(&mut self, batch: &WriteBatch) -> ApplyStats {
        let mut stats = ApplyStats::default();
        for op in &batch.ops {
            match op {
                WriteOp::Upsert(values) => {
                    let map = self.row_map(values);
                    let key = self.primary_key_of(&map);
                    if let Some(id) = self.find_by_key(&key) {
                        self.rows[id as usize] = Some(map);
                        stats.updated += 1;
                    } else {
                        self.rows.push(Some(map));
                        stats.inserted += 1;
                    }
                }
                WriteOp::Delete(key) => {
                    let pk_cols = self.schema.primary_key().to_vec();
                    let row_key = key.to_vec();
                    let _ = pk_cols;
                    if let Some(id) = self.find_by_key(&row_key) {
                        self.rows[id as usize] = None;
                        stats.deleted += 1;
                    }
                }
            }
        }
        stats
    }

    /// Live rows as a map from primary-key values to row maps (independent of
    /// row ids), convenient for content comparisons after batch operations.
    pub fn live_by_key(&self) -> BTreeMap<Vec<Value>, BTreeMap<String, Value>> {
        self.live_rows()
            .map(|(_, row)| (self.primary_key_of(row), row.clone()))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::{ColumnType, TableSchema};

    fn schema() -> TableSchema {
        TableSchema::builder("t")
            .columns([("id", ColumnType::U32), ("v", ColumnType::U32)])
            .primary_key(["id"])
            .build()
            .unwrap()
    }

    fn rows() -> Vec<Vec<Value>> {
        vec![
            vec![Value::U32(0), Value::U32(1)],
            vec![Value::U32(1), Value::U32(2)],
            vec![Value::U32(2), Value::U32(1)],
        ]
    }

    #[test]
    fn naive_filter_linear_scan() {
        let t = NaiveTable::from_rows(schema(), rows());
        let p = Predicate::Eq {
            col: "v".into(),
            value: Value::U32(1),
        };
        assert_eq!(t.filter(&[p]), vec![0, 2]);
        let empty = t.filter(&[Predicate::In {
            col: "v".into(),
            values: vec![],
        }]);
        assert!(empty.is_empty());
    }

    #[test]
    fn naive_join_nested_loop() {
        let local_schema = TableSchema::builder("l")
            .columns([("id", ColumnType::U32), ("fk", ColumnType::U32)])
            .primary_key(["id"])
            .build()
            .unwrap();
        let remote_schema = TableSchema::builder("r")
            .columns([("id", ColumnType::U32), ("v", ColumnType::U32)])
            .primary_key(["id"])
            .build()
            .unwrap();
        let local = NaiveTable::from_rows(
            local_schema,
            vec![
                vec![Value::U32(0), Value::U32(10)],
                vec![Value::U32(1), Value::U32(11)],
                vec![Value::U32(2), Value::U32(5)],
            ],
        );
        let remote = NaiveTable::from_rows(
            remote_schema,
            vec![
                vec![Value::U32(5), Value::U32(50)],
                vec![Value::U32(10), Value::U32(100)],
            ],
        );
        let mut join = JoinSpec {
            table: "r".into(),
            local_columns: vec!["fk".into()],
            remote_columns: vec!["id".into()],
            kind: JoinKind::Inner,
            filters: vec![Predicate::Eq {
                col: "v".into(),
                value: Value::U32(100),
            }],
        };
        assert_eq!(local.join(&remote, &join, &[]), vec![(0, Some(1))]);
        join.kind = JoinKind::Left;
        assert_eq!(
            local.join(&remote, &join, &[]),
            vec![(0, Some(1)), (1, None), (2, None)]
        );
    }

    #[test]
    fn naive_apply_batch_last_wins_and_missing_delete() {
        let mut t = NaiveTable::from_rows(schema(), rows());
        let batch = WriteBatch::new()
            .upsert(vec![Value::U32(0), Value::U32(9)])
            .upsert(vec![Value::U32(0), Value::U32(8)])
            .delete(vec![Value::U32(1)])
            .delete(vec![Value::U32(99)])
            .upsert(vec![Value::U32(3), Value::U32(7)]);
        let stats = t.apply_batch(&batch);
        assert_eq!(
            stats,
            ApplyStats {
                inserted: 1,
                updated: 2,
                deleted: 1
            }
        );
        assert_eq!(t.live_count(), 3);
        let key = |id| vec![Value::U32(id)];
        assert_eq!(t.live_by_key()[&key(0)]["v"], Value::U32(8));
        assert!(!t.live_by_key().contains_key(&key(1)));
        assert_eq!(t.live_by_key()[&key(3)]["v"], Value::U32(7));
    }
}
