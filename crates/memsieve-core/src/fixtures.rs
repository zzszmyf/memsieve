//! Shared deterministic fixture generators for tests and golden datasets.
//!
//! [`all_types_schema`] covers every column type, a reversed cluster key, a
//! forward cluster key and several bitmap-indexed columns. [`populate_table`]
//! deterministically fills a fresh table and returns the inserted row values.

use crate::batch::WriteBatch;
use crate::gen::SplitMix64;
use crate::schema::{ClusterKey, ColumnType, TableSchema};
use crate::table::Table;
use crate::value::{Dictionary, Value};

/// Number of distinct tag strings used by the fixture generator.
pub const FIXTURE_TAG_COUNT: u64 = 8;

/// Schema exercising all column types, reversed + forward cluster keys and
/// bitmap-indexed columns.
pub fn all_types_schema(name: &str) -> TableSchema {
    TableSchema::builder(name)
        .columns([
            ("id", ColumnType::U32),
            ("grp", ColumnType::U32),
            ("u64", ColumnType::U64),
            ("i64", ColumnType::I64),
            ("f64", ColumnType::F64),
            ("flag", ColumnType::Bool),
            ("tag", ColumnType::Tag32),
            ("status", ColumnType::U32),
            ("seq", ColumnType::I64),
        ])
        .primary_key(["id"])
        .cluster_key(ClusterKey::new(["grp"], ["seq"], true))
        .cluster_key(ClusterKey::new(["status"], ["u64"], false))
        .bitmap_columns(["grp", "status", "flag", "tag", "u64"])
        .build()
        .expect("fixture schema is valid")
}

/// Generates one deterministic row of `all_types_schema` for index `i` and
/// rng `rng`; `id` is always `i` so repeated calls produce unique keys.
fn generate_row(rng: &mut SplitMix64, dict: &mut Dictionary, i: usize) -> Vec<Value> {
    let grp = rng.next_below(6) as u32;
    let u64_v = rng.next_below(1000);
    let i64_v = rng.next_below(41) as i64 - 20;
    let f64_v = (rng.next_f64() * 100.0 - 50.0).round() / 4.0;
    let flag = rng.next_u64() & 1 == 1;
    let tag_s = format!("tag-{}", rng.next_below(FIXTURE_TAG_COUNT));
    let tag = dict.intern(&tag_s);
    let status = rng.next_below(4) as u32;
    let seq = i as i64 - 50;
    vec![
        Value::U32(i as u32),
        Value::U32(grp),
        Value::U64(u64_v),
        Value::I64(i64_v),
        Value::F64(f64_v),
        Value::Bool(flag),
        Value::Tag32(tag),
        Value::U32(status),
        Value::I64(seq),
    ]
}

/// Populates a fresh table with `rows` deterministic rows (see
/// [`all_types_schema`]) and returns the inserted row values.
///
/// Tag strings are interned into `dict`. The table must be empty (row ids are
/// `0..rows`).
pub fn populate_table(
    table: &mut Table,
    dict: &mut Dictionary,
    rows: usize,
    seed: u64,
) -> Vec<Vec<Value>> {
    let mut rng = SplitMix64::new(seed);
    let mut out = Vec::with_capacity(rows);
    for i in 0..rows {
        let vals = generate_row(&mut rng, dict, i);
        table.insert_row(&vals).expect("fixture row insert");
        out.push(vals);
    }
    out
}

/// Generates a random full row for `all_types_schema` with the given `id`
/// (for batch/property tests). The `id` column is fixed to `id`.
pub fn random_row(rng: &mut SplitMix64, dict: &mut Dictionary, id: u32) -> Vec<Value> {
    let grp = rng.next_below(6) as u32;
    let u64_v = rng.next_below(1000);
    let i64_v = rng.next_below(41) as i64 - 20;
    let f64_v = (rng.next_f64() * 100.0 - 50.0).round() / 4.0;
    let flag = rng.next_u64() & 1 == 1;
    let tag_s = format!("tag-{}", rng.next_below(FIXTURE_TAG_COUNT));
    let tag = dict.intern(&tag_s);
    let status = rng.next_below(4) as u32;
    let seq = rng.next_below(81) as i64 - 40;
    vec![
        Value::U32(id),
        Value::U32(grp),
        Value::U64(u64_v),
        Value::I64(i64_v),
        Value::F64(f64_v),
        Value::Bool(flag),
        Value::Tag32(tag),
        Value::U32(status),
        Value::I64(seq),
    ]
}

/// Builds a deterministic [`WriteBatch`] of upserts/deletes over
/// `all_types_schema` primary keys `0..id_bound`.
pub fn random_batch(seed: u64, ops: usize, id_bound: u32, dict: &mut Dictionary) -> WriteBatch {
    let mut rng = SplitMix64::new(seed);
    let mut batch = WriteBatch::new();
    for _ in 0..ops {
        if rng.next_below(3) == 0 {
            let id = rng.next_below(u64::from(id_bound)) as u32;
            batch.push_delete(vec![Value::U32(id)]);
        } else {
            let id = rng.next_below(u64::from(id_bound)) as u32;
            let vals = random_row(&mut rng, dict, id);
            batch.push_upsert(vals);
        }
    }
    batch
}
