//! Incremental batch apply on snapshots: atomicity, concurrency, lifecycle.

use memsieve_core::batch::{ApplyStats, WriteBatch};
use memsieve_core::engine::{Engine, EngineError};
use memsieve_core::gen::{items_schema, SplitMix64};
use memsieve_core::query::{ColumnRef, FilterRequest, QueryRequest};
use memsieve_core::schema::{ColumnType, TableSchema};
use memsieve_core::table::Table;
use memsieve_core::value::{RowId, Value};
use serde_json::json;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Instant;

const ROWS: u32 = 32;

fn schema() -> TableSchema {
    TableSchema::builder("t")
        .columns([
            ("k", ColumnType::U32),
            ("v", ColumnType::U64),
            ("status", ColumnType::U32),
        ])
        .primary_key(["k"])
        .bitmap_columns(["status"])
        .build()
        .unwrap()
}

fn initial_table() -> Table {
    // Published at generation 2 by `create_table` (1) + `replace_table` (2).
    let mut t = Table::new(schema());
    for i in 0..ROWS {
        t.insert_row(&[Value::U32(i), Value::U64(2), Value::U32(0)])
            .unwrap();
    }
    t
}

fn full_update_batch(target_gen: u64) -> WriteBatch {
    let mut b = WriteBatch::new();
    for i in 0..ROWS {
        b.push_upsert(vec![
            Value::U32(i),
            Value::U64(target_gen),
            Value::U32((target_gen % 2) as u32),
        ]);
    }
    b
}

fn eq_request(col: &str, value: serde_json::Value) -> QueryRequest {
    QueryRequest {
        table: "t".into(),
        filters: vec![FilterRequest {
            col: ColumnRef::One(col.into()),
            op: "eq".into(),
            value: Some(value),
            include_lo: true,
            include_hi: true,
        }],
        join: None,
        select: Vec::new(),
        limit: None,
        offset: 0,
        explain: false,
        format: Default::default(),
    }
}

fn expected_row(t: &Table, row: RowId) -> (u32, u64, u32) {
    match (
        t.store().get_value_checked(row, 0).unwrap(),
        t.store().get_value_checked(row, 1).unwrap(),
        t.store().get_value_checked(row, 2).unwrap(),
    ) {
        (Value::U32(k), Value::U64(v), Value::U32(s)) => (k, v, s),
        other => panic!("unexpected row: {other:?}"),
    }
}

#[test]
fn apply_batch_publishes_atomically_and_counts_stats() {
    let engine = Engine::new();
    engine.create_table(schema()).unwrap();
    let batch = WriteBatch::new()
        .upsert(vec![Value::U32(1), Value::U64(10), Value::U32(0)])
        .upsert(vec![Value::U32(2), Value::U64(20), Value::U32(0)]);
    let stats = engine.apply_batch("t", batch).unwrap();
    assert_eq!(
        stats,
        ApplyStats {
            inserted: 2,
            updated: 0,
            deleted: 0
        }
    );
    assert_eq!(engine.stats().generation, 2);
    assert_eq!(engine.stats().applied_batches, 1);
    assert_eq!(engine.stats().table_live_rows.get("t"), Some(&2));

    let batch = WriteBatch::new()
        .upsert(vec![Value::U32(1), Value::U64(11), Value::U32(0)])
        .delete(vec![Value::U32(2)])
        .delete(vec![Value::U32(99)]);
    let stats = engine.apply_batch("t", batch).unwrap();
    assert_eq!(
        stats,
        ApplyStats {
            inserted: 0,
            updated: 1,
            deleted: 1
        }
    );
    assert_eq!(engine.stats().generation, 3);

    let missing = engine.apply_batch("nope", WriteBatch::new()).unwrap_err();
    assert!(matches!(missing, EngineError::TableNotFound(name) if name == "nope"));
    assert_eq!(engine.stats().generation, 3);

    // An empty batch still publishes a new generation with unchanged data.
    let stats = engine.apply_batch("t", WriteBatch::new()).unwrap();
    assert_eq!(stats, ApplyStats::default());
    assert_eq!(engine.stats().generation, 4);
    assert_eq!(engine.stats().table_live_rows.get("t"), Some(&1));
}

#[test]
fn failed_batch_leaves_snapshot_and_generation_unchanged() {
    let engine = Engine::new();
    engine.create_table(schema()).unwrap();
    engine
        .apply_batch(
            "t",
            WriteBatch::new().upsert(vec![Value::U32(1), Value::U64(10), Value::U32(0)]),
        )
        .unwrap();
    let before = engine.snapshot();
    let before_gen = engine.stats().generation;
    let before_applied = engine.stats().applied_batches;

    // First op is valid, second has the wrong width: the whole batch must be
    // discarded and the published snapshot must remain untouched.
    let bad = WriteBatch::new()
        .upsert(vec![Value::U32(2), Value::U64(20), Value::U32(0)])
        .upsert(vec![Value::U32(3), Value::U64(30)]);
    let err = engine.apply_batch("t", bad).unwrap_err();
    assert!(matches!(err, EngineError::Table(_)));

    assert_eq!(engine.stats().generation, before_gen);
    assert_eq!(engine.stats().applied_batches, before_applied);
    let after = engine.snapshot();
    assert!(Arc::ptr_eq(&before, &after));
    assert_eq!(after.table("t").unwrap().live_count(), 1);
    assert!(after
        .query(&eq_request("v", json!(20)))
        .unwrap()
        .ids
        .is_empty());
    assert_eq!(
        after.query(&eq_request("v", json!(10))).unwrap().ids,
        vec![0]
    );
    after
        .table("t")
        .unwrap()
        .table()
        .check_invariants()
        .unwrap();

    // Bad delete key type is also rejected without publishing.
    let bad = WriteBatch::new()
        .upsert(vec![Value::U32(9), Value::U64(90), Value::U32(0)])
        .delete(vec![Value::U64(1)]);
    let err = engine.apply_batch("t", bad).unwrap_err();
    assert!(matches!(err, EngineError::Table(_)));
    assert_eq!(engine.stats().generation, before_gen);
    assert!(Arc::ptr_eq(&before, &engine.snapshot()));
    assert_eq!(
        engine
            .snapshot()
            .query(&eq_request("v", json!(90)))
            .unwrap()
            .ids,
        Vec::<RowId>::new()
    );
}

#[test]
fn concurrent_readers_and_batch_writer_never_see_partial_batches() {
    let engine = Arc::new(Engine::new());
    engine.create_table(schema()).unwrap();
    let initial = initial_table();
    engine.replace_table(initial.clone()).unwrap();

    let stop = Arc::new(AtomicBool::new(false));
    let mut readers = Vec::new();
    for _ in 0..4 {
        let engine = Arc::clone(&engine);
        let stop = Arc::clone(&stop);
        readers.push(std::thread::spawn(move || {
            let mut last_gen = 0u64;
            let mut iterations = 0u64;
            while !stop.load(Ordering::Relaxed) {
                let snap = engine.snapshot();
                let gen = snap.generation();
                assert!(gen >= last_gen);
                last_gen = gen;
                let table = snap.table("t").unwrap();
                assert_eq!(table.live_count(), ROWS as usize);
                // All rows belong to this snapshot's generation and the
                // status column is uniform: never half-updated.
                let mut status0 = None;
                for row in table.table().store().iter_live() {
                    let (_, v, status) = expected_row(table.table(), row);
                    assert_eq!(v, gen, "row {row} has v={v} in gen {gen}");
                    match status0 {
                        None => status0 = Some(status),
                        Some(s) => assert_eq!(s, status, "mixed status in gen {gen}"),
                    }
                }
                let result = snap.query(&eq_request("v", json!(gen))).unwrap();
                assert_eq!(result.ids.len(), ROWS as usize);
                if gen > 2 {
                    assert!(snap
                        .query(&eq_request("v", json!(gen - 1)))
                        .unwrap()
                        .ids
                        .is_empty());
                }
                // Engine-level query pins its own snapshot; status uniform =>
                // either 0 or ROWS rows match status == 0.
                let matched = engine.query(&eq_request("status", json!(0))).unwrap();
                assert!(
                    matched.ids.is_empty() || matched.ids.len() == ROWS as usize,
                    "partial batch visible to query: {} rows",
                    matched.ids.len()
                );
                iterations += 1;
            }
            assert!(iterations > 0);
            last_gen
        }));
    }

    let mut expected = initial.clone();
    let mut expected_gen = engine.stats().generation;
    for _ in 0..30 {
        expected_gen += 1;
        let batch = full_update_batch(expected_gen);
        let stats = engine.apply_batch("t", batch.clone()).unwrap();
        assert_eq!(
            stats,
            ApplyStats {
                inserted: 0,
                updated: ROWS as usize,
                deleted: 0
            }
        );
        expected.apply_batch(&batch).unwrap();
        std::thread::yield_now();
    }
    stop.store(true, Ordering::Release);
    for h in readers {
        let g = h.join().unwrap();
        assert!(g <= expected_gen);
    }

    // Final snapshot equals applying the batches sequentially to a Table.
    let final_snap = engine.snapshot();
    assert_eq!(final_snap.generation(), expected_gen);
    let final_table = final_snap.table("t").unwrap().table();
    assert_eq!(final_table.live_count(), expected.live_count());
    assert_eq!(final_table.row_count(), expected.row_count());
    for row in expected.store().iter_live() {
        assert_eq!(
            final_table.get_row(row).unwrap(),
            expected.get_row(row).unwrap()
        );
    }
    final_table.check_invariants().unwrap();
    assert_eq!(engine.stats().live_snapshots, 1);
}

#[test]
fn stale_snapshot_is_freed_after_apply_batch_when_readers_drop() {
    let engine = Engine::new();
    engine.create_table(schema()).unwrap();
    engine.apply_batch("t", full_update_batch(2)).unwrap();
    let pinned = engine.snapshot();
    let weak = Arc::downgrade(&pinned);
    assert_eq!(pinned.generation(), 2);

    engine.apply_batch("t", full_update_batch(3)).unwrap();
    assert_eq!(engine.stats().live_snapshots, 2);
    assert_eq!(engine.stats().stale_snapshots, 1);
    assert!(weak.upgrade().is_some());
    // Old snapshot still sees the old batch atomically.
    assert_eq!(pinned.table("t").unwrap().live_count(), ROWS as usize);
    assert!(pinned
        .query(&eq_request("v", json!(3)))
        .unwrap()
        .ids
        .is_empty());
    assert_eq!(
        pinned.query(&eq_request("v", json!(2))).unwrap().ids.len(),
        ROWS as usize
    );

    drop(pinned);
    assert_eq!(engine.stats().live_snapshots, 1);
    assert_eq!(engine.stats().stale_snapshots, 0);
    assert!(weak.upgrade().is_none());
    assert_eq!(engine.gc().pruned, 1);
    assert_eq!(
        engine
            .snapshot()
            .query(&eq_request("v", json!(3)))
            .unwrap()
            .ids
            .len(),
        ROWS as usize
    );
}

#[test]
fn apply_10k_batch_on_1m_row_table_correctness() {
    const N: u64 = 1_000_000;
    let started = Instant::now();
    let mut table = Table::new(items_schema());
    for i in 0..N {
        let i32v = i as u32;
        table
            .insert_row_deferred(&[
                Value::U64(i),
                Value::U32(i32v % 10_000),
                Value::U32(i32v % 4),
                Value::U32(i32v % 100),
                Value::U64((i * 7_919) % 1_000_000),
                Value::Tag32(i32v % 64),
                Value::F64((i % 1000) as f64 / 1000.0),
            ])
            .unwrap();
    }
    table.rebuild_dirty_indexes();
    assert_eq!(table.live_count(), N as usize);
    let load_elapsed = started.elapsed();

    let engine = Engine::new();
    engine.create_table(items_schema()).unwrap();
    engine.replace_table(table).unwrap();

    // 7000 distinct existing keys updated, 2000 distinct existing keys
    // deleted, 1000 new keys inserted. Keys are unique across all ops so the
    // expected final state and stats are exact.
    let mut rng = SplitMix64::new(99);
    let mut used = std::collections::BTreeSet::new();
    let mut batch = WriteBatch::new();
    let mut expected: BTreeMap<u64, Option<Vec<Value>>> = BTreeMap::new();
    let make_row = |key: u64, rng: &mut SplitMix64| {
        vec![
            Value::U64(key),
            Value::U32(rng.next_below(10_000) as u32),
            Value::U32(rng.next_below(4) as u32),
            Value::U32(rng.next_below(100) as u32),
            Value::U64(rng.next_below(1_000_000)),
            Value::Tag32(rng.next_below(64) as u32),
            Value::F64(rng.next_below(1000) as f64 / 1000.0),
        ]
    };
    while expected.len() < 7000 {
        let key = rng.next_below(N);
        if !used.insert(key) {
            continue;
        }
        let vals = make_row(key, &mut rng);
        batch.push_upsert(vals.clone());
        expected.insert(key, Some(vals));
    }
    while expected.len() < 9000 {
        let key = rng.next_below(N);
        if !used.insert(key) {
            continue;
        }
        batch.push_delete(vec![Value::U64(key)]);
        expected.insert(key, None);
    }
    while expected.len() < 10_000 {
        let key = N + (expected.len() as u64 - 9000);
        assert!(used.insert(key));
        let vals = make_row(key, &mut rng);
        batch.push_upsert(vals.clone());
        expected.insert(key, Some(vals));
    }
    assert_eq!(batch.len(), 10_000);

    let apply_started = Instant::now();
    let got = engine.apply_batch("items", batch).unwrap();
    let apply_elapsed = apply_started.elapsed();
    assert_eq!(
        got,
        ApplyStats {
            inserted: 1000,
            updated: 7000,
            deleted: 2000
        }
    );
    let expected_live = N as usize - 2000 + 1000;
    assert_eq!(
        engine.stats().table_live_rows.get("items"),
        Some(&expected_live)
    );

    let snap = engine.snapshot();
    let final_table = snap.table("items").unwrap().table();
    assert_eq!(final_table.live_count(), expected_live);
    for (key, want) in &expected {
        let key_vals = [Value::U64(*key)];
        match want {
            Some(vals) => {
                let row = final_table
                    .lookup_key(&key_vals)
                    .unwrap_or_else(|| panic!("missing key {key}"));
                assert_eq!(&final_table.get_row(row).unwrap(), vals, "key {key}");
            }
            None => assert_eq!(final_table.lookup_key(&key_vals), None, "key {key}"),
        }
    }
    // An untouched row keeps its original row id and values.
    let untouched = 500_000u64;
    if !expected.contains_key(&untouched) {
        assert_eq!(
            final_table.lookup_key(&[Value::U64(untouched)]).unwrap(),
            untouched as RowId
        );
    }
    // Bitmap-indexed query works after the batch.
    let filtered = snap
        .query(&QueryRequest {
            table: "items".into(),
            filters: vec![FilterRequest {
                col: ColumnRef::One("status".into()),
                op: "eq".into(),
                value: Some(json!(0)),
                include_lo: true,
                include_hi: true,
            }],
            join: None,
            select: Vec::new(),
            limit: Some(10),
            offset: 0,
            explain: false,
            format: Default::default(),
        })
        .unwrap();
    assert_eq!(filtered.ids.len(), 10);
    assert_eq!(engine.stats().live_snapshots, 1);
    eprintln!(
        "1M load {:?}, 10k batch apply {:?}, live={}",
        load_elapsed,
        apply_elapsed,
        final_table.live_count()
    );
}
