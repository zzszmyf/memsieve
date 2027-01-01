//! Structural sharing tests (issue #15): chunked columns, COW indexes,
//! snapshot isolation, fallback path and memory accounting.

use memsieve_core::batch::WriteBatch;
use memsieve_core::engine::Engine;
use memsieve_core::fixtures::{all_types_schema, populate_table, random_batch};
use memsieve_core::query::execute;
use memsieve_core::query::predicate::Predicate;
use memsieve_core::query::Query;
use memsieve_core::store::CHUNK_SIZE;
use memsieve_core::table::Table;
use memsieve_core::value::{Dictionary, RowId, Value};
use std::collections::BTreeMap;

fn dict_and_table(rows: usize) -> (Table, Dictionary, Vec<Vec<Value>>) {
    let mut dict = Dictionary::new();
    let mut table = Table::new(all_types_schema("t"));
    let rows = populate_table(&mut table, &mut dict, rows, 42);
    (table, dict, rows)
}

fn rows_by_key(table: &Table) -> BTreeMap<RowId, Vec<Value>> {
    let mut out = BTreeMap::new();
    for row in table.store().iter_live() {
        out.insert(row, table.get_row(row).unwrap());
    }
    out
}

#[test]
fn clone_shares_storage_and_preserves_snapshot_isolation() {
    let (table, _dict, _rows) = dict_and_table(20_000);
    let full_mem = table.memory_usage();
    assert!(full_mem > 0);

    let clone = table.clone();
    // Cloned pointer vectors are sized exactly (no spare capacity), so the
    // logical footprint is the same within a small tolerance.
    assert!(
        clone.memory_usage().abs_diff(full_mem) <= full_mem / 20,
        "clone memory={} full={full_mem}",
        clone.memory_usage()
    );
    // A fresh clone shares chunks/shards with the source; only the small
    // top-level metadata is uniquely owned.
    assert!(
        clone.unique_memory_usage() < full_mem / 2,
        "clone unique={} full={full_mem}",
        clone.unique_memory_usage()
    );

    // Mutate the clone across several chunks; the original must stay intact.
    let before = rows_by_key(&table);
    let mut dict = Dictionary::new();
    let batch = random_batch(7, 50, 20_000, &mut dict);
    let mut next = clone.clone();
    let stats = next.apply_batch(&batch).unwrap();
    assert!(stats.inserted + stats.updated + stats.deleted > 0);
    assert_eq!(rows_by_key(&table), before);
    next.check_invariants().unwrap();
    table.check_invariants().unwrap();
    // The clone still shares most of its storage with the source.
    let next_mem = next.memory_usage();
    assert!(
        next_mem <= full_mem + full_mem / 5,
        "next_mem={next_mem} full={full_mem}"
    );
    assert!(next.unique_memory_usage() < next_mem);
}

#[test]
fn chunk_boundaries_preserve_rows_and_updates() {
    let rows = CHUNK_SIZE * 2 + 137;
    let (mut table, _dict, _values) = dict_and_table(rows);
    assert!(table.live_count() > CHUNK_SIZE * 2);
    // Rows around every chunk boundary are readable.
    for row in [
        0u32,
        1,
        (CHUNK_SIZE - 1) as u32,
        CHUNK_SIZE as u32,
        (CHUNK_SIZE + 1) as u32,
        (CHUNK_SIZE * 2 - 1) as u32,
        (CHUNK_SIZE * 2) as u32,
        (rows - 1) as u32,
    ] {
        let vals = table.get_row(row).unwrap();
        assert_eq!(vals.len(), all_types_schema("t").column_count());
        assert_eq!(vals[0], Value::U32(row));
    }

    // Clone, then update one row inside each chunk and append new rows so new
    // chunks are created at the tail.
    let old = table.clone();
    let old_boundary = old.get_row(CHUNK_SIZE as u32).unwrap();
    let key = |id: u32| vec![Value::U32(id)];
    let mut batch = WriteBatch::new();
    for id in [
        0u32,
        5,
        CHUNK_SIZE as u32,
        CHUNK_SIZE as u32 + 3,
        (CHUNK_SIZE * 2) as u32,
    ] {
        let mut vals = table.get_row(table.lookup_key(&key(id)).unwrap()).unwrap();
        vals[2] = Value::U64(999_999);
        vals[7] = Value::U32(7);
        batch.push_upsert(vals);
    }
    for id in rows as u32..rows as u32 + 300 {
        let vals = vec![
            Value::U32(id),
            Value::U32(0),
            Value::U64(1),
            Value::I64(0),
            Value::F64(0.0),
            Value::Bool(true),
            Value::Tag32(0),
            Value::U32(1),
            Value::I64(0),
        ];
        batch.push_upsert(vals);
    }
    let stats = table.apply_batch(&batch).unwrap();
    assert_eq!(stats.updated, 5);
    assert_eq!(stats.inserted, 300);
    assert_eq!(table.live_count(), rows + 300);

    // Old clone sees the old boundary row and old row count.
    assert_eq!(old.get_row(CHUNK_SIZE as u32).unwrap(), old_boundary);
    assert_eq!(old.live_count(), rows);
    // New table sees updated values and appended rows across chunk bounds.
    for id in [
        0u32,
        5,
        CHUNK_SIZE as u32,
        CHUNK_SIZE as u32 + 3,
        (CHUNK_SIZE * 2) as u32,
    ] {
        let row = table.lookup_key(&key(id)).unwrap();
        assert_eq!(table.get_value(row, 2), Value::U64(999_999));
        assert_eq!(table.get_value(row, 7), Value::U32(7));
    }
    for id in rows as u32..rows as u32 + 300 {
        let row = table.lookup_key(&key(id)).unwrap();
        assert_eq!(row, id);
        assert_eq!(table.get_value(row, 0), Value::U32(id));
    }
    table.check_invariants().unwrap();
    old.check_invariants().unwrap();
}

#[test]
fn cow_indexes_keep_old_snapshot_query_results() {
    let (table, dict, _rows) = dict_and_table(4_000);
    let old = table.clone();
    let queries: Vec<Vec<Predicate>> = vec![
        vec![Predicate::Eq {
            col: "grp".into(),
            value: Value::U32(2),
        }],
        vec![Predicate::Range {
            col: "u64".into(),
            lo: Some(Value::U64(100)),
            hi: Some(Value::U64(300)),
            include_lo: true,
            include_hi: false,
        }],
        vec![Predicate::In {
            col: "status".into(),
            values: vec![Value::U32(1), Value::U32(3)],
        }],
        vec![Predicate::Eq {
            col: "id".into(),
            value: Value::U32(123),
        }],
        vec![Predicate::CompositeEq {
            cols: vec!["grp".into(), "status".into()],
            values: vec![Value::U32(1), Value::U32(2)],
        }],
        vec![Predicate::Eq {
            col: "flag".into(),
            value: Value::Bool(true),
        }],
    ];
    let run = |t: &Table, preds: &[Predicate]| -> Vec<RowId> {
        let mut q = Query::new("t");
        q.filters = preds.to_vec();
        execute(t, None, &dict, &q).unwrap().ids
    };
    let old_results: Vec<Vec<RowId>> = queries.iter().map(|p| run(&old, p)).collect();

    let mut dict2 = Dictionary::new();
    let batch = random_batch(17, 800, 4_000, &mut dict2);
    let mut next = table.clone();
    let stats = next.apply_batch(&batch).unwrap();
    assert!(stats.inserted + stats.updated + stats.deleted > 0);

    // Every query on the old snapshot is unchanged.
    for (preds, before) in queries.iter().zip(&old_results) {
        assert_eq!(&run(&old, preds), before, "old snapshot changed");
        assert_eq!(&run(&table, preds), before, "source table changed");
    }
    // New snapshot is self-consistent.
    next.check_invariants().unwrap();
    old.check_invariants().unwrap();
    // And it actually changed: at least one query differs.
    let changed = queries
        .iter()
        .zip(&old_results)
        .any(|(p, before)| run(&next, p) != *before);
    assert!(changed);
}

#[test]
fn fallback_full_clone_path_has_identical_semantics() {
    let (table, _dict, _rows) = dict_and_table(200);
    // Batch touching >25% of rows triggers the deep-clone fallback.
    let mut big = WriteBatch::new();
    for id in 0..120u32 {
        big.push_upsert(vec![
            Value::U32(id),
            Value::U32(id % 6),
            Value::U64(id as u64),
            Value::I64(id as i64),
            Value::F64(id as f64),
            Value::Bool(id % 2 == 0),
            Value::Tag32(id % 8),
            Value::U32(id % 4),
            Value::I64(id as i64 - 50),
        ]);
    }
    let fallback = table.deep_clone();
    assert_eq!(fallback.unique_memory_usage(), fallback.memory_usage());
    let (a, stats_a) = table.apply_batch_cow(&big).unwrap();
    let mut b = table.deep_clone();
    let stats_b = b.apply_batch(&big).unwrap();
    assert_eq!(stats_a, stats_b);
    assert_eq!(rows_by_key(&a), rows_by_key(&b));
    a.check_invariants().unwrap();
    b.check_invariants().unwrap();

    // Engine path with fallback still publishes correctly.
    let engine = Engine::new();
    engine.create_table(all_types_schema("t")).unwrap();
    engine.replace_table(table).unwrap();
    let small: WriteBatch = WriteBatch::new().upsert(vec![
        Value::U32(0),
        Value::U32(1),
        Value::U64(2),
        Value::I64(3),
        Value::F64(4.0),
        Value::Bool(true),
        Value::Tag32(0),
        Value::U32(1),
        Value::I64(0),
    ]);
    let before_gen = engine.stats().generation;
    engine.apply_batch("t", small).unwrap();
    assert_eq!(engine.stats().generation, before_gen + 1);
    let mut d = Dictionary::new();
    let rnd = random_batch(5, 190, 200, &mut d);
    engine.apply_batch("t", rnd).unwrap();
    engine
        .snapshot()
        .table("t")
        .unwrap()
        .table()
        .check_invariants()
        .unwrap();
}

#[test]
fn memory_accounting_reports_shared_and_unique_chunks() {
    let engine = Engine::new();
    engine.create_table(all_types_schema("t")).unwrap();
    let mut dict = Dictionary::new();
    let mut table = Table::new(all_types_schema("t"));
    populate_table(&mut table, &mut dict, 5_000, 3);
    engine.replace_table(table).unwrap();
    let pinned = engine.snapshot();
    let before = engine.stats();
    assert!(before.memory_usage > 0);
    assert_eq!(before.shared_memory_usage, 0);

    let mut dict2 = Dictionary::new();
    let batch = random_batch(11, 100, 5_000, &mut dict2);
    engine.apply_batch("t", batch).unwrap();
    let stats = engine.stats();
    assert_eq!(stats.live_snapshots, 2);
    assert_eq!(stats.stale_snapshots, 1);
    // The new snapshot shares untouched chunks with the pinned old snapshot.
    assert!(
        stats.shared_memory_usage > 0,
        "expected shared memory > 0: {stats:?}"
    );
    assert!(stats.unique_memory_usage < stats.memory_usage);
    assert_eq!(
        stats.unique_memory_usage + stats.shared_memory_usage,
        stats.memory_usage
    );

    drop(pinned);
    let after = engine.stats();
    assert_eq!(after.live_snapshots, 1);
    assert_eq!(after.shared_memory_usage, 0);
    assert_eq!(after.unique_memory_usage, after.memory_usage);
}

#[test]
fn delta_postings_stay_consistent_across_engine_batches() {
    let (table, mut dict, _rows) = dict_and_table(2_000);
    let engine = Engine::new();
    engine.create_table(all_types_schema("t")).unwrap();
    engine.replace_table(table).unwrap();

    for seed in 0..6u64 {
        let batch = random_batch(100 + seed, 250, 2_000, &mut dict);
        engine.apply_batch("t", batch).unwrap();
        let snap = engine.snapshot();
        let cur = snap.table("t").unwrap().table();
        cur.check_invariants().unwrap();

        // Range + conjunction query exercises delta-posting materialization
        // and the maps-based range path after several incremental batches.
        let mut q = Query::new("t");
        q.filters = vec![
            Predicate::Range {
                col: "u64".into(),
                lo: Some(Value::U64(100)),
                hi: Some(Value::U64(500)),
                include_lo: true,
                include_hi: false,
            },
            Predicate::Eq {
                col: "status".into(),
                value: Value::U32(1),
            },
            Predicate::In {
                col: "grp".into(),
                values: vec![Value::U32(1), Value::U32(4)],
            },
        ];
        let got = execute(cur, None, &dict, &q).unwrap();
        let mut expected = Vec::new();
        for row in cur.store().iter_live() {
            let grp = cur.store().get_value_checked(row, 1).unwrap();
            let u64v = cur.store().get_value_checked(row, 2).unwrap();
            let status = cur.store().get_value_checked(row, 7).unwrap();
            let ok = matches!(grp, Value::U32(1) | Value::U32(4))
                && matches!(u64v, Value::U64(v) if (100..500).contains(&v))
                && status == Value::U32(1);
            if ok {
                expected.push(row);
            }
        }
        assert_eq!(got.ids, expected, "mismatch after batch seed {seed}");

        // Single-column bitmap equality against every distinct status value.
        for v in 0..4u32 {
            let mut q = Query::new("t");
            q.filters = vec![Predicate::Eq {
                col: "status".into(),
                value: Value::U32(v),
            }];
            let got = execute(cur, None, &dict, &q).unwrap();
            let expected: Vec<RowId> = cur
                .store()
                .iter_live()
                .filter(|&r| cur.store().get_value_checked(r, 7).unwrap() == Value::U32(v))
                .collect();
            assert_eq!(got.ids, expected, "status={v} after seed {seed}");
        }
    }
}
