//! Engine tests: immutable snapshots, ArcSwap publish, single-writer gate.

use memsieve_core::engine::{Catalog, Engine, EngineError, TableSnapshot};
use memsieve_core::query::{ColumnRef, FilterRequest, QueryError, QueryRequest, QueryResult};
use memsieve_core::schema::{ColumnType, TableSchema};
use memsieve_core::table::Table;
use memsieve_core::value::Value;
use serde_json::json;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

const ROWS: u32 = 64;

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

fn table_for_generation(gen: u64) -> Table {
    let mut t = Table::new(schema());
    for i in 0..ROWS {
        t.insert_row(&[Value::U32(i), Value::U64(gen), Value::U32((gen % 2) as u32)])
            .unwrap();
    }
    t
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

fn row_values(t: &Table, row: u32) -> (u32, u64, u32) {
    match (
        t.store().get_value_checked(row, 0).unwrap(),
        t.store().get_value_checked(row, 1).unwrap(),
        t.store().get_value_checked(row, 2).unwrap(),
    ) {
        (Value::U32(k), Value::U64(v), Value::U32(s)) => (k, v, s),
        other => panic!("unexpected row values: {other:?}"),
    }
}

#[test]
fn engine_is_send_sync() {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<Engine>();
    assert_send_sync::<Catalog>();
    assert_send_sync::<TableSnapshot>();
}

#[test]
fn create_drop_publishes_catalog_generations() {
    let engine = Engine::new();
    assert_eq!(engine.stats().generation, 0);
    assert!(engine.snapshot().is_empty());

    let gen1 = engine.create_table(schema()).unwrap();
    assert_eq!(gen1, 1);
    assert_eq!(engine.stats().generation, 1);
    assert_eq!(engine.snapshot().generation(), 1);
    assert!(engine.snapshot().table("t").is_some());

    let dup = engine.create_table(schema()).unwrap_err();
    assert!(matches!(dup, EngineError::TableExists(name) if name == "t"));
    assert_eq!(engine.stats().generation, 1);

    // Readers holding the old snapshot still see the old catalog.
    let old = engine.snapshot();
    let gen2 = engine.drop_table("t").unwrap();
    assert_eq!(gen2, 2);
    assert!(engine.snapshot().table("t").is_none());
    assert!(old.table("t").is_some());
    assert_eq!(old.generation(), 1);

    let missing = engine.drop_table("t").unwrap_err();
    assert!(matches!(missing, EngineError::TableNotFound(name) if name == "t"));
    assert_eq!(engine.stats().generation, 2);
}

#[test]
fn query_runs_against_one_snapshot_generation() {
    let engine = Engine::new();
    engine.create_table(schema()).unwrap();
    engine.replace_table(table_for_generation(2)).unwrap();
    assert_eq!(engine.stats().generation, 2);

    let result: QueryResult = engine.query(&eq_request("v", json!(2))).unwrap();
    assert_eq!(result.ids, (0..ROWS).collect::<Vec<u32>>());
    let json_out = engine
        .query_json(r#"{"table":"t","filters":[{"col":"v","op":"eq","value":2}]}"#)
        .unwrap();
    let v: serde_json::Value = serde_json::from_str(&json_out).unwrap();
    assert_eq!(v["ids"].as_array().unwrap().len(), ROWS as usize);

    let err = engine.query(&eq_request("v", json!(99))).unwrap();
    assert!(err.ids.is_empty());

    let missing = engine.query_json(r#"{"table":"missing"}"#).unwrap_err();
    assert!(matches!(
        missing,
        EngineError::Query(QueryError::UnknownTable(name)) if name == "missing"
    ));
}

#[test]
fn stats_report_generation_tables_rows_and_memory() {
    let engine = Engine::new();
    engine.create_table(schema()).unwrap();
    engine.replace_table(table_for_generation(2)).unwrap();
    let stats = engine.stats();
    assert_eq!(stats.generation, 2);
    assert_eq!(stats.tables, 1);
    assert_eq!(stats.table_names, vec!["t".to_string()]);
    assert_eq!(stats.table_live_rows.get("t"), Some(&(ROWS as usize)));
    assert!(stats.memory_usage > 0);
    assert_eq!(stats.live_snapshots, 1);
    assert_eq!(stats.stale_snapshots, 0);
    assert_eq!(stats.applied_batches, 0);

    let stats_json = engine.stats_json().unwrap();
    let parsed: serde_json::Value = serde_json::from_str(&stats_json).unwrap();
    assert_eq!(parsed["generation"], 2);
    assert_eq!(parsed["tables"], 1);
}

#[test]
fn concurrent_readers_see_consistent_monotonic_generations() {
    let engine = Arc::new(Engine::new());
    engine.create_table(schema()).unwrap();
    engine.replace_table(table_for_generation(2)).unwrap();

    let stop = Arc::new(AtomicBool::new(false));
    let writers_done = Arc::new(AtomicBool::new(false));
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
                assert!(
                    gen >= last_gen,
                    "generation went backwards: {gen} < {last_gen}"
                );
                last_gen = gen;
                if let Some(table) = snap.table("t") {
                    if table.live_count() > 0 {
                        assert_eq!(table.live_count(), ROWS as usize);
                        // Every row in this snapshot must belong to the
                        // snapshot's generation: never a torn mix.
                        for row in table.table().store().iter_live() {
                            let (k, v, status) = row_values(table.table(), row);
                            assert_eq!(k, row);
                            assert_eq!(v, gen, "row {row} has v={v} in generation {gen}");
                            assert_eq!(status, (gen % 2) as u32);
                        }
                        // Query on the pinned snapshot returns all rows for
                        // its own generation and none from an adjacent one.
                        let result = snap.query(&eq_request("v", json!(gen))).unwrap();
                        assert_eq!(result.ids.len(), ROWS as usize);
                        if gen > 2 {
                            let prev = snap.query(&eq_request("v", json!(gen - 1))).unwrap();
                            assert!(prev.ids.is_empty());
                        }
                    }
                }
                // Engine-level query uses its own pin; status is uniform in
                // every generation, so the match count is 0 or ROWS.
                let result = engine.query(&eq_request("status", json!(0))).unwrap();
                assert!(
                    result.ids.is_empty() || result.ids.len() == ROWS as usize,
                    "partial batch observed: {} rows",
                    result.ids.len()
                );
                iterations += 1;
            }
            assert!(iterations > 0);
            last_gen
        }));
    }

    let mut max_gen = 2u64;
    for _ in 0..40 {
        let current = engine.stats().generation;
        let target = current + 1;
        engine.replace_table(table_for_generation(target)).unwrap();
        max_gen = target;
        std::thread::yield_now();
    }
    writers_done.store(true, Ordering::Release);
    stop.store(true, Ordering::Release);
    let observed: Vec<u64> = readers.into_iter().map(|h| h.join().unwrap()).collect();
    assert!(observed.iter().all(|&g| g <= max_gen));
    assert_eq!(engine.stats().generation, max_gen);
    assert_eq!(engine.stats().live_snapshots, 1);
}

#[test]
fn stale_snapshot_freed_when_last_reader_drops() {
    let engine = Engine::new();
    engine.create_table(schema()).unwrap();
    engine.replace_table(table_for_generation(2)).unwrap();

    let pinned = engine.snapshot();
    let weak = Arc::downgrade(&pinned);
    assert_eq!(engine.live_snapshots(), 1);
    assert_eq!(engine.stale_snapshots(), 0);

    engine.replace_table(table_for_generation(3)).unwrap();
    assert_eq!(engine.live_snapshots(), 2);
    assert_eq!(engine.stale_snapshots(), 1);
    assert!(weak.upgrade().is_some());

    drop(pinned);
    assert_eq!(engine.live_snapshots(), 1);
    assert_eq!(engine.stale_snapshots(), 0);
    assert!(weak.upgrade().is_none());
    // gc prunes dead weak entries.
    let gc = engine.gc();
    assert_eq!(gc.pruned, 1);
    assert_eq!(gc.live_snapshots, 1);
    assert_eq!(engine.gc().pruned, 0);
}

#[test]
fn load_ndjson_file_publishes_table_and_dictionary_atomically() {
    use memsieve_core::engine::LoadEngineError;
    use memsieve_core::loader::LoadError;

    let tag_schema = TableSchema::builder("tags")
        .columns([("id", ColumnType::U64), ("tag", ColumnType::Tag32)])
        .primary_key(["id"])
        .build()
        .unwrap();
    let engine = Engine::new();
    engine.create_table(tag_schema).unwrap();
    let before = engine.snapshot();

    let path = std::env::temp_dir().join(format!(
        "memsieve-engine-load-{}.ndjson",
        std::process::id()
    ));
    std::fs::write(
        &path,
        "{\"id\":1,\"tag\":\"a\"}\n{\"id\":2,\"tag\":\"b\"}\n",
    )
    .unwrap();

    let stats = engine.load_ndjson_file("tags", &path).unwrap();
    assert_eq!(stats.rows, 2);
    assert_eq!(engine.stats().generation, 2);
    assert_eq!(engine.snapshot().table("tags").unwrap().live_count(), 2);
    // The dictionary now resolves both tags and queries can filter on them.
    let out = engine
        .query_json(r#"{"table":"tags","filters":[{"col":"tag","op":"eq","value":"a"}]}"#)
        .unwrap();
    let v: serde_json::Value = serde_json::from_str(&out).unwrap();
    assert_eq!(v["ids"], json!([0]));
    // Old snapshot remains unchanged.
    assert_eq!(before.generation(), 1);
    assert_eq!(before.table("tags").unwrap().live_count(), 0);
    assert!(before.dictionary().is_empty());

    // Missing table is reported without publishing.
    let missing = engine.load_ndjson_file("missing", &path).unwrap_err();
    assert!(matches!(
        missing,
        LoadEngineError::TableNotFound(ref name) if name == "missing"
    ));
    assert_eq!(engine.stats().generation, 2);

    // A malformed file leaves the published catalog untouched.
    let bad = std::env::temp_dir().join(format!(
        "memsieve-engine-load-bad-{}.ndjson",
        std::process::id()
    ));
    std::fs::write(&bad, "{\"id\":3,\"tag\":\"c\"}\nnot json\n").unwrap();
    let err = engine.load_ndjson_file("tags", &bad).unwrap_err();
    assert!(matches!(
        err,
        LoadEngineError::Load(LoadError::Line { line: 2, .. })
    ));
    assert_eq!(engine.stats().generation, 2);
    assert_eq!(engine.snapshot().table("tags").unwrap().live_count(), 2);
    assert!(engine.snapshot().dictionary().lookup("c").is_none());

    // Missing file maps to I/O error.
    let io_err = engine
        .load_ndjson_file("tags", path.with_extension("does-not-exist"))
        .unwrap_err();
    assert!(matches!(io_err, LoadEngineError::Load(LoadError::Io(_))));
    assert_eq!(engine.stats().generation, 2);

    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_file(&bad);
}
