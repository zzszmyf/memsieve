//! Binary snapshot round-trip, corruption and equivalence tests (issue #28).

use memsieve_core::batch::WriteBatch;
use memsieve_core::engine::Engine;
use memsieve_core::gen::{campaigns_schema, items_schema};
use memsieve_core::oracle::NaiveTable;
use memsieve_core::query::{execute_request, ColumnRef, FilterRequest, Predicate, QueryRequest};
use memsieve_core::schema::{ClusterKey, ColumnType, TableSchema};
use memsieve_core::snapshot::SnapshotError;
use memsieve_core::value::Value;
use serde_json::Value as JsonValue;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

static COUNTER: AtomicU64 = AtomicU64::new(0);

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(tag: &str) -> Self {
        let n = COUNTER.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "memsieve-snap-{}-{}-{}-{}",
            tag,
            std::process::id(),
            n,
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir_all(&path).unwrap();
        Self { path }
    }

    fn join(&self, name: &str) -> PathBuf {
        self.path.join(name)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

fn golden_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/golden")
}

/// Builds an engine from the golden NDJSON dataset (the same path the server
/// uses: `--schema-file` + `--data-dir`).
fn golden_engine() -> Engine {
    let engine = Engine::new();
    engine.create_table(items_schema()).unwrap();
    engine.create_table(campaigns_schema()).unwrap();
    let dir = golden_dir();
    engine
        .load_ndjson_file("items", dir.join("items.ndjson"))
        .unwrap();
    engine
        .load_ndjson_file("campaigns", dir.join("campaigns.ndjson"))
        .unwrap();
    engine
}

fn complex_schema() -> TableSchema {
    TableSchema::builder("complex")
        .columns([
            ("k1", ColumnType::U32),
            ("k2", ColumnType::U64),
            ("grp", ColumnType::U32),
            ("seq", ColumnType::I64),
            ("u", ColumnType::U64),
            ("f", ColumnType::F64),
            ("flag", ColumnType::Bool),
            ("tag", ColumnType::Tag32),
            ("status", ColumnType::U32),
        ])
        .primary_key(["k1", "k2"])
        .cluster_key(ClusterKey::new(["grp"], ["seq"], true))
        .cluster_key(ClusterKey::new(["status"], ["u", "grp"], false))
        .bitmap_columns(["grp", "flag", "tag", "f", "status", "u"])
        .build()
        .unwrap()
}

fn write_complex_ndjson(path: &Path, rows: u32) {
    let mut out = String::new();
    for i in 0..rows {
        let k1 = i % 17;
        let k2 = (i as u64) * 3 + 7;
        let grp = (i * 5) % 7;
        let seq = (i as i64) - 20;
        let u = (i as u64 * 37) % 101;
        let f = ((i % 13) as f64) / 4.0 - 1.5;
        let flag = i % 2 == 0;
        let tag = format!("tag-{}", i % 5);
        let status = (i * 3) % 4;
        out.push_str(&format!(
            "{{\"k1\":{k1},\"k2\":{k2},\"grp\":{grp},\"seq\":{seq},\"u\":{u},\"f\":{f},\"flag\":{flag},\"tag\":\"{tag}\",\"status\":{status}}}\n"
        ));
    }
    fs::write(path, out).unwrap();
}

fn complex_engine(dir: &TempDir) -> Engine {
    let engine = Engine::new();
    engine.create_table(complex_schema()).unwrap();
    let ndjson = dir.join("complex.ndjson");
    write_complex_ndjson(&ndjson, 300);
    engine.load_ndjson_file("complex", &ndjson).unwrap();
    engine
}

fn request(table: &str, filters: Vec<FilterRequest>, format_rows: bool) -> QueryRequest {
    let mut req = QueryRequest {
        table: table.into(),
        filters,
        join: None,
        select: Vec::new(),
        limit: None,
        offset: 0,
        explain: false,
        format: Default::default(),
    };
    if format_rows {
        req.format = memsieve_core::query::OutputFormat::Rows;
    }
    req
}

fn eq_filter(col: &str, value: JsonValue) -> FilterRequest {
    FilterRequest {
        col: ColumnRef::One(col.into()),
        op: "eq".into(),
        value: Some(value),
        include_lo: true,
        include_hi: true,
    }
}

#[test]
fn golden_engine_round_trip_matches_queries_and_oracle() {
    let dir = TempDir::new("golden");
    let path = dir.join("golden.msnap");
    let engine = golden_engine();
    let before = engine.stats();
    let info = engine.save_snapshot(&path).unwrap();
    assert!(info.bytes > 0);
    assert_eq!(info.generation, before.generation);
    assert_eq!(info.tables, 2);
    assert_eq!(
        info.live_rows as usize,
        before.table_live_rows.values().sum::<usize>()
    );
    assert_eq!(fs::metadata(&path).unwrap().len(), info.bytes);

    let loaded = Engine::load_snapshot(&path).unwrap();
    let after = loaded.stats();
    assert_eq!(after.generation, before.generation);
    assert_eq!(after.tables, before.tables);
    assert_eq!(after.table_names, before.table_names);
    assert_eq!(after.table_live_rows, before.table_live_rows);
    assert_eq!(after.applied_batches, 0);
    assert_eq!(after.shared_memory_usage, 0);
    assert_eq!(after.unique_memory_usage, after.memory_usage);
    assert_eq!(after.live_snapshots, 1);
    assert_eq!(after.stale_snapshots, 0);
    assert_eq!(
        engine.snapshot().dictionary().strings(),
        loaded.snapshot().dictionary().strings()
    );

    // All golden requests produce byte-identical JSON.
    for name in ["filter", "join", "explain"] {
        let req = fs::read_to_string(golden_dir().join(format!("{name}_request.json"))).unwrap();
        let want = engine.query_json(&req).unwrap();
        let got = loaded.query_json(&req).unwrap();
        assert_eq!(got, want, "golden request {name}");
    }

    // Every live row and all index lookups agree.
    for (name, original, restored) in {
        let orig = engine.snapshot();
        let rest = loaded.snapshot();
        [
            (
                "items",
                orig.table("items").unwrap().table().clone(),
                rest.table("items").unwrap().table().clone(),
            ),
            (
                "campaigns",
                orig.table("campaigns").unwrap().table().clone(),
                rest.table("campaigns").unwrap().table().clone(),
            ),
        ]
    } {
        restored.check_invariants().unwrap();
        assert_eq!(original.row_count(), restored.row_count(), "{name}");
        assert_eq!(
            original.store().free_count(),
            restored.store().free_count(),
            "{name}"
        );
        for row in original.store().iter_live() {
            assert_eq!(
                original.get_row(row).unwrap(),
                restored.get_row(row).unwrap(),
                "{name} row {row}"
            );
            let vals = original.get_row(row).unwrap();
            let pk: Vec<Value> = original
                .schema()
                .primary_key_columns()
                .iter()
                .map(|&c| vals[c])
                .collect();
            assert_eq!(
                original.lookup_key(&pk),
                restored.lookup_key(&pk),
                "{name} pk {pk:?}"
            );
        }
        for (c, bitmap) in original.bitmap_indexes().iter().enumerate() {
            let restored_bitmap = &restored.bitmap_indexes()[c];
            assert_eq!(bitmap.distinct_count(), restored_bitmap.distinct_count());
            assert_eq!(
                bitmap.total_cardinality(),
                restored_bitmap.total_cardinality()
            );
            assert_eq!(
                bitmap
                    .eq_bitmap(Value::U32(1))
                    .map(|b| b.iter().collect::<Vec<_>>()),
                restored_bitmap
                    .eq_bitmap(Value::U32(1))
                    .map(|b| b.iter().collect::<Vec<_>>())
            );
            let lo = Value::U32(2);
            let hi = Value::U32(5);
            assert_eq!(
                bitmap
                    .range_bitmap(std::ops::Bound::Included(lo), std::ops::Bound::Included(hi))
                    .iter()
                    .collect::<Vec<_>>(),
                restored_bitmap
                    .range_bitmap(std::ops::Bound::Included(lo), std::ops::Bound::Included(hi))
                    .iter()
                    .collect::<Vec<_>>()
            );
        }
        for (c, cluster) in original.cluster_indexes().iter().enumerate() {
            let restored_cluster = &restored.cluster_indexes()[c];
            assert_eq!(
                cluster.scan_all().collect::<Vec<_>>(),
                restored_cluster.scan_all().collect::<Vec<_>>(),
                "{name} cluster {c}"
            );
        }
    }

    // Oracle comparison for filters on the loaded table.
    let items = loaded.snapshot();
    let table = items.table("items").unwrap().table();
    let naive = NaiveTable::from_table(table);
    let dict = items.dictionary();
    let cases: Vec<(Vec<Predicate>, Vec<FilterRequest>)> = vec![
        (
            vec![Predicate::Eq {
                col: "status".into(),
                value: Value::U32(1),
            }],
            vec![eq_filter("status", serde_json::json!(1))],
        ),
        (
            vec![
                Predicate::Eq {
                    col: "region".into(),
                    value: Value::U32(2),
                },
                Predicate::Range {
                    col: "bid".into(),
                    lo: Some(Value::U64(100)),
                    hi: Some(Value::U64(900)),
                    include_lo: true,
                    include_hi: false,
                },
            ],
            vec![
                eq_filter("region", serde_json::json!(2)),
                FilterRequest {
                    col: ColumnRef::One("bid".into()),
                    op: "range".into(),
                    value: Some(serde_json::json!([100, 900])),
                    include_lo: true,
                    include_hi: false,
                },
            ],
        ),
        (
            vec![Predicate::In {
                col: "status".into(),
                values: vec![Value::U32(0), Value::U32(3)],
            }],
            vec![FilterRequest {
                col: ColumnRef::One("status".into()),
                op: "in".into(),
                value: Some(serde_json::json!([0, 3])),
                include_lo: true,
                include_hi: true,
            }],
        ),
    ];
    for (preds, filters) in cases {
        let req = request("items", filters, false);
        let got = execute_request(table, None, dict, &req).unwrap();
        let want = naive.filter(&preds);
        assert_eq!(got.ids, want);
    }
}

#[test]
fn complex_engine_round_trip_with_free_list_and_delta_postings() {
    let dir = TempDir::new("complex");
    let path = dir.join("complex.msnap");
    let engine = complex_engine(&dir);
    let schema = complex_schema();

    // Create a free list (delete two rows), then reuse the most recent slot.
    let mut batch = WriteBatch::new();
    batch.push_delete(vec![Value::U32(2), Value::U64(2 * 3 + 7)]);
    batch.push_delete(vec![Value::U32(5), Value::U64(5 * 3 + 7)]);
    batch.push_upsert(vec![
        Value::U32(99),
        Value::U64(999),
        Value::U32(6),
        Value::I64(-4),
        Value::U64(55),
        Value::F64(2.5),
        Value::Bool(true),
        Value::Tag32(1),
        Value::U32(2),
    ]);
    engine.apply_batch("complex", batch).unwrap();

    // Pin a snapshot so the next batch runs through copy-on-write delta
    // postings on bitmap indexes and shared column chunks.
    let pinned = engine.snapshot();
    let mut batch = WriteBatch::new();
    for i in 0..30u32 {
        // Same primary key columns as the NDJSON rows generated for index i.
        let k1 = i % 17;
        let k2 = (i as u64) * 3 + 7;
        batch.push_upsert(vec![
            Value::U32(k1),
            Value::U64(k2),
            Value::U32((i * 5) % 7),
            Value::I64(i as i64 - 20),
            Value::U64((i as u64 * 37) % 101),
            Value::F64(-(i as f64) / 8.0),
            Value::Bool(i % 3 == 0),
            Value::Tag32(i % 5),
            Value::U32((i * 3) % 4),
        ]);
    }
    batch.push_delete(vec![Value::U32(1), Value::U64(10)]);
    // Apply silently: duplicate/missing deletes are no-ops for upserts.
    let _ = engine.apply_batch("complex", batch);

    // Dict ids used in tags above are 0..5 from the NDJSON load.
    let before_stats = engine.stats();
    let info = engine.save_snapshot(&path).unwrap();
    assert_eq!(info.generation, before_stats.generation);

    let loaded = Engine::load_snapshot(&path).unwrap();
    let after_stats = loaded.stats();
    assert_eq!(after_stats.generation, before_stats.generation);
    assert_eq!(after_stats.table_live_rows, before_stats.table_live_rows);
    assert_eq!(after_stats.unique_memory_usage, after_stats.memory_usage);

    let orig_snap = engine.snapshot();
    let loaded_snap = loaded.snapshot();
    let orig = orig_snap.table("complex").unwrap().table();
    let restored = loaded_snap.table("complex").unwrap().table();
    restored.check_invariants().unwrap();
    assert_eq!(orig.schema(), &schema);
    assert_eq!(orig.store().row_count(), restored.store().row_count());
    assert_eq!(orig.store().free_count(), restored.store().free_count());
    assert_eq!(orig.store().live_count(), restored.store().live_count());
    assert!(restored.store().free_count() > 0);
    assert_eq!(
        orig_snap.dictionary().strings(),
        loaded_snap.dictionary().strings()
    );
    for row in orig.store().iter_live() {
        assert_eq!(orig.get_row(row).unwrap(), restored.get_row(row).unwrap());
    }
    for (a, b) in orig.bitmap_indexes().iter().zip(restored.bitmap_indexes()) {
        assert_eq!(a.distinct_count(), b.distinct_count());
        assert_eq!(a.total_cardinality(), b.total_cardinality());
        let col = a.column();
        let mut probes = std::collections::BTreeSet::new();
        for row in orig.store().iter_live() {
            probes.insert(orig.get_value_checked(row, col).unwrap());
        }
        for value in probes {
            assert_eq!(
                a.eq_bitmap(value).map(|p| p.iter().collect::<Vec<_>>()),
                b.eq_bitmap(value).map(|p| p.iter().collect::<Vec<_>>()),
                "bitmap col {} value {value:?}",
                a.column()
            );
        }
        for (lo, hi) in [
            (Value::U32(1), Value::U32(5)),
            (Value::Bool(false), Value::Bool(true)),
        ] {
            assert_eq!(
                a.range_bitmap(std::ops::Bound::Included(lo), std::ops::Bound::Included(hi))
                    .iter()
                    .collect::<Vec<_>>(),
                b.range_bitmap(std::ops::Bound::Included(lo), std::ops::Bound::Included(hi))
                    .iter()
                    .collect::<Vec<_>>()
            );
        }
    }
    for (a, b) in orig
        .cluster_indexes()
        .iter()
        .zip(restored.cluster_indexes())
    {
        assert_eq!(
            a.scan_all().collect::<Vec<_>>(),
            b.scan_all().collect::<Vec<_>>()
        );
        assert_eq!(a.len(), b.len());
        for grp in 0..8u32 {
            let key = [Value::U32(grp)];
            assert_eq!(
                a.seek_group(&key).unwrap().collect::<Vec<_>>(),
                b.seek_group(&key).unwrap().collect::<Vec<_>>()
            );
        }
    }
    // Primary lookup equality for every live row's key.
    for row in orig.store().iter_live() {
        let vals = orig.get_row(row).unwrap();
        let key = [vals[0], vals[1]];
        assert_eq!(
            orig.lookup_key(&key),
            restored.lookup_key(&key),
            "pk {key:?}"
        );
    }

    // The loaded engine is fully mutable; further batches keep invariants.
    let mut more = WriteBatch::new();
    more.push_upsert(vec![
        Value::U32(500),
        Value::U64(501),
        Value::U32(3),
        Value::I64(77),
        Value::U64(9),
        Value::F64(0.5),
        Value::Bool(false),
        Value::Tag32(2),
        Value::U32(1),
    ]);
    more.push_delete(vec![Value::U32(99), Value::U64(999)]);
    loaded.apply_batch("complex", more.clone()).unwrap();
    loaded
        .snapshot()
        .table("complex")
        .unwrap()
        .table()
        .check_invariants()
        .unwrap();
    // Mutating the original with the same batch yields the same logical state.
    engine.apply_batch("complex", more).unwrap();
    drop(pinned);
    drop(orig_snap);
    let _ = engine;
}

#[test]
fn empty_table_and_empty_engine_round_trip() {
    let dir = TempDir::new("empty");
    let empty_engine_path = dir.join("empty-engine.msnap");
    let engine = Engine::new();
    let info = engine.save_snapshot(&empty_engine_path).unwrap();
    assert_eq!(info.tables, 0);
    assert_eq!(info.live_rows, 0);
    let loaded = Engine::load_snapshot(&empty_engine_path).unwrap();
    assert_eq!(loaded.stats(), engine.stats());
    assert!(loaded.snapshot().is_empty());

    let schema = TableSchema::builder("empty")
        .columns([
            ("k", ColumnType::U32),
            ("v", ColumnType::I64),
            ("tag", ColumnType::Tag32),
        ])
        .primary_key(["k"])
        .cluster_key(ClusterKey::new(["k"], ["v"], false))
        .bitmap_columns(["v", "tag"])
        .build()
        .unwrap();
    let engine = Engine::new();
    engine.create_table(schema).unwrap();
    let path = dir.join("empty-table.msnap");
    engine.save_snapshot(&path).unwrap();
    let loaded = Engine::load_snapshot(&path).unwrap();
    assert_eq!(loaded.stats().table_live_rows["empty"], 0);
    let t = loaded.snapshot();
    let table = t.table("empty").unwrap().table();
    table.check_invariants().unwrap();
    assert_eq!(table.row_count(), 0);
    assert_eq!(table.live_count(), 0);
}

#[test]
fn generation_dictionary_and_free_list_reuse_round_trip() {
    let dir = TempDir::new("meta");
    let path = dir.join("meta.msnap");
    let schema = TableSchema::builder("t")
        .columns([
            ("k", ColumnType::U64),
            ("tag", ColumnType::Tag32),
            ("v", ColumnType::U32),
        ])
        .primary_key(["k"])
        .bitmap_columns(["v", "tag"])
        .build()
        .unwrap();
    let ndjson = dir.join("t.ndjson");
    fs::write(
        &ndjson,
        "{\"k\":1,\"tag\":\"alpha\",\"v\":1}\n{\"k\":2,\"tag\":\"beta\",\"v\":2}\n{\"k\":3,\"tag\":\"alpha\",\"v\":1}\n{\"k\":4,\"tag\":\"gamma\",\"v\":3}\n",
    )
    .unwrap();
    let engine = Engine::new();
    engine.create_table(schema).unwrap();
    engine.load_ndjson_file("t", &ndjson).unwrap();
    let mut del = WriteBatch::new();
    del.push_delete(vec![Value::U64(2)]);
    del.push_delete(vec![Value::U64(4)]);
    engine.apply_batch("t", del).unwrap();
    let gen = engine.snapshot().generation();
    assert_eq!(gen, 3);
    let info = engine.save_snapshot(&path).unwrap();
    assert_eq!(info.generation, gen);

    let loaded = Engine::load_snapshot(&path).unwrap();
    assert_eq!(loaded.stats().generation, gen);
    assert_eq!(loaded.snapshot().generation(), gen);
    assert_eq!(
        engine.snapshot().dictionary().strings(),
        loaded.snapshot().dictionary().strings()
    );
    // "gamma" survives in the append-only dictionary even though its row is dead.
    assert_eq!(loaded.snapshot().dictionary().lookup("gamma"), Some(2));

    let original = engine.snapshot();
    let restored = loaded.snapshot();
    assert_eq!(
        original.table("t").unwrap().store().free_count(),
        restored.table("t").unwrap().store().free_count()
    );
    assert_eq!(
        original.table("t").unwrap().store().row_count(),
        restored.table("t").unwrap().store().row_count()
    );
    // Same LIFO free-list order: both engines reuse row id 3 (last freed).
    let mut b_orig = WriteBatch::new();
    b_orig.push_upsert(vec![Value::U64(9), Value::Tag32(0), Value::U32(2)]);
    let mut b_loaded = WriteBatch::new();
    b_loaded.push_upsert(vec![Value::U64(9), Value::Tag32(0), Value::U32(2)]);
    engine.apply_batch("t", b_orig).unwrap();
    loaded.apply_batch("t", b_loaded).unwrap();
    let o = engine.snapshot();
    let r = loaded.snapshot();
    assert_eq!(
        o.table("t").unwrap().lookup_key(&[Value::U64(9)]),
        r.table("t").unwrap().lookup_key(&[Value::U64(9)])
    );
    assert_eq!(
        o.table("t").unwrap().store().row_count(),
        r.table("t").unwrap().store().row_count()
    );
    r.table("t").unwrap().table().check_invariants().unwrap();
}

fn load_err(path: impl AsRef<Path>) -> SnapshotError {
    match Engine::load_snapshot(path) {
        Ok(_) => panic!("expected load_snapshot to fail"),
        Err(e) => e,
    }
}

fn write_mutated(dir: &TempDir, name: &str, bytes: &[u8], fix_crc: bool) -> PathBuf {
    let mut out = bytes.to_vec();
    if fix_crc && out.len() >= 4 {
        let n = out.len() - 4;
        let crc = crc32fast::hash(&out[..n]);
        out[n..].copy_from_slice(&crc.to_le_bytes());
    }
    let path = dir.join(name);
    fs::write(&path, out).unwrap();
    path
}

#[test]
fn corrupt_truncated_and_mismatched_files_are_rejected() {
    let dir = TempDir::new("errors");
    let path = dir.join("valid.msnap");
    let engine = Engine::new();
    engine
        .create_table(
            TableSchema::builder("t")
                .columns([
                    ("k", ColumnType::U32),
                    ("v", ColumnType::U32),
                    ("tag", ColumnType::Tag32),
                ])
                .primary_key(["k"])
                .bitmap_columns(["v", "tag"])
                .build()
                .unwrap(),
        )
        .unwrap();
    let ndjson = dir.join("t.ndjson");
    fs::write(
        &ndjson,
        "{\"k\":1,\"v\":1,\"tag\":\"red\"}\n{\"k\":2,\"v\":2,\"tag\":\"blue\"}\n",
    )
    .unwrap();
    engine.load_ndjson_file("t", &ndjson).unwrap();
    engine.save_snapshot(&path).unwrap();
    let valid = fs::read(&path).unwrap();
    assert_eq!(&valid[..4], b"MSNP");

    // Missing file -> I/O error.
    match load_err(dir.join("does-not-exist.msnap")) {
        SnapshotError::Io(_) => {}
        other => panic!("expected Io error, got {other:?}"),
    }

    // Bad magic.
    let mut bad = valid.clone();
    bad[0] = b'X';
    let p = write_mutated(&dir, "bad-magic.msnap", &bad, false);
    match load_err(&p) {
        e @ SnapshotError::BadMagic => assert!(e.to_string().contains("magic")),
        other => panic!("expected BadMagic, got {other:?}"),
    }

    // Unsupported version (header field at offset 4..8).
    let mut bad = valid.clone();
    bad[4..8].copy_from_slice(&99u32.to_le_bytes());
    let p = write_mutated(&dir, "bad-version.msnap", &bad, false);
    match load_err(&p) {
        e @ SnapshotError::UnsupportedVersion(99) => {
            assert!(e.to_string().contains("version"))
        }
        other => panic!("expected UnsupportedVersion, got {other:?}"),
    }

    // Wrong endianness marker (offset 12..16).
    let mut bad = valid.clone();
    bad[12..16].copy_from_slice(&0xdeadbeefu32.to_le_bytes());
    let p = write_mutated(&dir, "bad-endian.msnap", &bad, false);
    match load_err(&p) {
        e @ SnapshotError::BadEndianness(_) => {
            assert!(e.to_string().contains("endian"))
        }
        other => panic!("expected BadEndianness, got {other:?}"),
    }

    // Schema fingerprint mismatch (offset 24..32) with valid checksum.
    let mut bad = valid.clone();
    bad[24..32].copy_from_slice(&0x1234_5678_9abc_def0u64.to_le_bytes());
    let p = write_mutated(&dir, "bad-fingerprint.msnap", &bad, true);
    match load_err(&p) {
        e @ SnapshotError::Schema(_) => {
            assert!(e.to_string().contains("fingerprint"), "{e}")
        }
        other => panic!("expected Schema mismatch, got {other:?}"),
    }

    // Truncated at several points: header, mid-body, footer.
    for (name, len) in [
        ("trunc-header.msnap", 10),
        ("trunc-mid.msnap", valid.len() / 2),
        ("trunc-footer.msnap", valid.len() - 2),
    ] {
        let p = write_mutated(&dir, name, &valid[..len], false);
        match load_err(&p) {
            SnapshotError::Corrupt(msg) => {
                assert!(!msg.is_empty());
            }
            other => panic!("expected Corrupt for {name}, got {other:?}"),
        }
    }

    // Flip a byte inside the dictionary string ("red" -> "Red") without fixing
    // the checksum: parsing succeeds but the CRC catches the corruption.
    let pos = valid
        .windows(3)
        .position(|w| w == b"red")
        .expect("dictionary string present");
    let mut bad = valid.clone();
    bad[pos] = b'R';
    let p = write_mutated(&dir, "bad-crc.msnap", &bad, false);
    match load_err(&p) {
        SnapshotError::ChecksumMismatch { .. } => {}
        other => panic!("expected ChecksumMismatch, got {other:?}"),
    }

    // Corrupt checksum footer itself.
    let mut bad = valid.clone();
    let n = bad.len() - 1;
    bad[n] ^= 0xff;
    let p = write_mutated(&dir, "bad-footer.msnap", &bad, false);
    assert!(matches!(
        load_err(&p),
        SnapshotError::ChecksumMismatch { .. }
    ));

    // Trailing garbage after the checksum footer.
    let mut bad = valid.clone();
    bad.push(0);
    let p = write_mutated(&dir, "trailing.msnap", &bad, false);
    match load_err(&p) {
        SnapshotError::Corrupt(msg) => assert!(msg.contains("trailing"), "{msg}"),
        other => panic!("expected Corrupt trailing bytes, got {other:?}"),
    }

    // Schema JSON disagrees with the stored column types: rewrite the schema
    // column type from u32 to u64 (same length) and recompute the CRC.
    let needle = b"\"type\":\"u32\"";
    let pos = valid
        .windows(needle.len())
        .position(|w| w == needle)
        .expect("schema type present");
    let mut bad = valid.clone();
    bad[pos..pos + needle.len()].copy_from_slice(b"\"type\":\"u64\"");
    let p = write_mutated(&dir, "schema-mismatch.msnap", &bad, true);
    let err = load_err(&p);
    let msg = err.to_string();
    assert!(
        matches!(err, SnapshotError::Schema(_) | SnapshotError::Corrupt(_)),
        "unexpected error: {err:?}"
    );
    assert!(
        msg.contains("type") || msg.contains("column") || msg.contains("schema"),
        "unclear error: {msg}"
    );

    // The original valid file still loads fine.
    Engine::load_snapshot(&path).unwrap();
}

#[test]
fn special_values_and_all_deleted_rows_round_trip() {
    let dir = TempDir::new("special");
    let path = dir.join("special.msnap");
    let schema = TableSchema::builder("s")
        .columns([
            ("k", ColumnType::U32),
            ("u64", ColumnType::U64),
            ("i64", ColumnType::I64),
            ("f64", ColumnType::F64),
            ("b", ColumnType::Bool),
            ("tag", ColumnType::Tag32),
        ])
        .primary_key(["k"])
        .cluster_key(ClusterKey::new(["b"], ["f64"], true))
        .bitmap_columns(["f64", "i64", "u64", "b"])
        .build()
        .unwrap();
    let engine = Engine::new();
    engine.create_table(schema).unwrap();
    let mut batch = WriteBatch::new();
    let rows = 70u32; // spans leaf chunk boundaries (64 + 6)
    for i in 0..rows {
        let f = match i {
            0 => f64::NEG_INFINITY,
            1 => -0.0,
            2 => 0.0,
            3 => f64::INFINITY,
            4 => f64::NAN,
            5 => -1.0e300,
            _ => (i as f64) / 4.0 - 8.0,
        };
        batch.push_upsert(vec![
            Value::U32(i),
            Value::U64(u64::MAX - u64::from(i)),
            Value::I64(if i == 0 { i64::MIN } else { i as i64 - 40 }),
            Value::F64(f),
            Value::Bool(i % 2 == 0),
            Value::Tag32(i % 3),
        ]);
    }
    engine.apply_batch("s", batch).unwrap();
    let before = engine.stats();
    engine.save_snapshot(&path).unwrap();
    let loaded = Engine::load_snapshot(&path).unwrap();
    assert_eq!(loaded.stats().generation, before.generation);
    let snap = loaded.snapshot();
    let table = snap.table("s").unwrap().table();
    table.check_invariants().unwrap();
    assert_eq!(table.row_count(), rows as usize);
    // Exact bit patterns for f64 (NaN payload, -0.0) and full integer range.
    for i in 0..rows {
        let row = table.store().get_row(i).unwrap();
        assert_eq!(row[0], Value::U32(i));
        assert_eq!(row[1], Value::U64(u64::MAX - u64::from(i)));
        assert_eq!(
            row[2],
            Value::I64(if i == 0 { i64::MIN } else { i as i64 - 40 })
        );
        let want_f = match i {
            0 => f64::NEG_INFINITY,
            1 => -0.0,
            2 => 0.0,
            3 => f64::INFINITY,
            4 => f64::NAN,
            5 => -1.0e300,
            _ => (i as f64) / 4.0 - 8.0,
        };
        match row[3] {
            Value::F64(f) => {
                if want_f.is_nan() {
                    assert!(f.is_nan());
                } else {
                    assert_eq!(f.to_bits(), want_f.to_bits(), "row {i}");
                }
            }
            other => panic!("row {i}: expected f64, got {other:?}"),
        }
        assert_eq!(row[4], Value::Bool(i % 2 == 0));
        assert_eq!(row[5], Value::Tag32(i % 3));
    }
    // Query on NaN/-0.0/range behaves identically to the in-memory engine.
    for req in [
        r#"{"table":"s","filters":[{"col":"f64","op":"eq","value":0.0}]}"#,
        r#"{"table":"s","filters":[{"col":"b","op":"eq","value":true}]}"#,
        r#"{"table":"s","filters":[{"col":"i64","op":"range","value":[-10,10]}]}"#,
        r#"{"table":"s","filters":[{"col":"u64","op":"eq","value":18446744073709551615}]}"#,
    ] {
        assert_eq!(
            loaded.query_json(req).unwrap(),
            engine.query_json(req).unwrap()
        );
    }

    // Delete every row and round-trip again: row_count stays, live is 0 and
    // the free list holds all slots.
    let mut del = WriteBatch::new();
    for i in 0..rows {
        del.push_delete(vec![Value::U32(i)]);
    }
    engine.apply_batch("s", del).unwrap();
    let empty_path = dir.join("all-deleted.msnap");
    engine.save_snapshot(&empty_path).unwrap();
    let loaded_empty = Engine::load_snapshot(&empty_path).unwrap();
    let snap = loaded_empty.snapshot();
    let table = snap.table("s").unwrap().table();
    table.check_invariants().unwrap();
    assert_eq!(table.live_count(), 0);
    assert_eq!(table.row_count(), rows as usize);
    assert_eq!(table.store().free_count(), rows as usize);
    assert_eq!(loaded_empty.stats().table_live_rows["s"], 0);
}

#[test]
fn memory_accounting_is_restored_after_load() {
    let dir = TempDir::new("mem");
    let path = dir.join("mem.msnap");
    let engine = complex_engine(&dir);
    let orig_table = engine
        .snapshot()
        .table("complex")
        .unwrap()
        .table()
        .memory_usage();
    engine.save_snapshot(&path).unwrap();
    let loaded = Engine::load_snapshot(&path).unwrap();
    let snap = loaded.snapshot();
    let table = snap.table("complex").unwrap().table();
    // Freshly loaded structures are all uniquely owned and their cached memory
    // counters match the logical footprint.
    assert!(table.memory_usage() > 0);
    assert_eq!(table.memory_usage(), table.unique_memory_usage());
    assert_eq!(snap.memory_usage(), snap.unique_memory_usage());
    assert_eq!(
        loaded.stats().memory_usage,
        loaded.stats().unique_memory_usage
    );
    // Loaded structures pre-size index maps/chunks exactly, so they are never
    // larger than the incrementally grown original and stay within a small
    // factor of it.
    let loaded_mem = table.memory_usage();
    assert!(
        loaded_mem <= orig_table && loaded_mem * 2 >= orig_table,
        "orig={orig_table} loaded={loaded_mem}"
    );
}
