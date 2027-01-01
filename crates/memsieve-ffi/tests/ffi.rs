//! Rust tests calling the exported C ABI functions directly.

use memsieve_ffi::*;
use serde_json::{json, Value};
use std::ffi::{CStr, CString};
use std::os::raw::c_char;
use std::path::PathBuf;

const ITEMS_SCHEMA: &str = r#"{
  "name": "items",
  "columns": [
    {"name": "id", "type": "u64"},
    {"name": "campaign_id", "type": "u32"},
    {"name": "status", "type": "u32"},
    {"name": "region", "type": "u32"},
    {"name": "bid", "type": "u64"},
    {"name": "tag", "type": "tag32"},
    {"name": "score", "type": "f64"}
  ],
  "primary_key": ["id"],
  "cluster_keys": [
    {"hash_columns": ["campaign_id"], "cluster_columns": ["bid"], "reversed": false}
  ],
  "bitmap_columns": ["status", "region", "tag"]
}"#;

const CAMPAIGNS_SCHEMA: &str = r#"{
  "name": "campaigns",
  "columns": [
    {"name": "id", "type": "u32"},
    {"name": "active", "type": "bool"},
    {"name": "budget", "type": "u64"},
    {"name": "name", "type": "tag32"}
  ],
  "primary_key": ["id"],
  "bitmap_columns": ["active"]
}"#;

fn cstr(s: &str) -> CString {
    CString::new(s).unwrap()
}

fn golden_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../memsieve-core/tests/golden")
}

fn golden_path(name: &str) -> CString {
    CString::new(golden_dir().join(name).to_str().unwrap()).unwrap()
}

fn last_error() -> String {
    unsafe { CStr::from_ptr(ms_last_error()) }
        .to_string_lossy()
        .into_owned()
}

fn last_code() -> i32 {
    ms_last_error_code()
}

fn take_string(ptr: *mut c_char) -> String {
    assert!(
        !ptr.is_null(),
        "expected non-null string, error: {}",
        last_error()
    );
    let s = unsafe { CStr::from_ptr(ptr) }.to_str().unwrap().to_string();
    unsafe { ms_string_free(ptr) };
    s
}

fn raw_bytes_cstr(bytes: &[u8]) -> CString {
    CString::from_vec_with_nul(bytes.to_vec()).unwrap()
}

fn new_engine(schema: &str) -> *mut ms_engine_t {
    let schema = cstr(schema);
    let e = unsafe { ms_engine_new(schema.as_ptr()) };
    assert!(!e.is_null(), "engine_new failed: {}", last_error());
    e
}

#[test]
fn version_and_initial_state() {
    let v = unsafe { CStr::from_ptr(ms_version()) }.to_str().unwrap();
    assert_eq!(v, env!("CARGO_PKG_VERSION"));

    // Null is a no-op for the free functions.
    unsafe {
        ms_string_free(std::ptr::null_mut());
        ms_engine_free(std::ptr::null_mut());
    }

    // An empty schema string creates an engine with no tables.
    let e = new_engine("");
    assert_eq!(
        unsafe { ms_table_create(e, cstr(CAMPAIGNS_SCHEMA).as_ptr()) },
        0
    );
    unsafe { ms_engine_free(e) };
}

#[test]
fn null_pointer_checks() {
    let empty = cstr("");
    let schema = cstr(ITEMS_SCHEMA);
    let table = cstr("items");
    let batch = cstr(r#"{"ops":[]}"#);
    let query = cstr(r#"{"table":"items"}"#);

    unsafe {
        // ms_engine_new(NULL) -> null + invalid arg
        assert!(ms_engine_new(std::ptr::null()).is_null());
        assert_eq!(last_code(), ms_error_code::MS_ERR_INVALID_ARG as i32);
        assert!(last_error().contains("schema_json"));

        let e = new_engine(ITEMS_SCHEMA);
        assert_eq!(
            ms_table_create(std::ptr::null_mut(), schema.as_ptr()),
            ms_error_code::MS_ERR_INVALID_ARG as i32
        );
        assert_eq!(
            ms_table_create(e, std::ptr::null()),
            ms_error_code::MS_ERR_INVALID_ARG as i32
        );
        assert_eq!(
            ms_load_ndjson(std::ptr::null_mut(), table.as_ptr(), empty.as_ptr()),
            ms_error_code::MS_ERR_INVALID_ARG as i32
        );
        assert_eq!(
            ms_load_ndjson(e, std::ptr::null(), empty.as_ptr()),
            ms_error_code::MS_ERR_INVALID_ARG as i32
        );
        assert_eq!(
            ms_load_ndjson(e, table.as_ptr(), std::ptr::null()),
            ms_error_code::MS_ERR_INVALID_ARG as i32
        );
        assert_eq!(
            ms_apply_batch(std::ptr::null_mut(), table.as_ptr(), batch.as_ptr()),
            ms_error_code::MS_ERR_INVALID_ARG as i32
        );
        assert_eq!(
            ms_apply_batch(e, std::ptr::null(), batch.as_ptr()),
            ms_error_code::MS_ERR_INVALID_ARG as i32
        );
        assert_eq!(
            ms_apply_batch(e, table.as_ptr(), std::ptr::null()),
            ms_error_code::MS_ERR_INVALID_ARG as i32
        );
        assert!(ms_query_json(std::ptr::null_mut(), query.as_ptr()).is_null());
        assert_eq!(last_code(), ms_error_code::MS_ERR_INVALID_ARG as i32);
        assert!(ms_query_json(e, std::ptr::null()).is_null());
        assert_eq!(last_code(), ms_error_code::MS_ERR_INVALID_ARG as i32);
        assert!(ms_stats_json(std::ptr::null_mut()).is_null());
        assert_eq!(last_code(), ms_error_code::MS_ERR_INVALID_ARG as i32);
        ms_engine_free(e);
    }
}

#[test]
fn utf8_validation() {
    let bad = raw_bytes_cstr(b"\xff\xfe\0");
    let good = cstr("items");
    unsafe {
        assert!(ms_engine_new(bad.as_ptr()).is_null());
        assert_eq!(last_code(), ms_error_code::MS_ERR_UTF8 as i32);
        assert!(last_error().contains("UTF-8"));

        let e = new_engine(ITEMS_SCHEMA);
        assert_eq!(
            ms_table_create(e, bad.as_ptr()),
            ms_error_code::MS_ERR_UTF8 as i32
        );
        assert_eq!(
            ms_load_ndjson(e, bad.as_ptr(), good.as_ptr()),
            ms_error_code::MS_ERR_UTF8 as i32
        );
        assert_eq!(
            ms_load_ndjson(e, good.as_ptr(), bad.as_ptr()),
            ms_error_code::MS_ERR_UTF8 as i32
        );
        assert_eq!(
            ms_apply_batch(e, bad.as_ptr(), good.as_ptr()),
            ms_error_code::MS_ERR_UTF8 as i32
        );
        assert_eq!(
            ms_apply_batch(e, good.as_ptr(), bad.as_ptr()),
            ms_error_code::MS_ERR_UTF8 as i32
        );
        assert!(ms_query_json(e, bad.as_ptr()).is_null());
        assert_eq!(last_code(), ms_error_code::MS_ERR_UTF8 as i32);
        ms_engine_free(e);
    }
}

#[test]
fn schema_errors_and_duplicate_table() {
    let bad_json = cstr("{not json");
    let missing_pk = cstr(r#"{"name":"t","columns":[{"name":"id","type":"u64"}]}"#);
    unsafe {
        assert!(ms_engine_new(bad_json.as_ptr()).is_null());
        assert_eq!(last_code(), ms_error_code::MS_ERR_SCHEMA as i32);
        assert!(ms_engine_new(missing_pk.as_ptr()).is_null());
        assert_eq!(last_code(), ms_error_code::MS_ERR_SCHEMA as i32);

        let e = new_engine(ITEMS_SCHEMA);
        assert_eq!(
            ms_table_create(e, bad_json.as_ptr()),
            ms_error_code::MS_ERR_SCHEMA as i32
        );
        assert_eq!(
            ms_table_create(e, missing_pk.as_ptr()),
            ms_error_code::MS_ERR_SCHEMA as i32
        );
        // Initial schema already created "items".
        assert_eq!(
            ms_table_create(e, cstr(ITEMS_SCHEMA).as_ptr()),
            ms_error_code::MS_ERR_TABLE_EXISTS as i32
        );
        assert!(last_error().contains("already exists"));
        ms_engine_free(e);
    }
}

#[test]
fn load_ndjson_golden_queries_and_stats() {
    let items_schema = cstr(ITEMS_SCHEMA);
    let campaigns_schema = cstr(CAMPAIGNS_SCHEMA);
    let items = cstr("items");
    let campaigns = cstr("campaigns");
    unsafe {
        let e = ms_engine_new(items_schema.as_ptr());
        assert!(!e.is_null());
        assert_eq!(ms_table_create(e, campaigns_schema.as_ptr()), 0);

        assert_eq!(
            ms_load_ndjson(e, items.as_ptr(), golden_path("items.ndjson").as_ptr()),
            0
        );
        assert_eq!(
            ms_load_ndjson(
                e,
                campaigns.as_ptr(),
                golden_path("campaigns.ndjson").as_ptr()
            ),
            0
        );

        for name in ["filter", "join", "explain"] {
            let req_path = golden_path(&format!("{name}_request.json"));
            let req = std::fs::read_to_string(req_path.to_str().unwrap()).unwrap();
            let req_c = cstr(&req);
            let out = take_string(ms_query_json(e, req_c.as_ptr()));
            let got: Value = serde_json::from_str(&out).unwrap();
            let want: Value = serde_json::from_str(
                &std::fs::read_to_string(golden_dir().join(format!("{name}_response.json")))
                    .unwrap(),
            )
            .unwrap();
            assert_eq!(got, want, "golden mismatch for {name}");
        }

        let stats = take_string(ms_stats_json(e));
        let v: Value = serde_json::from_str(&stats).unwrap();
        assert_eq!(v["generation"], json!(4));
        assert_eq!(v["tables"], json!(2));
        assert_eq!(v["table_live_rows"]["items"], json!(50));
        assert_eq!(v["table_live_rows"]["campaigns"], json!(5));
        assert_eq!(v["applied_batches"], json!(0));
        assert_eq!(v["live_snapshots"], json!(1));
        assert_eq!(v["stale_snapshots"], json!(0));
        assert!(v["memory_usage"].as_u64().unwrap() > 0);

        ms_engine_free(e);
    }
}

#[test]
fn load_ndjson_error_codes() {
    let e = new_engine(ITEMS_SCHEMA);
    let missing_table = cstr("nope");
    let items = cstr("items");
    let missing_file = cstr("/nonexistent/memsieve/items.ndjson");
    let bad_file =
        std::env::temp_dir().join(format!("memsieve-ffi-bad-{}.ndjson", std::process::id()));
    std::fs::write(&bad_file, "{\"id\":1,\"campaign_id\":0,\"status\":0,\"region\":0,\"bid\":1,\"tag\":\"tag-00\",\"score\":1.0}\nnot json\n").unwrap();
    let bad_path = CString::new(bad_file.to_str().unwrap()).unwrap();
    unsafe {
        assert_eq!(
            ms_load_ndjson(e, missing_table.as_ptr(), missing_file.as_ptr()),
            ms_error_code::MS_ERR_TABLE_NOT_FOUND as i32
        );
        assert_eq!(
            ms_load_ndjson(e, items.as_ptr(), missing_file.as_ptr()),
            ms_error_code::MS_ERR_IO as i32
        );
        assert_eq!(
            ms_load_ndjson(e, items.as_ptr(), bad_path.as_ptr()),
            ms_error_code::MS_ERR_LOAD as i32
        );
        // Failed loads must not publish a generation or partial rows.
        let stats: Value = serde_json::from_str(&take_string(ms_stats_json(e))).unwrap();
        assert_eq!(stats["generation"], json!(1));
        assert_eq!(stats["table_live_rows"]["items"], json!(0));
        // Empty table/path are invalid arguments.
        assert_eq!(
            ms_load_ndjson(e, cstr("").as_ptr(), bad_path.as_ptr()),
            ms_error_code::MS_ERR_INVALID_ARG as i32
        );
        assert_eq!(
            ms_load_ndjson(e, items.as_ptr(), cstr("").as_ptr()),
            ms_error_code::MS_ERR_INVALID_ARG as i32
        );
        ms_engine_free(e);
    }
    let _ = std::fs::remove_file(&bad_file);
}

#[test]
fn apply_batch_upsert_delete_and_errors() {
    let items = cstr("items");
    let missing = cstr("missing");
    let e = new_engine(ITEMS_SCHEMA);
    let tmp =
        std::env::temp_dir().join(format!("memsieve-ffi-batch-{}.ndjson", std::process::id()));
    let tmp_c = CString::new(tmp.to_str().unwrap()).unwrap();
    unsafe {
        let batch = cstr(
            r#"{"ops":[
                {"op":"upsert","row":{"id":1,"campaign_id":2,"status":3,"region":4,"bid":5,"tag":"new-tag","score":1.5}}
            ]}"#,
        );
        // Unknown tag strings are not interned by apply_batch.
        assert_eq!(
            ms_apply_batch(e, items.as_ptr(), batch.as_ptr()),
            ms_error_code::MS_ERR_BATCH as i32
        );
        assert!(last_error().contains("new-tag"));

        // Load one row (interning tag-00) then apply upsert/delete using it.
        std::fs::write(
            &tmp,
            "{\"id\":1,\"campaign_id\":2,\"status\":3,\"region\":4,\"bid\":5,\"tag\":\"tag-00\",\"score\":1.5}\n",
        )
        .unwrap();
        assert_eq!(ms_load_ndjson(e, items.as_ptr(), tmp_c.as_ptr()), 0);

        // Object upsert, array upsert (alias "values"), scalar delete, key object upsert.
        let good = cstr(
            r#"{"ops":[
                {"op":"upsert","values":{"id":2,"campaign_id":2,"status":3,"region":4,"bid":6,"tag":"tag-00","score":2.5}},
                {"op":"upsert","row":[3,2,3,4,7,"tag-00",3.5]},
                {"op":"delete","key":1},
                {"op":"upsert","row":{"id":1,"campaign_id":2,"status":3,"region":4,"bid":8,"tag":1,"score":1.5}}
            ]}"#,
        );
        assert_eq!(ms_apply_batch(e, items.as_ptr(), good.as_ptr()), 0);
        let stats: Value = serde_json::from_str(&take_string(ms_stats_json(e))).unwrap();
        assert_eq!(stats["generation"], json!(3));
        assert_eq!(stats["table_live_rows"]["items"], json!(3));
        assert_eq!(stats["applied_batches"], json!(1));

        let out = take_string(ms_query_json(
            e,
            cstr(r#"{"table":"items","format":"rows","select":["items.id","items.bid","items.tag"],"limit":10}"#).as_ptr(),
        ));
        let v: Value = serde_json::from_str(&out).unwrap();
        assert_eq!(v["ids"], json!([0, 1, 2]));
        assert_eq!(v["rows"][0]["items.id"], json!(1));
        assert_eq!(v["rows"][0]["items.bid"], json!(8));

        // Delete by object key.
        let del_obj = cstr(r#"{"ops":[{"op":"delete","key":{"id":2}}]}"#);
        assert_eq!(ms_apply_batch(e, items.as_ptr(), del_obj.as_ptr()), 0);
        let stats: Value = serde_json::from_str(&take_string(ms_stats_json(e))).unwrap();
        assert_eq!(stats["table_live_rows"]["items"], json!(2));

        // Error cases leave generation and rows unchanged.
        let before: Value = serde_json::from_str(&take_string(ms_stats_json(e))).unwrap();
        let bad_batches = [
            "{bad",
            r#"{}"#,
            r#"{"ops":[{"op":"nope","row":[1]}]}"#,
            r#"{"ops":[{"op":"upsert"}]}"#,
            r#"{"ops":[{"op":"upsert","row":[1,2,3]}]}"#,
            r#"{"ops":[{"op":"upsert","row":{"id":1}}]}"#,
            r#"{"ops":[{"op":"upsert","key":1,"row":{"id":1,"campaign_id":2,"status":3,"region":4,"bid":5,"tag":0,"score":1.0}}]}"#,
            r#"{"ops":[{"op":"upsert","row":{"id":1,"campaign_id":2,"status":3,"region":4,"bid":5,"tag":0,"score":1.0,"extra":1}}]}"#,
            r#"{"ops":[{"op":"delete","key":[1,2]}]}"#,
            r#"{"ops":[{"op":"delete","key":{"id":1,"status":2}}]}"#,
            r#"{"ops":[{"op":"delete"}]}"#,
            r#"{"ops":[{"op":"delete","key":1,"row":[1]}]}"#,
            r#"{"ops":[{"op":"upsert","row":{"id":1,"campaign_id":-1,"status":3,"region":4,"bid":5,"tag":0,"score":1.0}}]}"#,
            r#"{"ops":[{"op":"delete","key":["not-a-number"]}]}"#,
        ];
        for bad in bad_batches {
            let b = cstr(bad);
            assert_eq!(
                ms_apply_batch(e, items.as_ptr(), b.as_ptr()),
                ms_error_code::MS_ERR_BATCH as i32,
                "batch should fail: {bad}"
            );
            assert!(!last_error().is_empty());
        }
        let after: Value = serde_json::from_str(&take_string(ms_stats_json(e))).unwrap();
        assert_eq!(before, after);

        assert_eq!(
            ms_apply_batch(e, missing.as_ptr(), good.as_ptr()),
            ms_error_code::MS_ERR_TABLE_NOT_FOUND as i32
        );
        assert_eq!(
            ms_apply_batch(e, cstr("").as_ptr(), good.as_ptr()),
            ms_error_code::MS_ERR_INVALID_ARG as i32
        );
        ms_engine_free(e);
    }
    let _ = std::fs::remove_file(&tmp);
}

#[test]
fn query_error_codes() {
    let e = new_engine(ITEMS_SCHEMA);
    unsafe {
        let cases = [
            ("", ms_error_code::MS_ERR_QUERY),
            ("{bad", ms_error_code::MS_ERR_QUERY),
            (
                r#"{"table":"missing"}"#,
                ms_error_code::MS_ERR_TABLE_NOT_FOUND,
            ),
            (
                r#"{"table":"items","filters":[{"col":"nope","op":"eq","value":1}]}"#,
                ms_error_code::MS_ERR_QUERY,
            ),
            (
                r#"{"table":"items","filters":[{"col":"status","op":"gt","value":1}]}"#,
                ms_error_code::MS_ERR_QUERY,
            ),
        ];
        for (req, want) in cases {
            let r = cstr(req);
            let ptr = ms_query_json(e, r.as_ptr());
            assert!(ptr.is_null(), "expected error for {req}");
            assert_eq!(
                last_code(),
                want as i32,
                "req: {req}, err: {}",
                last_error()
            );
            assert!(!last_error().is_empty());
        }
        ms_engine_free(e);
    }
}

#[test]
fn engine_generation_is_cheap_and_tracks_mutations() {
    // Empty engine starts at generation 0.
    let empty = unsafe { ms_engine_new(cstr("").as_ptr()) };
    assert!(!empty.is_null());
    unsafe {
        assert_eq!(ms_engine_generation(empty), 0);
        assert_eq!(ms_last_error_code(), 0);
        ms_engine_free(empty);
    }

    // Creating a table and applying a batch each bump the generation.
    let e = new_engine(ITEMS_SCHEMA);
    unsafe {
        assert_eq!(ms_engine_generation(e), 1);
        let batch = cstr(r#"{"ops":[]}"#);
        assert_eq!(
            ms_apply_batch(e, cstr("items").as_ptr(), batch.as_ptr()),
            ms_error_code::MS_OK as i32
        );
        assert_eq!(ms_engine_generation(e), 2);

        // Errors leave the generation unchanged.
        let bad = cstr("{bad");
        assert_eq!(
            ms_apply_batch(e, cstr("items").as_ptr(), bad.as_ptr()),
            ms_error_code::MS_ERR_BATCH as i32
        );
        assert_eq!(ms_engine_generation(e), 2);
        assert_eq!(ms_last_error_code(), 0);

        // Null handle reports INVALID_ARG and returns 0.
        assert_eq!(ms_engine_generation(std::ptr::null_mut()), 0);
        assert_eq!(
            ms_last_error_code(),
            ms_error_code::MS_ERR_INVALID_ARG as i32
        );
        ms_engine_free(e);
    }
}

#[test]
fn snapshot_save_load_round_trip_and_error_codes() {
    let dir = std::env::temp_dir().join(format!(
        "memsieve-ffi-snap-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let snap = dir.join("golden.msnap");
    let snap_c = CString::new(snap.to_str().unwrap()).unwrap();
    let missing = cstr(dir.join("missing.msnap").to_str().unwrap());
    let bad = dir.join("bad.msnap");
    std::fs::write(&bad, b"not a snapshot").unwrap();
    let bad_c = CString::new(bad.to_str().unwrap()).unwrap();

    let items = cstr("items");
    let campaigns = cstr("campaigns");
    let campaigns_schema = cstr(CAMPAIGNS_SCHEMA);
    unsafe {
        let e = new_engine(ITEMS_SCHEMA);
        assert_eq!(ms_table_create(e, campaigns_schema.as_ptr()), 0);
        assert_eq!(
            ms_load_ndjson(e, items.as_ptr(), golden_path("items.ndjson").as_ptr()),
            0
        );
        assert_eq!(
            ms_load_ndjson(
                e,
                campaigns.as_ptr(),
                golden_path("campaigns.ndjson").as_ptr()
            ),
            0
        );
        let before_stats = take_string(ms_stats_json(e));
        let before_gen = ms_engine_generation(e);

        assert_eq!(ms_save_snapshot(e, snap_c.as_ptr()), 0);
        assert!(std::fs::metadata(&snap).unwrap().len() > 0);

        let loaded = ms_engine_new_from_snapshot(snap_c.as_ptr());
        assert!(!loaded.is_null(), "load failed: {}", last_error());
        assert_eq!(ms_engine_generation(loaded), before_gen);
        let before_v: Value = serde_json::from_str(&before_stats).unwrap();
        let after_v: Value = serde_json::from_str(&take_string(ms_stats_json(loaded))).unwrap();
        for field in [
            "generation",
            "tables",
            "table_names",
            "table_live_rows",
            "applied_batches",
            "live_snapshots",
            "stale_snapshots",
        ] {
            assert_eq!(after_v[field], before_v[field], "stats field {field}");
        }
        assert!(after_v["memory_usage"].as_u64().unwrap() > 0);
        assert_eq!(after_v["memory_usage"], after_v["unique_memory_usage"]);
        for name in ["filter", "join", "explain"] {
            let req =
                std::fs::read_to_string(golden_dir().join(format!("{name}_request.json"))).unwrap();
            let req_c = cstr(&req);
            let want = take_string(ms_query_json(e, req_c.as_ptr()));
            let got = take_string(ms_query_json(loaded, req_c.as_ptr()));
            assert_eq!(got, want, "snapshot query mismatch for {name}");
        }
        // Restored engine is fully writable.
        let batch = cstr(
            r#"{"ops":[{"op":"delete","key":1},{"op":"upsert","row":{"id":999,"campaign_id":0,"status":1,"region":1,"bid":1,"tag":"tag-28","score":0.5}}]}"#,
        );
        assert_eq!(ms_apply_batch(loaded, items.as_ptr(), batch.as_ptr()), 0);
        assert_eq!(ms_engine_generation(loaded), before_gen + 1);

        // Save error paths.
        assert_eq!(
            ms_save_snapshot(std::ptr::null_mut(), snap_c.as_ptr()),
            ms_error_code::MS_ERR_INVALID_ARG as i32
        );
        assert_eq!(
            ms_save_snapshot(e, std::ptr::null()),
            ms_error_code::MS_ERR_INVALID_ARG as i32
        );
        assert_eq!(
            ms_save_snapshot(e, cstr("").as_ptr()),
            ms_error_code::MS_ERR_INVALID_ARG as i32
        );
        let missing_dir = cstr("/nonexistent/memsieve/dir/x.msnap");
        assert_eq!(
            ms_save_snapshot(e, missing_dir.as_ptr()),
            ms_error_code::MS_ERR_IO as i32
        );
        assert_eq!(last_code(), ms_error_code::MS_ERR_IO as i32);

        // Load error paths.
        assert!(ms_engine_new_from_snapshot(std::ptr::null()).is_null());
        assert_eq!(last_code(), ms_error_code::MS_ERR_INVALID_ARG as i32);
        assert!(ms_engine_new_from_snapshot(cstr("").as_ptr()).is_null());
        assert_eq!(last_code(), ms_error_code::MS_ERR_INVALID_ARG as i32);
        assert!(ms_engine_new_from_snapshot(missing.as_ptr()).is_null());
        assert_eq!(last_code(), ms_error_code::MS_ERR_IO as i32);
        assert!(ms_engine_new_from_snapshot(bad_c.as_ptr()).is_null());
        assert_eq!(last_code(), ms_error_code::MS_ERR_SNAPSHOT as i32);
        assert!(last_error().contains("magic"), "{}", last_error());

        // Truncated and wrong-version files use MS_ERR_SNAPSHOT too.
        let mut bytes = std::fs::read(&snap).unwrap();
        bytes[4..8].copy_from_slice(&7u32.to_le_bytes());
        let version_path = dir.join("bad-version.msnap");
        std::fs::write(&version_path, &bytes).unwrap();
        let version_c = CString::new(version_path.to_str().unwrap()).unwrap();
        assert!(ms_engine_new_from_snapshot(version_c.as_ptr()).is_null());
        assert_eq!(last_code(), ms_error_code::MS_ERR_SNAPSHOT as i32);
        assert!(last_error().contains("version"), "{}", last_error());

        let trunc_path = dir.join("trunc.msnap");
        std::fs::write(&trunc_path, &bytes[..20]).unwrap();
        let trunc_c = CString::new(trunc_path.to_str().unwrap()).unwrap();
        assert!(ms_engine_new_from_snapshot(trunc_c.as_ptr()).is_null());
        assert_eq!(last_code(), ms_error_code::MS_ERR_SNAPSHOT as i32);

        ms_engine_free(loaded);
        ms_engine_free(e);
    }
    let _ = std::fs::remove_dir_all(&dir);
}
