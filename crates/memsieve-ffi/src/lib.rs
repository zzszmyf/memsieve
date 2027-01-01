//! C ABI boundary for memsieve-core.
//!
//! Rules for everything exported here:
//! - no panics cross the boundary: every entry point runs inside
//!   `catch_unwind` and reports a caught panic as `MS_ERR_PANIC` (the release
//!   profile consequently uses `panic = "unwind"`);
//! - every returned heap string is owned by the caller and freed with
//!   `ms_string_free`;
//! - every pointer argument is checked for null and every input string is
//!   validated as UTF-8;
//! - errors are integer codes (see [`ms_error_code`]) plus a thread-local
//!   last-error message and code (`ms_last_error` / `ms_last_error_code`).
//!
//! Engine handles are thread-safe: the underlying [`Engine`] is `Send + Sync`
//! and every operation takes `&Engine`. The caller must ensure
//! `ms_engine_free` is not called concurrently with any other call on the same
//! handle.

#![deny(unsafe_op_in_unsafe_fn)]

use memsieve_core::batch::WriteBatch;
use memsieve_core::engine::{Engine, LoadEngineError};
use memsieve_core::loader::LoadError;
use memsieve_core::query::QueryError;
use memsieve_core::schema::{ColumnType, TableSchema};
use memsieve_core::snapshot::SnapshotError;
use memsieve_core::value::{Dictionary, Value};
use memsieve_core::EngineError;
use serde::Deserialize;
use serde_json::Value as JsonValue;
use std::cell::RefCell;
use std::ffi::{CStr, CString};
use std::os::raw::{c_char, c_int};
use std::path::Path;
use std::ptr;

/// Error codes returned by all fallible `ms_*` functions.
///
/// Functions return `int` carrying one of these values; `MS_OK` is success.
#[allow(non_camel_case_types)]
#[repr(C)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ms_error_code {
    /// Success.
    MS_OK = 0,
    /// A pointer argument was null, or a string argument was empty when not
    /// allowed.
    MS_ERR_INVALID_ARG = 1,
    /// An input string was not valid UTF-8.
    MS_ERR_UTF8 = 2,
    /// Schema JSON was malformed or failed validation.
    MS_ERR_SCHEMA = 3,
    /// Query JSON was malformed or failed during planning/execution.
    MS_ERR_QUERY = 4,
    /// `ms_table_create` was called for a table that already exists.
    MS_ERR_TABLE_EXISTS = 5,
    /// The referenced table does not exist.
    MS_ERR_TABLE_NOT_FOUND = 6,
    /// Batch JSON was malformed or an operation was rejected.
    MS_ERR_BATCH = 7,
    /// An NDJSON input line failed to parse or validate.
    MS_ERR_LOAD = 8,
    /// An I/O error occurred while loading an NDJSON file.
    MS_ERR_IO = 9,
    /// A panic was caught at the FFI boundary.
    MS_ERR_PANIC = 10,
    /// Unexpected internal error (e.g. an interior NUL in a result string or
    /// an internal serialization failure).
    MS_ERR_INTERNAL = 11,
    /// A snapshot file had bad magic, an unsupported version/endianness, was
    /// truncated/corrupt or failed its checksum. Schema mismatches use
    /// `MS_ERR_SCHEMA`; file I/O failures use `MS_ERR_IO`.
    MS_ERR_SNAPSHOT = 12,
}

/// Opaque engine handle. Create with [`ms_engine_new`], destroy with
/// [`ms_engine_free`].
///
/// cbindgen:opaque=true
#[allow(non_camel_case_types)]
pub struct ms_engine_t {
    engine: Engine,
}

const OK: c_int = ms_error_code::MS_OK as c_int;

fn code(c: ms_error_code) -> c_int {
    c as c_int
}

struct LastError {
    code: c_int,
    message: CString,
}

thread_local! {
    static LAST_ERROR: RefCell<Option<LastError>> = const { RefCell::new(None) };
}

fn clear_error() {
    LAST_ERROR.with(|slot| *slot.borrow_mut() = None);
}

fn set_error(code: c_int, message: impl AsRef<str>) {
    let msg = message.as_ref().replace('\0', " ");
    let c = CString::new(msg)
        .unwrap_or_else(|_| CString::new("internal error").expect("static string has no NUL"));
    LAST_ERROR.with(|slot| *slot.borrow_mut() = Some(LastError { code, message: c }));
}

fn fail(err: (c_int, String)) -> c_int {
    set_error(err.0, &err.1);
    err.0
}

fn err(c: ms_error_code, message: impl Into<String>) -> (c_int, String) {
    (code(c), message.into())
}

fn panic_message(payload: Box<dyn std::any::Any + Send>) -> String {
    if let Some(s) = payload.downcast_ref::<&str>() {
        (*s).to_string()
    } else if let Some(s) = payload.downcast_ref::<String>() {
        s.clone()
    } else {
        "unknown panic payload".to_string()
    }
}

fn catch_code<F: FnOnce() -> c_int>(f: F) -> c_int {
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(f)) {
        Ok(code) => code,
        Err(payload) => {
            set_error(
                code(ms_error_code::MS_ERR_PANIC),
                format!("panic caught at FFI boundary: {}", panic_message(payload)),
            );
            code(ms_error_code::MS_ERR_PANIC)
        }
    }
}

fn catch_ptr<T, F: FnOnce() -> *mut T>(f: F) -> *mut T {
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(f)) {
        Ok(ptr) => ptr,
        Err(payload) => {
            set_error(
                code(ms_error_code::MS_ERR_PANIC),
                format!("panic caught at FFI boundary: {}", panic_message(payload)),
            );
            ptr::null_mut()
        }
    }
}

/// Borrows a validated UTF-8 C string argument.
///
/// # Safety
/// `ptr` must be null or point to a NUL-terminated string valid for `'a`.
unsafe fn input_str<'a>(ptr: *const c_char, name: &str) -> Result<&'a str, (c_int, String)> {
    if ptr.is_null() {
        return Err(err(
            ms_error_code::MS_ERR_INVALID_ARG,
            format!("{name} must not be null"),
        ));
    }
    let c = unsafe { CStr::from_ptr(ptr) };
    c.to_str().map_err(|e| {
        err(
            ms_error_code::MS_ERR_UTF8,
            format!("{name} is not valid UTF-8: {e}"),
        )
    })
}

/// Borrows the engine behind a non-null handle.
///
/// # Safety
/// `ptr` must be null or a live handle returned by `ms_engine_new` that has
/// not been freed.
unsafe fn engine_ref<'a>(ptr: *mut ms_engine_t) -> Result<&'a Engine, (c_int, String)> {
    if ptr.is_null() {
        Err(err(
            ms_error_code::MS_ERR_INVALID_ARG,
            "engine handle must not be null",
        ))
    } else {
        // SAFETY: caller guarantees the handle is live.
        Ok(unsafe { &(*ptr).engine })
    }
}

fn parse_schema(json: &str) -> Result<TableSchema, (c_int, String)> {
    serde_json::from_str::<TableSchema>(json).map_err(|e| {
        err(
            ms_error_code::MS_ERR_SCHEMA,
            format!("invalid schema JSON: {e}"),
        )
    })
}

fn map_engine_error(e: &EngineError) -> (c_int, String) {
    let c = match e {
        EngineError::TableExists(_) => ms_error_code::MS_ERR_TABLE_EXISTS,
        EngineError::TableNotFound(_) => ms_error_code::MS_ERR_TABLE_NOT_FOUND,
        EngineError::Table(_) => ms_error_code::MS_ERR_BATCH,
        EngineError::Query(QueryError::UnknownTable(_)) => ms_error_code::MS_ERR_TABLE_NOT_FOUND,
        EngineError::Query(_) => ms_error_code::MS_ERR_QUERY,
    };
    (code(c), e.to_string())
}

fn map_load_error(e: &LoadEngineError) -> (c_int, String) {
    let c = match e {
        LoadEngineError::TableNotFound(_) => ms_error_code::MS_ERR_TABLE_NOT_FOUND,
        LoadEngineError::Load(LoadError::Io(_)) => ms_error_code::MS_ERR_IO,
        LoadEngineError::Load(LoadError::Line { .. }) => ms_error_code::MS_ERR_LOAD,
    };
    (code(c), e.to_string())
}

fn map_snapshot_error(e: &SnapshotError) -> (c_int, String) {
    let c = match e {
        SnapshotError::Io(_) => ms_error_code::MS_ERR_IO,
        SnapshotError::Schema(_) => ms_error_code::MS_ERR_SCHEMA,
        SnapshotError::BadMagic
        | SnapshotError::UnsupportedVersion(_)
        | SnapshotError::BadEndianness(_)
        | SnapshotError::Corrupt(_)
        | SnapshotError::ChecksumMismatch { .. } => ms_error_code::MS_ERR_SNAPSHOT,
    };
    (code(c), e.to_string())
}

fn to_c_string(s: String) -> Result<*mut c_char, (c_int, String)> {
    CString::new(s)
        .map(|c| c.into_raw())
        .map_err(|_| err(ms_error_code::MS_ERR_INTERNAL, "result contains a NUL byte"))
}

fn parse_value(lit: &JsonValue, ty: ColumnType, dict: &Dictionary) -> Result<Value, String> {
    Value::from_json(ty, lit, Some(dict)).map_err(|e| e.to_string())
}

#[derive(Deserialize)]
struct BatchJson {
    ops: Vec<BatchOpJson>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct BatchOpJson {
    op: String,
    #[serde(default, alias = "values")]
    row: Option<JsonValue>,
    #[serde(default)]
    key: Option<JsonValue>,
}

fn parse_row(
    idx: usize,
    row: &JsonValue,
    schema: &TableSchema,
    dict: &Dictionary,
) -> Result<Vec<Value>, (c_int, String)> {
    match row {
        JsonValue::Array(arr) => {
            if arr.len() != schema.column_count() {
                return Err(err(
                    ms_error_code::MS_ERR_BATCH,
                    format!(
                        "ops[{idx}]: row has {} values, expected {}",
                        arr.len(),
                        schema.column_count()
                    ),
                ));
            }
            arr.iter()
                .zip(schema.columns())
                .map(|(lit, col)| {
                    parse_value(lit, col.ty, dict).map_err(|msg| {
                        err(
                            ms_error_code::MS_ERR_BATCH,
                            format!("ops[{idx}]: column '{}': {msg}", col.name),
                        )
                    })
                })
                .collect()
        }
        JsonValue::Object(map) => {
            for key in map.keys() {
                if schema.column_index(key).is_none() {
                    return Err(err(
                        ms_error_code::MS_ERR_BATCH,
                        format!("ops[{idx}]: unknown column '{key}'"),
                    ));
                }
            }
            schema
                .columns()
                .iter()
                .map(|col| {
                    let lit = map.get(&col.name).ok_or_else(|| {
                        err(
                            ms_error_code::MS_ERR_BATCH,
                            format!("ops[{idx}]: missing column '{}'", col.name),
                        )
                    })?;
                    parse_value(lit, col.ty, dict).map_err(|msg| {
                        err(
                            ms_error_code::MS_ERR_BATCH,
                            format!("ops[{idx}]: column '{}': {msg}", col.name),
                        )
                    })
                })
                .collect()
        }
        _ => Err(err(
            ms_error_code::MS_ERR_BATCH,
            format!("ops[{idx}]: 'row' must be an object or array"),
        )),
    }
}

fn parse_key(
    idx: usize,
    key: &JsonValue,
    schema: &TableSchema,
    dict: &Dictionary,
) -> Result<Vec<Value>, (c_int, String)> {
    let pk_cols: Vec<_> = schema
        .primary_key_columns()
        .iter()
        .map(|&i| &schema.columns()[i])
        .collect();
    match key {
        JsonValue::Array(arr) => {
            if arr.len() != pk_cols.len() {
                return Err(err(
                    ms_error_code::MS_ERR_BATCH,
                    format!(
                        "ops[{idx}]: key has {} values, expected {}",
                        arr.len(),
                        pk_cols.len()
                    ),
                ));
            }
            arr.iter()
                .zip(&pk_cols)
                .map(|(lit, col)| {
                    parse_value(lit, col.ty, dict).map_err(|msg| {
                        err(
                            ms_error_code::MS_ERR_BATCH,
                            format!("ops[{idx}]: key column '{}': {msg}", col.name),
                        )
                    })
                })
                .collect()
        }
        JsonValue::Object(map) => {
            for k in map.keys() {
                if !pk_cols.iter().any(|c| &c.name == k) {
                    return Err(err(
                        ms_error_code::MS_ERR_BATCH,
                        format!("ops[{idx}]: key column '{k}' is not part of the primary key"),
                    ));
                }
            }
            pk_cols
                .iter()
                .map(|col| {
                    let lit = map.get(&col.name).ok_or_else(|| {
                        err(
                            ms_error_code::MS_ERR_BATCH,
                            format!("ops[{idx}]: missing key column '{}'", col.name),
                        )
                    })?;
                    parse_value(lit, col.ty, dict).map_err(|msg| {
                        err(
                            ms_error_code::MS_ERR_BATCH,
                            format!("ops[{idx}]: key column '{}': {msg}", col.name),
                        )
                    })
                })
                .collect()
        }
        scalar if pk_cols.len() == 1 => {
            let col = pk_cols[0];
            parse_value(scalar, col.ty, dict)
                .map(|v| vec![v])
                .map_err(|msg| {
                    err(
                        ms_error_code::MS_ERR_BATCH,
                        format!("ops[{idx}]: key column '{}': {msg}", col.name),
                    )
                })
        }
        _ => Err(err(
            ms_error_code::MS_ERR_BATCH,
            format!(
                "ops[{idx}]: 'key' must be an object or array for a {}-column primary key",
                pk_cols.len()
            ),
        )),
    }
}

fn parse_batch(
    json: &str,
    schema: &TableSchema,
    dict: &Dictionary,
) -> Result<WriteBatch, (c_int, String)> {
    let raw: BatchJson = serde_json::from_str(json).map_err(|e| {
        err(
            ms_error_code::MS_ERR_BATCH,
            format!("invalid batch JSON: {e}"),
        )
    })?;
    let mut batch = WriteBatch::new();
    for (idx, op) in raw.ops.into_iter().enumerate() {
        match op.op.as_str() {
            "upsert" => {
                if op.key.is_some() {
                    return Err(err(
                        ms_error_code::MS_ERR_BATCH,
                        format!("ops[{idx}]: upsert must not include 'key'"),
                    ));
                }
                let row = op.row.ok_or_else(|| {
                    err(
                        ms_error_code::MS_ERR_BATCH,
                        format!("ops[{idx}]: upsert requires 'row' (or 'values')"),
                    )
                })?;
                batch.push_upsert(parse_row(idx, &row, schema, dict)?);
            }
            "delete" => {
                if op.row.is_some() {
                    return Err(err(
                        ms_error_code::MS_ERR_BATCH,
                        format!("ops[{idx}]: delete must not include 'row'"),
                    ));
                }
                let key = op.key.ok_or_else(|| {
                    err(
                        ms_error_code::MS_ERR_BATCH,
                        format!("ops[{idx}]: delete requires 'key'"),
                    )
                })?;
                batch.push_delete(parse_key(idx, &key, schema, dict)?);
            }
            other => {
                return Err(err(
                    ms_error_code::MS_ERR_BATCH,
                    format!("ops[{idx}]: unknown op '{other}' (expected 'upsert' or 'delete')"),
                ));
            }
        }
    }
    Ok(batch)
}

fn table_create_impl(
    engine_ptr: *mut ms_engine_t,
    table_json: *const c_char,
) -> Result<c_int, (c_int, String)> {
    let engine = unsafe { engine_ref(engine_ptr)? };
    let json = unsafe { input_str(table_json, "table_json")? };
    let schema = parse_schema(json)?;
    match engine.create_table(schema) {
        Ok(_) => Ok(OK),
        Err(e) => Err(map_engine_error(&e)),
    }
}

/// Creates an engine handle.
///
/// `schema_json` must be a table schema JSON object, or an empty string to
/// create an engine with no tables. On failure returns a null pointer and
/// sets the thread-local last error.
///
/// # Safety
/// `schema_json` must be null or a valid NUL-terminated UTF-8 string.
#[no_mangle]
pub unsafe extern "C" fn ms_engine_new(schema_json: *const c_char) -> *mut ms_engine_t {
    catch_ptr(|| {
        clear_error();
        let json = match unsafe { input_str(schema_json, "schema_json") } {
            Ok(s) => s,
            Err(e) => {
                fail(e);
                return ptr::null_mut();
            }
        };
        let engine = Engine::new();
        if !json.trim().is_empty() {
            match parse_schema(json) {
                Ok(schema) => {
                    if let Err(e) = engine.create_table(schema) {
                        fail(map_engine_error(&e));
                        return ptr::null_mut();
                    }
                }
                Err(e) => {
                    fail(e);
                    return ptr::null_mut();
                }
            }
        }
        Box::into_raw(Box::new(ms_engine_t { engine }))
    })
}

/// Destroys an engine handle. Null is a no-op.
///
/// # Safety
/// `engine` must be null or a handle returned by `ms_engine_new` that has not
/// been freed, and no other call may be using it concurrently.
#[no_mangle]
pub unsafe extern "C" fn ms_engine_free(engine: *mut ms_engine_t) {
    if engine.is_null() {
        return;
    }
    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        // SAFETY: caller contract guarantees a unique live handle.
        unsafe {
            drop(Box::from_raw(engine));
        }
    }));
}

/// Creates a table from a schema JSON object.
///
/// Returns `MS_OK` or an error code (`MS_ERR_SCHEMA`, `MS_ERR_TABLE_EXISTS`,
/// ...). The error message is available from `ms_last_error`.
///
/// # Safety
/// `engine` must be a live handle; `table_json` must be a NUL-terminated
/// UTF-8 string.
#[no_mangle]
pub unsafe extern "C" fn ms_table_create(
    engine: *mut ms_engine_t,
    table_json: *const c_char,
) -> c_int {
    catch_code(|| {
        clear_error();
        match table_create_impl(engine, table_json) {
            Ok(c) => c,
            Err(e) => fail(e),
        }
    })
}

fn load_ndjson_impl(
    engine_ptr: *mut ms_engine_t,
    table: *const c_char,
    path: *const c_char,
) -> Result<c_int, (c_int, String)> {
    let engine = unsafe { engine_ref(engine_ptr)? };
    let table = unsafe { input_str(table, "table")? };
    let path_str = unsafe { input_str(path, "path")? };
    if table.is_empty() {
        return Err(err(
            ms_error_code::MS_ERR_INVALID_ARG,
            "table must not be empty",
        ));
    }
    if path_str.is_empty() {
        return Err(err(
            ms_error_code::MS_ERR_INVALID_ARG,
            "path must not be empty",
        ));
    }
    engine
        .load_ndjson_file(table, Path::new(path_str))
        .map(|_| OK)
        .map_err(|e| map_load_error(&e))
}

/// Loads an NDJSON file into an existing table.
///
/// On success the table and dictionary are published atomically in a new
/// catalog generation. On any error the published catalog is unchanged.
///
/// # Safety
/// `engine` must be a live handle; `table` and `path` must be NUL-terminated
/// UTF-8 strings.
#[no_mangle]
pub unsafe extern "C" fn ms_load_ndjson(
    engine: *mut ms_engine_t,
    table: *const c_char,
    path: *const c_char,
) -> c_int {
    catch_code(|| {
        clear_error();
        match load_ndjson_impl(engine, table, path) {
            Ok(c) => c,
            Err(e) => fail(e),
        }
    })
}

fn save_snapshot_impl(
    engine_ptr: *mut ms_engine_t,
    path: *const c_char,
) -> Result<c_int, (c_int, String)> {
    let engine = unsafe { engine_ref(engine_ptr)? };
    let path_str = unsafe { input_str(path, "path")? };
    if path_str.is_empty() {
        return Err(err(
            ms_error_code::MS_ERR_INVALID_ARG,
            "path must not be empty",
        ));
    }
    engine
        .save_snapshot(Path::new(path_str))
        .map(|_| OK)
        .map_err(|e| map_snapshot_error(&e))
}

/// Saves the engine's current catalog snapshot (generation, dictionary and
/// all tables) to `path` in the binary `MSNP` format.
///
/// On success the file is written atomically (temporary sibling + rename) and
/// `MS_OK` is returned. Errors: `MS_ERR_INVALID_ARG` for null/empty path,
/// `MS_ERR_IO` for file-system failures, `MS_ERR_SCHEMA` for schema
/// serialization problems, `MS_ERR_SNAPSHOT` for format/write failures.
///
/// # Safety
/// `engine` must be a live handle; `path` must be a NUL-terminated UTF-8
/// string.
#[no_mangle]
pub unsafe extern "C" fn ms_save_snapshot(engine: *mut ms_engine_t, path: *const c_char) -> c_int {
    catch_code(|| {
        clear_error();
        match save_snapshot_impl(engine, path) {
            Ok(c) => c,
            Err(e) => fail(e),
        }
    })
}

fn new_from_snapshot_impl(path: *const c_char) -> Result<*mut ms_engine_t, (c_int, String)> {
    let path_str = unsafe { input_str(path, "path")? };
    if path_str.is_empty() {
        return Err(err(
            ms_error_code::MS_ERR_INVALID_ARG,
            "path must not be empty",
        ));
    }
    let engine = Engine::load_snapshot(Path::new(path_str)).map_err(|e| map_snapshot_error(&e))?;
    Ok(Box::into_raw(Box::new(ms_engine_t { engine })))
}

/// Creates a new engine handle from a binary `MSNP` snapshot file.
///
/// Returns a heap handle owning the restored catalog (generation, dictionary
/// and all tables) on success, or `NULL` on failure with the thread-local
/// last error set. Errors: `MS_ERR_INVALID_ARG` for null/empty path,
/// `MS_ERR_IO` for file-system failures, `MS_ERR_SCHEMA` for embedded schema
/// mismatches, `MS_ERR_SNAPSHOT` for bad magic/version/endianness, truncation,
/// corruption or checksum mismatch. The file is fully parsed and verified
/// before the handle is returned, so no partially loaded engine is exposed.
///
/// # Safety
/// `path` must be null or a valid NUL-terminated UTF-8 string.
#[no_mangle]
pub unsafe extern "C" fn ms_engine_new_from_snapshot(path: *const c_char) -> *mut ms_engine_t {
    catch_ptr(|| {
        clear_error();
        match new_from_snapshot_impl(path) {
            Ok(p) => p,
            Err(e) => {
                fail(e);
                ptr::null_mut()
            }
        }
    })
}

fn apply_batch_impl(
    engine_ptr: *mut ms_engine_t,
    table: *const c_char,
    batch_json: *const c_char,
) -> Result<c_int, (c_int, String)> {
    let engine = unsafe { engine_ref(engine_ptr)? };
    let table = unsafe { input_str(table, "table")? };
    let batch_json = unsafe { input_str(batch_json, "batch_json")? };
    if table.is_empty() {
        return Err(err(
            ms_error_code::MS_ERR_INVALID_ARG,
            "table must not be empty",
        ));
    }
    let snapshot = engine.snapshot();
    let table_snap = snapshot.table(table).ok_or_else(|| {
        err(
            ms_error_code::MS_ERR_TABLE_NOT_FOUND,
            format!("table '{table}' not found"),
        )
    })?;
    let batch = parse_batch(batch_json, table_snap.schema(), snapshot.dictionary())?;
    engine
        .apply_batch(table, batch)
        .map(|_| OK)
        .map_err(|e| map_engine_error(&e))
}

/// Applies a JSON write batch to `table`.
///
/// The batch JSON is `{"ops":[{"op":"upsert","row":{...}},...]}`; see
/// `docs/api.md`. On success a new catalog generation is published. On error
/// the published catalog and generation are unchanged.
///
/// # Safety
/// `engine` must be a live handle; `table` and `batch_json` must be
/// NUL-terminated UTF-8 strings.
#[no_mangle]
pub unsafe extern "C" fn ms_apply_batch(
    engine: *mut ms_engine_t,
    table: *const c_char,
    batch_json: *const c_char,
) -> c_int {
    catch_code(|| {
        clear_error();
        match apply_batch_impl(engine, table, batch_json) {
            Ok(c) => c,
            Err(e) => fail(e),
        }
    })
}

fn query_impl(
    engine_ptr: *mut ms_engine_t,
    req_json: *const c_char,
) -> Result<*mut c_char, (c_int, String)> {
    let engine = unsafe { engine_ref(engine_ptr)? };
    let req = unsafe { input_str(req_json, "req_json")? };
    if req.trim().is_empty() {
        return Err(err(
            ms_error_code::MS_ERR_QUERY,
            "req_json must not be empty",
        ));
    }
    let out = engine.query_json(req).map_err(|e| map_engine_error(&e))?;
    to_c_string(out)
}

/// Executes a JSON query request and returns a heap-allocated JSON response.
///
/// On success returns a string that must be released with `ms_string_free`.
/// On error returns null and sets the thread-local last error.
///
/// # Safety
/// `engine` must be a live handle; `req_json` must be a NUL-terminated UTF-8
/// string.
#[no_mangle]
pub unsafe extern "C" fn ms_query_json(
    engine: *mut ms_engine_t,
    req_json: *const c_char,
) -> *mut c_char {
    catch_ptr(|| {
        clear_error();
        match query_impl(engine, req_json) {
            Ok(p) => p,
            Err(e) => {
                fail(e);
                ptr::null_mut()
            }
        }
    })
}

fn stats_impl(engine_ptr: *mut ms_engine_t) -> Result<*mut c_char, (c_int, String)> {
    let engine = unsafe { engine_ref(engine_ptr)? };
    let out = engine.stats_json().map_err(|e| map_engine_error(&e))?;
    to_c_string(out)
}

/// Returns engine statistics as a heap-allocated JSON string.
///
/// On success returns a string that must be released with `ms_string_free`.
/// On error returns null and sets the thread-local last error.
///
/// # Safety
/// `engine` must be a live handle.
#[no_mangle]
pub unsafe extern "C" fn ms_stats_json(engine: *mut ms_engine_t) -> *mut c_char {
    catch_ptr(|| {
        clear_error();
        match stats_impl(engine) {
            Ok(p) => p,
            Err(e) => {
                fail(e);
                ptr::null_mut()
            }
        }
    })
}

fn generation_impl(engine_ptr: *mut ms_engine_t) -> Result<u64, (c_int, String)> {
    let engine = unsafe { engine_ref(engine_ptr)? };
    Ok(engine.snapshot().generation())
}

/// Returns the current catalog generation.
///
/// This only reads the lock-free current snapshot and is O(1); it does not
/// compute the engine statistics (which may walk every row). On error (null
/// handle or caught panic) returns `0` and sets the thread-local last error.
///
/// # Safety
/// `engine` must be null or a live handle returned by `ms_engine_new` that
/// has not been freed.
#[no_mangle]
pub unsafe extern "C" fn ms_engine_generation(engine: *mut ms_engine_t) -> u64 {
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        clear_error();
        match generation_impl(engine) {
            Ok(g) => g,
            Err(e) => {
                fail(e);
                0
            }
        }
    })) {
        Ok(g) => g,
        Err(payload) => {
            set_error(
                code(ms_error_code::MS_ERR_PANIC),
                format!("panic caught at FFI boundary: {}", panic_message(payload)),
            );
            0
        }
    }
}

/// Returns the thread-local last error message.
///
/// The returned pointer is borrowed and valid until the next `ms_*` call on
/// the same thread that sets or clears the last error. When no error is set it
/// points to an empty string.
#[no_mangle]
pub extern "C" fn ms_last_error() -> *const c_char {
    LAST_ERROR.with(|slot| match &*slot.borrow() {
        Some(err) => err.message.as_ptr(),
        None => c"".as_ptr(),
    })
}

/// Returns the thread-local last error code (`MS_OK` when no error is set).
#[no_mangle]
pub extern "C" fn ms_last_error_code() -> c_int {
    LAST_ERROR.with(|slot| match &*slot.borrow() {
        Some(err) => err.code,
        None => OK,
    })
}

/// Frees a string previously returned by this library. Null is a no-op.
///
/// # Safety
/// `ptr` must be a pointer returned by an `ms_*` function that allocates a
/// string, or null, and must not be freed twice.
#[no_mangle]
pub unsafe extern "C" fn ms_string_free(ptr: *mut c_char) {
    if ptr.is_null() {
        return;
    }
    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        // SAFETY: caller contract guarantees ptr came from CString::into_raw.
        unsafe {
            drop(CString::from_raw(ptr));
        }
    }));
}

/// Returns the engine version as a static NUL-terminated string.
#[no_mangle]
pub extern "C" fn ms_version() -> *const c_char {
    concat!(env!("CARGO_PKG_VERSION"), "\0").as_ptr() as *const c_char
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn version_matches_core_version() {
        let v = unsafe { CStr::from_ptr(ms_version()) }.to_str().unwrap();
        assert_eq!(v, memsieve_core::VERSION);
    }

    #[test]
    fn catch_code_contains_panic() {
        let c = catch_code(|| {
            panic!("boom");
        });
        assert_eq!(c, code(ms_error_code::MS_ERR_PANIC));
        assert_eq!(ms_last_error_code(), code(ms_error_code::MS_ERR_PANIC));
        let msg = unsafe { CStr::from_ptr(ms_last_error()) }.to_str().unwrap();
        assert!(msg.contains("boom"), "{msg}");
    }

    #[test]
    fn catch_ptr_contains_panic() {
        let p: *mut c_char = catch_ptr(|| {
            panic!("ptr boom");
        });
        assert!(p.is_null());
        assert_eq!(ms_last_error_code(), code(ms_error_code::MS_ERR_PANIC));
    }

    #[test]
    fn internal_error_on_interior_nul() {
        let e = to_c_string("a\0b".to_string()).unwrap_err();
        assert_eq!(e.0, code(ms_error_code::MS_ERR_INTERNAL));
    }

    #[test]
    fn every_engine_error_maps_to_non_ok_code() {
        let cases = [
            EngineError::TableExists("t".into()),
            EngineError::TableNotFound("t".into()),
            EngineError::Query(QueryError::UnknownTable("t".into())),
            EngineError::Query(QueryError::InvalidQuery("bad".into())),
        ];
        for e in cases {
            let (c, msg) = map_engine_error(&e);
            assert_ne!(c, OK, "{e}");
            assert!(!msg.is_empty());
        }
        let (c, _) = map_load_error(&LoadEngineError::TableNotFound("t".into()));
        assert_eq!(c, code(ms_error_code::MS_ERR_TABLE_NOT_FOUND));
    }
}
