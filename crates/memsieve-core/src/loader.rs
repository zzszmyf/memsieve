//! Streaming NDJSON loader.
//!
//! The generic [`load_ndjson`] path streams from any [`BufRead`] and is the
//! deterministic sequential reference implementation. [`load_ndjson_file`]
//! reads the file in line-aligned blocks (bounded peak memory), parses the
//! lines of each block in parallel with `std::thread::scope`, then applies the
//! parsed rows sequentially in input order so dictionary interning, duplicate
//! key detection and line-numbered errors match the sequential loader exactly.

use crate::schema::{ColumnType, TableSchema};
use crate::table::{Table, TableError};
use crate::value::{Dictionary, Value};
use serde_json::Value as JsonValue;
use std::collections::HashMap;
use std::fs::File;
use std::io::{BufRead, Read};
use std::path::Path;

/// Target size of one file read/parse block for the parallel file loader.
const PARSE_BLOCK_BYTES: usize = 1024 * 1024;
/// Read granularity when filling a parse block.
const READ_CHUNK_BYTES: usize = 64 * 1024;

/// Summary of a completed load.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LoadStats {
    /// Rows inserted.
    pub rows: usize,
}

/// Error returned by the NDJSON loader.
#[derive(Debug, thiserror::Error)]
pub enum LoadError {
    /// Underlying I/O error.
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    /// A line failed to parse or validate; includes 1-based line number.
    #[error("line {line}: {reason}")]
    Line {
        /// 1-based input line number.
        line: usize,
        /// Human-readable failure reason.
        reason: String,
    },
}

impl LoadError {
    fn line(line: usize, reason: impl Into<String>) -> Self {
        LoadError::Line {
            line,
            reason: reason.into(),
        }
    }

    /// 1-based line number, when the error is tied to a line.
    pub fn line_number(&self) -> Option<usize> {
        match self {
            LoadError::Line { line, .. } => Some(*line),
            LoadError::Io(_) => None,
        }
    }
}

/// Loads NDJSON rows from a buffered reader into `table`.
///
/// Each non-empty line must be a JSON object containing exactly the schema's
/// columns (unknown columns are rejected). `Tag32` strings are interned into
/// `dict`. Duplicate primary keys within the input are rejected. Blank lines
/// are skipped. Rows loaded before an error remain in the table (streaming,
/// non-transactional load).
pub fn load_ndjson<R: BufRead>(
    table: &mut Table,
    dict: &mut Dictionary,
    reader: R,
) -> Result<LoadStats, LoadError> {
    let result = load_ndjson_inner(table, dict, reader);
    table.rebuild_dirty_indexes();
    result
}

fn load_ndjson_inner<R: BufRead>(
    table: &mut Table,
    dict: &mut Dictionary,
    reader: R,
) -> Result<LoadStats, LoadError> {
    let mut stats = LoadStats::default();
    let mut reader = reader;
    let mut line = String::new();
    let mut line_no = 0usize;
    let mut values = Vec::with_capacity(table.schema().column_count());
    loop {
        line.clear();
        let n = reader.read_line(&mut line)?;
        if n == 0 {
            break;
        }
        line_no += 1;
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let json: JsonValue = serde_json::from_str(trimmed)
            .map_err(|e| LoadError::line(line_no, format!("invalid JSON: {e}")))?;
        let obj = json
            .as_object()
            .ok_or_else(|| LoadError::line(line_no, "expected JSON object"))?;
        for key in obj.keys() {
            if table.schema().column_index(key).is_none() {
                return Err(LoadError::line(line_no, format!("unknown column '{key}'")));
            }
        }
        values.clear();
        for col in table.schema().columns() {
            let lit = obj.get(&col.name).ok_or_else(|| {
                LoadError::line(line_no, format!("missing column '{}'", col.name))
            })?;
            let value = if col.ty == ColumnType::Tag32 {
                if let Some(s) = lit.as_str() {
                    Value::Tag32(dict.intern(s))
                } else {
                    Value::from_json(col.ty, lit, Some(dict)).map_err(|e| {
                        LoadError::line(line_no, format!("column '{}': {e}", col.name))
                    })?
                }
            } else {
                Value::from_json(col.ty, lit, Some(dict))
                    .map_err(|e| LoadError::line(line_no, format!("column '{}': {e}", col.name)))?
            };
            values.push(value);
        }
        match table.insert_row_deferred(&values) {
            Ok(_) => stats.rows += 1,
            Err(TableError::DuplicateKey) => {
                return Err(LoadError::line(line_no, "duplicate primary key"))
            }
            Err(e) => return Err(LoadError::line(line_no, e.to_string())),
        }
    }
    Ok(stats)
}

/// Parsed rows from one byte-aligned chunk of an NDJSON block.
///
/// `Tag32` string values are kept in a flat byte arena with `(offset, len)`
/// spans so workers do not allocate a `String` per row; they are interned into
/// the dictionary sequentially during apply.
#[derive(Debug, Default)]
struct RawBatch {
    line_numbers: Vec<usize>,
    /// Row-major flattening of all schema columns (tag cells hold a
    /// placeholder until interned at apply time).
    values: Vec<Value>,
    /// `(offset, len)` into `tag_bytes`, row-major over the schema's tag
    /// columns.
    tag_spans: Vec<(usize, usize)>,
    tag_bytes: Vec<u8>,
    error: Option<LoadError>,
}

type ColumnMap<'a> = HashMap<&'a str, usize>;

fn trim_bytes(mut bytes: &[u8]) -> &[u8] {
    while let Some((&first, rest)) = bytes.split_first() {
        if first.is_ascii_whitespace() {
            bytes = rest;
        } else {
            break;
        }
    }
    while let Some((&last, rest)) = bytes.split_last() {
        if last.is_ascii_whitespace() {
            bytes = rest;
        } else {
            break;
        }
    }
    bytes
}

/// Parses one line-aligned byte chunk starting at 1-based line `start_line`.
/// Stops at the first invalid line, recording the error in the returned batch.
fn parse_chunk(
    schema: &TableSchema,
    columns: &ColumnMap<'_>,
    bytes: &[u8],
    start_line: usize,
) -> RawBatch {
    let mut batch = RawBatch {
        line_numbers: Vec::new(),
        values: Vec::new(),
        tag_spans: Vec::new(),
        tag_bytes: Vec::new(),
        error: None,
    };
    let ncols = schema.column_count();
    let mut line_no = start_line;
    let mut start = 0usize;
    while start < bytes.len() {
        let (line, next_start) = match bytes[start..].iter().position(|&b| b == b'\n') {
            Some(rel) => (&bytes[start..start + rel], start + rel + 1),
            None => (&bytes[start..], bytes.len()),
        };
        let current_line = line_no;
        line_no += 1;
        start = next_start;
        let trimmed = trim_bytes(line);
        if trimmed.is_empty() {
            continue;
        }
        let json: JsonValue = match serde_json::from_slice(trimmed) {
            Ok(v) => v,
            Err(e) => {
                batch.error = Some(LoadError::line(current_line, format!("invalid JSON: {e}")));
                return batch;
            }
        };
        let obj = match json.as_object() {
            Some(o) => o,
            None => {
                batch.error = Some(LoadError::line(current_line, "expected JSON object"));
                return batch;
            }
        };
        for key in obj.keys() {
            if !columns.contains_key(key.as_str()) {
                batch.error = Some(LoadError::line(
                    current_line,
                    format!("unknown column '{key}'"),
                ));
                return batch;
            }
        }
        let values_start = batch.values.len();
        let spans_start = batch.tag_spans.len();
        let bytes_start = batch.tag_bytes.len();
        for col in schema.columns() {
            let lit = match obj.get(&col.name) {
                Some(lit) => lit,
                None => {
                    batch.values.truncate(values_start);
                    batch.tag_spans.truncate(spans_start);
                    batch.tag_bytes.truncate(bytes_start);
                    batch.error = Some(LoadError::line(
                        current_line,
                        format!("missing column '{}'", col.name),
                    ));
                    return batch;
                }
            };
            let value = if col.ty == ColumnType::Tag32 {
                if let Some(s) = lit.as_str() {
                    let offset = batch.tag_bytes.len();
                    batch.tag_bytes.extend_from_slice(s.as_bytes());
                    batch.tag_spans.push((offset, s.len()));
                    Value::Tag32(0)
                } else {
                    match Value::from_json(col.ty, lit, None) {
                        Ok(v) => v,
                        Err(e) => {
                            batch.values.truncate(values_start);
                            batch.tag_spans.truncate(spans_start);
                            batch.tag_bytes.truncate(bytes_start);
                            batch.error = Some(LoadError::line(
                                current_line,
                                format!("column '{}': {e}", col.name),
                            ));
                            return batch;
                        }
                    }
                }
            } else {
                match Value::from_json(col.ty, lit, None) {
                    Ok(v) => v,
                    Err(e) => {
                        batch.values.truncate(values_start);
                        batch.tag_spans.truncate(spans_start);
                        batch.tag_bytes.truncate(bytes_start);
                        batch.error = Some(LoadError::line(
                            current_line,
                            format!("column '{}': {e}", col.name),
                        ));
                        return batch;
                    }
                }
            };
            batch.values.push(value);
        }
        debug_assert_eq!(batch.values.len(), values_start + ncols);
        batch.line_numbers.push(current_line);
    }
    batch
}

/// Applies parsed rows in order, interning tag strings and detecting duplicate
/// primary keys. Returns the number of inserted rows or a line-numbered error
/// (rows before the error remain inserted).
fn apply_raw_batch(
    table: &mut Table,
    dict: &mut Dictionary,
    tag_cols: &[usize],
    batch: RawBatch,
    scratch: &mut Vec<Value>,
) -> Result<usize, LoadError> {
    let ncols = table.schema().column_count();
    let tag_count = tag_cols.len();
    let mut inserted = 0usize;
    for (row_idx, &line_no) in batch.line_numbers.iter().enumerate() {
        scratch.clear();
        let base = row_idx * ncols;
        scratch.extend_from_slice(&batch.values[base..base + ncols]);
        if tag_count > 0 {
            let span_base = row_idx * tag_count;
            for (ti, &col) in tag_cols.iter().enumerate() {
                let (offset, len) = batch.tag_spans[span_base + ti];
                let s = std::str::from_utf8(&batch.tag_bytes[offset..offset + len])
                    .map_err(|e| LoadError::line(line_no, format!("invalid UTF-8 in tag: {e}")))?;
                scratch[col] = Value::Tag32(dict.intern(s));
            }
        }
        match table.insert_row_deferred(scratch) {
            Ok(_) => inserted += 1,
            Err(TableError::DuplicateKey) => {
                return Err(LoadError::line(line_no, "duplicate primary key"))
            }
            Err(e) => return Err(LoadError::line(line_no, e.to_string())),
        }
    }
    Ok(inserted)
}

/// Splits a newline-terminated block into line-aligned chunks for `workers`
/// threads, returning `(start, end, first_line)` triples.
fn split_block(block: &[u8], base_line: usize, workers: usize) -> Vec<(usize, usize, usize)> {
    let mut starts = vec![0usize];
    if workers > 1 && block.len() > 1024 {
        let target = block.len().div_ceil(workers);
        let mut search_from = target;
        while starts.len() < workers && search_from < block.len() {
            let mut pos = search_from;
            while pos < block.len() && block[pos] != b'\n' {
                pos += 1;
            }
            if pos >= block.len() {
                break;
            }
            pos += 1;
            if pos < block.len() && pos > *starts.last().expect("non-empty starts") {
                starts.push(pos);
                search_from = pos + target;
            } else {
                break;
            }
        }
    }
    starts.push(block.len());
    let mut out = Vec::with_capacity(starts.len() - 1);
    let mut line = base_line;
    for pair in starts.windows(2) {
        let (s, e) = (pair[0], pair[1]);
        out.push((s, e, line));
        line += block[s..e].iter().filter(|&&b| b == b'\n').count();
    }
    out
}

fn apply_block(
    table: &mut Table,
    dict: &mut Dictionary,
    tag_cols: &[usize],
    batches: Vec<RawBatch>,
    scratch: &mut Vec<Value>,
    stats: &mut LoadStats,
) -> Result<(), LoadError> {
    for batch in batches {
        let error = batch.error; // checked after applying rows parsed before it
        let parsed_rows = batch.line_numbers.len();
        if parsed_rows > 0 {
            // Apply rows only (error field is consumed separately below).
            let clean = RawBatch {
                line_numbers: batch.line_numbers,
                values: batch.values,
                tag_spans: batch.tag_spans,
                tag_bytes: batch.tag_bytes,
                error: None,
            };
            let inserted = apply_raw_batch(table, dict, tag_cols, clean, scratch)?;
            stats.rows += inserted;
        }
        if let Some(err) = error {
            return Err(err);
        }
    }
    Ok(())
}

fn load_ndjson_file_inner(
    table: &mut Table,
    dict: &mut Dictionary,
    path: &Path,
    block_bytes: usize,
    workers: usize,
) -> Result<LoadStats, LoadError> {
    let mut file = File::open(path)?;
    let file_len = file.metadata().map(|m| m.len() as usize).unwrap_or(0);
    let schema_arc = table.schema_arc().clone();
    let schema = schema_arc.as_ref();
    let columns: ColumnMap<'_> = schema
        .columns()
        .iter()
        .enumerate()
        .map(|(i, c)| (c.name.as_str(), i))
        .collect();
    let tag_cols: Vec<usize> = schema
        .columns()
        .iter()
        .enumerate()
        .filter(|(_, c)| c.ty == ColumnType::Tag32)
        .map(|(i, _)| i)
        .collect();
    let workers = workers.max(1);
    let block_bytes = block_bytes.max(1024);

    let mut stats = LoadStats::default();
    let mut scratch: Vec<Value> = Vec::with_capacity(schema.column_count());
    let mut buf: Vec<u8> = Vec::with_capacity(block_bytes + READ_CHUNK_BYTES);
    let mut tmp = vec![0u8; READ_CHUNK_BYTES];
    let mut next_line = 1usize;
    let mut reserved = false;

    loop {
        let n = file.read(&mut tmp)?;
        let eof = n == 0;
        if n > 0 {
            buf.extend_from_slice(&tmp[..n]);
        }
        let flush = eof || buf.len() >= block_bytes;
        if !flush {
            continue;
        }
        if buf.is_empty() {
            break;
        }
        // Keep any trailing partial line for the next block unless at EOF.
        let (block_len, is_final) = if eof {
            (buf.len(), true)
        } else {
            match buf.iter().rposition(|&b| b == b'\n') {
                Some(pos) => (pos + 1, false),
                None => continue, // keep reading until a full line is available
            }
        };
        let tail = if block_len < buf.len() {
            buf.split_off(block_len)
        } else {
            Vec::new()
        };
        let chunks = split_block(&buf[..block_len], next_line, workers);
        let batches: Vec<RawBatch> = if chunks.len() <= 1 {
            let (s, e, line) = chunks[0];
            vec![parse_chunk(schema, &columns, &buf[s..e], line)]
        } else {
            std::thread::scope(|scope| {
                let handles: Vec<_> = chunks
                    .iter()
                    .map(|&(s, e, line)| {
                        let bytes = &buf[s..e];
                        let columns = &columns;
                        scope.spawn(move || parse_chunk(schema, columns, bytes, line))
                    })
                    .collect();
                handles
                    .into_iter()
                    .map(|h| h.join().expect("NDJSON parse worker panicked"))
                    .collect()
            })
        };
        let block_lines = buf[..block_len].iter().filter(|&&b| b == b'\n').count();
        next_line += block_lines;
        if !reserved {
            let parsed_rows: usize = batches.iter().map(|b| b.line_numbers.len()).sum();
            let estimate = if is_final && block_len == file_len {
                parsed_rows
            } else if block_len > 0 {
                let est = ((file_len as u128 * parsed_rows as u128) / block_len as u128) as usize;
                est + est / 50 + parsed_rows
            } else {
                parsed_rows
            };
            table.reserve_rows(estimate.max(parsed_rows));
            reserved = true;
        }
        apply_block(table, dict, &tag_cols, batches, &mut scratch, &mut stats)?;
        buf = tail;
        if eof {
            break;
        }
    }
    Ok(stats)
}

/// Loads NDJSON rows from a file path.
///
/// Reads the file in bounded line-aligned blocks whose lines are parsed in
/// parallel and then applied sequentially in input order; the result is
/// identical to the sequential [`load_ndjson`] loader.
pub fn load_ndjson_file(
    table: &mut Table,
    dict: &mut Dictionary,
    path: impl AsRef<Path>,
) -> Result<LoadStats, LoadError> {
    let workers = std::thread::available_parallelism()
        .map(|n| n.get().min(16))
        .unwrap_or(1);
    let result = load_ndjson_file_inner(table, dict, path.as_ref(), PARSE_BLOCK_BYTES, workers);
    table.rebuild_dirty_indexes();
    result
}

/// Test hook: file loader with explicit block size and worker count.
#[cfg(test)]
fn load_ndjson_file_with_opts(
    table: &mut Table,
    dict: &mut Dictionary,
    path: impl AsRef<Path>,
    block_bytes: usize,
    workers: usize,
) -> Result<LoadStats, LoadError> {
    let result = load_ndjson_file_inner(table, dict, path.as_ref(), block_bytes, workers);
    table.rebuild_dirty_indexes();
    result
}

/// Loads NDJSON rows from an in-memory string.
pub fn load_ndjson_str(
    table: &mut Table,
    dict: &mut Dictionary,
    input: &str,
) -> Result<LoadStats, LoadError> {
    load_ndjson(table, dict, input.as_bytes())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::gen::{campaigns_schema, items_schema, write_campaigns_ndjson, write_items_ndjson};
    use crate::table::Table;
    use crate::value::{Dictionary, Value};

    #[test]
    fn loads_generated_items_and_campaigns() {
        let mut buf = Vec::new();
        write_items_ndjson(&mut buf, 7, 50, 5).unwrap();
        let mut table = Table::new(items_schema());
        let mut dict = Dictionary::new();
        let stats = load_ndjson(&mut table, &mut dict, &buf[..]).unwrap();
        assert_eq!(stats.rows, 50);
        assert_eq!(table.live_count(), 50);
        assert!(!dict.is_empty());
        // first row is id 0, values are in schema column order
        let r = table.lookup_key(&[Value::U64(0)]).unwrap();
        let vals = table.get_row(r).unwrap();
        assert_eq!(vals.len(), 7);
        assert_eq!(vals[0], Value::U64(0));
        assert!(matches!(vals[5], Value::Tag32(_)));
        table.check_invariants().unwrap();

        let mut cbuf = Vec::new();
        write_campaigns_ndjson(&mut cbuf, 7, 5).unwrap();
        let mut ctable = Table::new(campaigns_schema());
        let stats = load_ndjson(&mut ctable, &mut dict, &cbuf[..]).unwrap();
        assert_eq!(stats.rows, 5);
        assert_eq!(ctable.live_count(), 5);
        ctable.check_invariants().unwrap();
    }

    #[test]
    fn skips_blank_lines_and_handles_all_types() {
        let schema = crate::schema::TableSchema::builder("t")
            .columns([
                ("a", crate::schema::ColumnType::U32),
                ("b", crate::schema::ColumnType::U64),
                ("c", crate::schema::ColumnType::I64),
                ("d", crate::schema::ColumnType::F64),
                ("e", crate::schema::ColumnType::Bool),
                ("tag", crate::schema::ColumnType::Tag32),
            ])
            .primary_key(["a"])
            .build()
            .unwrap();
        let mut table = Table::new(schema);
        let mut dict = Dictionary::new();
        let input = "\n{\"a\":1,\"b\":2,\"c\":-3,\"d\":4.5,\"e\":true,\"tag\":\"x\"}\n\n{\"a\":2,\"b\":3,\"c\":-4,\"d\":5.5,\"e\":false,\"tag\":\"y\"}\n";
        let stats = load_ndjson(&mut table, &mut dict, input.as_bytes()).unwrap();
        assert_eq!(stats.rows, 2);
        assert_eq!(dict.len(), 2);
        let r = table.lookup_key(&[Value::U32(1)]).unwrap();
        assert_eq!(table.get_value(r, 2), Value::I64(-3));
        assert_eq!(table.get_value(r, 3), Value::F64(4.5));
        assert_eq!(table.get_value(r, 4), Value::Bool(true));
        assert_eq!(table.get_value(r, 5), Value::Tag32(0));
    }

    fn load_err(input: &str) -> LoadError {
        let mut table = Table::new(items_schema());
        let mut dict = Dictionary::new();
        load_ndjson(&mut table, &mut dict, input.as_bytes()).unwrap_err()
    }

    #[test]
    fn malformed_lines_report_line_number_and_reason() {
        let err = load_err("not json\n");
        assert!(err.to_string().contains("line 1"), "{err}");
        assert!(err.to_string().contains("invalid JSON"), "{err}");

        let err = load_err("\n{\"id\":1}\n");
        assert!(err.to_string().contains("line 2"), "{err}");
        assert!(err.to_string().contains("missing column"), "{err}");

        let err = load_err("{\"id\":1,\"campaign_id\":1,\"status\":1,\"region\":1,\"bid\":1,\"tag\":\"t\",\"score\":1.0,\"extra\":2}\n");
        assert!(err.to_string().contains("line 1"), "{err}");
        assert!(err.to_string().contains("unknown column"), "{err}");

        let err = load_err("{\"id\":\"x\",\"campaign_id\":1,\"status\":1,\"region\":1,\"bid\":1,\"tag\":\"t\",\"score\":1.0}\n");
        assert!(err.to_string().contains("line 1"), "{err}");

        let err = load_err("{\"id\":1,\"campaign_id\":1,\"status\":1,\"region\":1,\"bid\":1,\"tag\":\"t\",\"score\":1.0}\n{\"id\":1,\"campaign_id\":2,\"status\":2,\"region\":2,\"bid\":2,\"tag\":\"t\",\"score\":2.0}\n");
        assert!(err.to_string().contains("line 2"), "{err}");
        assert!(err.to_string().contains("duplicate primary key"), "{err}");

        let err = load_err("[]\n");
        assert!(err.to_string().contains("line 1"), "{err}");
        assert!(err.to_string().contains("object"), "{err}");
    }

    /// Manual preload timing/RSS helper:
    /// `MEMSIERVE_LOAD_BENCH_FILE=/tmp/ms-data/items.ndjson cargo test
    /// -p memsieve-core --lib loader::tests::preload_bench_file --release --
    /// --ignored --nocapture`
    #[test]
    #[ignore = "manual preload benchmark; set MEMSIERVE_LOAD_BENCH_FILE"]
    fn preload_bench_file() {
        let path = std::env::var("MEMSIERVE_LOAD_BENCH_FILE")
            .expect("set MEMSIERVE_LOAD_BENCH_FILE to an items NDJSON file");
        let mut table = Table::new(items_schema());
        let mut dict = Dictionary::new();
        let start = std::time::Instant::now();
        let stats = load_ndjson_file(&mut table, &mut dict, &path).unwrap();
        let elapsed = start.elapsed();
        let rss = std::process::Command::new("ps")
            .args(["-o", "rss=", "-p", &std::process::id().to_string()])
            .output()
            .ok()
            .and_then(|o| String::from_utf8(o.stdout).ok())
            .and_then(|s| s.trim().parse::<usize>().ok())
            .map(|kb| kb * 1024)
            .unwrap_or(0);
        let t = std::time::Instant::now();
        let table_mem = table.memory_usage();
        let mem_time = t.elapsed();
        let t = std::time::Instant::now();
        let table_unique = table.unique_memory_usage();
        let unique_time = t.elapsed();
        eprintln!(
            "loaded {} rows in {:.3}s ({:.0} rows/s), memory_usage={} B ({:?}), unique={} B ({:?}), rss={} B ({} MiB), dict={}",
            stats.rows,
            elapsed.as_secs_f64(),
            stats.rows as f64 / elapsed.as_secs_f64(),
            table_mem,
            mem_time,
            table_unique,
            unique_time,
            rss,
            rss / (1024 * 1024),
            dict.len()
        );
        table.check_invariants().unwrap();
        let engine = crate::engine::Engine::new();
        engine.replace_table(table).unwrap();
        for _ in 0..3 {
            let t = std::time::Instant::now();
            let st = engine.stats();
            eprintln!(
                "engine.stats() in {:?}: live={} mem={} unique={} shared={}",
                t.elapsed(),
                st.table_live_rows["items"],
                st.memory_usage,
                st.unique_memory_usage,
                st.shared_memory_usage
            );
        }
    }

    struct TempDir {
        path: std::path::PathBuf,
    }

    impl TempDir {
        fn new(tag: &str) -> Self {
            let path = std::env::temp_dir().join(format!(
                "memsieve-loader-{tag}-{}-{:?}",
                std::process::id(),
                std::thread::current().id()
            ));
            std::fs::create_dir_all(&path).unwrap();
            Self { path }
        }

        fn write(&self, name: &str, bytes: &[u8]) -> std::path::PathBuf {
            let p = self.path.join(name);
            std::fs::write(&p, bytes).unwrap();
            p
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            std::fs::remove_dir_all(&self.path).ok();
        }
    }

    fn assert_tables_identical(expected: &Table, actual: &Table) {
        assert_eq!(expected.live_count(), actual.live_count());
        assert_eq!(expected.row_count(), actual.row_count());
        for row in expected.store().iter_live() {
            assert_eq!(
                expected.get_row(row).unwrap(),
                actual.get_row(row).unwrap(),
                "row {row} differs"
            );
        }
        actual.check_invariants().unwrap();
    }

    #[test]
    fn parallel_file_loader_matches_sequential_across_boundaries() {
        let mut buf = Vec::new();
        write_items_ndjson(&mut buf, 11, 300, 7).unwrap();
        let dir = TempDir::new("matching");
        let path = dir.write("items.ndjson", &buf);

        let mut seq_table = Table::new(items_schema());
        let mut seq_dict = Dictionary::new();
        let seq_stats = load_ndjson(&mut seq_table, &mut seq_dict, &buf[..]).unwrap();

        for (block, workers) in [(1024, 1), (1024, 4), (4096, 3), (64 * 1024, 8)] {
            let mut table = Table::new(items_schema());
            let mut dict = Dictionary::new();
            let stats =
                load_ndjson_file_with_opts(&mut table, &mut dict, &path, block, workers).unwrap();
            assert_eq!(stats, seq_stats, "block={block} workers={workers}");
            assert_tables_identical(&seq_table, &table);
            assert_eq!(dict.len(), seq_dict.len());
            for id in 0..64u32 {
                let name = format!("tag-{id:02}");
                assert_eq!(dict.lookup(&name), seq_dict.lookup(&name));
            }
        }
    }

    #[test]
    fn parallel_file_loader_handles_trailing_line_long_lines_and_blanks() {
        let schema = crate::schema::TableSchema::builder("t")
            .columns([
                ("a", crate::schema::ColumnType::U32),
                ("tag", crate::schema::ColumnType::Tag32),
                ("pad", crate::schema::ColumnType::U64),
            ])
            .primary_key(["a"])
            .bitmap_columns(["tag"])
            .build()
            .unwrap();
        let long_tag = "x".repeat(5000);
        let long_line = format!("{{\"a\":1,\"tag\":\"{long_tag}\",\"pad\":1}}");
        let mut lines = vec![long_line];
        lines.push(String::new());
        for a in 2..40u32 {
            lines.push(format!(
                "{{\"a\":{a},\"tag\":\"t-{}\" ,\"pad\":{a}}}",
                a % 5
            ));
        }
        // No trailing newline on the final line.
        let input = lines.join("\n");
        let dir = TempDir::new("boundaries");
        let path = dir.write("data.ndjson", input.as_bytes());

        let mut seq_table = Table::new(schema.clone());
        let mut seq_dict = Dictionary::new();
        load_ndjson(&mut seq_table, &mut seq_dict, input.as_bytes()).unwrap();

        for (block, workers) in [(1024, 1), (1024, 4), (2048, 2)] {
            let mut table = Table::new(schema.clone());
            let mut dict = Dictionary::new();
            let stats =
                load_ndjson_file_with_opts(&mut table, &mut dict, &path, block, workers).unwrap();
            assert_eq!(stats.rows, 39);
            assert_tables_identical(&seq_table, &table);
            assert_eq!(dict.len(), seq_dict.len());
        }
    }

    #[test]
    fn parallel_file_loader_reports_earliest_line_error_in_later_block() {
        let mut buf = Vec::new();
        write_items_ndjson(&mut buf, 3, 40, 4).unwrap();
        let mut lines: Vec<&[u8]> = buf.split(|&b| b == b'\n').collect();
        // Insert a malformed line after 20 valid lines.
        let mut content = Vec::new();
        for (i, line) in lines.drain(..).enumerate() {
            if i == 20 {
                content.extend_from_slice(b"not json\n");
            }
            content.extend_from_slice(line);
            content.push(b'\n');
        }
        let dir = TempDir::new("malformed");
        let path = dir.write("items.ndjson", &content);

        let mut seq_table = Table::new(items_schema());
        let mut seq_dict = Dictionary::new();
        let seq_err = load_ndjson(&mut seq_table, &mut seq_dict, &content[..]).unwrap_err();
        assert_eq!(seq_err.line_number(), Some(21));

        for (block, workers) in [(512, 1), (512, 4), (4096, 2)] {
            let mut table = Table::new(items_schema());
            let mut dict = Dictionary::new();
            let err = load_ndjson_file_with_opts(&mut table, &mut dict, &path, block, workers)
                .unwrap_err();
            assert_eq!(err.line_number(), Some(21), "block={block}");
            assert!(err.to_string().contains("invalid JSON"), "{err}");
            assert_eq!(table.live_count(), 20);
            assert_tables_identical(&seq_table, &table);
        }
    }

    #[test]
    fn parallel_file_loader_reports_duplicate_key_across_blocks() {
        let mut buf = Vec::new();
        write_items_ndjson(&mut buf, 5, 30, 3).unwrap();
        // Duplicate the primary key of row 2 at the end of the file.
        let text = String::from_utf8(buf).unwrap();
        let first_two: Vec<&str> = text.lines().take(2).collect();
        let dup = first_two[1].to_string();
        let content = format!("{text}{dup}\n");
        let dir = TempDir::new("dup");
        let path = dir.write("items.ndjson", content.as_bytes());

        let mut seq_table = Table::new(items_schema());
        let mut seq_dict = Dictionary::new();
        let seq_err = load_ndjson(&mut seq_table, &mut seq_dict, content.as_bytes()).unwrap_err();
        assert_eq!(seq_err.line_number(), Some(31));

        for (block, workers) in [(512, 1), (512, 4), (2048, 2)] {
            let mut table = Table::new(items_schema());
            let mut dict = Dictionary::new();
            let err = load_ndjson_file_with_opts(&mut table, &mut dict, &path, block, workers)
                .unwrap_err();
            assert_eq!(err.line_number(), Some(31), "block={block}");
            assert!(err.to_string().contains("duplicate primary key"), "{err}");
            assert_eq!(table.live_count(), 30);
            assert_tables_identical(&seq_table, &table);
        }
    }

    #[test]
    fn parallel_file_loader_missing_and_unknown_column_errors_match() {
        let dir = TempDir::new("columns");
        let cases: &[(&str, &str)] = &[
            (
                "{\"id\":1,\"campaign_id\":1,\"status\":1,\"region\":1,\"bid\":1,\"score\":1.0}\n",
                "missing column",
            ),
            (
                "{\"id\":1,\"campaign_id\":1,\"status\":1,\"region\":1,\"bid\":1,\"tag\":\"t\",\"score\":1.0,\"extra\":2}\n",
                "unknown column",
            ),
            (
                "{\"id\":\"x\",\"campaign_id\":1,\"status\":1,\"region\":1,\"bid\":1,\"tag\":\"t\",\"score\":1.0}\n",
                "column 'id'",
            ),
        ];
        for (i, (content, needle)) in cases.iter().enumerate() {
            let path = dir.write(&format!("case{i}.ndjson"), content.as_bytes());
            let mut table = Table::new(items_schema());
            let mut dict = Dictionary::new();
            let err =
                load_ndjson_file_with_opts(&mut table, &mut dict, &path, 1024, 4).unwrap_err();
            assert_eq!(err.line_number(), Some(1));
            assert!(err.to_string().contains(needle), "{err}");
            assert_eq!(table.live_count(), 0);
        }
    }

    #[test]
    fn file_loader_round_trip() {
        let dir = std::env::temp_dir().join(format!(
            "memsieve-loader-test-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("items.ndjson");
        let mut buf = Vec::new();
        write_items_ndjson(&mut buf, 1, 10, 3).unwrap();
        std::fs::write(&path, &buf).unwrap();
        let mut table = Table::new(items_schema());
        let mut dict = Dictionary::new();
        let stats = load_ndjson_file(&mut table, &mut dict, &path).unwrap();
        assert_eq!(stats.rows, 10);
        std::fs::remove_dir_all(&dir).ok();
    }
}
