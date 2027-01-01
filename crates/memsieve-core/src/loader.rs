//! Streaming NDJSON loader.

use crate::table::{Table, TableError};
use crate::value::{Dictionary, Value};
use serde_json::Value as JsonValue;
use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::Path;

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
    for (idx, line) in reader.lines().enumerate() {
        let line_no = idx + 1;
        let line = line?;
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
        let mut values = Vec::with_capacity(table.schema().column_count());
        for col in table.schema().columns() {
            let lit = obj.get(&col.name).ok_or_else(|| {
                LoadError::line(line_no, format!("missing column '{}'", col.name))
            })?;
            let value = if col.ty == crate::schema::ColumnType::Tag32 {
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

/// Loads NDJSON rows from a file path.
pub fn load_ndjson_file(
    table: &mut Table,
    dict: &mut Dictionary,
    path: impl AsRef<Path>,
) -> Result<LoadStats, LoadError> {
    let file = File::open(path)?;
    load_ndjson(table, dict, BufReader::new(file))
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
