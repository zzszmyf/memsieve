//! Predicate model, wire filter requests and compiled row evaluation.

use super::QueryError;
use crate::schema::ColumnType;
use crate::store::RowStore;
use crate::table::{Table, TableError};
use crate::value::{Dictionary, RowId, Value};
use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;

/// Column reference in a filter request: one column or a composite list.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum ColumnRef {
    /// Single column name.
    One(String),
    /// Composite column list (for key-prefix equality).
    Many(Vec<String>),
}

impl ColumnRef {
    /// Returns the referenced column names.
    pub fn names(&self) -> Vec<String> {
        match self {
            ColumnRef::One(s) => vec![s.clone()],
            ColumnRef::Many(v) => v.clone(),
        }
    }
}

/// Typed query predicate over one table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Predicate {
    /// Column equality.
    Eq {
        /// Column name.
        col: String,
        /// Target value.
        value: Value,
    },
    /// Column inequality.
    Neq {
        /// Column name.
        col: String,
        /// Target value.
        value: Value,
    },
    /// Range comparison with optional inclusive or exclusive bounds.
    Range {
        /// Column name.
        col: String,
        /// Lower bound and whether it is inclusive; `None` means unbounded.
        lo: Option<Value>,
        /// Upper bound; `None` means unbounded.
        hi: Option<Value>,
        /// Include the lower bound.
        include_lo: bool,
        /// Include the upper bound.
        include_hi: bool,
    },
    /// Membership in a value set (empty set matches nothing).
    In {
        /// Column name.
        col: String,
        /// Candidate values.
        values: Vec<Value>,
    },
    /// Equality on a composite key prefix (primary key or cluster hash key).
    CompositeEq {
        /// Key columns, in any order.
        cols: Vec<String>,
        /// Values aligned with `cols`.
        values: Vec<Value>,
    },
}

impl Predicate {
    /// Human-readable canonical description used by `explain`.
    pub fn describe(&self) -> String {
        match self {
            Predicate::Eq { col, value } => format!("{col} = {value}"),
            Predicate::Neq { col, value } => format!("{col} != {value}"),
            Predicate::In { col, values } => {
                let list: Vec<String> = values.iter().map(|v| v.to_string()).collect();
                format!("{col} IN [{}]", list.join(", "))
            }
            Predicate::Range {
                col,
                lo,
                hi,
                include_lo,
                include_hi,
            } => {
                let lo_s = match lo {
                    None => String::new(),
                    Some(v) if *include_lo => format!("{col} >= {v}"),
                    Some(v) => format!("{col} > {v}"),
                };
                let hi_s = match hi {
                    None => String::new(),
                    Some(v) if *include_hi => format!("{col} <= {v}"),
                    Some(v) => format!("{col} < {v}"),
                };
                match (lo_s.is_empty(), hi_s.is_empty()) {
                    (true, true) => format!("{col} in range"),
                    (false, true) => lo_s,
                    (true, false) => hi_s,
                    (false, false) => format!("{lo_s} AND {hi_s}"),
                }
            }
            Predicate::CompositeEq { cols, values } => {
                let pairs: Vec<String> = cols
                    .iter()
                    .zip(values)
                    .map(|(c, v)| format!("{c} = {v}"))
                    .collect();
                format!("({})", pairs.join(", "))
            }
        }
    }

    /// Column names referenced by this predicate.
    pub fn column_names(&self) -> Vec<&str> {
        match self {
            Predicate::Eq { col, .. }
            | Predicate::Neq { col, .. }
            | Predicate::Range { col, .. }
            | Predicate::In { col, .. } => vec![col.as_str()],
            Predicate::CompositeEq { cols, .. } => cols.iter().map(String::as_str).collect(),
        }
    }
}

/// Wire-format filter used in JSON requests.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FilterRequest {
    /// Target column or composite key columns.
    pub col: ColumnRef,
    /// Operator: `eq`, `neq`, `in`, `range`.
    pub op: String,
    /// Literal value (scalar, array for `in`, `[lo, hi]` for `range`).
    #[serde(default)]
    pub value: Option<JsonValue>,
    /// For `range`: include the lower bound (default true).
    #[serde(default = "default_true")]
    pub include_lo: bool,
    /// For `range`: include the upper bound (default true).
    #[serde(default = "default_true")]
    pub include_hi: bool,
}

fn default_true() -> bool {
    true
}

fn resolve_literal(
    table: &Table,
    col: &str,
    json: &JsonValue,
    dict: &Dictionary,
) -> Result<Value, QueryError> {
    table.resolve_value(col, json, dict).map_err(|e| match e {
        TableError::UnknownColumn(c) => QueryError::UnknownColumn(c),
        TableError::Value(source) => QueryError::ValueError {
            column: col.to_string(),
            source,
        },
        other => QueryError::InvalidPredicate(other.to_string()),
    })
}

impl FilterRequest {
    /// Resolves column names and JSON literals against `table`/`dict` into a
    /// typed [`Predicate`].
    pub fn resolve(&self, table: &Table, dict: &Dictionary) -> Result<Predicate, QueryError> {
        let cols = self.col.names();
        if cols.is_empty() {
            return Err(QueryError::InvalidPredicate(
                "predicate column list is empty".to_string(),
            ));
        }
        for c in &cols {
            if table.column_index(c).is_none() {
                return Err(QueryError::UnknownColumn(c.clone()));
            }
        }
        let op = self.op.to_ascii_lowercase();
        match op.as_str() {
            "eq" => {
                let value = self
                    .value
                    .as_ref()
                    .ok_or_else(|| QueryError::InvalidPredicate("eq requires a value".into()))?;
                let composite = cols.len() > 1 || matches!(self.col, ColumnRef::Many(_));
                if !composite {
                    if value.is_null() {
                        return Err(QueryError::InvalidPredicate(
                            "eq value must not be null".into(),
                        ));
                    }
                    let v = resolve_literal(table, &cols[0], value, dict)?;
                    Ok(Predicate::Eq {
                        col: cols[0].clone(),
                        value: v,
                    })
                } else {
                    let arr = value.as_array().ok_or_else(|| {
                        QueryError::InvalidPredicate(format!(
                            "composite eq on {} columns requires an array value",
                            cols.len()
                        ))
                    })?;
                    if arr.len() != cols.len() {
                        return Err(QueryError::InvalidPredicate(format!(
                            "composite eq expects {} values, got {}",
                            cols.len(),
                            arr.len()
                        )));
                    }
                    let mut values = Vec::with_capacity(cols.len());
                    for (c, lit) in cols.iter().zip(arr) {
                        values.push(resolve_literal(table, c, lit, dict)?);
                    }
                    Ok(Predicate::CompositeEq { cols, values })
                }
            }
            "neq" => {
                if cols.len() != 1 {
                    return Err(QueryError::InvalidPredicate(
                        "neq applies to exactly one column".into(),
                    ));
                }
                let value = self
                    .value
                    .as_ref()
                    .ok_or_else(|| QueryError::InvalidPredicate("neq requires a value".into()))?;
                if value.is_null() {
                    return Err(QueryError::InvalidPredicate(
                        "neq value must not be null".into(),
                    ));
                }
                let v = resolve_literal(table, &cols[0], value, dict)?;
                Ok(Predicate::Neq {
                    col: cols[0].clone(),
                    value: v,
                })
            }
            "in" => {
                if cols.len() != 1 {
                    return Err(QueryError::InvalidPredicate(
                        "in applies to exactly one column".into(),
                    ));
                }
                let arr = self
                    .value
                    .as_ref()
                    .and_then(|v| v.as_array())
                    .ok_or_else(|| {
                        QueryError::InvalidPredicate("in requires an array value".into())
                    })?;
                let mut values = Vec::with_capacity(arr.len());
                for lit in arr {
                    values.push(resolve_literal(table, &cols[0], lit, dict)?);
                }
                Ok(Predicate::In {
                    col: cols[0].clone(),
                    values,
                })
            }
            "range" => {
                if cols.len() != 1 {
                    return Err(QueryError::InvalidPredicate(
                        "range applies to exactly one column".into(),
                    ));
                }
                let (lo_lit, hi_lit) = match &self.value {
                    None => (None, None),
                    Some(v) if v.is_null() => (None, None),
                    Some(JsonValue::Array(a)) if a.len() == 2 => (a.first(), a.get(1)),
                    _ => {
                        return Err(QueryError::InvalidPredicate(
                            "range requires a [lo, hi] array (null for unbounded)".into(),
                        ))
                    }
                };
                let lo = match lo_lit {
                    Some(v) if !v.is_null() => Some(resolve_literal(table, &cols[0], v, dict)?),
                    _ => None,
                };
                let hi = match hi_lit {
                    Some(v) if !v.is_null() => Some(resolve_literal(table, &cols[0], v, dict)?),
                    _ => None,
                };
                Ok(Predicate::Range {
                    col: cols[0].clone(),
                    lo,
                    hi,
                    include_lo: self.include_lo,
                    include_hi: self.include_hi,
                })
            }
            other => Err(QueryError::InvalidPredicate(format!(
                "unknown predicate op '{other}'"
            ))),
        }
    }
}

/// Predicate compiled to column indices and validated against a table schema.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CompiledPredicate {
    /// Equality on one column.
    Eq {
        /// Column index.
        col: usize,
        /// Target value.
        value: Value,
    },
    /// Inequality on one column.
    Neq {
        /// Column index.
        col: usize,
        /// Target value.
        value: Value,
    },
    /// Range with optional (value, inclusive) bounds.
    Range {
        /// Column index.
        col: usize,
        /// Lower bound.
        lo: Option<(Value, bool)>,
        /// Upper bound.
        hi: Option<(Value, bool)>,
    },
    /// Membership test.
    In {
        /// Column index.
        col: usize,
        /// Candidate values.
        values: Vec<Value>,
    },
    /// Composite key equality.
    CompositeEq {
        /// Column indices.
        cols: Vec<usize>,
        /// Values aligned with `cols`.
        values: Vec<Value>,
    },
}

impl CompiledPredicate {
    /// Validates a typed predicate against `table` and resolves column indices.
    pub fn compile(table: &Table, pred: &Predicate) -> Result<Self, QueryError> {
        let schema = table.schema();
        let col_idx = |name: &str| -> Result<usize, QueryError> {
            schema
                .column_index(name)
                .ok_or_else(|| QueryError::UnknownColumn(name.to_string()))
        };
        let check_type = |col: usize, name: &str, value: Value| -> Result<(), QueryError> {
            let expected: ColumnType = schema.columns()[col].ty;
            if value.ty() != expected {
                return Err(QueryError::TypeMismatch {
                    column: name.to_string(),
                    expected,
                    got: value.ty(),
                });
            }
            Ok(())
        };
        match pred {
            Predicate::Eq { col, value } => {
                let c = col_idx(col)?;
                check_type(c, col, *value)?;
                Ok(CompiledPredicate::Eq {
                    col: c,
                    value: *value,
                })
            }
            Predicate::Neq { col, value } => {
                let c = col_idx(col)?;
                check_type(c, col, *value)?;
                Ok(CompiledPredicate::Neq {
                    col: c,
                    value: *value,
                })
            }
            Predicate::In { col, values } => {
                let c = col_idx(col)?;
                for v in values {
                    check_type(c, col, *v)?;
                }
                Ok(CompiledPredicate::In {
                    col: c,
                    values: values.clone(),
                })
            }
            Predicate::Range {
                col,
                lo,
                hi,
                include_lo,
                include_hi,
            } => {
                let c = col_idx(col)?;
                if let Some(v) = lo {
                    check_type(c, col, *v)?;
                }
                if let Some(v) = hi {
                    check_type(c, col, *v)?;
                }
                Ok(CompiledPredicate::Range {
                    col: c,
                    lo: lo.map(|v| (v, *include_lo)),
                    hi: hi.map(|v| (v, *include_hi)),
                })
            }
            Predicate::CompositeEq { cols, values } => {
                if cols.is_empty() {
                    return Err(QueryError::InvalidPredicate(
                        "composite eq requires at least one column".into(),
                    ));
                }
                if cols.len() != values.len() {
                    return Err(QueryError::InvalidPredicate(format!(
                        "composite eq on {} columns requires {} values, got {}",
                        cols.len(),
                        cols.len(),
                        values.len()
                    )));
                }
                let mut indices = Vec::with_capacity(cols.len());
                for (name, value) in cols.iter().zip(values) {
                    let c = col_idx(name)?;
                    check_type(c, name, *value)?;
                    indices.push(c);
                }
                Ok(CompiledPredicate::CompositeEq {
                    cols: indices,
                    values: values.clone(),
                })
            }
        }
    }

    /// Evaluates the predicate against one live row of `store`.
    pub fn eval_row(&self, store: &RowStore, row: RowId) -> bool {
        let val = |c: usize| store.get_value(row, c).to_value();
        match self {
            CompiledPredicate::Eq { col, value } => val(*col) == Some(*value),
            CompiledPredicate::Neq { col, value } => match val(*col) {
                Some(v) => v != *value,
                None => false,
            },
            CompiledPredicate::In { col, values } => match val(*col) {
                Some(v) => values.contains(&v),
                None => false,
            },
            CompiledPredicate::Range { col, lo, hi } => {
                let Some(v) = val(*col) else {
                    return false;
                };
                if let Some((lv, inc)) = lo {
                    if *inc {
                        if v < *lv {
                            return false;
                        }
                    } else if v <= *lv {
                        return false;
                    }
                }
                if let Some((hv, inc)) = hi {
                    if *inc {
                        if v > *hv {
                            return false;
                        }
                    } else if v >= *hv {
                        return false;
                    }
                }
                true
            }
            CompiledPredicate::CompositeEq { cols, values } => cols
                .iter()
                .zip(values)
                .all(|(&c, value)| val(c) == Some(*value)),
        }
    }
}
