//! Foreign-key lookup join specification, validation and execution.
//!
//! Benchmark placeholder: criterion filter+join benchmarks for 1M items are
//! tracked in issue #20; `memsieve-core` does not include benches itself.

use super::plan::{JoinPlan, Plan};
use super::predicate::{CompiledPredicate, FilterRequest, Predicate};
use super::QueryError;
use crate::schema::ColumnType;
use crate::table::Table;
use crate::value::{Dictionary, RowId, Value};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// Join flavour.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum JoinKind {
    /// Keep only rows with a matching remote row passing remote filters.
    #[default]
    Inner,
    /// Keep all local rows; unmatched/filtered remote columns project as null.
    Left,
}

impl JoinKind {
    /// Lowercase wire name.
    pub fn as_str(self) -> &'static str {
        match self {
            JoinKind::Inner => "inner",
            JoinKind::Left => "left",
        }
    }
}

/// Typed join declaration in a [`super::Query`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JoinSpec {
    /// Remote (dimension) table name.
    pub table: String,
    /// Local key columns ordered to match `remote_columns`.
    pub local_columns: Vec<String>,
    /// Remote primary-key columns.
    pub remote_columns: Vec<String>,
    /// Inner or left join.
    pub kind: JoinKind,
    /// Filters applied to matched remote rows.
    pub filters: Vec<Predicate>,
}

/// Wire-format join declaration.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JoinRequest {
    /// Remote table name.
    pub table: String,
    /// Map of local column reference -> remote column reference, e.g.
    /// `{"items.campaign_id": "campaigns.id"}`. Multiple entries express a
    /// composite key.
    #[serde(default)]
    pub on: BTreeMap<String, String>,
    /// Join kind (default `inner`).
    #[serde(default)]
    pub kind: JoinKind,
    /// Remote filters.
    #[serde(default)]
    pub filters: Vec<FilterRequest>,
}

fn unqualified(name: &str) -> &str {
    name.rsplit('.').next().unwrap_or(name)
}

impl JoinRequest {
    /// Resolves and validates the join against the local and remote tables.
    pub fn resolve(
        &self,
        local: &Table,
        remote: Option<&Table>,
        dict: &Dictionary,
    ) -> Result<JoinSpec, QueryError> {
        let remote = remote.ok_or_else(|| QueryError::UnknownTable(self.table.clone()))?;
        if remote.schema().name() != self.table {
            return Err(QueryError::UnknownTable(self.table.clone()));
        }
        if self.on.is_empty() {
            return Err(QueryError::InvalidQuery(
                "join 'on' must not be empty".into(),
            ));
        }
        let remote_pk = remote.schema().primary_key();
        let pairs: Vec<(String, String)> = self
            .on
            .iter()
            .map(|(l, r)| (unqualified(l).to_string(), unqualified(r).to_string()))
            .collect();
        if pairs.len() != remote_pk.len() {
            return Err(QueryError::InvalidQuery(format!(
                "join 'on' must match remote primary key columns {remote_pk:?}"
            )));
        }
        let mut local_cols = Vec::with_capacity(remote_pk.len());
        for pk in remote_pk {
            let (local_name, _) = pairs.iter().find(|(_, r)| r == pk).ok_or_else(|| {
                QueryError::InvalidQuery(format!(
                    "join 'on' must reference remote primary key column '{pk}'"
                ))
            })?;
            let Some(lidx) = local.schema().column_index(local_name) else {
                return Err(QueryError::UnknownColumn(local_name.clone()));
            };
            let lty = local.schema().columns()[lidx].ty;
            let rty = remote.schema().column_type(pk).unwrap_or(ColumnType::U32);
            if lty != rty {
                return Err(QueryError::JoinKeyTypeMismatch {
                    local: local_name.clone(),
                    local_type: lty,
                    remote: pk.clone(),
                    remote_type: rty,
                });
            }
            local_cols.push(local_name.clone());
        }
        let mut filters = Vec::with_capacity(self.filters.len());
        for f in &self.filters {
            filters.push(f.resolve(remote, dict)?);
        }
        Ok(JoinSpec {
            table: self.table.clone(),
            local_columns: local_cols,
            remote_columns: remote_pk.to_vec(),
            kind: self.kind,
            filters,
        })
    }
}

/// Join spec resolved to column indices and compiled remote filters.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedJoin {
    /// Join flavour.
    pub kind: JoinKind,
    /// Local key column indices ordered like `remote_pk_columns`.
    pub local_key_columns: Vec<usize>,
    /// Remote primary-key column indices.
    pub remote_pk_columns: Vec<usize>,
    /// Remote key column types.
    pub key_types: Vec<ColumnType>,
    /// Compiled remote predicates.
    pub remote_predicates: Vec<CompiledPredicate>,
}

/// Validates a typed [`JoinSpec`] against tables and compiles remote filters.
pub fn resolve_join_spec(
    local: &Table,
    remote: Option<&Table>,
    spec: &JoinSpec,
) -> Result<ResolvedJoin, QueryError> {
    let remote = remote.ok_or_else(|| QueryError::UnknownTable(spec.table.clone()))?;
    if remote.schema().name() != spec.table {
        return Err(QueryError::UnknownTable(spec.table.clone()));
    }
    if spec.local_columns.is_empty() || spec.local_columns.len() != spec.remote_columns.len() {
        return Err(QueryError::InvalidQuery(
            "join key columns must be non-empty and aligned".into(),
        ));
    }
    let remote_pk = remote.schema().primary_key();
    let remote_pk_cols = remote.schema().primary_key_columns();
    if spec.remote_columns.len() != remote_pk.len() {
        return Err(QueryError::InvalidQuery(format!(
            "join must reference remote primary key columns {remote_pk:?}"
        )));
    }
    let mut pairs: Vec<(String, String)> = Vec::with_capacity(spec.local_columns.len());
    for (l, r) in spec.local_columns.iter().zip(&spec.remote_columns) {
        let lname = unqualified(l);
        let rname = unqualified(r);
        if !remote_pk.iter().any(|pk| pk == rname) {
            return Err(QueryError::InvalidQuery(format!(
                "remote join column '{rname}' is not a primary key column"
            )));
        }
        if local.schema().column_index(lname).is_none() {
            return Err(QueryError::UnknownColumn(lname.to_string()));
        }
        if remote.schema().column_index(rname).is_none() {
            return Err(QueryError::UnknownColumn(rname.to_string()));
        }
        pairs.push((lname.to_string(), rname.to_string()));
    }
    let mut local_key_columns = Vec::with_capacity(remote_pk.len());
    let mut remote_pk_columns = Vec::with_capacity(remote_pk.len());
    let mut key_types = Vec::with_capacity(remote_pk.len());
    for (pk_name, &pk_idx) in remote_pk.iter().zip(remote_pk_cols) {
        let (lname, _) = pairs.iter().find(|(_, r)| r == pk_name).ok_or_else(|| {
            QueryError::InvalidQuery(format!(
                "join is missing remote primary key column '{pk_name}'"
            ))
        })?;
        let lidx = local
            .schema()
            .column_index(lname)
            .ok_or_else(|| QueryError::UnknownColumn(lname.clone()))?;
        let lty = local.schema().columns()[lidx].ty;
        let rty = remote.schema().columns()[pk_idx].ty;
        if lty != rty {
            return Err(QueryError::JoinKeyTypeMismatch {
                local: lname.clone(),
                local_type: lty,
                remote: pk_name.clone(),
                remote_type: rty,
            });
        }
        local_key_columns.push(lidx);
        remote_pk_columns.push(pk_idx);
        key_types.push(rty);
    }
    let mut remote_predicates = Vec::with_capacity(spec.filters.len());
    for f in &spec.filters {
        remote_predicates.push(CompiledPredicate::compile(remote, f)?);
    }
    Ok(ResolvedJoin {
        kind: spec.kind,
        local_key_columns,
        remote_pk_columns,
        key_types,
        remote_predicates,
    })
}

/// Reusable single-row lookup-join probe.
///
/// Owns a small key scratch buffer so streaming callers can probe many rows
/// without allocating per row.
pub struct JoinProbe<'a> {
    remote: &'a Table,
    resolved: &'a ResolvedJoin,
    kind: JoinKind,
    key: Vec<Value>,
}

impl<'a> JoinProbe<'a> {
    /// Validates the remote table and prepares reusable probe state.
    pub fn new(remote: Option<&'a Table>, join: &'a JoinPlan) -> Result<Self, QueryError> {
        let remote = remote.ok_or_else(|| QueryError::UnknownTable(join.spec.table.clone()))?;
        Ok(Self {
            remote,
            resolved: &join.resolved,
            kind: join.resolved.kind,
            key: Vec::with_capacity(join.resolved.local_key_columns.len()),
        })
    }

    /// Probes one local row, returning the emitted join pair if any.
    ///
    /// `inner` joins drop unmatched/filtered rows; `left` joins keep them with
    /// a `None` remote row id.
    pub fn probe(
        &mut self,
        local: &Table,
        local_row: RowId,
    ) -> Result<Option<(RowId, Option<RowId>)>, QueryError> {
        let remote_row = if self.resolved.local_key_columns.len() == 1
            && self.resolved.remote_pk_columns.len() == 1
        {
            let col = self.resolved.local_key_columns[0];
            let v = local
                .store()
                .get_value_checked(local_row, col)
                .map_err(|e| QueryError::Index(e.to_string()))?;
            self.remote
                .primary_index()
                .get_single(v)
                .map_err(|e| QueryError::Index(e.to_string()))?
        } else {
            self.key.clear();
            for &col in &self.resolved.local_key_columns {
                let v = local
                    .store()
                    .get_value_checked(local_row, col)
                    .map_err(|e| QueryError::Index(e.to_string()))?;
                self.key.push(v);
            }
            self.remote
                .primary_index()
                .get(&self.key)
                .map_err(|e| QueryError::Index(e.to_string()))?
        };
        let matched = match remote_row {
            Some(rr) if self.remote.store().is_alive(rr) => {
                if self
                    .resolved
                    .remote_predicates
                    .iter()
                    .all(|p| p.eval_row(self.remote.store(), rr))
                {
                    Some(rr)
                } else {
                    None
                }
            }
            _ => None,
        };
        match matched {
            Some(rr) => Ok(Some((local_row, Some(rr)))),
            None if self.kind == JoinKind::Left => Ok(Some((local_row, None))),
            None => Ok(None),
        }
    }
}

/// Probes the remote primary hash index for every surviving local row.
///
/// Complexity is O(candidates × 1 hash lookup); the remote table is never
/// scanned. Remote filters are evaluated on the matched remote row.
pub fn execute_join(
    local: &Table,
    remote: Option<&Table>,
    _plan: &Plan,
    local_rows: &[RowId],
    join: &JoinPlan,
) -> Result<Vec<(RowId, Option<RowId>)>, QueryError> {
    let mut probe = JoinProbe::new(remote, join)?;
    let mut out = Vec::with_capacity(local_rows.len());
    for &local_row in local_rows {
        if let Some(pair) = probe.probe(local, local_row)? {
            out.push(pair);
        }
    }
    Ok(out)
}
