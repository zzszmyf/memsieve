//! Query executor: index selection, bitmap intersection, residual filtering,
//! lookup joins and projection.

use super::plan::{plan, IndexKind, Plan};
use super::predicate::CompiledPredicate;
use super::{OutputFormat, Query, QueryError, QueryRequest, QueryResult, RowObject};
use crate::table::Table;
use crate::value::{Dictionary, RowId, Value};
use roaring::RoaringBitmap;
use serde_json::Value as JsonValue;
use std::ops::Bound;

/// Reusable buffers for query execution.
#[derive(Debug, Default)]
pub struct QueryScratch {
    /// Candidate bitmap after indexed predicates.
    pub candidate: Option<RoaringBitmap>,
    /// Temporary bitmap buffer.
    pub temp: RoaringBitmap,
    /// Matching local row ids before offset/limit.
    pub rows: Vec<RowId>,
    /// Matching (local, optional remote) row id pairs.
    pub pairs: Vec<(RowId, Option<RowId>)>,
}

fn bound_from(b: &Option<(Value, bool)>) -> Bound<Value> {
    match b {
        Some((v, true)) => Bound::Included(*v),
        Some((v, false)) => Bound::Excluded(*v),
        None => Bound::Unbounded,
    }
}

fn eval_indexed(
    local: &Table,
    compiled: &CompiledPredicate,
    idx: IndexKind,
) -> Result<RoaringBitmap, QueryError> {
    match idx {
        IndexKind::Bitmap { column } => {
            let bm = local.bitmap_index_for_column(column).ok_or_else(|| {
                QueryError::InvalidQuery(format!("missing bitmap index on column {column}"))
            })?;
            match compiled {
                CompiledPredicate::Eq { value, .. } => {
                    Ok(bm.eq_bitmap(*value).cloned().unwrap_or_default())
                }
                CompiledPredicate::In { values, .. } => Ok(bm.in_bitmap(values)),
                CompiledPredicate::Range { lo, hi, .. } => {
                    Ok(bm.range_bitmap(bound_from(lo), bound_from(hi)))
                }
                _ => Err(QueryError::InvalidQuery(
                    "bitmap index used for incompatible predicate".into(),
                )),
            }
        }
        IndexKind::PrimaryHash => {
            let pk = local.schema().primary_key_columns();
            let key_values: Vec<Value> = match compiled {
                CompiledPredicate::Eq { col, value } => {
                    if pk.len() != 1 || pk[0] != *col {
                        return Err(QueryError::InvalidQuery(
                            "primary hash predicate does not match key".into(),
                        ));
                    }
                    vec![*value]
                }
                CompiledPredicate::CompositeEq { cols, values } => {
                    if cols.len() != pk.len() {
                        return Err(QueryError::InvalidQuery(
                            "composite key width mismatch".into(),
                        ));
                    }
                    let mut out = Vec::with_capacity(pk.len());
                    for &pkc in pk {
                        let pos = cols.iter().position(|&c| c == pkc).ok_or_else(|| {
                            QueryError::InvalidQuery("composite key column mismatch".into())
                        })?;
                        out.push(values[pos]);
                    }
                    out
                }
                _ => {
                    return Err(QueryError::InvalidQuery(
                        "primary hash index used for incompatible predicate".into(),
                    ))
                }
            };
            let row = local
                .primary_index()
                .get(&key_values)
                .map_err(|e| QueryError::Index(e.to_string()))?;
            let mut bm = RoaringBitmap::new();
            if let Some(r) = row {
                if local.store().is_alive(r) {
                    bm.insert(r);
                }
            }
            Ok(bm)
        }
        IndexKind::Cluster { index } => {
            let ci = local
                .cluster_indexes()
                .get(index)
                .ok_or_else(|| QueryError::InvalidQuery("cluster index missing".into()))?;
            let CompiledPredicate::CompositeEq { cols, values } = compiled else {
                return Err(QueryError::InvalidQuery(
                    "cluster index used for incompatible predicate".into(),
                ));
            };
            let hc = ci.hash_columns();
            let mut hash_values = Vec::with_capacity(hc.len());
            for &h in hc {
                let pos = cols.iter().position(|&c| c == h).ok_or_else(|| {
                    QueryError::InvalidQuery("cluster prefix column mismatch".into())
                })?;
                hash_values.push(values[pos]);
            }
            let iter = ci
                .seek_group(&hash_values)
                .map_err(|e| QueryError::Index(e.to_string()))?;
            Ok(iter.collect())
        }
        IndexKind::Residual => Err(QueryError::InvalidQuery(
            "residual predicate has no index".into(),
        )),
    }
}

fn compute_candidate(local: &Table, plan: &Plan) -> Result<Option<RoaringBitmap>, QueryError> {
    if plan.intersection_order.is_empty() {
        return Ok(None);
    }
    let mut candidate: Option<RoaringBitmap> = None;
    for &i in &plan.intersection_order {
        let pp = &plan.predicates[i];
        let idx = pp
            .index
            .ok_or_else(|| QueryError::InvalidQuery("indexed predicate missing index".into()))?;
        let bm = eval_indexed(local, &pp.compiled, idx)?;
        candidate = Some(match candidate {
            None => bm,
            Some(cur) => cur & bm,
        });
        if candidate.as_ref().is_some_and(|c| c.is_empty()) {
            return Ok(Some(RoaringBitmap::new()));
        }
    }
    Ok(candidate)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SelectSource {
    Local,
    Remote,
}

#[derive(Debug, Clone)]
struct SelectItem {
    key: String,
    source: SelectSource,
    col: usize,
}

fn compile_select(
    local: &Table,
    remote: Option<&Table>,
    query: &Query,
) -> Result<Vec<SelectItem>, QueryError> {
    let mut items = Vec::with_capacity(query.select.len());
    let local_name = local.schema().name();
    for raw in &query.select {
        let (prefix, col_name) = match raw.rsplit_once('.') {
            Some((p, c)) => (Some(p), c),
            None => (None, raw.as_str()),
        };
        let is_local_prefix =
            prefix.is_none() || prefix == Some(query.table.as_str()) || prefix == Some(local_name);
        if is_local_prefix {
            let col = local
                .schema()
                .column_index(col_name)
                .ok_or_else(|| QueryError::UnknownColumn(col_name.to_string()))?;
            items.push(SelectItem {
                key: raw.clone(),
                source: SelectSource::Local,
                col,
            });
            continue;
        }
        if let Some(join) = &query.join {
            let remote_name = remote.map(|r| r.schema().name());
            if prefix == Some(join.table.as_str()) || prefix == remote_name {
                let rt = remote.ok_or_else(|| QueryError::UnknownTable(join.table.clone()))?;
                let col = rt
                    .schema()
                    .column_index(col_name)
                    .ok_or_else(|| QueryError::UnknownColumn(col_name.to_string()))?;
                items.push(SelectItem {
                    key: raw.clone(),
                    source: SelectSource::Remote,
                    col,
                });
                continue;
            }
        }
        return Err(QueryError::UnknownTable(prefix.unwrap_or("").to_string()));
    }
    Ok(items)
}

fn project(
    local: &Table,
    remote: Option<&Table>,
    dict: &Dictionary,
    select: &[SelectItem],
    pairs: &[(RowId, Option<RowId>)],
) -> Result<Vec<RowObject>, QueryError> {
    let mut rows = Vec::with_capacity(pairs.len());
    for &(local_row, remote_row) in pairs {
        let mut obj = RowObject::new();
        for item in select {
            let value = match item.source {
                SelectSource::Local => {
                    let v = local
                        .store()
                        .get_value_checked(local_row, item.col)
                        .map_err(|e| QueryError::Index(e.to_string()))?;
                    v.to_json(Some(dict))
                }
                SelectSource::Remote => match remote_row {
                    None => JsonValue::Null,
                    Some(rr) => {
                        let rt = remote.ok_or_else(|| {
                            QueryError::InvalidQuery("remote table missing for projection".into())
                        })?;
                        let v = rt
                            .store()
                            .get_value_checked(rr, item.col)
                            .map_err(|e| QueryError::Index(e.to_string()))?;
                        v.to_json(Some(dict))
                    }
                },
            };
            obj.insert(item.key.clone(), value);
        }
        rows.push(obj);
    }
    Ok(rows)
}

/// Executes `query` against `local` (and optional join target `remote`).
pub fn execute(
    local: &Table,
    remote: Option<&Table>,
    dict: &Dictionary,
    query: &Query,
) -> Result<QueryResult, QueryError> {
    let mut scratch = QueryScratch::default();
    execute_with_scratch(local, remote, dict, query, &mut scratch)
}

/// Executes `query` reusing caller-provided scratch buffers.
pub fn execute_with_scratch(
    local: &Table,
    remote: Option<&Table>,
    dict: &Dictionary,
    query: &Query,
    scratch: &mut QueryScratch,
) -> Result<QueryResult, QueryError> {
    let plan = plan(local, remote, query)?;
    let select = if query.format == OutputFormat::Rows {
        compile_select(local, remote, query)?
    } else {
        Vec::new()
    };
    scratch.candidate = None;
    scratch.temp = RoaringBitmap::new();
    scratch.rows.clear();
    scratch.pairs.clear();

    if query.limit != Some(0) {
        let candidate = compute_candidate(local, &plan)?;
        let residual: Vec<&CompiledPredicate> = plan
            .predicates
            .iter()
            .filter(|p| p.index.is_none())
            .map(|p| &p.compiled)
            .collect();
        let keep = |row: RowId| residual.iter().all(|c| c.eval_row(local.store(), row));
        // Limit pushdown: without a join, candidates are scanned in ascending
        // RowId order (the normalized output order), so we can stop early once
        // `offset + limit` matches have been collected. With a join, offset and
        // limit are applied after probing because inner joins drop rows and
        // left joins keep unmatched rows with null remote columns.
        let target = if plan.join.is_none() {
            query.limit.map(|l| query.offset.saturating_add(l))
        } else {
            None
        };
        let mut matched: Vec<RowId> = Vec::new();
        let consider = |matched: &mut Vec<RowId>, row: RowId| -> bool {
            matched.push(row);
            target == Some(matched.len())
        };
        match &candidate {
            Some(bm) if !bm.is_empty() => {
                if residual.is_empty() {
                    for row in bm.iter() {
                        if consider(&mut matched, row) {
                            break;
                        }
                    }
                } else {
                    for row in bm.iter() {
                        if keep(row) && consider(&mut matched, row) {
                            break;
                        }
                    }
                }
            }
            Some(_) => {}
            None => {
                for row in local.store().iter_live() {
                    if keep(row) && consider(&mut matched, row) {
                        break;
                    }
                }
            }
        }
        scratch.rows.extend_from_slice(&matched);
        let all_pairs: Vec<(RowId, Option<RowId>)> = if let Some(join) = &plan.join {
            super::join::execute_join(local, remote, &plan, &scratch.rows, join)?
        } else {
            scratch.rows.iter().map(|&r| (r, None)).collect()
        };
        let start = query.offset.min(all_pairs.len());
        let end = match query.limit {
            Some(l) => start.saturating_add(l).min(all_pairs.len()),
            None => all_pairs.len(),
        };
        scratch.pairs.extend_from_slice(&all_pairs[start..end]);
    }

    let ids: Vec<RowId> = scratch.pairs.iter().map(|(r, _)| *r).collect();
    let rows = match query.format {
        OutputFormat::Ids => None,
        OutputFormat::Rows => Some(project(local, remote, dict, &select, &scratch.pairs)?),
    };
    let explain = if query.explain {
        Some(plan.to_explain())
    } else {
        None
    };
    Ok(QueryResult { ids, rows, explain })
}

/// Resolves and executes a wire request.
pub fn execute_request(
    local: &Table,
    remote: Option<&Table>,
    dict: &Dictionary,
    req: &QueryRequest,
) -> Result<QueryResult, QueryError> {
    let query = req.resolve(local, remote, dict)?;
    execute(local, remote, dict, &query)
}

/// Resolves a JSON query request, executes it and returns the JSON response.
pub fn execute_request_json(
    local: &Table,
    remote: Option<&Table>,
    dict: &Dictionary,
    req_json: &str,
) -> Result<String, QueryError> {
    let req: QueryRequest = serde_json::from_str(req_json)
        .map_err(|e| QueryError::InvalidQuery(format!("invalid JSON request: {e}")))?;
    let result = execute_request(local, remote, dict, &req)?;
    serde_json::to_string(&result)
        .map_err(|e| QueryError::InvalidQuery(format!("failed to serialize result: {e}")))
}
