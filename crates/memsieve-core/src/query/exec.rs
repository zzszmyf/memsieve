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

enum Eval<'a> {
    /// Borrowed posting list from a bitmap index (no clone).
    Borrowed(&'a RoaringBitmap),
    /// Freshly materialized bitmap (IN, range, cluster, primary hash).
    Owned(RoaringBitmap),
}

/// Evaluates a primary-key equality predicate to at most one live row id.
fn eval_primary_row(
    local: &Table,
    compiled: &CompiledPredicate,
) -> Result<Option<RowId>, QueryError> {
    let pk = local.schema().primary_key_columns();
    if let CompiledPredicate::Eq { col, value } = compiled {
        if pk.len() != 1 || pk[0] != *col {
            return Err(QueryError::InvalidQuery(
                "primary hash predicate does not match key".into(),
            ));
        }
        let row = local
            .primary_index()
            .get_single(*value)
            .map_err(|e| QueryError::Index(e.to_string()))?;
        return Ok(row.filter(|&r| local.store().is_alive(r)));
    }
    let key_values: Vec<Value> = match compiled {
        CompiledPredicate::Eq { .. } => unreachable!(),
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
    Ok(row.filter(|&r| local.store().is_alive(r)))
}

fn eval_indexed<'a>(
    local: &'a Table,
    compiled: &CompiledPredicate,
    idx: IndexKind,
) -> Result<Option<Eval<'a>>, QueryError> {
    match idx {
        IndexKind::Bitmap { column } => {
            let bm = local.bitmap_index_for_column(column).ok_or_else(|| {
                QueryError::InvalidQuery(format!("missing bitmap index on column {column}"))
            })?;
            match compiled {
                CompiledPredicate::Eq { value, .. } => Ok(bm.eq_bitmap(*value).map(Eval::Borrowed)),
                CompiledPredicate::In { values, .. } => Ok(Some(Eval::Owned(bm.in_bitmap(values)))),
                CompiledPredicate::Range { lo, hi, .. } => Ok(Some(Eval::Owned(
                    bm.range_bitmap(bound_from(lo), bound_from(hi)),
                ))),
                _ => Err(QueryError::InvalidQuery(
                    "bitmap index used for incompatible predicate".into(),
                )),
            }
        }
        IndexKind::PrimaryHash => {
            let row = eval_primary_row(local, compiled)?;
            let Some(r) = row else {
                return Ok(None);
            };
            let mut bm = RoaringBitmap::new();
            bm.insert(r);
            Ok(Some(Eval::Owned(bm)))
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
            Ok(Some(Eval::Owned(iter.collect())))
        }
        IndexKind::Residual => Err(QueryError::InvalidQuery(
            "residual predicate has no index".into(),
        )),
    }
}

/// Candidate row source produced by the planner's indexed predicates.
enum Candidate<'a> {
    /// Indexed predicates provably match no rows.
    Empty,
    /// Single-row primary-key lookup (no bitmap allocated).
    Single(RowId),
    /// Borrowed posting list (driver equality, single predicate).
    BitmapRef(&'a RoaringBitmap),
    /// Owned intersection/union bitmap.
    BitmapOwned(RoaringBitmap),
    /// Lazy ascending merge over a bitmap-indexed range (limit pushdown).
    Range(crate::index::bitmap::RangeMergeIter<'a>),
    /// No indexed predicates: scan all live rows.
    All,
}

fn compute_candidate<'a>(
    local: &'a Table,
    plan: &Plan,
    prefer_lazy_range: bool,
) -> Result<Candidate<'a>, QueryError> {
    if plan.intersection_order.is_empty() {
        return Ok(Candidate::All);
    }
    if plan.intersection_order.len() == 1 {
        let pp = &plan.predicates[plan.intersection_order[0]];
        let idx = pp
            .index
            .ok_or_else(|| QueryError::InvalidQuery("indexed predicate missing index".into()))?;
        match (&pp.compiled, idx) {
            (_, IndexKind::PrimaryHash) => {
                return Ok(match eval_primary_row(local, &pp.compiled)? {
                    Some(row) => Candidate::Single(row),
                    None => Candidate::Empty,
                });
            }
            (CompiledPredicate::Range { lo, hi, .. }, IndexKind::Bitmap { column })
                if prefer_lazy_range =>
            {
                let bm = local.bitmap_index_for_column(column).ok_or_else(|| {
                    QueryError::InvalidQuery(format!("missing bitmap index on column {column}"))
                })?;
                return Ok(Candidate::Range(
                    bm.range_iter(bound_from(lo), bound_from(hi)),
                ));
            }
            _ => {}
        }
    }
    let mut borrowed: Option<&'a RoaringBitmap> = None;
    let mut owned: Option<RoaringBitmap> = None;
    for (pos, &i) in plan.intersection_order.iter().enumerate() {
        let pp = &plan.predicates[i];
        let idx = pp
            .index
            .ok_or_else(|| QueryError::InvalidQuery("indexed predicate missing index".into()))?;
        let Some(eval) = eval_indexed(local, &pp.compiled, idx)? else {
            return Ok(Candidate::Empty);
        };
        match eval {
            Eval::Borrowed(b) => match (borrowed.take(), owned.take()) {
                (Some(rb), _) => {
                    let inter = rb & b;
                    if inter.is_empty() {
                        return Ok(Candidate::Empty);
                    }
                    owned = Some(inter);
                }
                (None, Some(ob)) => {
                    let inter = &ob & b;
                    if inter.is_empty() {
                        return Ok(Candidate::Empty);
                    }
                    owned = Some(inter);
                }
                (None, None) => {
                    debug_assert!(pos == 0);
                    borrowed = Some(b);
                }
            },
            Eval::Owned(b) => {
                if b.is_empty() {
                    return Ok(Candidate::Empty);
                }
                match (borrowed.take(), owned.take()) {
                    (Some(rb), _) => {
                        let inter = rb & &b;
                        if inter.is_empty() {
                            return Ok(Candidate::Empty);
                        }
                        owned = Some(inter);
                    }
                    (None, Some(ob)) => {
                        let inter = &ob & &b;
                        if inter.is_empty() {
                            return Ok(Candidate::Empty);
                        }
                        owned = Some(inter);
                    }
                    (None, None) => {
                        debug_assert!(pos == 0);
                        owned = Some(b);
                    }
                }
            }
        }
    }
    Ok(match (borrowed, owned) {
        (Some(b), _) => Candidate::BitmapRef(b),
        (None, Some(o)) if !o.is_empty() => Candidate::BitmapOwned(o),
        _ => Candidate::Empty,
    })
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

thread_local! {
    /// Per-thread scratch buffers reused across queries to avoid allocating
    /// candidate/result vectors on every request.
    static THREAD_SCRATCH: std::cell::RefCell<QueryScratch> =
        std::cell::RefCell::new(QueryScratch::default());
}

/// Executes `query` against `local` (and optional join target `remote`).
///
/// Reuses per-thread scratch buffers; if the thread-local is already borrowed
/// (re-entrant call) it falls back to a fresh scratch value.
pub fn execute(
    local: &Table,
    remote: Option<&Table>,
    dict: &Dictionary,
    query: &Query,
) -> Result<QueryResult, QueryError> {
    THREAD_SCRATCH.with(|cell| match cell.try_borrow_mut() {
        Ok(mut scratch) => execute_with_scratch(local, remote, dict, query, &mut scratch),
        Err(_) => {
            let mut scratch = QueryScratch::default();
            execute_with_scratch(local, remote, dict, query, &mut scratch)
        }
    })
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
        let mut candidate = compute_candidate(local, &plan, query.limit.is_some())?;
        let residual: Vec<&CompiledPredicate> = plan
            .predicates
            .iter()
            .filter(|p| p.index.is_none())
            .map(|p| &p.compiled)
            .collect();
        let keep = |row: RowId| residual.iter().all(|c| c.eval_row(local.store(), row));
        // Like filter-only execution, joins stream candidates in ascending
        // RowId order, so offset and limit can be applied as pairs are
        // produced: inner joins keep probing until enough pairs match and left
        // joins emit unmatched rows as `None` remote pairs. The output order is
        // unchanged (first `offset + limit` pairs of the full join result).
        let mut probe = match &plan.join {
            Some(join) => Some(super::join::JoinProbe::new(remote, join)?),
            None => None,
        };
        let out_rows = &mut scratch.rows;
        let out_pairs = &mut scratch.pairs;
        let mut skipped = 0usize;
        let mut accept = |row: RowId| -> Result<bool, QueryError> {
            if !keep(row) {
                return Ok(false);
            }
            let pair = match probe.as_mut() {
                Some(p) => match p.probe(local, row)? {
                    Some(pair) => pair,
                    None => return Ok(false),
                },
                None => (row, None),
            };
            out_rows.push(row);
            if skipped < query.offset {
                skipped += 1;
                return Ok(false);
            }
            out_pairs.push(pair);
            Ok(query.limit.is_some_and(|l| out_pairs.len() >= l))
        };
        match &mut candidate {
            Candidate::Empty => {}
            Candidate::Single(row) => {
                let row = *row;
                accept(row)?;
            }
            Candidate::BitmapRef(bm) => {
                for row in bm.iter() {
                    if accept(row)? {
                        break;
                    }
                }
            }
            Candidate::BitmapOwned(bm) => {
                for row in bm.iter() {
                    if accept(row)? {
                        break;
                    }
                }
            }
            Candidate::Range(iter) => {
                for row in iter {
                    if accept(row)? {
                        break;
                    }
                }
            }
            Candidate::All => {
                for row in local.store().iter_live() {
                    if accept(row)? {
                        break;
                    }
                }
            }
        }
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

/// Serializes a query result into a pre-sized buffer.
///
/// Avoids repeated `String` growth reallocations from `serde_json::to_string`;
/// the returned `String` reuses the vector buffer without an extra copy.
pub(crate) fn serialize_result(result: &QueryResult) -> Result<String, QueryError> {
    let capacity = match &result.rows {
        Some(rows) => 64 + rows.len() * 64,
        None => 64 + result.ids.len() * 8,
    };
    let mut buf = Vec::with_capacity(capacity);
    serde_json::to_writer(&mut buf, result)
        .map_err(|e| QueryError::InvalidQuery(format!("failed to serialize result: {e}")))?;
    String::from_utf8(buf)
        .map_err(|e| QueryError::InvalidQuery(format!("failed to serialize result: {e}")))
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
    serialize_result(&result)
}
