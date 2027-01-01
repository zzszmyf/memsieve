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

/// Candidate stream for limit-aware early-stop execution.
enum StreamCandidates<'a> {
    /// Single borrowed posting list.
    Single(roaring::bitmap::Iter<'a>),
    /// Lazy k-way merge over per-value posting iterators (IN / range).
    Merge(crate::index::bitmap::RangeMergeIter<'a>),
    /// No matching rows.
    Empty,
}

impl Iterator for StreamCandidates<'_> {
    type Item = RowId;

    #[inline]
    fn next(&mut self) -> Option<RowId> {
        match self {
            StreamCandidates::Single(it) => it.next(),
            StreamCandidates::Merge(it) => it.next(),
            StreamCandidates::Empty => None,
        }
    }
}

/// Membership test for an indexed predicate that is not the driver.
enum Membership<'a> {
    /// `eq`: the candidate row must be in this posting list.
    Posting(&'a RoaringBitmap),
    /// `in` / `range`: the candidate row must be in one of these postings.
    Postings(Vec<&'a RoaringBitmap>),
    /// Non-bitmap index (primary hash / cluster): fall back to row
    /// evaluation, which is equivalent to the index membership for a
    /// consistent table.
    Eval(&'a CompiledPredicate),
}

impl Membership<'_> {
    #[inline]
    fn contains(&self, local: &Table, row: RowId) -> bool {
        match self {
            Membership::Posting(p) => p.contains(row),
            Membership::Postings(ps) => ps.iter().any(|p| p.contains(row)),
            Membership::Eval(c) => c.eval_row(local.store(), row),
        }
    }
}

/// Strategy for selecting the streaming vs full-intersection executor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ExecStrategy {
    /// Choose based on the plan estimates and limit.
    Auto,
    /// Always use the limit-aware streaming path when structurally possible.
    #[cfg(test)]
    ForceStream,
    /// Never use the streaming path.
    #[cfg(test)]
    ForceFull,
}

/// Relative per-candidate cost of the streaming path vs a bitmap-intersection
/// element; streaming is selected when the expected number of candidate checks
/// is at most `driver_estimate / STREAM_COST_FACTOR`.
const STREAM_COST_FACTOR: f64 = 8.0;

/// Absolute cap on the expected number of streaming candidate checks.
///
/// A streaming check costs roughly two orders of magnitude more than one
/// bitmap word AND (posting merge + roaring `contains` + residual evaluation vs
/// a packed 64-bit AND), while full intersection scales with the table's row
/// space rather than with the requested limit. Comparing only against the
/// driver estimate lets a large table pick streaming for a selective
/// conjunction with a residual even when tens of thousands of checks are
/// expected (measured at 20M rows: 4.5 ms vs 3.0 ms full intersection). Cap
/// the expected checks in absolute terms so streaming is reserved for small
/// limits / high pass rates.
const MAX_STREAM_CHECKS: f64 = 8_000.0;

/// Assumed pass rate of one residual (non-indexed) predicate per candidate
/// check. Residuals have no cardinality estimate; an optimistic 0.5 made the
/// planner stream a three-index conjunction with a `bid` range residual at 20M
/// rows (actual pass rate ~0.3 after the indexed filters, ~43k checks → 4.5 ms
/// at limit 100 vs 3.0 ms full intersection). Be pessimistic: residual
/// evaluation is per-candidate work, which is exactly what streaming tries to
/// avoid.
const RESIDUAL_PASS_RATE: f64 = 0.1;

fn should_stream(local: &Table, plan: &Plan, needed: usize, _strategy: ExecStrategy) -> bool {
    #[cfg(test)]
    if _strategy == ExecStrategy::ForceFull {
        return false;
    }
    if plan.join.is_some() {
        return false;
    }
    let Some(driver) = plan.driver else {
        return false;
    };
    let dp = &plan.predicates[driver];
    if !matches!(dp.index, Some(IndexKind::Bitmap { .. })) {
        return false;
    }
    if !matches!(
        dp.compiled,
        CompiledPredicate::Eq { .. }
            | CompiledPredicate::In { .. }
            | CompiledPredicate::Range { .. }
    ) {
        return false;
    }
    #[cfg(test)]
    if _strategy == ExecStrategy::ForceStream {
        return true;
    }
    if dp.estimate == 0 {
        return false;
    }
    let live = local.live_count() as f64;
    if live <= 0.0 {
        return false;
    }
    let mut pass_rate = 1.0f64;
    for &i in &plan.intersection_order {
        if i == driver {
            continue;
        }
        let sel = (plan.predicates[i].estimate as f64 / live).min(1.0);
        if sel <= 0.0 {
            return false;
        }
        pass_rate *= sel;
    }
    // Residual predicates have no cardinality estimate; assume each passes
    // only `RESIDUAL_PASS_RATE` of candidates so residuals push us toward full
    // intersection (which evaluates them only on the final candidate set).
    let residual_count = plan.predicates.iter().filter(|p| p.index.is_none()).count();
    let residual_pass = RESIDUAL_PASS_RATE.powi(residual_count.min(8) as i32);
    let expected_checks = (needed as f64) / (pass_rate * residual_pass).max(1e-12);
    expected_checks <= MAX_STREAM_CHECKS
        && expected_checks * STREAM_COST_FACTOR <= dp.estimate as f64
}

/// Builds the streaming candidate iterator and membership checks for the
/// driver and non-driver indexed predicates.
fn build_stream<'a>(
    local: &'a Table,
    plan: &'a Plan,
    driver: usize,
) -> Result<(StreamCandidates<'a>, Vec<Membership<'a>>), QueryError> {
    let dp = &plan.predicates[driver];
    let IndexKind::Bitmap { column } = dp.index.expect("driver has bitmap index") else {
        unreachable!("driver index is bitmap");
    };
    let bm = local.bitmap_index_for_column(column).ok_or_else(|| {
        QueryError::InvalidQuery(format!("missing bitmap index on column {column}"))
    })?;
    let candidates = match &dp.compiled {
        CompiledPredicate::Eq { value, .. } => match bm.eq_bitmap(*value) {
            Some(posting) => StreamCandidates::Single(posting.iter()),
            None => StreamCandidates::Empty,
        },
        CompiledPredicate::In { values, .. } => StreamCandidates::Merge(bm.in_iter(values)),
        CompiledPredicate::Range { lo, hi, .. } => {
            StreamCandidates::Merge(bm.range_iter(bound_from(lo), bound_from(hi)))
        }
        _ => {
            return Err(QueryError::InvalidQuery(
                "bitmap index used for incompatible predicate".into(),
            ))
        }
    };
    let mut checks = Vec::with_capacity(plan.predicates.len().saturating_sub(1));
    for &i in &plan.intersection_order {
        if i == driver {
            continue;
        }
        let pp = &plan.predicates[i];
        let Some(idx) = pp.index else {
            continue;
        };
        match idx {
            IndexKind::Bitmap { column } => {
                let bm = local.bitmap_index_for_column(column).ok_or_else(|| {
                    QueryError::InvalidQuery(format!("missing bitmap index on column {column}"))
                })?;
                match &pp.compiled {
                    CompiledPredicate::Eq { value, .. } => match bm.eq_bitmap(*value) {
                        Some(posting) => checks.push(Membership::Posting(posting)),
                        None => {
                            return Ok((StreamCandidates::Empty, Vec::new()));
                        }
                    },
                    CompiledPredicate::In { values, .. } => {
                        let postings = bm.postings_for_values(values);
                        if postings.is_empty() {
                            return Ok((StreamCandidates::Empty, Vec::new()));
                        }
                        checks.push(Membership::Postings(postings));
                    }
                    CompiledPredicate::Range { lo, hi, .. } => {
                        let postings = bm.range_postings(bound_from(lo), bound_from(hi));
                        if postings.is_empty() {
                            return Ok((StreamCandidates::Empty, Vec::new()));
                        }
                        checks.push(Membership::Postings(postings));
                    }
                    _ => {
                        return Err(QueryError::InvalidQuery(
                            "bitmap index used for incompatible predicate".into(),
                        ))
                    }
                }
            }
            IndexKind::PrimaryHash | IndexKind::Cluster { .. } => {
                checks.push(Membership::Eval(&pp.compiled));
            }
            IndexKind::Residual => {}
        }
    }
    Ok((candidates, checks))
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
    execute_with_scratch_strategy(local, remote, dict, query, scratch, ExecStrategy::Auto)
}

fn execute_with_scratch_strategy(
    local: &Table,
    remote: Option<&Table>,
    dict: &Dictionary,
    query: &Query,
    scratch: &mut QueryScratch,
    strategy: ExecStrategy,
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
        let residual: Vec<&CompiledPredicate> = plan
            .predicates
            .iter()
            .filter(|p| p.index.is_none())
            .map(|p| &p.compiled)
            .collect();
        let needed = query.offset.saturating_add(query.limit.unwrap_or(0));
        if query.limit.is_some() && should_stream(local, &plan, needed, strategy) {
            let driver = plan.driver.expect("streaming plan has a driver");
            let (mut candidates, checks) = build_stream(local, &plan, driver)?;
            let out_rows = &mut scratch.rows;
            let out_pairs = &mut scratch.pairs;
            let mut skipped = 0usize;
            for row in &mut candidates {
                if !checks.iter().all(|c| c.contains(local, row)) {
                    continue;
                }
                if !residual.iter().all(|c| c.eval_row(local.store(), row)) {
                    continue;
                }
                out_rows.push(row);
                if skipped < query.offset {
                    skipped += 1;
                    continue;
                }
                out_pairs.push((row, None));
                if query.limit.is_some_and(|l| out_pairs.len() >= l) {
                    break;
                }
            }
        } else {
            let mut candidate = compute_candidate(local, &plan, query.limit.is_some())?;
            let keep = |row: RowId| residual.iter().all(|c| c.eval_row(local.store(), row));
            // Like filter-only execution, joins stream candidates in ascending
            // RowId order, so offset and limit can be applied as pairs are
            // produced: inner joins keep probing until enough pairs match and
            // left joins emit unmatched rows as `None` remote pairs. The output
            // order is unchanged (first `offset + limit` pairs of the full join
            // result).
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

/// Test-only helper to force the streaming or full-intersection strategy.
#[cfg(test)]
pub(crate) fn execute_forced(
    local: &Table,
    remote: Option<&Table>,
    dict: &Dictionary,
    query: &Query,
    stream: bool,
) -> Result<QueryResult, QueryError> {
    let mut scratch = QueryScratch::default();
    let strategy = if stream {
        ExecStrategy::ForceStream
    } else {
        ExecStrategy::ForceFull
    };
    execute_with_scratch_strategy(local, remote, dict, query, &mut scratch, strategy)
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
