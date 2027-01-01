//! Query planner: driver selection, intersection order and explain output.

use super::join::{resolve_join_spec, JoinKind, JoinSpec, ResolvedJoin};
use super::predicate::{CompiledPredicate, Predicate};
use super::{Query, QueryError};
use crate::table::Table;
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::ops::Bound;

/// Index chosen for a predicate.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IndexKind {
    /// Primary-key hash lookup.
    PrimaryHash,
    /// Cluster sorted index at position `index`.
    Cluster {
        /// Position in the table's cluster index list.
        index: usize,
    },
    /// Bitmap index on schema column `column`.
    Bitmap {
        /// Schema column index.
        column: usize,
    },
    /// Residual evaluation (no index).
    Residual,
}

impl IndexKind {
    /// Short label used in explain output.
    pub fn as_str(self) -> &'static str {
        match self {
            IndexKind::PrimaryHash => "primary_hash",
            IndexKind::Cluster { .. } => "cluster",
            IndexKind::Bitmap { .. } => "bitmap",
            IndexKind::Residual => "residual",
        }
    }
}

/// Planning result for one predicate.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PredicatePlan {
    /// Original typed predicate.
    pub predicate: Predicate,
    /// Chosen index, or `None` for residual evaluation.
    pub index: Option<IndexKind>,
    /// Estimated result cardinality.
    pub estimate: u64,
    /// Predicate compiled to column indices.
    pub compiled: CompiledPredicate,
}

/// Planned join details.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JoinPlan {
    /// Join declaration.
    pub spec: JoinSpec,
    /// Resolved join columns and compiled remote filters.
    pub resolved: ResolvedJoin,
    /// Human-readable join key equalities.
    pub on: Vec<String>,
    /// Human-readable remote filter descriptions.
    pub remote_filter_descriptions: Vec<String>,
    /// Always true after validation; kept for explain output.
    pub key_types_match: bool,
}

/// Complete query plan.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Plan {
    /// Table name.
    pub table: String,
    /// Per-predicate plans in filter order.
    pub predicates: Vec<PredicatePlan>,
    /// Index into `predicates` of the driver predicate.
    pub driver: Option<usize>,
    /// Indices of indexed predicates sorted by ascending estimate.
    pub intersection_order: Vec<usize>,
    /// Estimated cardinality of the final candidate set.
    pub final_estimate: u64,
    /// Join plan, if any.
    pub join: Option<JoinPlan>,
}

/// Explain output for a driver predicate.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExplainDriver {
    /// Predicate description.
    pub pred: String,
    /// Chosen index label.
    pub index: String,
    /// Estimated cardinality.
    pub est_cardinality: u64,
}

/// Explain output for one predicate.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExplainPredicate {
    /// Predicate description.
    pub pred: String,
    /// Index label (`bitmap`, `primary_hash`, `cluster`), or `null` for residual.
    pub index: Option<String>,
    /// Estimated cardinality.
    pub est_cardinality: u64,
}

/// Explain output for the join.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExplainJoin {
    /// Remote table name.
    pub table: String,
    /// `inner` or `left`.
    pub kind: String,
    /// Join key equalities.
    pub on: Vec<String>,
    /// Remote filter descriptions.
    pub filters: Vec<String>,
    /// Join key types match (validated by the planner).
    pub key_types_match: bool,
}

/// Serializable explanation of the chosen plan.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Explain {
    /// Table name.
    pub table: String,
    /// Driver predicate and index, if any indexed predicate exists.
    pub driver: Option<ExplainDriver>,
    /// Per-predicate plans in query order.
    pub predicates: Vec<ExplainPredicate>,
    /// Final cardinality estimate.
    pub final_estimate: u64,
    /// Join description, if any.
    pub join: Option<ExplainJoin>,
}

impl Plan {
    /// Builds the serializable explain structure for this plan.
    pub fn to_explain(&self) -> Explain {
        let predicates: Vec<ExplainPredicate> = self
            .predicates
            .iter()
            .map(|p| ExplainPredicate {
                pred: p.predicate.describe(),
                index: p.index.map(|k| k.as_str().to_string()),
                est_cardinality: p.estimate,
            })
            .collect();
        let driver = self.driver.map(|i| ExplainDriver {
            pred: self.predicates[i].predicate.describe(),
            index: self.predicates[i]
                .index
                .map(|k| k.as_str().to_string())
                .unwrap_or_else(|| "residual".to_string()),
            est_cardinality: self.predicates[i].estimate,
        });
        let join = self.join.as_ref().map(|j| ExplainJoin {
            table: j.spec.table.clone(),
            kind: j.spec.kind.as_str().to_string(),
            on: j.on.clone(),
            filters: j.remote_filter_descriptions.clone(),
            key_types_match: j.key_types_match,
        });
        Explain {
            table: self.table.clone(),
            driver,
            predicates,
            final_estimate: self.final_estimate,
            join,
        }
    }
}

fn same_column_set(a: &[usize], b: &[usize]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let set: HashSet<usize> = a.iter().copied().collect();
    set.len() == a.len() && b.iter().all(|x| set.contains(x))
}

fn bound_from(lo: &Option<(crate::value::Value, bool)>) -> Bound<crate::value::Value> {
    match lo {
        Some((v, true)) => Bound::Included(*v),
        Some((v, false)) => Bound::Excluded(*v),
        None => Bound::Unbounded,
    }
}

/// Classifies one compiled predicate and returns the chosen index and estimate.
pub fn classify(compiled: &CompiledPredicate, table: &Table) -> (Option<IndexKind>, u64) {
    let live = table.live_count() as u64;
    match compiled {
        CompiledPredicate::Eq { col, value } => {
            let pk = table.schema().primary_key_columns();
            if pk.len() == 1 && pk[0] == *col {
                return (Some(IndexKind::PrimaryHash), 1);
            }
            if let Some(bm) = table.bitmap_index_for_column(*col) {
                return (
                    Some(IndexKind::Bitmap { column: *col }),
                    bm.cardinality(*value),
                );
            }
            (None, live)
        }
        CompiledPredicate::In { col, values } => {
            if let Some(bm) = table.bitmap_index_for_column(*col) {
                let mut seen = HashSet::new();
                let mut est = 0u64;
                for v in values {
                    if seen.insert(*v) {
                        est += bm.cardinality(*v);
                    }
                }
                return (Some(IndexKind::Bitmap { column: *col }), est.min(live));
            }
            (None, live)
        }
        CompiledPredicate::Range { col, lo, hi } => {
            if let Some(bm) = table.bitmap_index_for_column(*col) {
                let est = bm.estimate_range(bound_from(lo), bound_from(hi));
                return (Some(IndexKind::Bitmap { column: *col }), est);
            }
            (None, live)
        }
        CompiledPredicate::CompositeEq { cols, values } => {
            let pk = table.schema().primary_key_columns();
            if same_column_set(cols, pk) {
                return (Some(IndexKind::PrimaryHash), 1);
            }
            for (i, ci) in table.cluster_indexes().iter().enumerate() {
                let hc = ci.hash_columns();
                if !hc.is_empty() && same_column_set(cols, hc) {
                    let mut reordered = Vec::with_capacity(hc.len());
                    for &h in hc {
                        match cols.iter().position(|&c| c == h) {
                            Some(pos) => reordered.push(values[pos]),
                            None => return (None, live),
                        }
                    }
                    let est = ci
                        .group_cardinality(&reordered)
                        .map(|n| n as u64)
                        .unwrap_or(live);
                    return (Some(IndexKind::Cluster { index: i }), est.min(live));
                }
            }
            (None, live)
        }
        CompiledPredicate::Neq { .. } => (None, live),
    }
}

/// Builds a query plan, validating predicates, join key types and remote
/// filters.
pub fn plan(local: &Table, remote: Option<&Table>, query: &Query) -> Result<Plan, QueryError> {
    let mut predicates = Vec::with_capacity(query.filters.len());
    for pred in &query.filters {
        let compiled = CompiledPredicate::compile(local, pred)?;
        let (index, estimate) = classify(&compiled, local);
        predicates.push(PredicatePlan {
            predicate: pred.clone(),
            index,
            estimate,
            compiled,
        });
    }
    let mut indexed: Vec<usize> = predicates
        .iter()
        .enumerate()
        .filter_map(|(i, p)| p.index.map(|_| i))
        .collect();
    indexed.sort_by_key(|&i| (predicates[i].estimate, i));
    let driver = indexed.first().copied();
    let final_estimate = match driver {
        Some(i) => predicates[i].estimate,
        None => local.live_count() as u64,
    };
    let join = match &query.join {
        None => None,
        Some(spec) => {
            let resolved = resolve_join_spec(local, remote, spec)?;
            let remote = remote.ok_or_else(|| QueryError::UnknownTable(spec.table.clone()))?;
            let mut on = Vec::new();
            for (l, r) in resolved
                .local_key_columns
                .iter()
                .zip(&resolved.remote_pk_columns)
            {
                on.push(format!(
                    "{}.{} = {}.{}",
                    local.schema().name(),
                    local.schema().columns()[*l].name,
                    spec.table,
                    remote.schema().columns()[*r].name
                ));
            }
            let remote_filter_descriptions = spec.filters.iter().map(Predicate::describe).collect();
            Some(JoinPlan {
                spec: spec.clone(),
                resolved,
                on,
                remote_filter_descriptions,
                key_types_match: true,
            })
        }
    };
    Ok(Plan {
        table: query.table.clone(),
        predicates,
        driver,
        intersection_order: indexed,
        final_estimate,
        join,
    })
}

/// Convenience: returns the join kind, if a join is planned.
pub fn join_kind(query: &Query) -> Option<JoinKind> {
    query.join.as_ref().map(|j| j.kind)
}
