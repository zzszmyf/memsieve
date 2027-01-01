//! Filter predicates, planner, executor and lookup joins.

pub mod exec;
pub mod join;
pub mod plan;
pub mod predicate;

#[cfg(test)]
mod join_tests;
#[cfg(test)]
mod plan_tests;
#[cfg(test)]
mod tests;

pub use exec::{
    execute, execute_request, execute_request_json, execute_with_scratch, QueryScratch,
};
pub use join::{JoinKind, JoinRequest, JoinSpec, ResolvedJoin};
pub use plan::{
    plan, Explain, ExplainDriver, ExplainJoin, ExplainPredicate, IndexKind, JoinPlan, Plan,
    PredicatePlan,
};
pub use predicate::{ColumnRef, CompiledPredicate, FilterRequest, Predicate};

use crate::schema::ColumnType;
use crate::table::Table;
use crate::value::{Dictionary, RowId, ValueError};
use serde::{Deserialize, Serialize};

/// Structured query errors (never panics on invalid user input).
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum QueryError {
    /// Column does not exist in the referenced table.
    #[error("unknown column '{0}'")]
    UnknownColumn(String),
    /// Table name is unknown or not supplied.
    #[error("unknown table '{0}'")]
    UnknownTable(String),
    /// Predicate value type does not match column type.
    #[error("type mismatch for column '{column}': expected {expected}, got {got}")]
    TypeMismatch {
        /// Column name.
        column: String,
        /// Expected column type.
        expected: ColumnType,
        /// Provided value type.
        got: ColumnType,
    },
    /// JSON literal conversion error for a predicate.
    #[error("invalid value for column '{column}': {source}")]
    ValueError {
        /// Column name.
        column: String,
        /// Underlying conversion error.
        source: ValueError,
    },
    /// Malformed or semantically invalid predicate.
    #[error("invalid predicate: {0}")]
    InvalidPredicate(String),
    /// Malformed or semantically invalid query.
    #[error("invalid query: {0}")]
    InvalidQuery(String),
    /// Join key columns have different types.
    #[error(
        "join key type mismatch: local '{local}' is {local_type}, remote '{remote}' is {remote_type}"
    )]
    JoinKeyTypeMismatch {
        /// Local column name.
        local: String,
        /// Local column type.
        local_type: ColumnType,
        /// Remote column name.
        remote: String,
        /// Remote column type.
        remote_type: ColumnType,
    },
    /// Internal index failure.
    #[error("index error: {0}")]
    Index(String),
}

/// Query output shape.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum OutputFormat {
    /// Return only matching local row ids (fast path).
    #[default]
    Ids,
    /// Materialize projected rows as JSON objects.
    Rows,
}

/// Typed query request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Query {
    /// Table name (used for qualified column references and join metadata).
    pub table: String,
    /// Conjunction of local filters.
    pub filters: Vec<Predicate>,
    /// Optional lookup join.
    pub join: Option<JoinSpec>,
    /// Selected columns, e.g. `items.id` or `campaigns.name`.
    pub select: Vec<String>,
    /// Maximum number of output rows.
    pub limit: Option<usize>,
    /// Rows to skip after filtering/joining.
    pub offset: usize,
    /// Include an explanation of the chosen plan.
    pub explain: bool,
    /// Output format.
    pub format: OutputFormat,
}

impl Query {
    /// Creates a query for `table` with default options.
    pub fn new(table: impl Into<String>) -> Self {
        Self {
            table: table.into(),
            filters: Vec::new(),
            join: None,
            select: Vec::new(),
            limit: None,
            offset: 0,
            explain: false,
            format: OutputFormat::Ids,
        }
    }
}

/// A projected output row keyed by the select expression.
pub type RowObject = serde_json::Map<String, serde_json::Value>;

/// Result of executing a query.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct QueryResult {
    /// Matching local row ids (after offset/limit), sorted ascending.
    pub ids: Vec<RowId>,
    /// Projected rows when `format == rows`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rows: Option<Vec<RowObject>>,
    /// Plan explanation when `explain == true`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub explain: Option<Explain>,
}

/// Wire-format query request.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct QueryRequest {
    /// Table name.
    pub table: String,
    /// Local filter conjunction.
    #[serde(default)]
    pub filters: Vec<FilterRequest>,
    /// Optional lookup join.
    #[serde(default)]
    pub join: Option<JoinRequest>,
    /// Projection list.
    #[serde(default)]
    pub select: Vec<String>,
    /// Result limit.
    #[serde(default)]
    pub limit: Option<usize>,
    /// Result offset.
    #[serde(default)]
    pub offset: usize,
    /// Return plan explanation.
    #[serde(default)]
    pub explain: bool,
    /// Output format.
    #[serde(default)]
    pub format: OutputFormat,
}

impl QueryRequest {
    /// Resolves JSON literals and validates columns against `local`, `remote`
    /// and `dict`.
    pub fn resolve(
        &self,
        local: &Table,
        remote: Option<&Table>,
        dict: &Dictionary,
    ) -> Result<Query, QueryError> {
        let mut filters = Vec::with_capacity(self.filters.len());
        for f in &self.filters {
            filters.push(f.resolve(local, dict)?);
        }
        let join = match &self.join {
            None => None,
            Some(j) => Some(j.resolve(local, remote, dict)?),
        };
        Ok(Query {
            table: self.table.clone(),
            filters,
            join,
            select: self.select.clone(),
            limit: self.limit,
            offset: self.offset,
            explain: self.explain,
            format: self.format,
        })
    }
}

impl QueryError {
    /// Convenience constructor for a literal conversion error.
    pub fn value_error(column: impl Into<String>, source: ValueError) -> Self {
        QueryError::ValueError {
            column: column.into(),
            source,
        }
    }
}
