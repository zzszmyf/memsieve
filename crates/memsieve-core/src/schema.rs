//! Column types, table schema builder, validation and JSON (de)serialization.

use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::fmt;

/// Physical/logical type of a column.
///
/// All scalar types are supported as primary-key, cluster-key and
/// bitmap-indexed columns. `F64` values are compared by their total order
/// (`f64::total_cmp` / IEEE-754 bit transformation), so `-0.0` and `+0.0` are
/// distinct and every NaN is ordered deterministically.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ColumnType {
    /// 32-bit unsigned integer.
    #[serde(alias = "U32")]
    U32,
    /// 64-bit unsigned integer.
    #[serde(alias = "U64")]
    U64,
    /// 64-bit signed integer.
    #[serde(alias = "I64")]
    I64,
    /// 64-bit IEEE-754 float; compared by total order.
    #[serde(alias = "F64")]
    F64,
    /// Boolean stored as a byte.
    #[serde(alias = "Bool")]
    Bool,
    /// Interned string id (`u32`); the dictionary is append-only.
    #[serde(alias = "Tag32")]
    Tag32,
}

impl ColumnType {
    /// Size in bytes of the fixed-width sortable encoding of one value.
    pub fn encoded_width(self) -> usize {
        match self {
            ColumnType::Bool => 1,
            ColumnType::U32 | ColumnType::Tag32 => 4,
            ColumnType::U64 | ColumnType::I64 | ColumnType::F64 => 8,
        }
    }

    /// Human-readable name, matching the JSON wire representation.
    pub fn as_str(self) -> &'static str {
        match self {
            ColumnType::U32 => "u32",
            ColumnType::U64 => "u64",
            ColumnType::I64 => "i64",
            ColumnType::F64 => "f64",
            ColumnType::Bool => "bool",
            ColumnType::Tag32 => "tag32",
        }
    }
}

impl fmt::Display for ColumnType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// A single column declaration in a [`TableSchema`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ColumnDef {
    /// Column name, unique within the table.
    pub name: String,
    /// Column type.
    #[serde(rename = "type")]
    pub ty: ColumnType,
}

/// Declared cluster key: `(hash columns, cluster columns, reversed)`.
///
/// Rows are ordered by the encoded hash columns first, then by the cluster
/// columns (descending when `reversed` is true), with `RowId` as final tie
/// break. Either part may be empty, but not both.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterKey {
    /// Columns forming the group/hash key prefix.
    #[serde(default)]
    pub hash_columns: Vec<String>,
    /// Columns forming the ordered key inside a group.
    #[serde(default)]
    pub cluster_columns: Vec<String>,
    /// Reverse cluster-column ordering (descending instead of ascending).
    #[serde(default)]
    pub reversed: bool,
}

impl ClusterKey {
    /// Creates a new cluster key declaration.
    pub fn new<H, C, HS, CS>(hash_columns: H, cluster_columns: C, reversed: bool) -> Self
    where
        H: IntoIterator<Item = HS>,
        C: IntoIterator<Item = CS>,
        HS: Into<String>,
        CS: Into<String>,
    {
        Self {
            hash_columns: hash_columns.into_iter().map(Into::into).collect(),
            cluster_columns: cluster_columns.into_iter().map(Into::into).collect(),
            reversed,
        }
    }
}

/// Errors produced while building or validating a [`TableSchema`].
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SchemaError {
    /// The schema has no columns.
    #[error("schema must declare at least one column")]
    NoColumns,
    /// A column name is empty.
    #[error("column name must not be empty")]
    EmptyColumnName,
    /// Two columns share a name.
    #[error("duplicate column name: {0}")]
    DuplicateColumnName(String),
    /// A key or index references a column that does not exist.
    #[error("unknown column '{column}' in {context}")]
    UnknownColumn {
        /// Referenced column name.
        column: String,
        /// Where the reference appeared.
        context: String,
    },
    /// The schema does not declare a primary key.
    #[error("table must declare exactly one primary key (got none)")]
    EmptyPrimaryKey,
    /// `primary_key` was declared more than once.
    #[error("table must declare exactly one primary key (declared multiple times)")]
    MultiplePrimaryKeys,
    /// A column appears more than once in the same key.
    #[error("column '{column}' appears more than once in {context}")]
    DuplicateKeyColumn {
        /// Repeated column name.
        column: String,
        /// Where the duplicate appeared.
        context: String,
    },
    /// A cluster key has no columns in either part.
    #[error("cluster key must reference at least one hash or cluster column")]
    EmptyClusterKey,
    /// Two identical cluster keys were declared.
    #[error("duplicate cluster key declaration")]
    DuplicateClusterKey,
    /// A bitmap column was listed twice.
    #[error("duplicate bitmap-indexed column: {0}")]
    DuplicateBitmapColumn(String),
}

/// Validated table description.
///
/// JSON wire format:
///
/// ```json
/// {
///   "name": "items",
///   "columns": [{"name": "id", "type": "u64"}],
///   "primary_key": ["id"],
///   "cluster_keys": [],
///   "bitmap_columns": ["id"]
/// }
/// ```
///
/// `primary_key` also accepts a bare string (`"id"`); `cluster_keys` and
/// `bitmap_columns` default to empty when omitted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableSchema {
    name: String,
    columns: Vec<ColumnDef>,
    primary_key: Vec<String>,
    primary_key_columns: Vec<usize>,
    cluster_keys: Vec<ClusterKey>,
    bitmap_columns: Vec<String>,
    bitmap_column_indices: Vec<usize>,
}

#[derive(Serialize)]
struct SchemaSer<'a> {
    name: &'a str,
    columns: &'a [ColumnDef],
    primary_key: &'a [String],
    cluster_keys: &'a [ClusterKey],
    bitmap_columns: &'a [String],
}

#[derive(Deserialize)]
struct RawSchema {
    #[serde(default)]
    name: String,
    #[serde(default)]
    columns: Vec<ColumnDef>,
    #[serde(default)]
    primary_key: PrimaryKeySpec,
    #[serde(default)]
    cluster_keys: Vec<ClusterKey>,
    #[serde(default)]
    bitmap_columns: Vec<String>,
}

#[derive(Deserialize, Default)]
#[serde(untagged)]
enum PrimaryKeySpec {
    #[default]
    None,
    One(String),
    Many(Vec<String>),
}

impl PrimaryKeySpec {
    fn into_vec(self) -> Vec<String> {
        match self {
            PrimaryKeySpec::None => Vec::new(),
            PrimaryKeySpec::One(s) => vec![s],
            PrimaryKeySpec::Many(v) => v,
        }
    }
}

impl Serialize for TableSchema {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        SchemaSer {
            name: &self.name,
            columns: &self.columns,
            primary_key: &self.primary_key,
            cluster_keys: &self.cluster_keys,
            bitmap_columns: &self.bitmap_columns,
        }
        .serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for TableSchema {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = RawSchema::deserialize(deserializer)?;
        let mut builder = TableSchemaBuilder::new(raw.name);
        builder.columns = raw.columns;
        builder.primary_key = raw.primary_key.into_vec();
        builder.cluster_keys = raw.cluster_keys;
        builder.bitmap_columns = raw.bitmap_columns;
        builder.build().map_err(serde::de::Error::custom)
    }
}

impl TableSchema {
    /// Creates a builder for a schema with the given table name.
    pub fn builder(name: impl Into<String>) -> TableSchemaBuilder {
        TableSchemaBuilder::new(name)
    }

    /// Table name.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Ordered columns.
    pub fn columns(&self) -> &[ColumnDef] {
        &self.columns
    }

    /// Number of columns.
    pub fn column_count(&self) -> usize {
        self.columns.len()
    }

    /// Column index for `name`, if present.
    pub fn column_index(&self, name: &str) -> Option<usize> {
        self.columns.iter().position(|c| c.name == name)
    }

    /// Column definition at `idx`.
    pub fn column(&self, idx: usize) -> Option<&ColumnDef> {
        self.columns.get(idx)
    }

    /// Type of the column named `name`.
    pub fn column_type(&self, name: &str) -> Option<ColumnType> {
        self.column_index(name).map(|i| self.columns[i].ty)
    }

    /// Type of the column at `idx`.
    pub fn column_type_at(&self, idx: usize) -> Option<ColumnType> {
        self.columns.get(idx).map(|c| c.ty)
    }

    /// Primary-key column names, in key order.
    pub fn primary_key(&self) -> &[String] {
        &self.primary_key
    }

    /// Primary-key column indices, in key order.
    pub fn primary_key_columns(&self) -> &[usize] {
        &self.primary_key_columns
    }

    /// Declared cluster keys.
    pub fn cluster_keys(&self) -> &[ClusterKey] {
        &self.cluster_keys
    }

    /// Bitmap-indexed column names.
    pub fn bitmap_column_names(&self) -> &[String] {
        &self.bitmap_columns
    }

    /// Bitmap-indexed column indices, in declaration order.
    pub fn bitmap_columns(&self) -> &[usize] {
        &self.bitmap_column_indices
    }

    /// Resolves a list of column names into indices, returning an error naming
    /// the first unknown column.
    pub fn resolve_columns(
        &self,
        names: &[String],
        context: &str,
    ) -> Result<Vec<usize>, SchemaError> {
        names
            .iter()
            .map(|n| {
                self.column_index(n)
                    .ok_or_else(|| SchemaError::UnknownColumn {
                        column: n.clone(),
                        context: context.to_string(),
                    })
            })
            .collect()
    }

    /// Validates the schema invariants. A `TableSchema` is always valid once
    /// constructed, so this only re-checks internal consistency.
    pub fn validate(&self) -> Result<(), SchemaError> {
        validate_parts(
            &self.columns,
            &self.primary_key,
            &self.cluster_keys,
            &self.bitmap_columns,
        )
        .map(|_| ())
    }
}

/// Builder for [`TableSchema`].
#[derive(Debug, Clone, Default)]
pub struct TableSchemaBuilder {
    name: String,
    columns: Vec<ColumnDef>,
    primary_key: Vec<String>,
    primary_key_calls: usize,
    cluster_keys: Vec<ClusterKey>,
    bitmap_columns: Vec<String>,
}

impl TableSchemaBuilder {
    /// Starts a builder for a table with the given name.
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            ..Self::default()
        }
    }

    /// Appends one column.
    pub fn column(mut self, name: impl Into<String>, ty: ColumnType) -> Self {
        self.columns.push(ColumnDef {
            name: name.into(),
            ty,
        });
        self
    }

    /// Appends several columns.
    pub fn columns<I, N>(mut self, columns: I) -> Self
    where
        I: IntoIterator<Item = (N, ColumnType)>,
        N: Into<String>,
    {
        for (n, t) in columns {
            self.columns.push(ColumnDef {
                name: n.into(),
                ty: t,
            });
        }
        self
    }

    /// Declares the primary key. Calling this more than once is an error
    /// reported by [`build`](Self::build).
    pub fn primary_key<I, N>(mut self, cols: I) -> Self
    where
        I: IntoIterator<Item = N>,
        N: Into<String>,
    {
        self.primary_key_calls += 1;
        self.primary_key = cols.into_iter().map(Into::into).collect();
        self
    }

    /// Adds a cluster key.
    pub fn cluster_key(mut self, key: ClusterKey) -> Self {
        self.cluster_keys.push(key);
        self
    }

    /// Sets (or replaces) the bitmap-indexed columns.
    pub fn bitmap_columns<I, N>(mut self, cols: I) -> Self
    where
        I: IntoIterator<Item = N>,
        N: Into<String>,
    {
        self.bitmap_columns = cols.into_iter().map(Into::into).collect();
        self
    }

    /// Validates and builds the schema.
    pub fn build(self) -> Result<TableSchema, SchemaError> {
        if self.primary_key_calls > 1 {
            return Err(SchemaError::MultiplePrimaryKeys);
        }
        let (primary_key_columns, bitmap_column_indices) = validate_parts(
            &self.columns,
            &self.primary_key,
            &self.cluster_keys,
            &self.bitmap_columns,
        )?;
        Ok(TableSchema {
            name: self.name,
            columns: self.columns,
            primary_key: self.primary_key,
            primary_key_columns,
            cluster_keys: self.cluster_keys,
            bitmap_columns: self.bitmap_columns,
            bitmap_column_indices,
        })
    }
}

fn validate_parts(
    columns: &[ColumnDef],
    primary_key: &[String],
    cluster_keys: &[ClusterKey],
    bitmap_columns: &[String],
) -> Result<(Vec<usize>, Vec<usize>), SchemaError> {
    if columns.is_empty() {
        return Err(SchemaError::NoColumns);
    }
    let mut seen = std::collections::HashSet::new();
    for c in columns {
        if c.name.is_empty() {
            return Err(SchemaError::EmptyColumnName);
        }
        if !seen.insert(c.name.as_str()) {
            return Err(SchemaError::DuplicateColumnName(c.name.clone()));
        }
    }
    let idx = |name: &str, context: &str| -> Result<usize, SchemaError> {
        columns
            .iter()
            .position(|c| c.name == name)
            .ok_or_else(|| SchemaError::UnknownColumn {
                column: name.to_string(),
                context: context.to_string(),
            })
    };

    if primary_key.is_empty() {
        return Err(SchemaError::EmptyPrimaryKey);
    }
    let mut pk_seen = std::collections::HashSet::new();
    let mut primary_key_columns = Vec::with_capacity(primary_key.len());
    for name in primary_key {
        if !pk_seen.insert(name.as_str()) {
            return Err(SchemaError::DuplicateKeyColumn {
                column: name.clone(),
                context: "primary key".to_string(),
            });
        }
        primary_key_columns.push(idx(name, "primary key")?);
    }

    let mut declared = std::collections::HashSet::new();
    for (i, key) in cluster_keys.iter().enumerate() {
        if key.hash_columns.is_empty() && key.cluster_columns.is_empty() {
            return Err(SchemaError::EmptyClusterKey);
        }
        let context = format!("cluster key {i}");
        let mut key_seen = std::collections::HashSet::new();
        for name in key.hash_columns.iter().chain(key.cluster_columns.iter()) {
            if !key_seen.insert(name.as_str()) {
                return Err(SchemaError::DuplicateKeyColumn {
                    column: name.clone(),
                    context: context.clone(),
                });
            }
            idx(name, &context)?;
        }
        if !declared.insert((&key.hash_columns, &key.cluster_columns, key.reversed)) {
            return Err(SchemaError::DuplicateClusterKey);
        }
    }

    let mut bitmap_seen = std::collections::HashSet::new();
    let mut bitmap_column_indices = Vec::with_capacity(bitmap_columns.len());
    for name in bitmap_columns {
        if !bitmap_seen.insert(name.as_str()) {
            return Err(SchemaError::DuplicateBitmapColumn(name.clone()));
        }
        bitmap_column_indices.push(idx(name, "bitmap columns")?);
    }
    Ok((primary_key_columns, bitmap_column_indices))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn base_columns() -> Vec<(&'static str, ColumnType)> {
        vec![
            ("id", ColumnType::U64),
            ("campaign_id", ColumnType::U32),
            ("status", ColumnType::U32),
            ("region", ColumnType::U32),
            ("bid", ColumnType::U64),
            ("tag", ColumnType::Tag32),
            ("score", ColumnType::F64),
        ]
    }

    #[test]
    fn builder_builds_valid_schema() {
        let mut b = TableSchemaBuilder::new("items");
        for (n, t) in base_columns() {
            b = b.column(n, t);
        }
        let schema = b
            .primary_key(["id"])
            .cluster_key(ClusterKey::new(["campaign_id"], ["bid"], false))
            .bitmap_columns(["status", "region", "tag"])
            .build()
            .expect("valid schema");
        assert_eq!(schema.name(), "items");
        assert_eq!(schema.columns().len(), 7);
        assert_eq!(schema.column_type("bid"), Some(ColumnType::U64));
        assert_eq!(schema.column_index("bid"), Some(4));
        assert_eq!(schema.column_index("nope"), None);
        assert_eq!(schema.primary_key(), &["id".to_string()]);
        assert_eq!(schema.cluster_keys().len(), 1);
        assert_eq!(schema.cluster_keys()[0].hash_columns, vec!["campaign_id"]);
        assert_eq!(schema.cluster_keys()[0].cluster_columns, vec!["bid"]);
        assert!(!schema.cluster_keys()[0].reversed);
        assert_eq!(schema.bitmap_columns(), &[2usize, 3, 5]);
    }

    #[test]
    fn composite_primary_key_and_multiple_cluster_keys() {
        let schema = TableSchemaBuilder::new("t")
            .columns([
                ("a", ColumnType::U32),
                ("b", ColumnType::I64),
                ("c", ColumnType::Tag32),
            ])
            .primary_key(["a", "b"])
            .cluster_key(ClusterKey::new(["a"], ["b", "c"], true))
            .cluster_key(ClusterKey::new(Vec::<&str>::new(), ["c"], false))
            .bitmap_columns(["c"])
            .build()
            .unwrap();
        assert_eq!(schema.primary_key_columns(), &[0, 1]);
        assert!(schema.cluster_keys()[0].reversed);
    }

    #[test]
    fn rejects_empty_column_name() {
        let err = TableSchemaBuilder::new("t")
            .column("", ColumnType::U32)
            .primary_key(["a"])
            .build()
            .unwrap_err();
        assert!(matches!(err, SchemaError::EmptyColumnName));
    }

    #[test]
    fn rejects_duplicate_column_name() {
        let err = TableSchemaBuilder::new("t")
            .column("a", ColumnType::U32)
            .column("a", ColumnType::U64)
            .primary_key(["a"])
            .build()
            .unwrap_err();
        assert!(matches!(err, SchemaError::DuplicateColumnName(ref n) if n == "a"));
    }

    #[test]
    fn rejects_no_columns() {
        let err = TableSchemaBuilder::new("t")
            .primary_key(["a"])
            .build()
            .unwrap_err();
        assert!(matches!(err, SchemaError::NoColumns));
    }

    #[test]
    fn rejects_missing_primary_key() {
        let err = TableSchemaBuilder::new("t")
            .column("a", ColumnType::U32)
            .build()
            .unwrap_err();
        assert!(matches!(err, SchemaError::EmptyPrimaryKey));
    }

    #[test]
    fn rejects_primary_key_declared_twice() {
        let err = TableSchemaBuilder::new("t")
            .column("a", ColumnType::U32)
            .primary_key(["a"])
            .primary_key(["a"])
            .build()
            .unwrap_err();
        assert!(matches!(err, SchemaError::MultiplePrimaryKeys));
    }

    #[test]
    fn rejects_unknown_column_in_primary_key() {
        let err = TableSchemaBuilder::new("t")
            .column("a", ColumnType::U32)
            .primary_key(["missing"])
            .build()
            .unwrap_err();
        assert!(
            matches!(err, SchemaError::UnknownColumn { ref column, ref context }
            if column == "missing" && context == "primary key")
        );
    }

    #[test]
    fn rejects_duplicate_column_in_primary_key() {
        let err = TableSchemaBuilder::new("t")
            .column("a", ColumnType::U32)
            .primary_key(["a", "a"])
            .build()
            .unwrap_err();
        assert!(
            matches!(err, SchemaError::DuplicateKeyColumn { ref column, ref context }
            if column == "a" && context == "primary key")
        );
    }

    #[test]
    fn rejects_unknown_cluster_column() {
        let err = TableSchemaBuilder::new("t")
            .column("a", ColumnType::U32)
            .primary_key(["a"])
            .cluster_key(ClusterKey::new(["nope"], Vec::<&str>::new(), false))
            .build()
            .unwrap_err();
        assert!(
            matches!(err, SchemaError::UnknownColumn { ref column, ref context }
            if column == "nope" && context.starts_with("cluster key"))
        );
    }

    #[test]
    fn rejects_empty_cluster_key() {
        let err = TableSchemaBuilder::new("t")
            .column("a", ColumnType::U32)
            .primary_key(["a"])
            .cluster_key(ClusterKey::new(
                Vec::<&str>::new(),
                Vec::<&str>::new(),
                false,
            ))
            .build()
            .unwrap_err();
        assert!(matches!(err, SchemaError::EmptyClusterKey));
    }

    #[test]
    fn rejects_duplicate_cluster_key_declaration() {
        let err = TableSchemaBuilder::new("t")
            .column("a", ColumnType::U32)
            .column("b", ColumnType::U32)
            .primary_key(["a"])
            .cluster_key(ClusterKey::new(["a"], ["b"], false))
            .cluster_key(ClusterKey::new(["a"], ["b"], false))
            .build()
            .unwrap_err();
        assert!(matches!(err, SchemaError::DuplicateClusterKey));
    }

    #[test]
    fn rejects_duplicate_cluster_column_within_key() {
        let err = TableSchemaBuilder::new("t")
            .column("a", ColumnType::U32)
            .column("b", ColumnType::U32)
            .primary_key(["a"])
            .cluster_key(ClusterKey::new(["b"], ["b"], false))
            .build()
            .unwrap_err();
        assert!(
            matches!(err, SchemaError::DuplicateKeyColumn { ref context, .. }
            if context.starts_with("cluster key"))
        );
    }

    #[test]
    fn rejects_unknown_and_duplicate_bitmap_column() {
        let err = TableSchemaBuilder::new("t")
            .column("a", ColumnType::U32)
            .primary_key(["a"])
            .bitmap_columns(["x"])
            .build()
            .unwrap_err();
        assert!(
            matches!(err, SchemaError::UnknownColumn { ref column, ref context }
            if column == "x" && context == "bitmap columns")
        );

        let err = TableSchemaBuilder::new("t")
            .column("a", ColumnType::U32)
            .primary_key(["a"])
            .bitmap_columns(["a", "a"])
            .build()
            .unwrap_err();
        assert!(matches!(err, SchemaError::DuplicateBitmapColumn(ref c) if c == "a"));
    }

    #[test]
    fn all_types_allowed_as_key_including_f64() {
        let schema = TableSchemaBuilder::new("t")
            .column("f", ColumnType::F64)
            .primary_key(["f"])
            .build()
            .unwrap();
        assert_eq!(schema.primary_key_columns(), &[0]);
    }

    #[test]
    fn json_round_trip() {
        let schema = TableSchemaBuilder::new("items")
            .columns(base_columns())
            .primary_key(["id"])
            .cluster_key(ClusterKey::new(["campaign_id"], ["bid"], false))
            .bitmap_columns(["status", "region", "tag"])
            .build()
            .unwrap();
        let json = serde_json::to_string(&schema).unwrap();
        let parsed: TableSchema = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed, schema);
        assert_eq!(
            serde_json::to_value(&schema).unwrap(),
            serde_json::json!({
                "name": "items",
                "columns": [
                    {"name": "id", "type": "u64"},
                    {"name": "campaign_id", "type": "u32"},
                    {"name": "status", "type": "u32"},
                    {"name": "region", "type": "u32"},
                    {"name": "bid", "type": "u64"},
                    {"name": "tag", "type": "tag32"},
                    {"name": "score", "type": "f64"}
                ],
                "primary_key": ["id"],
                "cluster_keys": [
                    {"hash_columns": ["campaign_id"], "cluster_columns": ["bid"], "reversed": false}
                ],
                "bitmap_columns": ["status", "region", "tag"]
            })
        );
    }

    #[test]
    fn json_accepts_string_primary_key_and_missing_optional_fields() {
        let json = r#"{
            "name": "t",
            "columns": [{"name": "id", "type": "U32"}, {"name": "x", "type": "i64"}],
            "primary_key": "id"
        }"#;
        let schema: TableSchema = serde_json::from_str(json).unwrap();
        assert_eq!(schema.primary_key(), &["id"]);
        assert!(schema.cluster_keys().is_empty());
        assert!(schema.bitmap_columns().is_empty());
    }

    #[test]
    fn json_deserialization_validates_schema() {
        let bad = r#"{
            "name": "t",
            "columns": [{"name": "id", "type": "u32"}],
            "primary_key": []
        }"#;
        let err = serde_json::from_str::<TableSchema>(bad).unwrap_err();
        assert!(err.to_string().contains("primary key"), "{err}");

        let bad_type = r#"{
            "name": "t",
            "columns": [{"name": "id", "type": "str"}],
            "primary_key": ["id"]
        }"#;
        assert!(serde_json::from_str::<TableSchema>(bad_type).is_err());
    }

    #[test]
    fn validation_surfaces_each_error_description() {
        let errs = [
            SchemaError::EmptyColumnName,
            SchemaError::DuplicateColumnName("a".into()),
            SchemaError::UnknownColumn {
                column: "x".into(),
                context: "primary key".into(),
            },
            SchemaError::EmptyPrimaryKey,
            SchemaError::MultiplePrimaryKeys,
            SchemaError::NoColumns,
            SchemaError::EmptyClusterKey,
            SchemaError::DuplicateClusterKey,
            SchemaError::DuplicateKeyColumn {
                column: "a".into(),
                context: "primary key".into(),
            },
            SchemaError::DuplicateBitmapColumn("a".into()),
        ];
        for e in errs {
            assert!(!e.to_string().is_empty());
        }
    }
}
