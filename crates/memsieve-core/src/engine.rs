//! Immutable snapshot catalog and single-writer engine.
//!
//! Concurrency model (docs/design.md §2):
//!
//! - A [`Catalog`] (aliased [`Snapshot`]) is an immutable point-in-time view
//!   of all tables plus the engine dictionary and a monotonic `generation`.
//! - Readers call [`Engine::snapshot`], which performs a lock-free
//!   `ArcSwap::load_full` (acquire ordering) and obtain an `Arc<Catalog>`.
//!   Queries run entirely against that pinned snapshot; no locks are taken on
//!   the read path.
//! - Writers are serialized by a single-writer gate (`Mutex<()>`). A writer
//!   builds a brand-new catalog privately (leaving the published one
//!   untouched) and publishes it with `ArcSwap::store` (release ordering).
//!   A reader therefore observes either the complete old catalog or the
//!   complete new catalog, never a partial state.
//! - In-flight readers keep obsolete catalogs alive through `Arc` reference
//!   counting. The engine tracks weak references to published catalogs so
//!   `live_snapshots`/`stale_snapshots` gauges and [`Engine::gc`] can report
//!   and prune retired snapshots; memory is reclaimed automatically when the
//!   last reader drops its `Arc`.

use crate::batch::{ApplyStats, WriteBatch};
use crate::loader::{load_ndjson_file as load_ndjson_from_path, LoadError, LoadStats};
use crate::query::{execute_request, QueryError, QueryRequest, QueryResult};
use crate::schema::TableSchema;
use crate::table::{Table, TableError};
use crate::value::Dictionary;
use arc_swap::ArcSwap;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, Weak};

/// Immutable snapshot of one table.
///
/// The wrapped [`Table`] is never mutated after construction: writers clone it
/// (cheaply, via copy-on-write storage added in issue #15) and publish a new
/// table snapshot instead.
#[derive(Debug, Clone)]
pub struct TableSnapshot {
    table: Table,
}

impl TableSnapshot {
    /// Creates an immutable snapshot owning `table`.
    pub fn new(table: Table) -> Self {
        Self { table }
    }

    /// Borrows the underlying immutable table.
    pub fn table(&self) -> &Table {
        &self.table
    }

    /// Schema of the table.
    pub fn schema(&self) -> &TableSchema {
        self.table.schema()
    }

    /// Number of live rows.
    pub fn live_count(&self) -> usize {
        self.table.live_count()
    }

    /// Logical heap footprint in bytes.
    pub fn memory_usage(&self) -> usize {
        self.table.memory_usage()
    }

    /// Heap bytes exclusively owned by this table snapshot (as opposed to
    /// chunks/index shards shared copy-on-write with other snapshots).
    pub fn unique_memory_usage(&self) -> usize {
        self.table.unique_memory_usage()
    }
}

impl AsRef<Table> for TableSnapshot {
    fn as_ref(&self) -> &Table {
        &self.table
    }
}

impl std::ops::Deref for TableSnapshot {
    type Target = Table;

    fn deref(&self) -> &Table {
        &self.table
    }
}

/// Immutable catalog of tables plus the shared `Tag32` dictionary.
///
/// `Snapshot` is an alias for this type.
#[derive(Debug, Clone)]
pub struct Catalog {
    generation: u64,
    tables: BTreeMap<String, Arc<TableSnapshot>>,
    dictionary: Arc<Dictionary>,
}

/// Alias for [`Catalog`], matching the design document's naming.
pub type Snapshot = Catalog;

impl Default for Catalog {
    fn default() -> Self {
        Self::new()
    }
}

impl Catalog {
    /// Empty catalog at generation 0.
    pub fn new() -> Self {
        Self {
            generation: 0,
            tables: BTreeMap::new(),
            dictionary: Arc::new(Dictionary::new()),
        }
    }

    /// Builds a catalog from already-validated parts (used by snapshot load).
    pub(crate) fn from_parts(
        generation: u64,
        tables: BTreeMap<String, Arc<TableSnapshot>>,
        dictionary: Arc<Dictionary>,
    ) -> Self {
        Self {
            generation,
            tables,
            dictionary,
        }
    }

    /// Monotonic catalog generation. Every published mutation increments it
    /// by exactly one.
    pub fn generation(&self) -> u64 {
        self.generation
    }

    /// Table snapshot by name.
    pub fn table(&self, name: &str) -> Option<&Arc<TableSnapshot>> {
        self.tables.get(name)
    }

    /// All tables keyed by name.
    pub fn tables(&self) -> &BTreeMap<String, Arc<TableSnapshot>> {
        &self.tables
    }

    /// Table names in sorted order.
    pub fn table_names(&self) -> impl Iterator<Item = &str> + '_ {
        self.tables.keys().map(String::as_str)
    }

    /// Number of tables in the catalog.
    pub fn len(&self) -> usize {
        self.tables.len()
    }

    /// True when the catalog has no tables.
    pub fn is_empty(&self) -> bool {
        self.tables.is_empty()
    }

    /// Shared append-only `Tag32` dictionary snapshot.
    pub fn dictionary(&self) -> &Dictionary {
        &self.dictionary
    }

    /// Logical and unique heap footprint computed in one pass over tables.
    pub(crate) fn memory_usage_pair(&self) -> (usize, usize) {
        let meta = std::mem::size_of::<Self>();
        let (mut logical, mut unique) = (meta, meta);
        for t in self.tables.values() {
            let (l, u) = t.table().memory_usage_pair();
            logical += l;
            unique += u;
        }
        (logical, unique)
    }

    /// Logical heap footprint of all tables plus catalog metadata.
    pub fn memory_usage(&self) -> usize {
        self.memory_usage_pair().0
    }

    /// Heap bytes exclusively owned by this catalog's tables.
    pub fn unique_memory_usage(&self) -> usize {
        self.memory_usage_pair().1
    }

    /// Executes a typed query against this pinned snapshot.
    ///
    /// The local and optional join-remote tables are resolved from the same
    /// catalog generation.
    pub fn query(&self, req: &QueryRequest) -> Result<QueryResult, QueryError> {
        let local = self
            .table(&req.table)
            .ok_or_else(|| QueryError::UnknownTable(req.table.clone()))?
            .table();
        let remote = match &req.join {
            Some(join) => Some(
                self.table(&join.table)
                    .ok_or_else(|| QueryError::UnknownTable(join.table.clone()))?
                    .table(),
            ),
            None => None,
        };
        execute_request(local, remote, self.dictionary(), req)
    }

    /// Parses a JSON query request and executes it against this snapshot.
    pub fn query_json(&self, req_json: &str) -> Result<String, QueryError> {
        let req: QueryRequest = serde_json::from_str(req_json)
            .map_err(|e| QueryError::InvalidQuery(format!("invalid JSON request: {e}")))?;
        let result = self.query(&req)?;
        crate::query::exec::serialize_result(&result)
    }

    fn bump(mut self) -> Self {
        self.generation += 1;
        self
    }
}

/// Errors returned by [`Engine`] operations.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum EngineError {
    /// A table with this name already exists.
    #[error("table '{0}' already exists")]
    TableExists(String),
    /// No table with this name exists in the current snapshot.
    #[error("table '{0}' not found")]
    TableNotFound(String),
    /// Table-level operation error.
    #[error(transparent)]
    Table(#[from] TableError),
    /// Query resolution or execution error.
    #[error(transparent)]
    Query(#[from] QueryError),
}

/// Errors returned by [`Engine::load_ndjson_file`].
#[derive(Debug, thiserror::Error)]
pub enum LoadEngineError {
    /// No table with this name exists in the current snapshot.
    #[error("table '{0}' not found")]
    TableNotFound(String),
    /// Underlying NDJSON loading error.
    #[error(transparent)]
    Load(#[from] LoadError),
}

/// Engine statistics snapshot safe to expose to the FFI/Go metrics layer.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EngineStats {
    /// Current catalog generation.
    pub generation: u64,
    /// Number of tables.
    pub tables: usize,
    /// Table names in sorted order.
    pub table_names: Vec<String>,
    /// Live row count per table.
    pub table_live_rows: BTreeMap<String, usize>,
    /// Logical heap footprint of all tables plus metadata.
    pub memory_usage: usize,
    /// Portion of `memory_usage` exclusively owned by the current snapshot.
    pub unique_memory_usage: usize,
    /// Portion of `memory_usage` shared with older snapshots.
    pub shared_memory_usage: usize,
    /// Published catalogs still alive (current snapshot + snapshots pinned by
    /// in-flight readers).
    pub live_snapshots: usize,
    /// Retired catalogs still pinned by readers (`live_snapshots - 1`).
    pub stale_snapshots: usize,
    /// Number of successfully published batches.
    pub applied_batches: u64,
}

/// Result of [`Engine::gc`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct GcStats {
    /// Number of dead weak references pruned from the snapshot registry.
    pub pruned: usize,
    /// Published catalogs still alive after collection.
    pub live_snapshots: usize,
}

/// Concurrent in-memory table engine.
pub struct Engine {
    catalog: ArcSwap<Catalog>,
    /// Serializes writers; never taken on the read path.
    writer: Mutex<()>,
    /// Weak references to every published catalog (for live/stale gauges).
    published: Mutex<Vec<Weak<Catalog>>>,
    applied_batches: AtomicU64,
}

impl Default for Engine {
    fn default() -> Self {
        Self::new()
    }
}

impl Engine {
    /// Creates an empty engine at generation 0.
    pub fn new() -> Self {
        Self::from_catalog(Arc::new(Catalog::new()))
    }

    /// Wraps an already-constructed catalog as the initial published snapshot
    /// of a fresh engine (used by binary snapshot load). `applied_batches`
    /// starts at zero because no batches were applied to this process.
    pub(crate) fn from_catalog(catalog: Arc<Catalog>) -> Self {
        let registry = vec![Arc::downgrade(&catalog)];
        Self {
            catalog: ArcSwap::new(catalog),
            writer: Mutex::new(()),
            published: Mutex::new(registry),
            applied_batches: AtomicU64::new(0),
        }
    }

    fn lock_writer(&self) -> MutexGuard<'_, ()> {
        self.writer.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn publish(&self, catalog: Arc<Catalog>) {
        // Release-store: all catalog construction happens-before any reader
        // that observes the new pointer via acquire-load in `snapshot()`.
        self.catalog.store(Arc::clone(&catalog));
        let mut registry = self.published.lock().unwrap_or_else(|e| e.into_inner());
        registry.retain(|w| w.strong_count() > 0);
        registry.push(Arc::downgrade(&catalog));
    }

    /// Loads the current immutable catalog snapshot.
    ///
    /// Lock-free; acquire-load pairs with the writer's release-store. This is
    /// the only operation on the read path.
    pub fn snapshot(&self) -> Arc<Catalog> {
        self.catalog.load_full()
    }

    /// Current shared dictionary snapshot.
    pub fn dictionary(&self) -> Arc<Dictionary> {
        Arc::new(self.snapshot().dictionary().clone())
    }

    /// Creates an empty table and publishes a new catalog generation.
    pub fn create_table(&self, schema: TableSchema) -> Result<u64, EngineError> {
        let _guard = self.lock_writer();
        let current = self.catalog.load_full();
        let name = schema.name().to_string();
        if current.tables.contains_key(&name) {
            return Err(EngineError::TableExists(name));
        }
        let mut next = (*current).clone().bump();
        next.tables
            .insert(name, Arc::new(TableSnapshot::new(Table::new(schema))));
        let next = Arc::new(next);
        let generation = next.generation;
        self.publish(next);
        Ok(generation)
    }

    /// Installs or replaces a table from a fully built [`Table`], publishing
    /// a new catalog generation atomically.
    ///
    /// Useful for bulk loads and tests; existing snapshot readers keep seeing
    /// their old catalog.
    pub fn replace_table(&self, table: Table) -> Result<u64, EngineError> {
        let _guard = self.lock_writer();
        let current = self.catalog.load_full();
        let name = table.schema().name().to_string();
        let mut next = (*current).clone().bump();
        next.tables
            .insert(name, Arc::new(TableSnapshot::new(table)));
        let next = Arc::new(next);
        let generation = next.generation;
        self.publish(next);
        Ok(generation)
    }

    /// Drops a table and publishes a new catalog generation.
    pub fn drop_table(&self, name: &str) -> Result<u64, EngineError> {
        let _guard = self.lock_writer();
        let current = self.catalog.load_full();
        if !current.tables.contains_key(name) {
            return Err(EngineError::TableNotFound(name.to_string()));
        }
        let mut next = (*current).clone().bump();
        next.tables.remove(name);
        let next = Arc::new(next);
        let generation = next.generation;
        self.publish(next);
        Ok(generation)
    }

    /// Executes a typed query against the current snapshot.
    pub fn query(&self, req: &QueryRequest) -> Result<QueryResult, EngineError> {
        let snapshot = self.snapshot();
        snapshot.query(req).map_err(EngineError::Query)
    }

    /// Parses and executes a JSON query request against the current snapshot.
    pub fn query_json(&self, req_json: &str) -> Result<String, EngineError> {
        let snapshot = self.snapshot();
        snapshot.query_json(req_json).map_err(EngineError::Query)
    }

    /// Applies a write batch atomically and publishes a new snapshot.
    ///
    /// On error the currently published snapshot and generation are left
    /// untouched. Success always increments the generation by one.
    pub fn apply_batch(&self, table: &str, batch: WriteBatch) -> Result<ApplyStats, EngineError> {
        let _guard = self.lock_writer();
        let current = self.catalog.load_full();
        let snapshot = current
            .tables
            .get(table)
            .ok_or_else(|| EngineError::TableNotFound(table.to_string()))?;
        let (next_table, stats) = snapshot.table().apply_batch_cow(&batch)?;
        let mut next = (*current).clone().bump();
        next.tables
            .insert(table.to_string(), Arc::new(TableSnapshot::new(next_table)));
        let next = Arc::new(next);
        self.publish(next);
        self.applied_batches.fetch_add(1, Ordering::Release);
        Ok(stats)
    }

    /// Loads NDJSON rows from `path` into an existing table and publishes a
    /// new catalog generation containing both the updated table and the
    /// extended `Tag32` dictionary.
    ///
    /// The load runs on private copies of the table and dictionary; on any
    /// error (missing table, I/O failure, malformed line, duplicate key) the
    /// published catalog, its dictionary and `generation` are unchanged
    /// (all-or-nothing, unlike the streaming low-level loader). On success
    /// both the table and the dictionary are published atomically at
    /// `generation + 1`.
    pub fn load_ndjson_file(
        &self,
        table: &str,
        path: impl AsRef<Path>,
    ) -> Result<LoadStats, LoadEngineError> {
        let _guard = self.lock_writer();
        let current = self.catalog.load_full();
        let snapshot = current
            .tables
            .get(table)
            .ok_or_else(|| LoadEngineError::TableNotFound(table.to_string()))?;
        let mut next_table = snapshot.table().clone();
        let mut dict = current.dictionary().clone();
        let stats = load_ndjson_from_path(&mut next_table, &mut dict, path)?;
        let mut next = (*current).clone().bump();
        next.tables
            .insert(table.to_string(), Arc::new(TableSnapshot::new(next_table)));
        next.dictionary = Arc::new(dict);
        let next = Arc::new(next);
        self.publish(next);
        Ok(stats)
    }

    /// Number of published catalogs currently alive (including the current
    /// one).
    pub fn live_snapshots(&self) -> usize {
        let registry = self.published.lock().unwrap_or_else(|e| e.into_inner());
        registry.iter().filter(|w| w.strong_count() > 0).count()
    }

    /// Number of retired catalogs still pinned by readers. Always
    /// `live_snapshots().saturating_sub(1)` for a running engine.
    pub fn stale_snapshots(&self) -> usize {
        self.live_snapshots().saturating_sub(1)
    }

    /// Prunes dead weak entries from the snapshot registry.
    ///
    /// Memory for obsolete snapshots is freed automatically when their last
    /// reader drops the `Arc`; `gc` only reclaims registry bookkeeping.
    pub fn gc(&self) -> GcStats {
        let mut registry = self.published.lock().unwrap_or_else(|e| e.into_inner());
        let before = registry.len();
        registry.retain(|w| w.strong_count() > 0);
        GcStats {
            pruned: before - registry.len(),
            live_snapshots: registry.len(),
        }
    }

    /// Current engine statistics.
    pub fn stats(&self) -> EngineStats {
        let snapshot = self.snapshot();
        let live_snapshots = self.live_snapshots();
        let (memory_usage, unique_memory_usage) = snapshot.memory_usage_pair();
        EngineStats {
            generation: snapshot.generation(),
            tables: snapshot.len(),
            table_names: snapshot.table_names().map(str::to_string).collect(),
            table_live_rows: snapshot
                .tables
                .iter()
                .map(|(name, table)| (name.clone(), table.live_count()))
                .collect(),
            memory_usage,
            unique_memory_usage,
            shared_memory_usage: memory_usage.saturating_sub(unique_memory_usage),
            live_snapshots,
            stale_snapshots: live_snapshots.saturating_sub(1),
            applied_batches: self.applied_batches.load(Ordering::Acquire),
        }
    }

    /// Serializes [`Engine::stats`] as JSON.
    pub fn stats_json(&self) -> Result<String, EngineError> {
        serde_json::to_string(&self.stats())
            .map_err(|e| EngineError::Query(QueryError::InvalidQuery(e.to_string())))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_catalog_accessors() {
        let c = Catalog::new();
        assert_eq!(c.generation(), 0);
        assert!(c.is_empty());
        assert_eq!(c.len(), 0);
        assert!(c.table("x").is_none());
        assert_eq!(c.table_names().count(), 0);
        assert!(c.dictionary().is_empty());
        assert!(c.memory_usage() > 0);
        assert_eq!(c.unique_memory_usage(), c.memory_usage());
    }

    #[test]
    fn snapshot_alias_is_catalog() {
        let s: Snapshot = Catalog::new();
        assert_eq!(s.generation(), 0);
    }

    #[test]
    fn stats_reflect_batches_and_snapshot_sharing() {
        use crate::batch::WriteBatch;
        use crate::gen::items_schema;
        use crate::value::Value;

        fn row(id: u64) -> Vec<Value> {
            vec![
                Value::U64(id),
                Value::U32((id % 10) as u32),
                Value::U32((id % 4) as u32),
                Value::U32((id % 100) as u32),
                Value::U64(id * 17),
                Value::Tag32((id % 64) as u32),
                Value::F64(id as f64 / 10.0),
            ]
        }
        let engine = Engine::new();
        engine.create_table(items_schema()).unwrap();
        let empty = engine.stats();
        assert_eq!(empty.table_live_rows["items"], 0);
        assert!(empty.memory_usage > 0);
        assert_eq!(empty.shared_memory_usage, 0);
        assert_eq!(empty.unique_memory_usage, empty.memory_usage);

        let mut batch = WriteBatch::new();
        for id in 0..100u64 {
            batch.push_upsert(row(id));
        }
        engine.apply_batch("items", batch).unwrap();
        let st = engine.stats();
        assert_eq!(st.generation, 2);
        assert_eq!(st.applied_batches, 1);
        assert_eq!(st.table_live_rows["items"], 100);
        assert!(st.memory_usage > empty.memory_usage);
        assert_eq!(st.shared_memory_usage, 0);
        assert_eq!(st.unique_memory_usage, st.memory_usage);

        // Pin the current snapshot while applying a mixed upsert/delete batch.
        let pinned = engine.snapshot();
        let mut batch = WriteBatch::new();
        for id in 90..93u64 {
            batch.push_upsert(row(id));
        }
        for id in 0..2u64 {
            batch.push_delete(vec![Value::U64(id)]);
        }
        let applied = engine.apply_batch("items", batch).unwrap();
        assert_eq!(applied.inserted, 0);
        assert_eq!(applied.updated, 3);
        assert_eq!(applied.deleted, 2);
        let shared = engine.stats();
        assert_eq!(shared.table_live_rows["items"], 98);
        assert_eq!(shared.live_snapshots, 2);
        assert_eq!(shared.stale_snapshots, 1);
        assert!(shared.shared_memory_usage > 0);
        assert!(shared.unique_memory_usage < shared.memory_usage);
        assert_eq!(
            shared.unique_memory_usage + shared.shared_memory_usage,
            shared.memory_usage
        );
        // Pinned snapshot still sees the previous row count.
        assert_eq!(pinned.table("items").unwrap().live_count(), 100);
        drop(pinned);
        engine.gc();
        let after = engine.stats();
        assert_eq!(after.live_snapshots, 1);
        assert_eq!(after.shared_memory_usage, 0);
        assert_eq!(after.unique_memory_usage, after.memory_usage);
        // Deleting everything leaves a valid, small table.
        let mut del = WriteBatch::new();
        for id in 0..100u64 {
            del.push_delete(vec![Value::U64(id)]);
        }
        engine.apply_batch("items", del).unwrap();
        let final_stats = engine.stats();
        assert_eq!(final_stats.table_live_rows["items"], 0);
        assert!(final_stats.memory_usage > 0);
    }

    #[test]
    fn engine_default_matches_new() {
        let e = Engine::default();
        assert_eq!(e.stats().generation, 0);
        assert_eq!(e.live_snapshots(), 1);
        assert_eq!(e.stale_snapshots(), 0);
        assert_eq!(e.gc().pruned, 0);
    }
}
