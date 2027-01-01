//! memsieve-core: in-memory table engine for microsecond-level filtering,
//! lookup joins and incremental updates.
//!
//! See `docs/design.md` for the architecture and data model.

#![deny(unsafe_op_in_unsafe_fn)]

pub mod batch;
pub mod column;
pub mod engine;
pub mod fixtures;
pub mod gen;
pub mod index;
pub mod loader;
pub mod oracle;
pub mod query;
pub mod schema;
pub mod snapshot;
pub mod store;
pub mod table;
pub mod value;

pub use engine::{
    Catalog, Engine, EngineError, EngineStats, GcStats, LoadEngineError, Snapshot, TableSnapshot,
};
pub use schema::{ClusterKey, ColumnType, SchemaError, TableSchema, TableSchemaBuilder};
pub use snapshot::{SnapshotError, SnapshotInfo};

/// Engine version reported by FFI and `/metrics`.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

/// Number of proptest cases used by unit tests; overridable via
/// `MEMSIERVE_PROPTEST_CASES` or `PROPTEST_CASES` (default 128).
#[cfg(test)]
pub(crate) fn proptest_cases() -> u32 {
    std::env::var("MEMSIERVE_PROPTEST_CASES")
        .or_else(|_| std::env::var("PROPTEST_CASES"))
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(128)
}
