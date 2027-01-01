//! memsieve-core: in-memory table engine for microsecond-level filtering,
//! lookup joins and incremental updates.
//!
//! See `docs/design.md` for the architecture and data model.

#![deny(unsafe_op_in_unsafe_fn)]

pub mod batch;
pub mod column;
pub mod gen;
pub mod index;
pub mod loader;
pub mod query;
pub mod schema;
pub mod store;
pub mod table;
pub mod value;

pub use schema::{ClusterKey, ColumnType, SchemaError, TableSchema, TableSchemaBuilder};

/// Engine version reported by FFI and `/metrics`.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");
