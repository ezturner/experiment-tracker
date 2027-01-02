//! `trk-store`: the only crate that knows which database, file format or log is in use.

// Reads take lists of ranges, and a list may well hold one.
#![allow(clippy::single_range_in_vec_init, clippy::type_complexity)]

pub mod cache_io;
pub mod catalog;
pub mod check;
#[cfg(feature = "clickhouse")]
pub mod clickhouse;
pub mod cluster;
pub mod config;
pub mod copy;
pub mod engine;
pub mod events;
mod health;
#[cfg(feature = "lance")]
pub mod lance_tables;
pub mod lineage;
pub mod log;
pub mod seed;
pub mod store;
pub mod summary;
pub(crate) mod tables;
#[doc(hidden)]
pub mod testing;
pub mod traits;
pub mod wire;

pub use cache_io::{CachedBlobStore, NvmeCacheConfig};
#[cfg(feature = "clickhouse")]
pub use clickhouse::{
    ClickHouseClient, ClickHouseConfig, ClickHouseConsistency, ClickHouseEngineKind, ClickHouseMetricStore,
    ClickHouseTableStore, ClickHouseTraceStore, MirroredMetricStore,
};
pub use config::{
    BackendConfig, BackendTags, BlobBackend, CatalogBackend, MetricBackend, Mode, StoreConfig, TableBackend,
    TraceBackend,
};
pub use copy::{CopyReport, copy_store};
pub use engine::EngineOptions;
pub use events::{EventBus, StoreEvent};
#[cfg(feature = "lance")]
pub use lance_tables::LanceTableStore;
pub use store::{Garbage, Resolved, Store};
pub use traits::*;

use trk_core::Error;

pub const DEFAULT_DATABASE_URL: &str = "postgres://trk:trk@localhost:5432/trk";

pub fn now_ms() -> i64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_millis() as i64)
}

pub(crate) use engine::blocking;

/// Logs the raw error and returns one that is safe to show a caller.
pub(crate) fn io_err<E: std::fmt::Display>(what: &'static str) -> impl Fn(E) -> Error {
    move |e| {
        tracing::error!("{what}: {e}");
        Error::Unavailable(format!("storage failed to {what}"))
    }
}
