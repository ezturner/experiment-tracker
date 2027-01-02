//! Query engine DAL (`SqlEngine`) decoupling `trk-server`, `trk-cli`, and `trk-mcp` from concrete
//! SQL implementations.

#[cfg(feature = "clickhouse")]
use crate::clickhouse_engine::{ClickHouseSqlEngine, HybridSqlEngine};
#[cfg(feature = "duckdb-worker")]
use crate::duckdb_engine::DuckDbSqlEngine;
use crate::{Answer, Limits, Sql};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
#[cfg(feature = "duckdb-worker")]
use std::path::PathBuf;
use std::sync::Arc;
use trk_core::{Result, api::SqlRequest};
#[cfg(feature = "clickhouse")]
use trk_store::ClickHouseConfig;
use trk_store::Store;

/// Declares which SQL capabilities a [`SqlEngine`] backend supports.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SqlCapabilities {
    pub raw_scalars: bool,
    pub cross_run: bool,
    pub traces: bool,
    pub exact_pinned_snapshot: bool,
}

/// Pluggable read-only SQL engine trait.
#[async_trait]
pub trait SqlEngine: Send + Sync {
    /// Short engine identifier (`"datafusion"`, etc.).
    fn name(&self) -> &'static str;
    fn capabilities(&self) -> SqlCapabilities;
    async fn query(&self, request: &SqlRequest) -> Result<Answer>;
    async fn ping(&self) -> Result<()> {
        Ok(())
    }
}

/// SQL engine backend selection.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[allow(clippy::large_enum_variant)]
pub enum SqlBackend {
    /// Embedded pure-Rust Apache DataFusion (default).
    #[default]
    DataFusion,
    /// Self-hosted OSS ClickHouse SQL engine.
    #[cfg(feature = "clickhouse")]
    ClickHouse(ClickHouseConfig),
    /// Hybrid router: embedded DataFusion for fast virtual tables + ClickHouse for `scalars`/`traces`/cross-run.
    #[cfg(feature = "clickhouse")]
    Hybrid(ClickHouseConfig),
    /// Sandboxed DuckDB CLI worker (`SET enable_external_access = false`, native `-jsonlines` stdout).
    #[cfg(feature = "duckdb-worker")]
    DuckDb { binary: Option<PathBuf> },
}

#[derive(Clone, Debug, Default)]
pub struct SqlConfig {
    pub backend: SqlBackend,
    pub limits: Limits,
}

/// Opens the configured [`SqlEngine`] over `store`.
pub fn open(store: Arc<Store>, cfg: SqlConfig) -> Result<Arc<dyn SqlEngine>> {
    match cfg.backend {
        SqlBackend::DataFusion => Ok(Arc::new(Sql::with_limits(store, cfg.limits))),
        #[cfg(feature = "clickhouse")]
        SqlBackend::ClickHouse(ch) => Ok(Arc::new(ClickHouseSqlEngine::new(store, ch, cfg.limits)?)),
        #[cfg(feature = "clickhouse")]
        SqlBackend::Hybrid(ch) => Ok(Arc::new(HybridSqlEngine::new(store, ch, cfg.limits)?)),
        #[cfg(feature = "duckdb-worker")]
        SqlBackend::DuckDb { binary } => Ok(Arc::new(DuckDbSqlEngine::new(store, binary, cfg.limits))),
    }
}
