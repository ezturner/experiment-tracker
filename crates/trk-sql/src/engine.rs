//! Query engine DAL (`SqlEngine`) decoupling `trk-server`, `trk-cli`, and `trk-mcp` from concrete
//! SQL implementations.

use crate::{Answer, Limits, Sql};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use trk_core::{Result, api::SqlRequest};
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
pub enum SqlBackend {
    /// Embedded pure-Rust Apache DataFusion (default).
    #[default]
    DataFusion,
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
    }
}
