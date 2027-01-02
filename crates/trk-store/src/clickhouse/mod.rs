//! Self-hosted OSS ClickHouse storage backends (`MergeTree` / `ReplicatedMergeTree` + Keeper).
//!
//! All tables and query patterns are 100% open-source and self-hostable (optional OSS S3 cold
//! tier via ClickHouse `storage_policy` and optional `Distributed` overlays on sharded clusters).

pub mod client;
pub mod metrics;
pub mod mirror;
pub mod schema;
pub mod tables;
pub mod traces;

pub use client::{ClickHouseClient, ClickHouseConfig, ClickHouseConsistency, ClickHouseEngineKind};
pub use metrics::ClickHouseMetricStore;
pub use mirror::MirroredMetricStore;
pub use schema::ensure_schema;
pub use tables::ClickHouseTableStore;
pub use traces::ClickHouseTraceStore;
