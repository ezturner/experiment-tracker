//! Composable multi-backend configuration for `trk-store`.
//!
//! [`Mode`] provides four ergonomic presets (`file`, `sqlite`, `local`, `cluster`) that populate a
//! [`BackendConfig`]. Callers may override individual subsystems (`catalog`, `blobs`, `metrics`,
//! `traces`, `tables`) independently via CLI flags or environment variables.

#[cfg(feature = "clickhouse")]
use crate::clickhouse::ClickHouseConfig;
use crate::{
    cache_io::NvmeCacheConfig,
    cluster::{AzureConfig, GcsConfig, S3Config},
    engine::EngineOptions,
};
use serde::{Deserialize, Serialize};
use std::{path::PathBuf, time::Duration};

/// High-level storage preset.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Mode {
    /// In-memory catalog journalled to flat files; no external database needed.
    File,
    /// Embedded SQLite WAL catalog on local disk; single-node ACID with no external daemon.
    Sqlite,
    /// Catalog in PostgreSQL 17, segments on local disk.
    #[default]
    Local,
    /// Many nodes over PostgreSQL 17 and object storage (S3/GCS/Azure).
    Cluster,
}

impl Mode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::File => "file",
            Self::Sqlite => "sqlite",
            Self::Local => "local",
            Self::Cluster => "cluster",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "file" => Some(Self::File),
            "sqlite" => Some(Self::Sqlite),
            "local" => Some(Self::Local),
            "cluster" => Some(Self::Cluster),
            _ => None,
        }
    }
}

/// Catalog (`RunStoreV4`) backend selection.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CatalogBackend {
    /// Flat-file CRC32C JSON journal (`catalog/*.snap`, `*.log`).
    File,
    /// Embedded SQLite WAL file (`<data>/catalog.db` or explicit path).
    Sqlite { path: Option<PathBuf> },
    /// Single-node PostgreSQL 17 catalog.
    Postgres,
    /// Shared multi-node PostgreSQL 17 catalog (`trk_cluster` schema + lease fencing).
    PostgresCluster,
}

impl CatalogBackend {
    pub fn kind_str(&self) -> &'static str {
        match self {
            Self::File => "file",
            Self::Sqlite { .. } => "sqlite",
            Self::Postgres => "postgres",
            Self::PostgresCluster => "postgres_cluster",
        }
    }
}

/// Object/file (`BlobStore`) backend selection.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BlobBackend {
    Local,
    S3(S3Config),
    Gcs(GcsConfig),
    Azure(AzureConfig),
}

impl BlobBackend {
    pub fn kind_str(&self) -> &'static str {
        match self {
            Self::Local => "local",
            Self::S3(_) => "s3",
            Self::Gcs(_) => "gcs",
            Self::Azure(_) => "azure",
        }
    }
}

/// Metric history (`MetricStoreV4`) backend selection.
#[derive(Clone, Debug, PartialEq, Eq)]
#[allow(clippy::large_enum_variant)]
pub enum MetricBackend {
    /// Native WAL + metric-clustered Parquet (`BSS+Delta+Zstd1`) + `.trkp` dyadic pyramids.
    NativeParquet,
    /// Self-hosted OSS ClickHouse (`MergeTree` / `ReplicatedMergeTree` + Keeper) as primary store.
    #[cfg(feature = "clickhouse")]
    ClickHouse(ClickHouseConfig),
    /// Native Parquet primary with asynchronous ClickHouse analytical mirror.
    #[cfg(feature = "clickhouse")]
    ParquetMirroredToClickHouse(ClickHouseConfig),
}

impl MetricBackend {
    pub fn kind_str(&self) -> &'static str {
        match self {
            Self::NativeParquet => "parquet",
            #[cfg(feature = "clickhouse")]
            Self::ClickHouse(_) => "clickhouse",
            #[cfg(feature = "clickhouse")]
            Self::ParquetMirroredToClickHouse(_) => "parquet_clickhouse",
        }
    }
}

/// Profiler trace (`TraceStoreV4`) backend selection.
#[derive(Clone, Debug, PartialEq, Eq)]
#[allow(clippy::large_enum_variant)]
pub enum TraceBackend {
    Parquet,
    #[cfg(feature = "clickhouse")]
    ClickHouse(ClickHouseConfig),
}

impl TraceBackend {
    pub fn kind_str(&self) -> &'static str {
        match self {
            Self::Parquet => "parquet",
            #[cfg(feature = "clickhouse")]
            Self::ClickHouse(_) => "clickhouse",
        }
    }
}

/// Columnar auxiliary table / RL rollout (`TableStoreV4`) backend selection.
#[derive(Clone, Debug, PartialEq, Eq)]
#[allow(clippy::large_enum_variant)]
pub enum TableBackend {
    Parquet,
    #[cfg(feature = "clickhouse")]
    ClickHouse(ClickHouseConfig),
    #[cfg(feature = "lance")]
    Lance,
}

impl TableBackend {
    pub fn kind_str(&self) -> &'static str {
        match self {
            Self::Parquet => "parquet",
            #[cfg(feature = "clickhouse")]
            Self::ClickHouse(_) => "clickhouse",
            #[cfg(feature = "lance")]
            Self::Lance => "lance",
        }
    }
}

/// Serializable backend identity tags persisted in `store.json` to prevent mismatched reopens.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackendTags {
    #[serde(default)]
    pub catalog: String,
    #[serde(default)]
    pub blobs: String,
    #[serde(default)]
    pub metrics: String,
    #[serde(default)]
    pub traces: String,
    #[serde(default)]
    pub tables: String,
}

/// Independent per-subsystem backend configuration.
#[derive(Clone, Debug)]
pub struct BackendConfig {
    pub catalog: CatalogBackend,
    pub blobs: BlobBackend,
    pub metrics: MetricBackend,
    pub traces: TraceBackend,
    pub tables: TableBackend,
    /// Optional persistent local disk (NVMe) block cache wrapping remote `BlobStore`s.
    pub nvme_cache: Option<NvmeCacheConfig>,
    /// Snapshot of `s3` captured at construction so `StoreConfig::resolved_blobs` detects
    /// legacy caller mutations to `cfg.s3` without re-reading environment variables.
    pub(crate) initial_s3: S3Config,
}

impl BackendConfig {
    pub fn for_mode(mode: Mode, s3: S3Config) -> Self {
        let catalog = match mode {
            Mode::File => CatalogBackend::File,
            Mode::Sqlite => CatalogBackend::Sqlite { path: None },
            Mode::Local => CatalogBackend::Postgres,
            Mode::Cluster => CatalogBackend::PostgresCluster,
        };
        let blobs = match mode {
            Mode::Cluster => BlobBackend::S3(s3.clone()),
            Mode::File | Mode::Sqlite | Mode::Local => BlobBackend::Local,
        };
        Self {
            catalog,
            blobs,
            metrics: MetricBackend::NativeParquet,
            traces: TraceBackend::Parquet,
            tables: TableBackend::Parquet,
            nvme_cache: None,
            initial_s3: s3,
        }
    }

    pub fn tags(&self) -> BackendTags {
        BackendTags {
            catalog: self.catalog.kind_str().into(),
            blobs: self.blobs.kind_str().into(),
            metrics: self.metrics.kind_str().into(),
            traces: self.traces.kind_str().into(),
            tables: self.tables.kind_str().into(),
        }
    }
}

/// Full configuration for opening a [`Store`](crate::Store).
#[derive(Clone, Debug)]
pub struct StoreConfig {
    pub mode: Mode,
    pub data: PathBuf,
    pub database_url: String,
    /// Postgres schema to live in; tests give each store its own.
    pub database_schema: Option<String>,
    pub engine: EngineOptions,
    /// Bucket of a cluster; kept for backwards compatibility and synced with `backends.blobs`.
    pub s3: S3Config,
    /// Composable per-subsystem backend selection.
    pub backends: BackendConfig,
    /// How long a cluster waits for a silent node before another may write its runs.
    pub lease_ttl: Duration,
    /// Inspect without taking the lock or changing anything.
    pub read_only: bool,
    /// Seal, compact and refresh the runs table in the background.
    pub background: bool,
}

impl StoreConfig {
    pub fn new(mode: Mode, data: impl Into<PathBuf>) -> Self {
        let s3 = S3Config::from_env();
        let backends = BackendConfig::for_mode(mode, s3.clone());
        Self {
            mode,
            data: data.into(),
            database_url: crate::DEFAULT_DATABASE_URL.into(),
            database_schema: None,
            engine: EngineOptions::default(),
            s3,
            backends,
            lease_ttl: crate::cluster::LEASE_TTL,
            read_only: false,
            background: true,
        }
    }

    /// Returns the effective `BlobBackend`, honoring legacy mutations to `cfg.s3` only when
    /// `backends.blobs` is still `BlobBackend::S3` and was not explicitly replaced with another
    /// `S3Config` or another blob backend.
    pub(crate) fn resolved_blobs(&self) -> BlobBackend {
        match &self.backends.blobs {
            BlobBackend::S3(explicit)
                if *explicit == self.backends.initial_s3 && self.s3 != self.backends.initial_s3 =>
            {
                BlobBackend::S3(self.s3.clone())
            }
            other => other.clone(),
        }
    }
}
