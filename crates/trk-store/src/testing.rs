//! Helpers shared by unit and integration tests.

use crate::{Mode, Store, StoreConfig, catalog::pg, cluster::S3Config, now_ms};
use std::{
    path::Path,
    sync::atomic::{AtomicU32, Ordering::Relaxed},
    time::Duration,
};

/// An empty Postgres namespace for one test. Without a reachable server the test is skipped with a
/// note, unless `TRK_REQUIRE_PG=1`.
pub struct PgSchema {
    pub url: String,
    pub schema: String,
}

impl PgSchema {
    pub async fn new(name: &str) -> Option<Self> {
        let url = std::env::var("TRK_DATABASE_URL").unwrap_or_else(|_| crate::DEFAULT_DATABASE_URL.into());
        // Tests of one process may start in the same millisecond.
        static SCHEMAS: AtomicU32 = AtomicU32::new(0);
        let n = SCHEMAS.fetch_add(1, Relaxed);
        // Postgres silently cuts identifiers at 63 bytes, so the unique part comes first.
        let schema = format!("trk_test_{}_{:x}_{n}_{name:.20}", std::process::id(), now_ms());
        match pg::drop_schema(&url, &schema).await {
            Ok(()) => Some(Self { url, schema }),
            Err(e) => {
                assert!(std::env::var_os("TRK_REQUIRE_PG").is_none(), "Postgres is required: {e}");
                eprintln!("SKIPPED {name}: Postgres is not reachable");
                None
            }
        }
    }

    /// An empty cluster: a namespace of Postgres and a prefix of the bucket. Skipped like the other
    /// tests when either is missing, unless `TRK_REQUIRE_CLUSTER=1`.
    pub async fn cluster(name: &str) -> Option<Self> {
        let required = std::env::var_os("TRK_REQUIRE_CLUSTER").is_some();
        let endpoint = S3Config::from_env().endpoint;
        let address = endpoint.split("://").last().unwrap_or_default().trim_end_matches('/').to_owned();
        let reach = tokio::time::timeout(Duration::from_secs(5), tokio::net::TcpStream::connect(&address)).await;
        if !matches!(reach, Ok(Ok(_))) {
            assert!(!required, "S3 is required at {endpoint}");
            eprintln!("SKIPPED {name} in cluster mode: S3 is not reachable at {endpoint}");
            return None;
        }
        let pg = Self::new(name).await;
        assert!(!required || pg.is_some(), "Postgres is required for cluster mode");
        pg
    }

    /// One node of the cluster this namespace belongs to. Nodes may share `dir`.
    pub fn node(&self, dir: &Path) -> StoreConfig {
        StoreConfig {
            database_url: self.url.clone(),
            database_schema: Some(self.schema.clone()),
            background: false,
            ..StoreConfig::new(Mode::Cluster, dir)
        }
    }

    /// Deletes what a cluster test left in the bucket, then the namespace.
    pub async fn close_cluster(self, dir: &Path) {
        match Store::open(StoreConfig { read_only: true, ..self.node(dir) }).await {
            Ok(store) => drop(store.wipe().await.inspect_err(|e| eprintln!("could not empty the test bucket: {e}"))),
            Err(e) => eprintln!("could not empty the test bucket: {e}"),
        }
        self.close().await;
    }

    pub async fn close(self) {
        if let Err(e) = pg::drop_schema(&self.url, &self.schema).await {
            eprintln!("could not drop test schema {}: {e}", self.schema);
        }
    }
}
