//! Every read path against a naive reference, in both storage modes.

use std::path::Path;
use trk_store::{Mode, Store, StoreConfig, check, testing::PgSchema};

fn config(mode: Mode, dir: &Path) -> StoreConfig {
    StoreConfig { background: false, ..StoreConfig::new(mode, dir) }
}

/// Rounds per stage; a stage cycles through every kind of query.
const ROUNDS: usize = 140;

async fn suite(cfg: StoreConfig, seed: u64) {
    let store = Store::open(cfg.clone()).await.unwrap();
    let compared = check::conformance(&store, seed, ROUNDS).await.unwrap();
    assert!(compared > ROUNDS * 10);
    store.close().await.unwrap();
    let report = check::integrity(&store).await.unwrap();
    assert!(report.segments > 0 && report.problems.is_empty(), "{report:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 16)]
async fn file_mode_matches_the_reference() {
    // TRK_SEEDS=100..140 explores other histories.
    let seeds = std::env::var("TRK_SEEDS").ok().and_then(|s| {
        let (a, b) = s.split_once("..")?;
        Some(a.parse().ok()?..b.parse().ok()?)
    });
    let tasks: Vec<_> = seeds
        .unwrap_or(0..4)
        .map(|seed| {
            tokio::spawn(async move {
                let dir = tempfile::tempdir().unwrap();
                suite(config(Mode::File, dir.path()), seed).await;
            })
        })
        .collect();
    let mut failed = vec![];
    for (i, t) in tasks.into_iter().enumerate() {
        if let Err(e) = t.await {
            failed.push((i, e.to_string()));
        }
    }
    assert!(failed.is_empty(), "{failed:#?}");
}

/// The same answers from byte ranges in S3 as from local files, live, sealed, compacted and reopened.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn cluster_mode_matches_the_reference() {
    let Some(pg) = PgSchema::cluster("conformance").await else { return };
    let dir = tempfile::tempdir().unwrap();
    suite(pg.node(dir.path()), 12).await;
    pg.close_cluster(dir.path()).await;
}

#[cfg(feature = "sqlite")]
#[tokio::test(flavor = "multi_thread")]
async fn sqlite_mode_matches_the_reference() {
    let dir = tempfile::tempdir().unwrap();
    suite(config(Mode::Sqlite, dir.path()), 7).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn postgres_mode_matches_the_reference() {
    let Some(pg) = PgSchema::new("conformance").await else { return };
    let dir = tempfile::tempdir().unwrap();
    let cfg = StoreConfig {
        database_url: pg.url.clone(),
        database_schema: Some(pg.schema.clone()),
        ..config(Mode::Local, dir.path())
    };
    suite(cfg, 11).await;
    pg.close().await;
}

#[cfg(feature = "clickhouse")]
#[tokio::test(flavor = "multi_thread")]
async fn clickhouse_primary_matches_the_reference() {
    let Some(ch) = trk_store::testing::ClickHouseDb::new("ch_primary").await else { return };
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = config(Mode::File, dir.path());
    cfg.backends.metrics = trk_store::MetricBackend::ClickHouse(ch.config.clone());
    let store = Store::open(cfg).await.unwrap();
    let compared = check::conformance(&store, 19, ROUNDS).await.unwrap();
    assert!(compared > ROUNDS * 10);
    store.close().await.unwrap();
    let report = check::integrity(&store).await.unwrap();
    assert!(report.problems.is_empty(), "{report:?}");
    ch.close().await;
}

#[cfg(feature = "clickhouse")]
#[tokio::test(flavor = "multi_thread")]
async fn clickhouse_mirror_matches_the_reference() {
    let Some(ch) = trk_store::testing::ClickHouseDb::new("ch_mirror").await else { return };
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = config(Mode::File, dir.path());
    cfg.backends.metrics = trk_store::MetricBackend::ParquetMirroredToClickHouse(ch.config.clone());
    suite(cfg, 23).await;
    ch.close().await;
}
