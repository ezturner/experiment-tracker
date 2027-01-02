//! The store, reopened when another process has written to it.

use std::{
    sync::Arc,
    time::{Duration, Instant, SystemTime},
};
use tokio::sync::Mutex;
use trk_core::Result;
use trk_sql::{Sql, SqlConfig, SqlEngine};
use trk_store::{CatalogBackend, Mode, Store, StoreConfig};

/// Opening costs about as much as a slow query, so what was read this recently still counts as new.
const RECENT: Duration = Duration::from_secs(2);
/// Runs change state in Postgres alone, which leaves no trace in the data directory.
const LONGEST: Duration = Duration::from_secs(30);

/// Names, sizes and times of the files that every write touches.
type Stamp = Vec<(std::ffi::OsString, u64, Option<SystemTime>)>;

pub struct Opened {
    pub store: Arc<Store>,
    pub sql: Arc<dyn SqlEngine>,
    at: Instant,
    stamp: Stamp,
}

pub struct Source {
    inner: SourceKind,
}

enum SourceKind {
    Config { cfg: Box<StoreConfig>, sql: SqlConfig, open: Mutex<Option<Arc<Opened>>> },
    Live(Arc<Opened>),
}

fn stamp(cfg: &StoreConfig) -> Stamp {
    let data = &cfg.data;
    let files = ["catalog", "wal"].iter().filter_map(|d| std::fs::read_dir(data.join(d)).ok()).flatten().flatten();
    let mut out: Stamp =
        files.filter_map(|f| f.metadata().ok().map(|m| (f.file_name(), m.len(), m.modified().ok()))).collect();
    let sqlite_db = match &cfg.backends.catalog {
        CatalogBackend::Sqlite { path: Some(p) } => p.clone(),
        _ => data.join("catalog.db"),
    };
    let mut sqlite_wal_os = sqlite_db.as_os_str().to_os_string();
    sqlite_wal_os.push("-wal");
    let sqlite_wal = std::path::PathBuf::from(sqlite_wal_os);
    for (tag, path) in [("sqlite.db", &sqlite_db), ("sqlite.db-wal", &sqlite_wal)] {
        if let Ok(m) = std::fs::metadata(path) {
            out.push((tag.into(), m.len(), m.modified().ok()));
        }
    }
    out.sort();
    out
}

fn make_sql(sql: &SqlConfig, store: Arc<Store>) -> Arc<dyn SqlEngine> {
    trk_sql::open(store.clone(), sql.clone()).unwrap_or_else(|_| Arc::new(Sql::new(store)))
}

impl Source {
    pub fn new(cfg: StoreConfig) -> Self {
        Self {
            inner: SourceKind::Config {
                cfg: Box::new(StoreConfig { read_only: true, background: false, ..cfg }),
                sql: SqlConfig::default(),
                open: Mutex::default(),
            },
        }
    }

    pub fn with_sql(mut self, sql: SqlConfig) -> Self {
        if let SourceKind::Config { sql: slot, .. } = &mut self.inner {
            *slot = sql;
        }
        self
    }

    /// Reuses an already-open live store (used by the HTTP `/v1/mcp` endpoint).
    pub fn from_store(store: Arc<Store>) -> Self {
        let sql = Arc::new(Sql::new(store.clone()));
        Self::from_store_with_sql(store, sql)
    }

    /// Reuses an already-open live store and its configured [`SqlEngine`].
    pub fn from_store_with_sql(store: Arc<Store>, sql: Arc<dyn SqlEngine>) -> Self {
        let opened = Arc::new(Opened { sql, store, at: Instant::now(), stamp: vec![] });
        Self { inner: SourceKind::Live(opened) }
    }

    /// The store as of now. With `pinned`, one that was opened earlier does: a snapshot never changes.
    pub async fn get(&self, pinned: bool) -> Result<Arc<Opened>> {
        match &self.inner {
            SourceKind::Live(o) => {
                o.store.runs.touch_samples().await;
                Ok(o.clone())
            }
            SourceKind::Config { cfg, sql, open } => {
                let mut open = open.lock().await;
                if let Some(o) = &*open {
                    if pinned || is_current(cfg, o) {
                        o.store.runs.touch_samples().await;
                        return Ok(o.clone());
                    }
                    // In Mode::File, incrementally tail newly appended WAL & catalog frames in place instead
                    // of tearing down and reopening the entire store from scratch. Take the stamp BEFORE
                    // syncing so any write arriving concurrently counts as new on the next call.
                    if cfg.mode == Mode::File {
                        let next_stamp = stamp(cfg);
                        if o.store.sync_tail().await.is_ok() {
                            o.store.runs.touch_samples().await;
                            let refreshed = Arc::new(Opened {
                                sql: make_sql(sql, o.store.clone()),
                                store: o.store.clone(),
                                at: Instant::now(),
                                stamp: next_stamp,
                            });
                            *open = Some(refreshed.clone());
                            return Ok(refreshed);
                        }
                    }
                }
                // Taken first: what is written while the store opens counts as new next time.
                let (at, stamp) = (Instant::now(), stamp(cfg));
                let store = Store::open((**cfg).clone()).await?;
                store.runs.touch_samples().await;
                tracing::debug!("opened the store in {:?}", at.elapsed());
                let new = Arc::new(Opened { sql: make_sql(sql, store.clone()), store, at: Instant::now(), stamp });
                *open = Some(new.clone());
                Ok(new)
            }
        }
    }
}

fn is_current(cfg: &StoreConfig, o: &Opened) -> bool {
    match cfg.mode {
        // Hears of every change from the database.
        Mode::Cluster => true,
        mode => {
            let age = o.at.elapsed();
            age < RECENT || (mode == Mode::File || age < LONGEST) && stamp(cfg) == o.stamp
        }
    }
}
