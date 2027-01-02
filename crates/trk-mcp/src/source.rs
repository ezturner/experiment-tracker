//! The store, reopened when another process has written to it.

use std::{
    path::Path,
    sync::Arc,
    time::{Duration, Instant, SystemTime},
};
use tokio::sync::Mutex;
use trk_core::Result;
use trk_sql::{Sql, SqlConfig, SqlEngine};
use trk_store::{Mode, Store, StoreConfig};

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
    cfg: StoreConfig,
    sql: SqlConfig,
    open: Mutex<Option<Arc<Opened>>>,
}

fn stamp(data: &Path) -> Stamp {
    let files = ["catalog", "wal"].iter().filter_map(|d| std::fs::read_dir(data.join(d)).ok()).flatten().flatten();
    let mut out: Stamp =
        files.filter_map(|f| f.metadata().ok().map(|m| (f.file_name(), m.len(), m.modified().ok()))).collect();
    for name in ["catalog.db", "catalog.db-wal"] {
        if let Ok(m) = std::fs::metadata(data.join(name)) {
            out.push((name.into(), m.len(), m.modified().ok()));
        }
    }
    out.sort();
    out
}

impl Source {
    pub fn new(cfg: StoreConfig) -> Self {
        Self {
            cfg: StoreConfig { read_only: true, background: false, ..cfg },
            sql: SqlConfig::default(),
            open: Mutex::default(),
        }
    }

    pub fn with_sql(mut self, sql: SqlConfig) -> Self {
        self.sql = sql;
        self
    }

    fn make_sql(&self, store: Arc<Store>) -> Arc<dyn SqlEngine> {
        trk_sql::open(store.clone(), self.sql.clone()).unwrap_or_else(|_| Arc::new(Sql::new(store)))
    }

    /// The store as of now. With `pinned`, one that was opened earlier does: a snapshot never changes.
    pub async fn get(&self, pinned: bool) -> Result<Arc<Opened>> {
        let mut open = self.open.lock().await;
        if let Some(o) = &*open {
            if pinned || self.is_current(o) {
                o.store.runs.touch_samples().await;
                return Ok(o.clone());
            }
            // In Mode::File, incrementally tail newly appended WAL & catalog frames in place instead
            // of tearing down and reopening the entire store from scratch. Take the stamp BEFORE
            // syncing so any write arriving concurrently counts as new on the next call.
            if self.cfg.mode == Mode::File {
                let next_stamp = stamp(&self.cfg.data);
                if o.store.sync_tail().await.is_ok() {
                    o.store.runs.touch_samples().await;
                    let refreshed = Arc::new(Opened {
                        sql: self.make_sql(o.store.clone()),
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
        let (at, stamp) = (Instant::now(), stamp(&self.cfg.data));
        let store = Store::open(self.cfg.clone()).await?;
        store.runs.touch_samples().await;
        tracing::debug!("opened the store in {:?}", at.elapsed());
        let new = Arc::new(Opened { sql: self.make_sql(store.clone()), store, at: Instant::now(), stamp });
        *open = Some(new.clone());
        Ok(new)
    }

    fn is_current(&self, o: &Opened) -> bool {
        match self.cfg.mode {
            // Hears of every change from the database.
            Mode::Cluster => true,
            mode => {
                let age = o.at.elapsed();
                age < RECENT || (mode == Mode::File || age < LONGEST) && stamp(&self.cfg.data) == o.stamp
            }
        }
    }
}
