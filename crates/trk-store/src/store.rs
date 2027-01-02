//! The façade the server, CLI and adapters use. It opens the right backends, resolves requests into
//! scopes, and keeps sealing and compaction going in the background.

#[cfg(feature = "sqlite")]
use crate::catalog::sqlite;
#[cfg(feature = "clickhouse")]
use crate::clickhouse::{
    ClickHouseClient, ClickHouseConfig, ClickHouseMetricStore, ClickHouseTableStore, ClickHouseTraceStore,
    MirroredMetricStore, ensure_schema,
};
pub use crate::config::{Mode, StoreConfig};
#[cfg(feature = "lance")]
use crate::lance_tables::LanceTableStore;
use crate::{
    blocking,
    cache_io::CachedBlobStore,
    catalog::{Catalog, Op, ReadOnly, file, pg},
    cluster::{self, Node, ObjectIo},
    config::{BackendTags, BlobBackend, CatalogBackend, MetricBackend, TableBackend, TraceBackend},
    engine::{Engine, io::LocalIo},
    events::{EventBus, StoreEvent},
    io_err,
    lineage::{Lineage, Link},
    log, now_ms,
    summary::headline_metrics,
    tables::{ParquetTableStore, ParquetTraceStore},
    traits::*,
};
use arrow_array::{
    RecordBatch,
    cast::AsArray,
    types::{Float64Type, Int32Type},
};
use bytes::Bytes;
use futures::TryStreamExt;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, HashMap},
    fs::File,
    os::fd::AsRawFd,
    path::{Path, PathBuf},
    sync::{
        Arc, Weak,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    time::Duration,
};
use trk_core::{
    AttemptSpec, BatchV4, Error, Event, FixedCountsBatch, GlobalAttemptId, HistoryParent, MetricId, MetricKind,
    MetricSpec, ProjectId, ProjectRecord, Receipt, Result, RunId, RunRecordV4, ScalarColumns, ViewMode, WriterId,
    api::*,
    fold::{Group, GroupKind, fold},
    frame,
    ingest::{JsonBatch, MetricRef},
    watch::{Dirty, FleetPatch, RunTick},
};

/// Object that shows a bucket and a database belong together.
const MARKER: &str = "store.json";

/// `store.json`: ties a data directory to the catalog and backend composition that describe it.
#[derive(Serialize, Deserialize)]
struct Identity {
    store_id: String,
    mode: Mode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    backends: Option<BackendTags>,
}

/// Cursor for incremental read-only file tailing (`--dir` mode and `trk-mcp`).
struct TailState {
    catalog_gen: u64,
    catalog_offset: u64,
    wal_offsets: BTreeMap<u64, u64>,
    /// Retained across transient `tail_wal` errors so unsealed batches are still replayed on retry.
    pending_evicted: rustc_hash::FxHashSet<RunId>,
    pending_evict_all: bool,
}

pub struct Store {
    pub mode: Mode,
    pub store_id: String,
    pub data: PathBuf,
    pub runs: Arc<dyn RunStoreV4>,
    pub metrics: Arc<dyn MetricStoreV4>,
    pub traces: Arc<dyn TraceStoreV4>,
    pub tables: Arc<dyn TableStoreV4>,
    blobs: Arc<dyn BlobStore>,
    pub events: Arc<EventBus>,
    /// Serializes attempt creation per run, so 64 ranks with one token create one attempt.
    creating: Mutex<HashMap<RunId, Arc<tokio::sync::Mutex<()>>>>,
    folds: Mutex<HashMap<RunId, (blake3::Hash, Arc<Vec<Group>>)>>,
    contents: moka::sync::Cache<ContentsKey, Arc<Contents>>,
    pub(crate) healths: moka::sync::Cache<ContentsKey, Arc<Health>>,
    /// How often a run's metrics had to be listed because [`Self::contents`] did not hold them.
    pub listed: AtomicU64,
    background: Mutex<Vec<tokio::task::JoinHandle<()>>>,
    node: Option<Arc<Node>>,
    #[cfg(feature = "clickhouse")]
    clickhouse: Option<ClickHouseClient>,
    tail: Option<Arc<tokio::sync::Mutex<TailState>>>,
    read_only: bool,
    _lock: Option<File>,
}

/// What a run logged, as one view of one snapshot shows it.
struct Contents {
    metrics: Vec<MetricInfo>,
    groups: Arc<Vec<Group>>,
}
/// Run, snapshot, lineage epoch and view: everything that decides which segments a scope opens.
type ContentsKey = (RunId, i64, i64, ViewMode);
/// Metrics listed by the cached [`Contents`] together, about 200 bytes each.
const MAX_CONTENTS: u64 = 256 << 10;

/// A request resolved against one snapshot.
#[derive(Clone, Debug)]
pub struct Resolved {
    pub scope: QueryScope,
    pub layers: Vec<Layer>,
    pub lineage_epoch: i64,
    pub truncate_from: Option<i64>,
}

fn lock(data: &Path) -> Result<File> {
    let path = data.join("writer.lock");
    let file = File::options().create(true).append(true).open(path).map_err(io_err("open writer.lock"))?;
    // SAFETY: the descriptor belongs to `file`, which is open.
    if unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
        return Err(Error::Conflict(format!("another trk process is using {}", data.display())));
    }
    Ok(file)
}

fn identity(data: &Path) -> Result<Option<Identity>> {
    let path = data.join("store.json");
    if !path.exists() {
        return Ok(None);
    }
    let text = std::fs::read(path).map_err(io_err("read store.json"))?;
    serde_json::from_slice(&text).map(Some).map_err(|_| Error::Corrupt("store.json is unreadable".into()))
}

fn holds_data(data: &Path) -> bool {
    ["wal", "segments"].iter().any(|d| std::fs::read_dir(data.join(d)).is_ok_and(|mut d| d.next().is_some()))
}

fn new_store_id(data: &Path) -> String {
    let nanos = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_nanos());
    let seed = format!("{nanos}/{}/{}", std::process::id(), data.display());
    blake3::hash(seed.as_bytes()).to_hex()[..32].to_owned()
}

impl Store {
    pub async fn open(cfg: StoreConfig) -> Result<Arc<Self>> {
        if cfg.backends.catalog == CatalogBackend::PostgresCluster {
            return Self::join(cfg).await;
        }
        let data = cfg.data.clone();
        if cfg.read_only && !data.join("store.json").exists() {
            return Err(Error::NotFound(format!("no store at {}", data.display())));
        }
        std::fs::create_dir_all(&data).map_err(io_err("create data directory"))?;
        let guard = if cfg.read_only { None } else { Some(lock(&data)?) };
        let known = identity(&data)?;
        let want_tags = cfg.backends.tags();
        if let Some(i) = &known {
            if i.mode != cfg.mode {
                let (have, want) = (i.mode.as_str(), cfg.mode.as_str());
                return Err(Error::Conflict(format!(
                    "{} holds a --mode {have} store, not --mode {want}; pass another --data",
                    data.display()
                )));
            }
            if let Some(have_tags) = &i.backends
                && have_tags != &want_tags
            {
                return Err(Error::Conflict(format!(
                    "{} was created with backends {:?}, not {:?}; pass another --data",
                    data.display(),
                    have_tags,
                    want_tags
                )));
            }
        }
        let id = known.as_ref().map_or_else(|| new_store_id(&data), |i| i.store_id.clone());
        let mut catalog_cursor = (0u64, 0u64);
        let runs: Arc<dyn RunStoreV4> = match &cfg.backends.catalog {
            CatalogBackend::File => {
                let dir = data.join("catalog");
                if cfg.read_only {
                    let (state, generation, extent) = file::load(&dir)?;
                    catalog_cursor = (generation, extent.valid);
                    Arc::new(Catalog::new(state, Box::new(ReadOnly)))
                } else {
                    let (journal, state) = file::FileJournal::open(&dir)?;
                    Arc::new(Catalog::new(state, Box::new(journal)))
                }
            }
            CatalogBackend::Sqlite { path } => {
                #[cfg(feature = "sqlite")]
                {
                    let db_path = path.clone().unwrap_or_else(|| data.join("catalog.db"));
                    let o = sqlite::load(&db_path, cfg.read_only).await?;
                    check_db_identity(&o.store_id, &known, !o.state.heads().is_empty(), &data)?;
                    if cfg.read_only {
                        Arc::new(Catalog::new(o.state, Box::new(ReadOnly)))
                    } else {
                        Arc::new(Catalog::new(o.state, Box::new(sqlite::SqliteJournal::take_over(o.pool, &id).await?)))
                    }
                }
                #[cfg(not(feature = "sqlite"))]
                {
                    let _ = path;
                    return Err(Error::Unsupported("trk-store was built without the `sqlite` feature".into()));
                }
            }
            CatalogBackend::Postgres | CatalogBackend::PostgresCluster => {
                let o = pg::load(&cfg.database_url, cfg.database_schema.as_deref(), !cfg.read_only).await?;
                check_db_identity(&o.store_id, &known, !o.state.heads().is_empty(), &data)?;
                if cfg.read_only {
                    Arc::new(Catalog::new(o.state, Box::new(ReadOnly)))
                } else {
                    Arc::new(Catalog::new(o.state, Box::new(pg::PgJournal::take_over(o.pool, &id).await?)))
                }
            }
        };
        if known.is_none() {
            let text =
                serde_json::to_vec(&Identity { store_id: id.clone(), mode: cfg.mode, backends: Some(want_tags) })
                    .unwrap_or_default();
            log::replace(&data.join("store.json"), &text)?;
        }
        let blobs = open_blobs(&cfg, &id, false).await?;
        #[cfg(feature = "clickhouse")]
        let mut ch_pool = ClickHousePool::default();
        let metrics = open_metrics(
            &cfg,
            runs.clone(),
            blobs.clone(),
            None,
            #[cfg(feature = "clickhouse")]
            &mut ch_pool,
        )
        .await?;
        let tail = cfg.read_only.then(|| {
            Arc::new(tokio::sync::Mutex::new(TailState {
                catalog_gen: catalog_cursor.0,
                catalog_offset: catalog_cursor.1,
                wal_offsets: metrics.initial_wal_offsets(),
                pending_evicted: rustc_hash::FxHashSet::default(),
                pending_evict_all: false,
            }))
        });
        Self::start(
            cfg,
            id,
            runs,
            metrics,
            blobs,
            None,
            #[cfg(feature = "clickhouse")]
            ch_pool,
            tail,
            guard,
        )
        .await
    }

    /// One node of a cluster. Its data directory only holds files on their way to the bucket, so it
    /// can start empty and needs no lock.
    async fn join(cfg: StoreConfig) -> Result<Arc<Self>> {
        let want_tags = cfg.backends.tags();
        if let Some(i) = identity(&cfg.data)? {
            if i.mode != cfg.mode || i.mode != Mode::Cluster {
                let (have, want) = (i.mode.as_str(), cfg.mode.as_str());
                return Err(Error::Conflict(format!(
                    "{} holds a --mode {have} store, not --mode {want}; pass another --data",
                    cfg.data.display()
                )));
            }
            if let Some(have_tags) = &i.backends
                && have_tags != &want_tags
            {
                return Err(Error::Conflict(format!(
                    "{} was created with backends {:?}, not {:?}; pass another --data",
                    cfg.data.display(),
                    have_tags,
                    want_tags
                )));
            }
        }
        std::fs::create_dir_all(&cfg.data).map_err(io_err("create data directory"))?;
        let schema = cfg.database_schema.as_deref().unwrap_or(cluster::DEFAULT_SCHEMA);
        let pool = pg::connect(&cfg.database_url, Some(schema), !cfg.read_only).await?;
        let new = (!cfg.read_only).then(|| new_store_id(&cfg.data));
        let id = cluster::store_id(&pool, new.as_deref()).await?;
        let node = Arc::new(Node::new(pool.clone(), cfg.lease_ttl));
        let (journal, state) = cluster::Shared::load(node.clone(), cfg.read_only).await?;
        let holds_segments = !state.all_parts().is_empty();
        let blobs = open_blobs(&cfg, &id, holds_segments).await?;
        if !cfg.read_only {
            // So that no other mode mistakes the directory for one of its own.
            let text =
                serde_json::to_vec(&Identity { store_id: id.clone(), mode: Mode::Cluster, backends: Some(want_tags) })
                    .unwrap_or_default();
            log::replace(&cfg.data.join("store.json"), &text)?;
        }
        let runs: Arc<dyn RunStoreV4> = Arc::new(Catalog::new(state, Box::new(journal)));
        #[cfg(feature = "clickhouse")]
        let mut ch_pool = ClickHousePool::default();
        let metrics = open_metrics(
            &cfg,
            runs.clone(),
            blobs.clone(),
            Some(node.clone()),
            #[cfg(feature = "clickhouse")]
            &mut ch_pool,
        )
        .await?;
        let listen = cfg.background || cfg.read_only;
        let start_notifier = !cfg.read_only;
        let node_weak = Arc::downgrade(&node);
        let store = Self::start(
            cfg,
            id,
            runs,
            metrics,
            blobs,
            Some(node),
            #[cfg(feature = "clickhouse")]
            ch_pool,
            None,
            None,
        )
        .await?;
        if start_notifier {
            store.background.lock().push(tokio::spawn(cluster::notify_live_loop(node_weak)));
        }
        if listen {
            let runs = Arc::downgrade(&store.runs);
            let metrics = Arc::downgrade(&store.metrics);
            store.background.lock().push(tokio::spawn(cluster::listen(runs, metrics, pool)));
        }
        Ok(store)
    }

    #[allow(clippy::too_many_arguments)]
    async fn start(
        cfg: StoreConfig,
        store_id: String,
        runs: Arc<dyn RunStoreV4>,
        metrics: Arc<dyn MetricStoreV4>,
        blobs: Arc<dyn BlobStore>,
        node: Option<Arc<Node>>,
        #[cfg(feature = "clickhouse")] mut ch_pool: ClickHousePool,
        tail: Option<Arc<tokio::sync::Mutex<TailState>>>,
        guard: Option<File>,
    ) -> Result<Arc<Self>> {
        let events = metrics.events().unwrap_or_else(|| Arc::new(EventBus::new()));
        runs.attach_events(events.clone());
        let table_cache = crate::tables::cache();
        let traces: Arc<dyn TraceStoreV4> = match &cfg.backends.traces {
            TraceBackend::Parquet => {
                Arc::new(ParquetTraceStore::new(runs.clone(), blobs.clone(), table_cache.clone(), cfg.read_only))
            }
            #[cfg(feature = "clickhouse")]
            TraceBackend::ClickHouse(ch) => {
                let client = ch_pool.get_or_init(ch, !cfg.read_only).await?;
                Arc::new(ClickHouseTraceStore::new(runs.clone(), client, cfg.read_only))
            }
        };
        let tables: Arc<dyn TableStoreV4> = match &cfg.backends.tables {
            TableBackend::Parquet => {
                Arc::new(ParquetTableStore::new(runs.clone(), blobs.clone(), table_cache, cfg.read_only))
            }
            #[cfg(feature = "clickhouse")]
            TableBackend::ClickHouse(ch) => {
                let client = ch_pool.get_or_init(ch, !cfg.read_only).await?;
                Arc::new(ClickHouseTableStore::new(runs.clone(), blobs.clone(), client, cfg.read_only))
            }
            #[cfg(feature = "lance")]
            TableBackend::Lance => Arc::new(LanceTableStore::new(runs.clone(), blobs.clone(), cfg.read_only)),
        };
        #[cfg(feature = "clickhouse")]
        let clickhouse = ch_pool.primary();
        let store = Arc::new(Self {
            mode: cfg.mode,
            store_id,
            data: cfg.data,
            runs,
            metrics,
            traces,
            tables,
            blobs,
            events,
            creating: Mutex::default(),
            folds: Mutex::default(),
            contents: moka::sync::Cache::builder()
                .max_capacity(MAX_CONTENTS)
                .weigher(|_, c: &Arc<Contents>| c.metrics.len() as u32 + 1)
                .build(),
            healths: moka::sync::Cache::new(1024),
            listed: AtomicU64::new(0),
            background: Mutex::default(),
            node,
            #[cfg(feature = "clickhouse")]
            clickhouse,
            tail,
            read_only: cfg.read_only,
            _lock: guard,
        });
        if cfg.background && !cfg.read_only {
            let ttl = cfg.lease_ttl;
            let mut bg = store.background.lock();
            // Decouple lease renewal from sealing/compaction so slow I/O never drops a node's lease.
            bg.push(tokio::spawn(renew_leases_loop(store.metrics.clone(), ttl)));
            bg.push(tokio::spawn(maintain(Arc::downgrade(&store), store.metrics.clone(), store.runs.clone())));
        }
        Ok(store)
    }

    /// Reuses the shared ClickHouse client initialized when the store opened, if any backend uses ClickHouse.
    #[cfg(feature = "clickhouse")]
    pub fn clickhouse_client(&self) -> Option<&ClickHouseClient> {
        self.clickhouse.as_ref()
    }

    /// This process as a member of a cluster.
    pub fn node(&self) -> Option<&Arc<Node>> {
        self.node.as_ref()
    }

    /// The underlying byte-range [`BlobStore`] (local disk, S3, GCS, Azure, optionally NVMe-cached).
    pub fn blobs(&self) -> &Arc<dyn BlobStore> {
        &self.blobs
    }

    /// True when [`Self::sync_tail`] observes both catalog and WAL changes incrementally on disk.
    pub fn supports_local_tail(&self) -> bool {
        self.mode == Mode::File
    }

    /// Seals every live tail, so the next start has nothing to replay.
    pub async fn close(&self) -> Result<()> {
        let tasks = std::mem::take(&mut *self.background.lock());
        for task in tasks {
            task.abort();
            // An aborted task still holds the store until it next yields.
            let _ = task.await;
        }
        for run in self.metrics.unsealed() {
            self.seal(run).await?;
        }
        if !self.read_only
            && let Ok(heads) = self.runs.all_heads().await
        {
            for (run, h) in heads {
                if h.covered_rev > h.mirrored_rev {
                    let _ = self.metrics.flush_mirror(run).await;
                }
            }
        }
        self.metrics.leave().await
    }

    // ----------------------------------------------------------------------------------- runs

    pub async fn project(&self, slug: &str) -> Result<ProjectRecord> {
        self.runs.get_project(slug).await
    }

    pub async fn run(&self, project: &str, run: &str) -> Result<RunRecordV4> {
        let project = self.project(project).await?;
        Ok(self.runs.get_run(project.id, run).await?.0)
    }

    /// Creates a run, or returns the existing one with that name.
    pub async fn create_run(&self, project: ProjectId, new: CreateRun) -> Result<CreatedRun> {
        let reply = |r: RunRecordV4, created| CreatedRun { run_id: r.id.0, name: r.name, version: r.version, created };
        match self.runs.get_run(project, &new.name).await {
            Ok((found, _)) => return Ok(reply(found, false)),
            Err(Error::NotFound(_)) => {}
            Err(e) => return Err(e),
        }
        let history_parent = match new.history_parent {
            None => None,
            Some(f) => {
                let (parent, _) = self.runs.get_run(project, &f.parent_run).await?;
                let head = self.metrics.head(parent.id).await?;
                let pinned_snapshot = f.pinned_snapshot.unwrap_or(head);
                if !(0..=head).contains(&pinned_snapshot) {
                    return Err(Error::Invalid(format!("the parent is at snapshot {head}, not {pinned_snapshot}")));
                }
                Some(HistoryParent { parent_run: parent.id, fork_step: f.fork_step_inclusive, pinned_snapshot })
            }
        };
        let record = RunRecordV4 {
            project,
            name: new.name,
            display_name: new.display_name,
            group: new.group,
            tags: new.tags,
            notes: new.notes,
            config: new.config,
            git_sha: new.git_sha,
            git_dirty: new.git_dirty,
            command: new.command,
            host_meta: new.host_meta,
            history_parent,
            checkpoint_inputs: new.checkpoint_inputs,
            ..RunRecordV4::default()
        };
        match self.runs.put_run(&record, None).await {
            Ok((id, _)) => {
                let created = self.runs.get_run_by_id(id).await?;
                self.events.emit(StoreEvent::RunDetail {
                    project,
                    run: id,
                    lineage_changed: false,
                    state: created.state,
                    deleted: false,
                });
                Ok(reply(created, true))
            }
            // Another rank created it in between.
            Err(Error::Conflict(m)) => match self.runs.get_run(project, &record.name).await {
                Ok((found, _)) => Ok(reply(found, false)),
                Err(_) => Err(Error::Conflict(m)),
            },
            Err(e) => Err(e),
        }
    }

    /// Applies a partial update. Without `expected` the newest version is retried on a race.
    pub async fn patch_run(
        self: &Arc<Self>,
        run: RunId,
        patch: PatchRun,
        expected: Option<i64>,
    ) -> Result<RunRecordV4> {
        for attempt in 0.. {
            let old = self.runs.get_run_by_id(run).await?;
            let mut r = old.clone();
            r.state = patch.state.unwrap_or(r.state);
            r.display_name = patch.display_name.clone().or(r.display_name);
            r.group = patch.group.clone().or(r.group);
            r.tags = patch.tags.clone().unwrap_or(r.tags);
            r.notes = patch.notes.clone().or(r.notes);
            match (&mut r.config, &patch.config) {
                (serde_json::Value::Object(old), Some(serde_json::Value::Object(new))) => {
                    old.extend(new.iter().map(|(k, v)| (k.clone(), v.clone())));
                }
                (old, Some(new)) => *old = new.clone(),
                _ => {}
            }
            for (k, v) in patch.summary.iter().flatten() {
                r.summary.entry(k.clone()).or_default().merge(v);
            }
            match self.runs.put_run(&r, Some(expected.unwrap_or(old.version))).await {
                Ok(_) => {
                    if r.state.is_terminal() && !old.state.is_terminal() {
                        self.archive(run);
                    }
                    let updated = self.runs.get_run_by_id(run).await?;
                    self.events.emit(StoreEvent::RunDetail {
                        project: updated.project,
                        run,
                        lineage_changed: false,
                        state: updated.state,
                        deleted: false,
                    });
                    return Ok(updated);
                }
                Err(Error::Conflict(_)) if expected.is_none() && attempt < 8 && old.state.can_become(r.state) => {}
                Err(e) => return Err(e),
            }
        }
        Err(Error::Conflict("the run keeps changing".into()))
    }

    /// Seals and merges an ended run without making the caller wait.
    fn archive(self: &Arc<Self>, run: RunId) {
        if !self.background.lock().is_empty() {
            let store = self.clone();
            tokio::spawn(async move {
                let done = async {
                    store.seal(run).await?;
                    store.metrics.compact(run, 2).await
                };
                if let Err(e) = done.await {
                    tracing::warn!("archiving run {run} failed and will be retried by the next seal: {e}");
                }
            });
        }
    }

    pub async fn create_attempt(&self, run: RunId, spec: AttemptSpec) -> Result<AttemptCreated> {
        let guard = self.creating.lock().entry(run).or_default().clone();
        let _guard = guard.lock().await;
        if let Some(token) = &spec.client_attempt_token
            && let Some(a) = self.runs.find_attempt(run, token).await?
        {
            let snapshot = self.metrics.head(run).await?;
            return Ok(AttemptCreated { attempt_id: a.id.0, attempt_number: a.number, snapshot });
        }
        let graph = self.runs.graph(run).await?;
        if graph.deleted {
            return Err(Error::NotFound(format!("run {run} not found")));
        }
        let mut last = None;
        for a in graph.attempts.iter().filter(|a| !a.deleted) {
            last = last.max(self.metrics.attempt_steps(run, a.id).await?.map(|s| s[1]));
        }
        // The revision comes from the WAL, so the attempt has a place among the batches: snapshots
        // taken before it keep reading the old lineage.
        let created_rev = self.metrics.bump_revision(run).await?;
        let new = NewAttempt { spec, created_rev, previous_last_step: last };
        let a = self.runs.create_or_join_attempt(run, &new).await?;
        let state = self.runs.get_run_by_id(run).await.map_or(trk_core::RunState::Running, |r| r.state);
        self.events.emit(StoreEvent::RunDetail {
            project: graph.project,
            run,
            lineage_changed: true,
            state,
            deleted: false,
        });
        Ok(AttemptCreated { attempt_id: a.id.0, attempt_number: a.number, snapshot: created_rev })
    }

    pub async fn delete_run(&self, run: RunId, force_detach: bool) -> Result<()> {
        let r = self.runs.get_run_by_id(run).await?;
        self.runs.soft_delete_run(run, force_detach).await?;
        self.events.emit(StoreEvent::RunDetail {
            project: r.project,
            run,
            lineage_changed: false,
            state: r.state,
            deleted: true,
        });
        Ok(())
    }

    pub async fn heartbeat(&self, run: RunId, writer: WriterId, step_finalized: Option<i64>) -> Result<()> {
        self.runs.heartbeat(run, writer, step_finalized).await?;
        if let Ok(g) = self.runs.graph(run).await {
            self.events.emit(StoreEvent::RunHeartbeat { project: g.project, run, at_ms: now_ms() });
        }
        Ok(())
    }

    pub async fn add_event(&self, run: RunId, event: &Event) -> Result<Event> {
        let added = self.runs.add_event(run, event).await?;
        if let Ok(g) = self.runs.graph(run).await {
            self.events.emit(StoreEvent::RunEvent { project: g.project, run });
        }
        Ok(added)
    }

    /// Subscribes to non-blocking live store mutation events.
    pub fn subscribe_events(&self) -> tokio::sync::broadcast::Receiver<StoreEvent> {
        self.events.subscribe()
    }

    /// Builds a control-plane [`RunTick`] for `run` as of its current head.
    pub async fn run_tick(&self, run: RunId, dirty: Dirty) -> Result<RunTick> {
        let r = self.runs.get_run_by_id(run).await?;
        let project = self.runs.project_slug(r.project).await?.unwrap_or_default();
        let snapshot = self.metrics.head(run).await?;
        let lineage = self.lineage(run, snapshot).await?;
        let watermarks = self.metrics.watermarks(run).await?;
        Ok(RunTick {
            project,
            run: r.name,
            run_id: r.id.0,
            snapshot,
            lineage_epoch: lineage.epoch(),
            truncate_from_step: None,
            state: r.state,
            watermarks,
            last_visible_ms: r.last_visible_ms,
            dirty,
            deleted: r.deleted_at.is_some(),
        })
    }

    /// Builds a compact [`FleetPatch`] for `runs` in `project`.
    pub async fn fleet_patch(
        &self,
        project: ProjectId,
        slug: &str,
        runs: &[RunId],
        deleted: Vec<i64>,
        resync_required: bool,
    ) -> Result<FleetPatch> {
        if resync_required {
            return Ok(FleetPatch { project: slug.to_owned(), upserts: vec![], deleted, resync_required: true });
        }
        if !runs.is_empty() {
            // Rate-limited across concurrent fleet viewers so 100 watchers share one live summary pass.
            let _ = self.metrics.refresh_live_throttled(100).await;
        }
        let mut upserts = Vec::with_capacity(runs.len());
        for &run in runs {
            if let Some(patch) = self.runs.run_row_patch(run).await? {
                upserts.push(patch);
            }
        }
        let _ = project;
        Ok(FleetPatch { project: slug.to_owned(), upserts, deleted, resync_required: false })
    }

    /// Incrementally tails newly appended catalog and WAL frames on disk for a read-only `--dir` store.
    /// Returns any [`StoreEvent`]s observed (and also broadcasts them on [`Self::events`]).
    pub async fn sync_tail(&self) -> Result<Vec<StoreEvent>> {
        let Some(tail) = &self.tail else {
            return Ok(vec![]);
        };
        let mut cursor = tail.lock().await;
        let mut events = vec![];
        if self.mode == Mode::File {
            let dir = self.data.join("catalog");
            let generation = blocking({
                let dir = dir.clone();
                move || file::generation(&dir)
            })
            .await?;
            if generation != cursor.catalog_gen {
                let (state, new_gen, extent) = blocking(move || file::load(&dir)).await?;
                self.runs.replace_catalog_state(state).await?;
                cursor.catalog_gen = new_gen;
                cursor.catalog_offset = extent.valid;
                cursor.pending_evict_all = true;
                cursor.pending_evicted.clear();
                if let Ok(projects) = self.runs.list_projects().await {
                    for (p, _) in projects {
                        let ev = StoreEvent::FleetReset { project: p.id };
                        self.events.emit(ev.clone());
                        events.push(ev);
                    }
                }
            } else if generation > 0 {
                let offset = cursor.catalog_offset;
                let (ops, next_offset) = blocking(move || file::tail_ops(&dir, generation, offset)).await?;
                cursor.catalog_offset = next_offset;
                if !ops.is_empty() {
                    let mut touched_runs: Vec<(RunId, bool, bool)> = vec![];
                    let mut sealed_runs: Vec<RunId> = vec![];
                    let mut tables: Vec<(RunId, TableKind, i64)> = vec![];
                    let mut run_events: Vec<RunId> = vec![];
                    let mut heartbeats: Vec<RunId> = vec![];
                    let mut purged = false;
                    for op in &ops {
                        match op {
                            Op::Run(r) => touched_runs.push((r.id, false, r.deleted_at.is_some())),
                            Op::Attempt(a) => touched_runs.push((a.run, true, false)),
                            Op::Writer(w) => heartbeats.push(w.run),
                            Op::Event { run, .. } => run_events.push(*run),
                            Op::Table(t) => tables.push((t.run, t.kind, t.step)),
                            Op::Head { run, .. } | Op::Part(SegmentPart { run, .. }) => sealed_runs.push(*run),
                            Op::Purge { .. } => purged = true,
                            _ => {}
                        }
                    }
                    self.runs.apply_tail_ops(ops).await?;
                    sealed_runs.sort_unstable();
                    sealed_runs.dedup();
                    for run in sealed_runs {
                        self.metrics.evict_run(run);
                        cursor.pending_evicted.insert(run);
                        touched_runs.push((run, false, false));
                    }
                    if purged && let Ok(projects) = self.runs.list_projects().await {
                        for (p, _) in projects {
                            let ev = StoreEvent::FleetReset { project: p.id };
                            self.events.emit(ev.clone());
                            events.push(ev);
                        }
                    }
                    for (run, lineage_changed, deleted) in touched_runs {
                        if let Ok(r) = self.runs.get_run_by_id(run).await {
                            let ev = StoreEvent::RunDetail {
                                project: r.project,
                                run,
                                lineage_changed,
                                state: r.state,
                                deleted: deleted || r.deleted_at.is_some(),
                            };
                            self.events.emit(ev.clone());
                            events.push(ev);
                        }
                    }
                    let now = now_ms();
                    for run in heartbeats {
                        if let Ok(g) = self.runs.graph(run).await {
                            let ev = StoreEvent::RunHeartbeat { project: g.project, run, at_ms: now };
                            self.events.emit(ev.clone());
                            events.push(ev);
                        }
                    }
                    for run in run_events {
                        if let Ok(g) = self.runs.graph(run).await {
                            let ev = StoreEvent::RunEvent { project: g.project, run };
                            self.events.emit(ev.clone());
                            events.push(ev);
                        }
                    }
                    for (run, kind, step) in tables {
                        if let Ok(g) = self.runs.graph(run).await {
                            let ev = StoreEvent::RunTable { project: g.project, run, kind, step };
                            self.events.emit(ev.clone());
                            events.push(ev);
                        }
                    }
                }
            }
        }
        let evicted = cursor.pending_evicted.clone();
        let evict_all = cursor.pending_evict_all;
        let wal_events =
            self.metrics.tail_wal(self.data.join("wal"), &mut cursor.wal_offsets, &evicted, evict_all).await?;
        cursor.pending_evicted.clear();
        cursor.pending_evict_all = false;
        events.extend(wal_events);
        Ok(events)
    }

    // --------------------------------------------------------------------------------- ingest

    /// A binary TRKB frame, logged to the WAL byte for byte.
    pub async fn append_frame(&self, project: ProjectId, run: RunId, body: Bytes) -> Result<Receipt> {
        let f = frame::decode(&body)?;
        let counts = (!f.counts.series.is_empty()).then_some(f.counts);
        let scalars = if f.scalars.is_empty() { None } else { Some(f.scalars.into_batch()?) };
        let batch = BatchV4 {
            project,
            run,
            attempt: GlobalAttemptId(f.key.attempt),
            writer: WriterId(f.key.writer),
            seq: f.key.seq,
            digest: f.digest,
            scalars,
            fixed_counts: counts,
            frame: Some(body),
        };
        self.metrics.append(batch).await
    }

    pub async fn append_columns(
        &self,
        project: ProjectId,
        run: RunId,
        key: frame::Key,
        scalars: ScalarColumns,
        counts: FixedCountsBatch,
    ) -> Result<Receipt> {
        let batch = BatchV4 {
            project,
            run,
            attempt: GlobalAttemptId(key.attempt),
            writer: WriterId(key.writer),
            seq: key.seq,
            digest: [0; 32],
            scalars: if scalars.is_empty() { None } else { Some(scalars.into_batch()?) },
            fixed_counts: (!counts.series.is_empty()).then_some(counts),
            frame: None,
        };
        self.metrics.append(batch).await
    }

    /// JSON points. Unknown names are interned: counts as counts, and points that carry only a
    /// time as wall-clock metrics.
    pub async fn append_json(&self, project: ProjectId, run: RunId, body: JsonBatch) -> Result<Receipt> {
        let dict = self.runs.metrics(project).await?;
        let mut fresh: HashMap<&str, MetricSpec> = HashMap::new();
        let unknown = |m: &MetricRef| matches!(m, MetricRef::Name(n) if !dict.by_name.contains_key(n.as_str()));
        let timed = body.points.iter().map(|p| (&p.metric, p.step.is_none() && p.time_ms.is_some()));
        let timed = timed.chain(body.series.iter().map(|s| (&s.metric, s.steps.is_empty() && !s.times_ms.is_empty())));
        for (m, wall) in timed.filter(|(m, _)| unknown(m)) {
            if let MetricRef::Name(n) = m {
                fresh.entry(n).or_insert_with(|| if wall { MetricSpec::wall_time(n) } else { MetricSpec::scalar(n) });
            }
        }
        for m in body.fixed_counts.iter().map(|c| &c.metric).filter(|m| unknown(m)) {
            if let MetricRef::Name(n) = m {
                fresh.entry(n).or_insert_with(|| MetricSpec::fixed_counts(n));
            }
        }
        let specs: Vec<MetricSpec> = fresh.into_values().collect();
        let dict = if specs.is_empty() {
            dict
        } else {
            self.runs.intern_metrics(project, &specs).await?;
            self.runs.metrics(project).await?
        };
        let key = frame::Key { attempt: body.attempt, writer: body.writer, seq: body.seq };
        let (scalars, counts) = body.into_columns(|m| Ok(resolve(&dict, m)?.0))?;
        self.append_columns(project, run, key, scalars, counts).await
    }

    // -------------------------------------------------------------------------------- queries

    /// The run's ancestry as of `snapshot` of the run itself.
    pub async fn lineage(&self, run: RunId, snapshot: i64) -> Result<Lineage> {
        let mut links = vec![];
        let (mut next, mut end) = (Some((run, snapshot)), None);
        while let Some((run, snapshot)) = next {
            let graph = self.runs.graph(run).await?;
            let mut first_steps = Vec::with_capacity(graph.attempts.len());
            for a in &graph.attempts {
                first_steps.push(self.metrics.attempt_steps(run, a.id).await?.map(|s| s[0]));
            }
            let parent = graph.parent;
            links.push(Link { graph, snapshot, end, first_steps });
            end = parent.map(|p| p.parent_end());
            next = parent.map(|p| (p.parent_run, p.pinned_snapshot));
            if links.len() > 1000 {
                return Err(Error::Corrupt("the fork chain never ends".into()));
            }
        }
        links.reverse();
        Ok(Lineage { links })
    }

    /// Resolves a [`QueryScope`] for `run` at `snapshot` without requiring `QueryRequest::metrics`.
    pub async fn scope_for(&self, run: RunId, snapshot: i64, view: ViewMode) -> Result<QueryScope> {
        let graph = self.runs.graph(run).await?;
        let lineage = self.lineage(run, snapshot).await?;
        self.scope(graph.project, run, snapshot, view, &lineage)
    }

    fn scope(&self, project: ProjectId, run: RunId, snapshot: i64, view: ViewMode, l: &Lineage) -> Result<QueryScope> {
        Ok(QueryScope {
            project,
            run,
            snapshot,
            view,
            pieces: l.pieces(view)?,
            lineage: l.pieces(ViewMode::Lineage)?,
            metrics: None,
            writers: None,
            step_range: None,
            time_range_ms: None,
            since_snapshot: None,
            precision: trk_core::schema::PrecisionMode::Exact,
        })
    }

    pub async fn resolve(&self, run: RunId, q: &QueryRequest) -> Result<Resolved> {
        q.check()?;
        let graph = self.runs.graph(run).await?;
        let head = self.metrics.head_at_least(run, q.snapshot).await?;
        let snapshot = pinned(q.snapshot, head)?;
        let lineage = self.lineage(run, snapshot).await?;
        let view = q.view_mode(lineage.latest_attempt())?;
        let mut scope = self.scope(graph.project, run, snapshot, view, &lineage)?;
        scope.writers = q.writers.as_ref().map(|w| w.iter().map(|w| WriterId(*w)).collect());
        (scope.step_range, scope.time_range_ms) = (range(q.step_range), range(q.time_range_ms));
        scope.precision = q.precision;
        let truncate_from = q.since_snapshot.and_then(|since| lineage.truncate_from(since));
        // A lineage change moves samples between attempts, so a delta would not cover it.
        scope.since_snapshot = q.since_snapshot.filter(|_| truncate_from.is_none());
        let mut metrics = vec![];
        let mut layers = vec![];
        if !q.metrics.is_empty() {
            let dict = self.runs.metrics(graph.project).await?;
            for (i, m) in q.metrics.iter().enumerate() {
                let metric = resolve(&dict, m)?;
                metrics.push(metric);
                layers.push(Layer { layer: i as i32, metric });
            }
        }
        if !q.groups.is_empty() {
            let contents = self.contents(&scope, lineage.epoch()).await?;
            for key in &q.groups {
                // Folding sorts by key.
                let g = contents.groups.binary_search_by(|g| g.key.as_str().cmp(key)).ok();
                let g = g.ok_or_else(|| Error::NotFound(format!("group '{key}' not found in this run")))?;
                let g = &contents.groups[g];
                for (i, m) in g.members.iter().enumerate() {
                    let metric = contents.metrics[m.input].id;
                    // Groups with several indexes have no single layer axis; number their rows.
                    let axis = if g.kind == GroupKind::LayerAxis { m.axes.first().copied() } else { None };
                    layers.push(Layer { layer: axis.map_or(i as i32, |a| a as i32), metric });
                    metrics.push(metric);
                }
            }
        }
        scope.metrics = (!metrics.is_empty()).then_some(metrics);
        Ok(Resolved { scope, layers, lineage_epoch: lineage.epoch(), truncate_from })
    }

    /// Metrics with data anywhere in the view, and the groups they fold into.
    ///
    /// Listing them reads the index of every segment, which for a run with thousands of metrics
    /// takes longer than answering from the result cache. A query by group needs the list before it
    /// can even look there, so it is kept per snapshot.
    async fn contents(&self, scope: &QueryScope, epoch: i64) -> Result<Arc<Contents>> {
        let key = (scope.run, scope.snapshot, epoch, scope.view);
        if let Some(c) = self.contents.get(&key) {
            return Ok(c);
        }
        self.listed.fetch_add(1, Relaxed);
        let metrics = self.metrics.contents(scope).await?;
        let groups = self.folded(scope.run, &metrics);
        let c = Arc::new(Contents { metrics, groups });
        self.contents.insert(key, c.clone());
        Ok(c)
    }

    fn folded(&self, run: RunId, metrics: &[MetricInfo]) -> Arc<Vec<Group>> {
        let mut h = blake3::Hasher::new();
        for n in metrics.iter().map(|m| &m.name) {
            h.update(n.as_bytes());
            h.update(&[0]);
        }
        let key = h.finalize();
        let mut cache = self.folds.lock();
        if let Some((_, groups)) = cache.get(&run).filter(|c| c.0 == key) {
            return groups.clone();
        }
        let names: Vec<&str> = metrics.iter().map(|m| m.name.as_str()).collect();
        let groups = Arc::new(fold(&names));
        if cache.len() >= 256 {
            cache.clear();
        }
        cache.insert(run, (key, groups.clone()));
        groups
    }

    pub async fn execute(&self, r: &Resolved, q: &QueryRequest) -> Result<Answer> {
        match q.kind {
            QueryKind::Bands => self.metrics.bands(&r.scope, q.max_buckets).await,
            QueryKind::Chart => self.metrics.chart(&r.scope, q.max_buckets).await,
            QueryKind::Summary => self.metrics.summary(&r.scope).await,
            QueryKind::Heatmap => self.metrics.heatmap(&r.scope, &r.layers, q.max_buckets).await,
            QueryKind::RoutingSum => self.metrics.routing_sum(&r.scope, &r.layers).await,
            QueryKind::Find => {
                let test = q.test.ok_or_else(|| Error::invalid("find needs a test"))?;
                self.metrics.find(&r.scope, test, q.limit.unwrap_or(1000).min(MAX_FIND)).await
            }
            QueryKind::Scan => {
                let batches = self.scan(r.scope.clone(), ColumnId::ALL.to_vec(), 256 << 20).await?;
                let batch = concat(batches)?;
                let path = self.metrics.scan_path(&r.scope).await?;
                Ok(Answer { batch, path, width: 1, metadata: vec![] })
            }
        }
    }

    pub async fn query(&self, run: RunId, q: &QueryRequest) -> Result<(Resolved, Answer)> {
        let r = self.resolve(run, q).await?;
        let a = self.execute(&r, q).await?;
        Ok((r, a))
    }

    pub async fn scan(&self, scope: QueryScope, projection: Vec<ColumnId>, budget: usize) -> Result<Vec<RecordBatch>> {
        let deadline = Duration::from_secs(60);
        let req = ColumnarScanRequest { scope, projection, ordered: true, memory_budget_bytes: budget, deadline };
        self.metrics.scan_arrow(req).try_collect().await
    }

    pub async fn run_detail(&self, run: RunId) -> Result<RunDetail> {
        self.run_detail_at(run, None).await
    }

    /// What was known at `snapshot`, or now. State, settings and events are always the current ones.
    pub async fn run_detail_at(&self, run: RunId, snapshot: Option<i64>) -> Result<RunDetail> {
        let record = self.runs.get_run_by_id(run).await?;
        if record.deleted_at.is_some() {
            return Err(Error::NotFound(format!("run {run} not found")));
        }
        let head = self.metrics.head_at_least(run, snapshot).await?;
        let snapshot = pinned(snapshot, head)?;
        let lineage = self.lineage(run, snapshot).await?;
        let all = self.scope(record.project, run, snapshot, ViewMode::AllAttempts, &lineage)?;
        let pieces = lineage.pieces(ViewMode::Lineage)?;
        let contents = self.contents(&all, lineage.epoch()).await?;
        let metrics = &contents.metrics;
        let groups = contents
            .groups
            .iter()
            .map(|g| GroupInfo {
                key: g.key.clone(),
                kind: g.kind,
                metrics: g.members.iter().map(|m| metrics[m.input].id).collect(),
                axes: g.members.iter().map(|m| m.axes.clone()).collect(),
            })
            .collect();
        let mut attempts = vec![];
        let mut writers: Vec<WriterInfo> = vec![];
        let mut schemas = vec![];
        let mut events = vec![];
        for l in &lineage.links {
            let inherited = l.graph.run != run;
            for a in l.graph.attempts.iter().filter(|a| a.created_rev <= l.snapshot && !a.deleted) {
                let steps = self.metrics.attempt_steps(l.graph.run, a.id).await?;
                let shown = pieces.iter().find(|p| p.attempt == a.id).and_then(|p| p.step_range.clone());
                // A fork point hides steps too, but those belong to the parent's own history.
                let end = l.end.unwrap_or(i64::MAX);
                let abandoned_from = match (steps, shown) {
                    (Some([first, last]), Some(r)) if r.is_empty() => Some(first).filter(|f| *f < end && *f <= last),
                    (Some([_, last]), Some(r)) => Some(r.end).filter(|e| *e <= last && *e < end),
                    _ => None,
                };
                attempts.push(AttemptInfo {
                    record: a.clone(),
                    run_name: l.graph.name.to_string(),
                    inherited,
                    steps,
                    abandoned_from,
                });
            }
            schemas.extend(l.graph.schemas.iter().map(|(id, s)| SchemaInfo {
                run: l.graph.run.0,
                id: *id,
                spec: (**s).clone(),
            }));
            events.extend(self.runs.events(l.graph.run).await?);
        }
        for l in lineage.links.iter().rev() {
            for w in &l.graph.writers {
                let known = writers.iter().find(|x| x.record.logical_slot == w.logical_slot).map(|x| x.canonical);
                writers.push(WriterInfo { record: w.clone(), canonical: known.unwrap_or(w.id.0) });
            }
        }
        events.sort_by_key(|e| (e.time_ms, e.id));
        let parent = match record.history_parent {
            None => None,
            Some(link) => {
                let weights = |i: &&trk_core::CheckpointInput| i.role == trk_core::CheckpointRole::Weights;
                Some(ParentInfo {
                    name: self.runs.get_run_by_id(link.parent_run).await?.name,
                    link,
                    weights_averaged: record.checkpoint_inputs.iter().filter(weights).count(),
                })
            }
        };
        Ok(RunDetail {
            run: record,
            snapshot,
            lineage_epoch: lineage.epoch(),
            watermarks: self.metrics.watermarks(run).await?,
            parent,
            attempts,
            writers,
            pieces,
            metrics: metrics.clone(),
            groups,
            schemas,
            events,
            traces: self.traces(run).await?,
            rollouts: self.rollout_steps(run).await?,
        })
    }

    // ---------------------------------------------------------------------------- maintenance

    /// Seals a run and refreshes what the runs table shows about its history.
    pub async fn seal(&self, run: RunId) -> Result<usize> {
        let sealed = self.metrics.seal(run).await?;
        if sealed > 0 {
            self.recount(run).await?;
        }
        Ok(sealed)
    }

    /// Counts spikes and NaNs in the `lineage` view and records the extremes of the headline metrics.
    pub async fn recount(&self, run: RunId) -> Result<()> {
        let mut q = QueryRequest::new(QueryKind::Find);
        q.limit = Some(MAX_FIND);
        let mut counts = [0, 0];
        for (n, test) in counts.iter_mut().zip([Test::Spike(Spike::default()), Test::Nan]) {
            q.test = Some(test);
            *n = self.query(run, &q).await?.1.batch.num_rows() as i32;
        }
        let dict = self.runs.metrics(self.runs.graph(run).await?.project).await?;
        let mut q = QueryRequest::new(QueryKind::Summary);
        let known = headline_metrics().into_iter().filter_map(|m| dict.by_name.get(m));
        let scalar = known.filter(|m| dict.by_id.get(*m).is_some_and(|d| d.spec.kind == MetricKind::Scalar));
        q.metrics = scalar.map(|m| MetricRef::Id(m.0)).collect();
        let mut extremes: BTreeMap<i32, [f64; 2]> = BTreeMap::new();
        if !q.metrics.is_empty() {
            let b = self.query(run, &q).await?.1.batch;
            let floats = |name: &str| b.column_by_name(name).and_then(|c| c.as_primitive_opt::<Float64Type>());
            let metric = b.column_by_name("metric").and_then(|c| c.as_primitive_opt::<Int32Type>());
            if let (Some(metric), Some(min), Some(max)) = (metric, floats("minimum"), floats("maximum")) {
                for i in 0..b.num_rows() {
                    let e = extremes.entry(metric.value(i)).or_insert([f64::NAN; 2]);
                    // `min` and `max` skip NaN, so a writer without numbers changes nothing.
                    *e = [e[0].min(min.value(i)), e[1].max(max.value(i))];
                }
            }
        }
        let name = |m: i32| dict.by_id.get(&MetricId(m)).map(|d| d.spec.name.clone());
        let live = LiveSummary {
            spike_count: Some(counts[0]),
            nan_count: Some(counts[1]),
            extremes: extremes
                .into_iter()
                .filter(|e| !e.1[0].is_nan())
                .filter_map(|(m, e)| Some((name(m)?, e)))
                .collect(),
            ..LiveSummary::default()
        };
        self.runs.commit_seal(&SealCommit { run, live, ..SealCommit::default() }).await?;
        if let Ok(r) = self.runs.get_run_by_id(run).await {
            self.events.emit(StoreEvent::RunDetail {
                project: r.project,
                run,
                lineage_changed: false,
                state: r.state,
                deleted: r.deleted_at.is_some(),
            });
        }
        Ok(())
    }

    /// Keeps a file that belongs to a run, such as its console log. A later upload replaces it.
    /// Text is scrubbed of credentials first.
    pub async fn save_file(&self, run: RunId, name: &str, data: Bytes) -> Result<()> {
        if self.read_only {
            return Err(Error::Unsupported("the store is open read-only".into()));
        }
        let safe = |part: &str| {
            !matches!(part, "" | "." | "..")
                && part.len() <= 200
                && !part.contains(|c: char| c == '\\' || c.is_control())
        };
        if name.len() > 1024 || !name.split('/').all(safe) {
            return Err(Error::Invalid("the file name is not a plain relative path".into()));
        }
        self.runs.get_run_by_id(run).await?;
        let (io, path) = (self.blobs.clone(), format!("files/{run}/{name}"));
        blocking(move || {
            let clean = std::str::from_utf8(&data).ok().map(trk_core::redact::document);
            io.put(&path, clean.as_ref().map_or(&data[..], |t| t.as_bytes()))
        })
        .await
    }

    /// Deletes every object of the store. For scratch stores; the catalog goes separately.
    #[doc(hidden)]
    pub async fn wipe(&self) -> Result<()> {
        let io = self.blobs.clone();
        blocking(move || {
            let all: Vec<String> = io.list("")?.into_iter().map(|f| f.0).collect();
            io.remove(&all)
        })
        .await
    }

    /// Files under the data directory that no manifest row needs any more.
    pub async fn garbage(&self, grace: Duration) -> Result<Garbage> {
        let parts = self.runs.all_parts().await?;
        let io = self.blobs.clone();
        let cutoff = now_ms() - grace.as_millis() as i64;
        let files = blocking(move || Ok([io.list("segments")?, io.list("tables")?].concat())).await?;
        let tables = self.runs.all_tables().await?;
        let mut known: HashMap<&str, Option<i64>> = HashMap::new();
        for p in &parts {
            known.insert(&p.path, p.retired_at);
            if let Some(s) = &p.sidecar {
                known.insert(s, p.retired_at);
            }
        }
        known.extend(tables.iter().map(|t| (t.path.as_str(), t.retired_at)));
        let mut out = Garbage::default();
        for (path, bytes, modified) in files {
            let item = GarbageFile { path: path.clone(), bytes };
            match known.get(path.as_str()) {
                Some(None) => out.live_bytes += bytes,
                Some(Some(at)) if *at <= cutoff => out.retired.push(item),
                // Written by a seal that never reached the manifest.
                None if modified <= cutoff => out.orphans.push(item),
                _ => out.in_grace += 1,
            }
        }
        out.retired.sort_by(|a, b| a.path.cmp(&b.path));
        out.orphans.sort_by(|a, b| a.path.cmp(&b.path));
        Ok(out)
    }
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct GarbageFile {
    pub path: String,
    pub bytes: u64,
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct Garbage {
    /// Replaced by compaction or deleted, and past the grace period.
    pub retired: Vec<GarbageFile>,
    /// Never committed to the manifest.
    pub orphans: Vec<GarbageFile>,
    /// Unneeded, but too recent to touch.
    pub in_grace: usize,
    pub live_bytes: u64,
}

fn pinned(wanted: Option<i64>, head: i64) -> Result<i64> {
    match wanted {
        Some(s) if !(0..=head).contains(&s) => Err(Error::Invalid(format!("the run is at snapshot {head}, not {s}"))),
        s => Ok(s.unwrap_or(head)),
    }
}

fn resolve(dict: &MetricDict, m: &MetricRef) -> Result<MetricId> {
    match m {
        MetricRef::Id(id) if dict.by_id.contains_key(&MetricId(*id)) => Ok(MetricId(*id)),
        MetricRef::Id(id) => Err(Error::NotFound(format!("metric id {id} not found"))),
        MetricRef::Name(n) => {
            dict.by_name.get(n.as_str()).copied().ok_or_else(|| Error::NotFound(format!("metric '{n}' not found")))
        }
    }
}

pub fn concat(batches: Vec<RecordBatch>) -> Result<RecordBatch> {
    match batches.first() {
        None => trk_core::schema::Scan::default().into_batch(),
        Some(first) => {
            // Batches may differ in whether a column holds nulls, but never in type.
            let schema = first.schema();
            Ok(arrow_select::concat::concat_batches(&schema, &batches)?)
        }
    }
}

/// Renews cluster run leases on an independent loop so slow sealing or compaction never stalls
/// lease renewal.
async fn renew_leases_loop(metrics: Arc<dyn MetricStoreV4>, ttl: Duration) {
    // Two renewals may fail before a lease runs out.
    let mut leases = tokio::time::interval(ttl / 3);
    leases.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        leases.tick().await;
        if let Err(e) = metrics.renew_leases().await {
            tracing::warn!("could not renew leases: {e}");
        }
    }
}

/// Seals due runs, merges small segments and keeps the runs table current.
async fn maintain(store: Weak<Store>, metrics: Arc<dyn MetricStoreV4>, runs: Arc<dyn RunStoreV4>) {
    let mut tick = tokio::time::interval(Duration::from_millis(500));
    // Well inside the 30 s after which a run counts as silent.
    let mut samples = tokio::time::interval(Duration::from_secs(5));
    samples.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let pressure = metrics.pressure();
    loop {
        tokio::select! {
            _ = tick.tick() => {}
            _ = samples.tick() => {
                runs.touch_samples().await;
                continue;
            }
            _ = async {
                match &pressure {
                    Some(n) => n.notified().await,
                    None => std::future::pending::<()>().await,
                }
            } => {}
        }
        let Some(store) = store.upgrade() else { return };
        if let Err(e) = metrics.refresh_live().await {
            tracing::warn!("could not refresh live summaries: {e}");
        }
        for run in metrics.due() {
            if let Err(e) = store.seal(run).await {
                tracing::error!("sealing run {run} failed and will be retried: {e}");
            }
        }
        for run in metrics.needs_compaction(8) {
            if let Err(e) = store.metrics.compact(run, 8).await {
                tracing::error!("compacting run {run} failed and will be retried: {e}");
            }
        }
    }
}

fn check_db_identity(
    db_store_id: &Option<String>,
    known: &Option<Identity>,
    has_heads: bool,
    data: &Path,
) -> Result<()> {
    match (db_store_id, known) {
        (Some(db), Some(dir)) if *db != dir.store_id => {
            Err(Error::Conflict(format!("the database describes another data directory than {}", data.display())))
        }
        (Some(_), None) if has_heads => Err(Error::Conflict(format!(
            "the database already describes a store whose files are not in {}; pass its --data, or \
             start over with `docker compose down -v`",
            data.display()
        ))),
        // Run ids would restart at 1 and collide with what the directory already holds.
        (None, Some(_)) if holds_data(data) => Err(Error::Conflict(format!(
            "{} belongs to a database that no longer exists; pass another --data",
            data.display()
        ))),
        _ => Ok(()),
    }
}

/// Deduplicates `ClickHouseClient` instances and runs `ensure_schema()` once per distinct config
/// during `Store::open` / `Store::join`.
#[cfg(feature = "clickhouse")]
#[derive(Default)]
struct ClickHousePool {
    clients: Vec<(ClickHouseConfig, ClickHouseClient)>,
}

#[cfg(feature = "clickhouse")]
impl ClickHousePool {
    async fn get_or_init(&mut self, cfg: &ClickHouseConfig, init_schema: bool) -> Result<ClickHouseClient> {
        if let Some((_, existing)) = self.clients.iter().find(|(c, _)| c == cfg) {
            return Ok(existing.clone());
        }
        let client = ClickHouseClient::new(cfg.clone())?;
        if init_schema {
            ensure_schema(&client).await?;
        }
        self.clients.push((cfg.clone(), client.clone()));
        Ok(client)
    }

    fn primary(&self) -> Option<ClickHouseClient> {
        self.clients.first().map(|(_, c)| c.clone())
    }
}

async fn open_metrics(
    cfg: &StoreConfig,
    runs: Arc<dyn RunStoreV4>,
    blobs: Arc<dyn BlobStore>,
    node: Option<Arc<Node>>,
    #[cfg(feature = "clickhouse")] ch_pool: &mut ClickHousePool,
) -> Result<Arc<dyn MetricStoreV4>> {
    match &cfg.backends.metrics {
        MetricBackend::NativeParquet => {
            let engine = match node {
                Some(node) => Engine::join(runs, blobs, node, cfg.engine.clone(), cfg.read_only),
                None => Engine::open(runs, blobs, cfg.data.join("wal"), cfg.engine.clone(), cfg.read_only).await?,
            };
            Ok(engine)
        }
        #[cfg(feature = "clickhouse")]
        MetricBackend::ClickHouse(ch) => {
            let client = ch_pool.get_or_init(ch, !cfg.read_only).await?;
            Ok(Arc::new(ClickHouseMetricStore::new(runs, client, node, cfg.read_only)))
        }
        #[cfg(feature = "clickhouse")]
        MetricBackend::ParquetMirroredToClickHouse(ch) => {
            let client = ch_pool.get_or_init(ch, !cfg.read_only).await?;
            let primary: Arc<dyn MetricStoreV4> = match node {
                Some(node) => Engine::join(runs.clone(), blobs, node, cfg.engine.clone(), cfg.read_only),
                None => {
                    Engine::open(runs.clone(), blobs, cfg.data.join("wal"), cfg.engine.clone(), cfg.read_only).await?
                }
            };
            Ok(Arc::new(MirroredMetricStore::open(primary, runs, client).await?))
        }
    }
}

async fn open_blobs(cfg: &StoreConfig, prefix: &str, holds_segments: bool) -> Result<Arc<dyn BlobStore>> {
    let read_only = cfg.read_only;
    let base: Arc<dyn BlobStore> = match cfg.resolved_blobs() {
        BlobBackend::Local => Arc::new(LocalIo::new(cfg.data.clone())),
        BlobBackend::S3(s3) => {
            let (scratch, prefix) = (cfg.data.join("staging"), prefix.to_owned());
            let cache = cfg.engine.tile_cache_bytes / 2;
            let io = blocking(move || {
                let io = ObjectIo::open(&s3, &prefix, &scratch, cache)?;
                if !io.exists(MARKER)? {
                    if holds_segments {
                        return Err(Error::Conflict(format!(
                            "the database describes a cluster whose objects are not in bucket '{}'; point \
                             TRK_S3_ENDPOINT and TRK_S3_BUCKET at them, or start over with an empty database",
                            s3.bucket
                        )));
                    }
                    if !read_only {
                        io.put(MARKER, prefix.as_bytes())?;
                    }
                }
                Ok(io)
            })
            .await?;
            Arc::new(io)
        }
        BlobBackend::Gcs(gcs) => {
            #[cfg(feature = "cloud-storage")]
            {
                let (scratch, prefix) = (cfg.data.join("staging"), prefix.to_owned());
                let cache = cfg.engine.tile_cache_bytes / 2;
                let io = blocking(move || {
                    let io = ObjectIo::open_gcs(&gcs, &prefix, &scratch, cache)?;
                    if !io.exists(MARKER)? {
                        if holds_segments {
                            return Err(Error::Conflict(format!(
                                "the database describes a cluster whose objects are not in GCS bucket '{}'",
                                gcs.bucket
                            )));
                        }
                        if !read_only {
                            io.put(MARKER, prefix.as_bytes())?;
                        }
                    }
                    Ok(io)
                })
                .await?;
                Arc::new(io)
            }
            #[cfg(not(feature = "cloud-storage"))]
            {
                let _ = gcs;
                return Err(Error::Unsupported("trk-store was built without the `cloud-storage` feature".into()));
            }
        }
        BlobBackend::Azure(azure) => {
            #[cfg(feature = "cloud-storage")]
            {
                let (scratch, prefix) = (cfg.data.join("staging"), prefix.to_owned());
                let cache = cfg.engine.tile_cache_bytes / 2;
                let io = blocking(move || {
                    let io = ObjectIo::open_azure(&azure, &prefix, &scratch, cache)?;
                    if !io.exists(MARKER)? {
                        if holds_segments {
                            return Err(Error::Conflict(format!(
                                "the database describes a cluster whose objects are not in Azure container '{}'",
                                azure.container
                            )));
                        }
                        if !read_only {
                            io.put(MARKER, prefix.as_bytes())?;
                        }
                    }
                    Ok(io)
                })
                .await?;
                Arc::new(io)
            }
            #[cfg(not(feature = "cloud-storage"))]
            {
                let _ = azure;
                return Err(Error::Unsupported("trk-store was built without the `cloud-storage` feature".into()));
            }
        }
    };
    if let Some(nvme) = &cfg.backends.nvme_cache {
        let nvme = nvme.clone();
        let wrapped = blocking(move || CachedBlobStore::open(base, &nvme)).await?;
        Ok(Arc::new(wrapped))
    } else {
        Ok(base)
    }
}
