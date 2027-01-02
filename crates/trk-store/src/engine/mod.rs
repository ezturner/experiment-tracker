//! The metric engine: commit log, live tail, Parquet segments, pyramids and queries.
//!
//! In a cluster every node can read every run, but only the holder of a run's lease changes it. The
//! others rebuild their view whenever the manifest moves, and follow the commit log in between.

pub mod compact;
pub mod counts;
pub mod find;
pub mod io;
pub mod mem;
pub mod query;
pub mod routing;
pub mod rows;
pub mod scan;
pub mod segment;
pub mod sidecar;
pub mod wal;
pub mod write;

use crate::{
    catalog::RunGraph,
    cluster::{self, Node},
    events::{EventBus, StoreEvent},
    traits::*,
};
use arrow_array::RecordBatch;
use async_trait::async_trait;
use futures::stream::BoxStream;
use io::SegmentIo;
use mem::{LiveCounts, LiveScalars, MemTable};
use parking_lot::RwLock;
use rustc_hash::{FxHashMap, FxHashSet};
use segment::{Segment, TileCache};
use std::{
    collections::BTreeMap,
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering::Relaxed},
    },
};
use tokio::sync::{Notify, oneshot};
use trk_core::{
    BatchV4, Clock, Error, GlobalAttemptId, MetricId, MetricKind, NULL, Receipt, Result, RunId, ScalarColumns,
    ScalarView, SchemaOrPlacementSpec, ViewMode, Watermarks, WriterId,
    api::{MetricInfo, Test},
    check_step,
    frame::{self, Frame, Key},
};
use wal::{Body, Counters, Job, Wal};

/// Receipts kept per `(attempt, writer)`. A retry older than this is refused, not re-applied.
const RECEIPTS: usize = 4096;
/// Idle runs beyond this many are dropped from memory, least recently used first.
const MAX_HOT: usize = 4096;

#[derive(Clone, Debug)]
pub struct EngineOptions {
    pub live_ring_bytes: usize,
    pub tile_cache_bytes: u64,
    /// Seal a run once its live tail reaches this size or age.
    pub seal_bytes: usize,
    pub seal_age_ms: i64,
    /// Minimum age before background compaction may drop superseded rows and advance `snapshot_floor`.
    pub snapshot_retention: std::time::Duration,
}

impl Default for EngineOptions {
    fn default() -> Self {
        Self {
            live_ring_bytes: 1 << 30,
            tile_cache_bytes: 512 << 20,
            seal_bytes: 64 << 20,
            seal_age_ms: 5 * 60_000,
            snapshot_retention: std::time::Duration::from_secs(3600),
        }
    }
}

#[derive(Default)]
struct WriterReceipts {
    min_retained_seq: i64,
    by_seq: BTreeMap<i64, (i64, [u8; 32])>,
}

struct HotState {
    /// Newest visible revision.
    head: i64,
    /// Everything up to here is in segments.
    covered: i64,
    floor: i64,
    segments: Arc<Vec<Arc<Segment>>>,
    active: Arc<RwLock<MemTable>>,
    /// Frozen while it is being written out, with the revision it covers.
    sealing: Option<(Arc<RwLock<MemTable>>, i64)>,
    /// Newest revision that is in a segment or in `active`. Unlike `head` it never counts one that
    /// only the catalog has heard of, so a batch that arrives twice is recognized.
    applied: i64,
    receipts: FxHashMap<(i32, i32), WriterReceipts>,
    /// Step extent per attempt.
    steps: BTreeMap<i32, [i64; 2]>,
}

/// One run held in memory.
pub struct Hot {
    pub project: trk_core::ProjectId,
    pub run: RunId,
    state: RwLock<HotState>,
    /// Clocks of the metrics seen so far.
    dict: RwLock<Arc<MetricDict>>,
    /// Serializes sealing, compaction and attempt deletion.
    maintenance: tokio::sync::Mutex<()>,
    dirty: AtomicBool,
    used: AtomicI64,
    /// Catalog version this was built from.
    version: u64,
    /// Set when the commit log and this may disagree. It is then loaded again.
    pub(crate) stale: AtomicBool,
    /// When the commit log was last asked for batches of other nodes.
    followed: tokio::sync::Mutex<i64>,
}

/// A consistent set of sources for one query.
#[derive(Clone)]
pub struct View {
    pub head: i64,
    pub floor: i64,
    pub segments: Arc<Vec<Arc<Segment>>>,
    /// Frozen first, then active.
    pub tables: Vec<Arc<RwLock<MemTable>>>,
}

/// Facts about a batch that has just become durable.
pub struct Published {
    pub digest: [u8; 32],
    pub revision: i64,
    pub received_ms: i64,
}

fn clock_of(dict: &MetricDict, metric: i32) -> Clock {
    dict.by_id.get(&MetricId(metric)).map_or(Clock::Step, |m| m.spec.clock)
}

impl Hot {
    pub fn head(&self) -> i64 {
        self.state.read().head
    }

    pub fn applied(&self) -> i64 {
        self.state.read().applied
    }

    /// The receipt of an earlier batch, or an error when it is too old to tell.
    fn receipt(&self, attempt: i32, writer: i32, seq: i64) -> Result<Option<(i64, [u8; 32])>> {
        let s = self.state.read();
        let Some(r) = s.receipts.get(&(attempt, writer)) else { return Ok(None) };
        if let Some(found) = r.by_seq.get(&seq) {
            return Ok(Some(*found));
        }
        if seq < r.min_retained_seq {
            return Err(Error::Conflict(format!("seq {seq} is older than the receipts kept for this writer")));
        }
        Ok(None)
    }

    fn receipt_for(&self, snapshot: i64, duplicate: bool) -> Receipt {
        Receipt { snapshot, duplicate, watermarks: self.watermarks() }
    }

    fn watermarks(&self) -> Watermarks {
        // Received, durable and visible are one moment here: a batch is published right after its
        // sync, and acknowledged after that.
        let step = self.state.read().steps.last_key_value().map(|(_, s)| s[1]);
        Watermarks { received_step: step, durable_step: step, visible_step: step, remote_step: None }
    }

    fn publish(&self, p: Published, f: &Frame) -> usize {
        let dict = self.dict.read().clone();
        let mut s = self.state.write();
        if p.revision <= s.applied {
            return 0;
        }
        s.applied = p.revision;
        let mut steps: Option<[i64; 2]> = None;
        let mut widen = |step: i64| {
            let s = steps.get_or_insert([step, step]);
            *s = [s[0].min(step), s[1].max(step)];
        };
        for (m, step) in f.scalars.metric.iter().zip(&f.scalars.step) {
            if *step != NULL && clock_of(&dict, *m) == Clock::Step {
                widen(*step);
            }
        }
        f.counts.series.iter().flat_map(|c| &c.steps).for_each(|step| widen(*step));
        if let Some([lo, hi]) = steps {
            let s = s.steps.entry(f.key.attempt).or_insert([lo, hi]);
            *s = [s[0].min(lo), s[1].max(hi)];
        }
        let mut table = s.active.write();
        if table.is_empty() {
            table.since_ms = p.received_ms;
        }
        let clock = |m| clock_of(&dict, m);
        let bytes = table.insert(f.key.attempt, f.key.writer, f.key.seq, p.revision, &f.scalars, &f.counts, clock);
        drop(table);
        let r = s.receipts.entry((f.key.attempt, f.key.writer)).or_default();
        r.by_seq.insert(f.key.seq, (p.revision, p.digest));
        s.head = s.head.max(p.revision);
        self.dirty.store(true, Relaxed);
        bytes
    }

    fn publish_bump(&self, revision: i64) {
        let mut s = self.state.write();
        s.head = s.head.max(revision);
        s.applied = s.applied.max(revision);
    }

    pub fn view(&self) -> View {
        let s = self.state.read();
        let tables = s.sealing.iter().map(|(t, _)| t.clone()).chain([s.active.clone()]).collect();
        View { head: s.head, floor: s.floor, segments: s.segments.clone(), tables }
    }
}

pub struct Engine {
    runs: Arc<dyn RunStoreV4>,
    io: Arc<dyn SegmentIo>,
    hot: RwLock<FxHashMap<RunId, Arc<Hot>>>,
    loading: tokio::sync::Mutex<()>,
    /// `None` when the store is open for inspection only.
    log: Option<Log>,
    node: Option<Arc<Node>>,
    counters: Arc<Counters>,
    cache: TileCache,
    options: EngineOptions,
    seals: AtomicU64,
    compactions: AtomicU64,
    /// Distinguishes files written in the same millisecond.
    serial: AtomicU64,
    /// Signalled when the live ring passes its soft limit.
    pub pressure: Arc<Notify>,
    events: Arc<EventBus>,
    /// Initial valid byte offsets of WAL files replayed at startup (used by read-only tailing).
    initial_wal_offsets: RwLock<BTreeMap<u64, u64>>,
    /// Timestamp of the last `refresh_live` run, used to coalesce concurrent fleet-patch refreshes.
    last_live_refresh_ms: AtomicI64,
}

/// Where batches become durable before they are acknowledged.
pub(crate) enum Log {
    Local(Wal),
    Shared(cluster::BatchLog),
}

/// How long a view of another node's run may go without asking for new batches.
const FOLLOW_MS: i64 = 100;

pub(crate) async fn blocking<T: Send + 'static>(f: impl FnOnce() -> Result<T> + Send + 'static) -> Result<T> {
    tokio::task::spawn_blocking(f).await.map_err(|e| {
        tracing::error!("storage task failed: {e}");
        Error::Unavailable("a storage task failed".into())
    })?
}

impl Engine {
    fn new(runs: Arc<dyn RunStoreV4>, io: Arc<dyn SegmentIo>, options: EngineOptions) -> Self {
        Self {
            runs,
            io,
            hot: RwLock::default(),
            loading: tokio::sync::Mutex::default(),
            log: None,
            node: None,
            counters: Arc::default(),
            cache: moka::sync::Cache::builder()
                .max_capacity(options.tile_cache_bytes)
                .weigher(|_, t: &Arc<sidecar::Tiles>| t.weight().min(u32::MAX as usize) as u32)
                .build(),
            options,
            seals: AtomicU64::new(0),
            compactions: AtomicU64::new(0),
            serial: AtomicU64::new(0),
            pressure: Arc::new(Notify::new()),
            events: Arc::new(EventBus::new()),
            initial_wal_offsets: RwLock::default(),
            last_live_refresh_ms: AtomicI64::new(0),
        }
    }

    /// Opens the engine and replays whatever the last process had not sealed.
    pub async fn open(
        runs: Arc<dyn RunStoreV4>,
        io: Arc<dyn SegmentIo>,
        wal_dir: PathBuf,
        options: EngineOptions,
        read_only: bool,
    ) -> Result<Arc<Self>> {
        let heads = runs.all_heads().await?;
        let dir = wal_dir.clone();
        type Replayed = (Vec<(RunId, i64, i64, Option<Frame>)>, wal::Files, u64);
        let (records, files, last): Replayed = blocking(move || {
            let mut records = vec![];
            let (files, last) = wal::replay(&dir, |r| {
                match heads.get(&r.run) {
                    Some(h) if r.revision > h.covered_rev => {
                        let f = r.frame.map(frame::decode).transpose();
                        let f = f.map_err(|e| Error::Corrupt(format!("WAL record: {e}")))?;
                        records.push((r.run, r.revision, r.received_ms, f));
                    }
                    Some(_) => {}
                    None => tracing::warn!("skipping a WAL record of unknown run {}", r.run),
                }
                Ok(())
            })?;
            Ok((records, files, last))
        })
        .await?;
        let mut engine = Self::new(runs, io, options);
        let counters = engine.counters.clone();
        if !records.is_empty() {
            tracing::info!("replaying {} WAL records", records.len());
        }
        for (run, revision, received_ms, frame) in records {
            let hot = engine.hot(run).await?;
            let Some(f) = frame else {
                hot.publish_bump(revision);
                continue;
            };
            let graph = engine.runs.graph(run).await?;
            if graph.attempt(GlobalAttemptId(f.key.attempt)).is_none_or(|a| a.deleted) {
                hot.publish_bump(revision);
                continue;
            }
            let bytes = hot.publish(Published { digest: f.digest, revision, received_ms }, &f);
            counters.live_bytes.fetch_add(bytes, Relaxed);
        }
        *engine.initial_wal_offsets.write() = files.offsets();
        if !read_only {
            engine.log = Some(Log::Local(Wal::start(wal_dir, files, last, counters, engine.events.clone())?));
        }
        Ok(Arc::new(engine))
    }

    /// The engine of one node among several. Nothing is replayed: whoever needs a run reads its tail.
    pub fn join(
        runs: Arc<dyn RunStoreV4>,
        io: Arc<dyn SegmentIo>,
        node: Arc<Node>,
        options: EngineOptions,
        read_only: bool,
    ) -> Arc<Self> {
        let mut engine = Self::new(runs, io, options);
        if !read_only {
            engine.log = Some(Log::Shared(cluster::BatchLog::start(
                node.clone(),
                engine.counters.clone(),
                engine.events.clone(),
            )));
        }
        engine.node = Some(node);
        Arc::new(engine)
    }

    pub fn events(&self) -> &Arc<EventBus> {
        &self.events
    }

    pub(crate) fn initial_wal_offsets(&self) -> BTreeMap<u64, u64> {
        self.initial_wal_offsets.read().clone()
    }

    pub(crate) fn evict_run(&self, run: RunId) {
        self.evict(run);
    }

    pub(crate) fn evict_all(&self) {
        self.hot.write().clear();
    }

    /// Wakes remote-pod subscribers when another cluster node commits batches to `trk_wal`.
    pub(crate) async fn notify_remote(&self, runs: &[RunId]) {
        let Some(node) = &self.node else { return };
        let targets: Vec<Arc<Hot>> = if runs.is_empty() {
            self.hot.read().values().filter(|h| !node.holds(h.run)).cloned().collect()
        } else {
            let hot = self.hot.read();
            runs.iter().filter(|r| !node.holds(**r)).filter_map(|r| hot.get(r).cloned()).collect()
        };
        let now = crate::now_ms();
        for h in targets {
            let before = h.head();
            // Force immediate follow instead of waiting FOLLOW_MS.
            *h.followed.lock().await = 0;
            match self.follow(node, &h, true).await {
                Ok(true) => {
                    let after = h.head();
                    if after > before {
                        self.events.emit(StoreEvent::RunMetrics {
                            project: h.project,
                            run: h.run,
                            snapshot: after,
                            watermarks: h.watermarks(),
                            received_ms: now,
                        });
                    }
                }
                Ok(false) => {
                    // Sealed by owner; evict so the next read reloads segments, and notify listeners.
                    self.evict(h.run);
                    if let Ok(fresh) = self.hot(h.run).await {
                        self.events.emit(StoreEvent::RunMetrics {
                            project: fresh.project,
                            run: fresh.run,
                            snapshot: fresh.head(),
                            watermarks: fresh.watermarks(),
                            received_ms: now,
                        });
                    }
                }
                Err(e) => tracing::warn!("following remote run {} failed: {e}", h.run),
            }
        }
        // Runs not hot on this node yet (e.g. a viewer watching a run whose segments weren't loaded):
        if !runs.is_empty() && self.events.subscribers() > 0 {
            let missing: Vec<RunId> = {
                let hot = self.hot.read();
                runs.iter().copied().filter(|r| !node.holds(*r) && !hot.contains_key(r)).collect()
            };
            for run in missing {
                if let Ok(fresh) = self.hot(run).await {
                    self.events.emit(StoreEvent::RunMetrics {
                        project: fresh.project,
                        run: fresh.run,
                        snapshot: fresh.head(),
                        watermarks: fresh.watermarks(),
                        received_ms: now,
                    });
                }
            }
        }
    }

    /// Reads newly appended local WAL records in read-only `--dir` mode and applies them in place.
    ///
    /// When `evict_all` is true (catalog journal rollover), clears all hot state and replays WAL
    /// files from offset 0 so unsealed batches are never dropped. When `evicted_runs` is non-empty
    /// (seal/compaction), replays WAL files from offset 0 for those runs before advancing `offsets`,
    /// preserving any unsealed batches written between the seal cut and publish.
    pub(crate) async fn tail_wal(
        &self,
        wal_dir: PathBuf,
        offsets: &mut BTreeMap<u64, u64>,
        evicted_runs: &FxHashSet<RunId>,
        evict_all: bool,
    ) -> Result<Vec<StoreEvent>> {
        if evict_all {
            self.evict_all();
            offsets.clear();
        }
        let heads = self.runs.all_heads().await?;
        let mut cur = offsets.clone();
        let replay_filter = (!evict_all && !evicted_runs.is_empty()).then(|| evicted_runs.clone());
        type Tailed = (Vec<(RunId, i64, i64, Option<Frame>)>, BTreeMap<u64, u64>);
        let (records, next_offsets): Tailed = blocking(move || {
            let mut records = vec![];
            if let Some(filter) = replay_filter {
                let mut from_zero = BTreeMap::new();
                wal::tail(&wal_dir, &mut from_zero, |r| {
                    if filter.contains(&r.run) && heads.get(&r.run).is_some_and(|h| r.revision > h.covered_rev) {
                        let f = r.frame.map(frame::decode).transpose();
                        let f = f.map_err(|e| Error::Corrupt(format!("WAL record: {e}")))?;
                        records.push((r.run, r.revision, r.received_ms, f));
                    }
                    Ok(())
                })?;
            }
            let prev_offsets = cur.clone();
            let mut saw_unknown_run = false;
            wal::tail(&wal_dir, &mut cur, |r| {
                match heads.get(&r.run) {
                    Some(h) if r.revision > h.covered_rev => {
                        let f = r.frame.map(frame::decode).transpose();
                        let f = f.map_err(|e| Error::Corrupt(format!("WAL record: {e}")))?;
                        records.push((r.run, r.revision, r.received_ms, f));
                    }
                    Some(_) => {}
                    None => {
                        // Writer may have logged to WAL right before our catalog read saw the new run;
                        // hold the previous offsets so the next tail picks up the batch once catalog catches up.
                        saw_unknown_run = true;
                    }
                }
                Ok(())
            })?;
            if saw_unknown_run {
                cur = prev_offsets;
            }
            Ok((records, cur))
        })
        .await?;
        *offsets = next_offsets;
        if records.is_empty() {
            return Ok(vec![]);
        }
        let mut touched: FxHashMap<RunId, Arc<Hot>> = FxHashMap::default();
        for (run, revision, received_ms, frame) in records {
            let hot = self.hot(run).await?;
            // Compare against `applied` (not `head`): `Op::Attempt` raises catalog `head` ahead of
            // unsealed WAL revisions, while `applied` tracks what is actually loaded in memory/segments.
            if revision <= hot.applied() {
                continue;
            }
            match frame {
                None => hot.publish_bump(revision),
                Some(f) => {
                    let graph = self.runs.graph(run).await?;
                    *hot.dict.write() = self.runs.metrics(graph.project).await?;
                    if graph.attempt(GlobalAttemptId(f.key.attempt)).is_none_or(|a| a.deleted) {
                        hot.publish_bump(revision);
                    } else {
                        let bytes = hot.publish(Published { digest: f.digest, revision, received_ms }, &f);
                        self.counters.live_bytes.fetch_add(bytes, Relaxed);
                    }
                }
            }
            touched.insert(run, hot);
        }
        let now = crate::now_ms();
        let mut emitted = Vec::with_capacity(touched.len());
        for (run, hot) in touched {
            let live = hot.live_summary();
            let _ = self.runs.update_live(run, &live).await;
            let ev = StoreEvent::RunMetrics {
                project: hot.project,
                run,
                snapshot: hot.head(),
                watermarks: hot.watermarks(),
                received_ms: now,
            };
            self.events.emit(ev.clone());
            emitted.push(ev);
        }
        Ok(emitted)
    }

    /// The in-memory state of a run, loaded from the catalog on first use.
    pub async fn hot(&self, run: RunId) -> Result<Arc<Hot>> {
        self.hot_at_least(run, None).await
    }

    /// Like [`Self::hot`], bypassing the follower `FOLLOW_MS` throttle if the locally cached
    /// `head()` is behind `min_snapshot` (ensuring read-your-writes across cluster replicas).
    pub async fn hot_at_least(&self, run: RunId, min_snapshot: Option<i64>) -> Result<Arc<Hot>> {
        if let Some(h) = self.current(run, min_snapshot).await? {
            return Ok(h);
        }
        let _guard = self.loading.lock().await;
        if let Some(h) = self.current(run, min_snapshot).await? {
            return Ok(h);
        }
        self.evict(run);
        for _ in 0..16 {
            let hot = self.load(run).await?;
            let Some(node) = &self.node else {
                self.keep(&hot);
                return Ok(hot);
            };
            // Between the catalog and the log another node may have sealed. Then neither has the
            // batches that moved, and both must be read again.
            if self.follow(node, &hot, true).await? {
                self.keep(&hot);
                return Ok(hot);
            }
            self.release_memory(&hot);
        }
        Err(Error::Unavailable(format!("run {run} keeps changing hands; retry shortly")))
    }

    /// What is in memory, if it is up to date.
    async fn current(&self, run: RunId, min_snapshot: Option<i64>) -> Result<Option<Arc<Hot>>> {
        let Some(hot) = self.hot.read().get(&run).cloned() else { return Ok(None) };
        hot.used.store(crate::now_ms(), Relaxed);
        let Some(node) = &self.node else { return Ok(Some(hot)) };
        if hot.stale.load(Relaxed) {
            return Ok(None);
        }
        // Its own changes are in memory before anyone hears of them.
        if node.holds(run) {
            return Ok(Some(hot));
        }
        let force = min_snapshot.is_some_and(|want| hot.head() < want);
        if force {
            // Sync remote catalog first in case a seal or attempt creation advanced the manifest.
            self.runs.sync().await?;
        }
        if hot.version != self.runs.manifest_version(run).await? {
            return Ok(None);
        }
        Ok(self.follow(node, &hot, force).await?.then_some(hot))
    }

    /// Adds the batches other nodes committed. `false` if some of them have moved into segments.
    async fn follow(&self, node: &Node, hot: &Hot, force: bool) -> Result<bool> {
        let mut followed = hot.followed.lock().await;
        if !force && crate::now_ms() - *followed < FOLLOW_MS {
            return Ok(true);
        }
        let (applied, covered) = {
            let s = hot.state.read();
            (s.applied, s.covered)
        };
        let tail = node.tail(hot.run, applied).await?;
        if tail.covered != covered || !tail.batches.is_empty() {
            // Names, attempts and segments that these batches or the new head refer to.
            self.runs.sync().await?;
        }
        if tail.covered != covered {
            return Ok(false);
        }
        if !tail.batches.is_empty() {
            let graph = self.runs.graph(hot.run).await?;
            *hot.dict.write() = self.runs.metrics(graph.project).await?;
            for b in tail.batches {
                match b.frame {
                    Some(f) if graph.attempt(GlobalAttemptId(f.key.attempt)).is_some_and(|a| !a.deleted) => {
                        let p = Published { digest: f.digest, revision: b.revision, received_ms: b.received_ms };
                        self.counters.live_bytes.fetch_add(hot.publish(p, &f), Relaxed);
                    }
                    _ => hot.publish_bump(b.revision),
                }
            }
        }
        *followed = crate::now_ms();
        Ok(true)
    }

    fn release_memory(&self, hot: &Hot) {
        let s = hot.state.read();
        let bytes = s.active.read().bytes + s.sealing.as_ref().map_or(0, |(t, _)| t.read().bytes);
        self.counters.live_bytes.fetch_sub(bytes, Relaxed);
    }

    fn evict(&self, run: RunId) {
        let old = self.hot.write().remove(&run);
        if let Some(old) = old {
            // Batches still queued for it must not land in memory nobody looks at.
            old.stale.store(true, Relaxed);
            self.release_memory(&old);
        }
    }

    /// The state of a run that is about to change. In a cluster that takes the run's lease, which
    /// fails while another node holds it.
    async fn own(&self, run: RunId) -> Result<Arc<Hot>> {
        if self.log.is_none() {
            return Err(Error::Unsupported("the store is open read-only".into()));
        }
        if let Some(node) = &self.node
            && !node.holds(run)
        {
            let _guard = node.acquiring.lock().await;
            if !node.holds(run) {
                self.runs.graph(run).await?;
                let epoch = node.acquire(run).await?;
                // From here on the last holder can commit nothing, so this reads its final state.
                self.runs.sync().await?;
                {
                    let _guard = self.loading.lock().await;
                    self.evict(run);
                }
                self.hot(run).await?;
                node.hold(run, epoch);
            }
        }
        self.hot(run).await
    }

    /// Passes an error on. If it says that another node took the run over, this one lets go of it.
    fn lost<T>(&self, run: RunId, result: Result<T>) -> Result<T> {
        if let (Some(node), Err(Error::Conflict(m))) = (&self.node, &result)
            && m == cluster::FENCED
        {
            node.forget(run);
            self.evict(run);
        }
        result
    }

    /// Renews what this node writes and lets go of what it has not written for a while.
    pub async fn renew(&self) -> Result<()> {
        let Some(node) = &self.node else { return Ok(()) };
        for run in node.renew().await? {
            tracing::warn!("another node took over run {run}");
            self.evict(run);
        }
        for run in node.idle() {
            let hot = self.hot.read().get(&run).cloned();
            if hot.is_none_or(|h| !h.needs_seal()) {
                node.release(run).await?;
            }
        }
        Ok(())
    }

    /// Hands every run back, so that other nodes need not wait for the leases to run out.
    pub async fn leave(&self) -> Result<()> {
        let Some(node) = &self.node else { return Ok(()) };
        for run in node.held() {
            node.release(run).await?;
        }
        Ok(())
    }

    fn mine(&self, run: RunId) -> bool {
        self.node.as_ref().is_none_or(|n| n.holds(run))
    }

    async fn load(&self, run: RunId) -> Result<Arc<Hot>> {
        let graph = self.runs.graph(run).await?;
        // Taken before the rest, so that a change in between is noticed.
        let version = self.runs.manifest_version(run).await?;
        let head = self.runs.run_head(run).await?;
        let parts = self.runs.list_parts(run).await?;
        let mut receipts: FxHashMap<(i32, i32), WriterReceipts> = FxHashMap::default();
        for b in self.runs.receipts(run).await? {
            let by_seq = b.entries.iter().map(|e| (e.seq, (e.snapshot, e.digest))).collect();
            let r = WriterReceipts { min_retained_seq: b.min_retained_seq, by_seq };
            receipts.insert((b.attempt.0, b.writer.0), r);
        }
        let mut steps: BTreeMap<i32, [i64; 2]> = BTreeMap::new();
        for p in &parts {
            if let Some([lo, hi]) = p.steps {
                let s = steps.entry(p.attempt.0).or_insert([lo, hi]);
                *s = [s[0].min(lo), s[1].max(hi)];
            }
        }
        let hot = Arc::new(Hot {
            project: graph.project,
            run,
            state: RwLock::new(HotState {
                head: head.head,
                covered: head.covered_rev,
                floor: head.snapshot_floor,
                segments: Arc::new(parts.into_iter().map(|p| Arc::new(Segment::new(p, self.io.clone()))).collect()),
                active: Arc::default(),
                sealing: None,
                applied: head.covered_rev,
                receipts,
                steps,
            }),
            dict: RwLock::new(self.runs.metrics(graph.project).await?),
            maintenance: tokio::sync::Mutex::default(),
            dirty: AtomicBool::new(false),
            used: AtomicI64::new(crate::now_ms()),
            version,
            stale: AtomicBool::new(false),
            followed: tokio::sync::Mutex::new(0),
        });
        Ok(hot)
    }

    fn keep(&self, hot: &Arc<Hot>) {
        let mut map = self.hot.write();
        if map.len() >= MAX_HOT {
            // Only the map holds an idle run, and it can be rebuilt from the catalog.
            let mut idle: Vec<(i64, RunId)> = map
                .iter()
                .filter(|(_, h)| Arc::strong_count(h) == 1 && !h.needs_seal())
                .map(|(id, h)| (h.used.load(Relaxed), *id))
                .collect();
            idle.sort_unstable();
            idle.iter().take(MAX_HOT / 4).for_each(|(_, id)| drop(map.remove(id)));
        }
        map.insert(hot.run, hot.clone());
    }

    /// Checks a batch against the catalog and turns it into its canonical frame.
    async fn prepare(&self, hot: &Hot, b: BatchV4) -> Result<Body> {
        let graph = self.runs.graph(b.run).await?;
        if graph.deleted || graph.project != b.project {
            return Err(Error::NotFound(format!("run {} not found", b.run)));
        }
        match graph.attempt(b.attempt) {
            None => return Err(Error::NotFound(format!("attempt {} is not part of this run", b.attempt))),
            Some(a) if a.deleted => return Err(Error::NotFound(format!("attempt {} was deleted", b.attempt))),
            Some(_) => {}
        }
        if graph.writer(b.writer).is_none() {
            return Err(Error::NotFound(format!("writer {} is not registered on this run", b.writer)));
        }
        if b.seq < 0 {
            return Err(Error::invalid("seq cannot be negative"));
        }
        let dict = self.runs.metrics(b.project).await?;
        let scalars = match &b.scalars {
            Some(batch) => ScalarView::new(batch)?.to_columns(),
            None => ScalarColumns::default(),
        };
        check_scalars(&dict, &scalars)?;
        let counts = b.fixed_counts.unwrap_or_default();
        check_counts(&dict, &graph, &counts)?;
        if scalars.is_empty() && counts.series.is_empty() {
            return Err(Error::invalid("the batch is empty"));
        }
        *hot.dict.write() = dict;
        let key = Key { attempt: b.attempt.0, writer: b.writer.0, seq: b.seq };
        let (frame, digest) = match b.frame {
            Some(frame) => (frame, b.digest),
            None => {
                let (frame, digest) = frame::encode(key, &scalars, &counts);
                (frame.into(), digest)
            }
        };
        Ok(Body::Batch { digest, frame, decoded: Box::new(Frame { key, digest, scalars, counts }) })
    }

    async fn submit(&self, hot: Arc<Hot>, body: Body) -> Result<Receipt> {
        let run = hot.run;
        let (reply, done) = oneshot::channel();
        let job = Job { hot, body, reply };
        match &self.log {
            None => return Err(Error::Unsupported("the store is open read-only".into())),
            Some(Log::Local(wal)) => wal.submit(job)?,
            Some(Log::Shared(log)) => log.submit(job)?,
        }
        let result = done.await.map_err(|_| Error::Unavailable("the commit log stopped".into()))?;
        // The batch is fine and belongs with the node that has the run now, so the client retries.
        self.lost(run, result).map_err(|e| match e {
            Error::Conflict(m) if m == cluster::FENCED => {
                Error::Unavailable("another node took over this run; retry".into())
            }
            e => e,
        })
    }

    /// Runs whose live tail is due for sealing. Under memory pressure the largest go first.
    pub fn due(&self) -> Vec<RunId> {
        let now = crate::now_ms();
        let hot: Vec<Arc<Hot>> = self.hot.read().values().filter(|h| self.mine(h.run)).cloned().collect();
        let mut out = vec![];
        let mut sizes = vec![];
        for h in hot {
            let s = h.state.read();
            let t = s.active.read();
            let old = s.head > s.covered && now - t.since_ms.max(h.used.load(Relaxed)) >= self.options.seal_age_ms;
            let aged = !t.is_empty() && now - t.since_ms >= self.options.seal_age_ms;
            if t.bytes >= self.options.seal_bytes || aged || old || s.sealing.is_some() {
                out.push(h.run);
            } else if !t.is_empty() {
                sizes.push((t.bytes, h.run));
            }
        }
        let soft = self.options.live_ring_bytes / 10 * 7;
        let mut live = self.counters.live_bytes.load(Relaxed);
        if out.is_empty() && live > soft {
            sizes.sort_unstable();
            while live > soft / 2
                && let Some((bytes, run)) = sizes.pop()
            {
                out.push(run);
                live = live.saturating_sub(bytes);
            }
        }
        out
    }

    /// Drops what is cached about runs that no longer exist, and deletes their files.
    pub async fn forget(&self, runs: &[RunId], files: Vec<String>) -> Result<()> {
        runs.iter().for_each(|r| self.evict(*r));
        let io = self.io.clone();
        blocking(move || io.remove(&files)).await
    }

    /// Runs with unsealed revisions, for a clean shutdown.
    pub fn unsealed(&self) -> Vec<RunId> {
        self.hot.read().values().filter(|h| h.needs_seal() && self.mine(h.run)).map(|h| h.run).collect()
    }

    /// Pushes the newest values of runs that changed since the last call into the runs table.
    pub async fn refresh_live(&self) -> Result<()> {
        self.last_live_refresh_ms.store(crate::now_ms(), Relaxed);
        let dirty: Vec<Arc<Hot>> = self.hot.read().values().filter(|h| h.dirty.swap(false, Relaxed)).cloned().collect();
        let mut told = vec![];
        for h in dirty {
            let live = h.live_summary();
            self.runs.update_live(h.run, &live).await?;
            told.push((h.run, live));
        }
        if let Some(node) = &self.node {
            told.retain(|(run, _)| node.holds(*run));
            for (run, live) in node.exchange(told).await? {
                // Runs this node has not heard of yet come with the next change of the catalog.
                let _ = self.runs.update_live(run, &live).await;
            }
        }
        Ok(())
    }

    /// Rate-limited [`Self::refresh_live`] shared across concurrent fleet watch streams.
    pub async fn refresh_live_throttled(&self, min_interval_ms: i64) -> Result<()> {
        let now = crate::now_ms();
        let prev = self.last_live_refresh_ms.load(Relaxed);
        if now - prev < min_interval_ms {
            return Ok(());
        }
        self.refresh_live().await
    }

    /// Writes the frozen table out and publishes it. The caller holds the maintenance lock.
    async fn flush(&self, hot: &Arc<Hot>, table: Arc<RwLock<MemTable>>, covered: i64) -> Result<usize> {
        let graph = self.runs.graph(hot.run).await?;
        let mut live = hot.live_summary();
        let (h, io) = (hot.clone(), self.io.clone());
        let serial = self.serial.fetch_add(1, Relaxed);
        let t = table.clone();
        let parts = blocking(move || {
            let t = t.read();
            let mut parts = vec![];
            for attempt in t.attempts() {
                if graph.attempt(GlobalAttemptId(attempt)).is_none_or(|a| a.deleted) {
                    continue;
                }
                let name = |kind| segment_path(h.run, attempt, 0, covered, serial, kind);
                let scalars = LiveScalars::new(&t, attempt);
                if !scalars.is_empty() {
                    let path = name("scalars");
                    let staged = io.staging(&path)?;
                    let single = write::SeriesSource::single(&scalars);
                    let w = write::write_scalars(&staged, &scalars, false)?;
                    parts.push(publish(&*io, &staged, path, h.run, attempt, PartKind::Scalars, 0, single, w)?);
                }
                let counts = LiveCounts::new(&t, attempt);
                if !counts.is_empty() {
                    let path = name("counts");
                    let staged = io.staging(&path)?;
                    let w = counts::write_counts(&staged, &counts, false)?;
                    parts.push(publish(&*io, &staged, path, h.run, attempt, PartKind::FixedCounts, 0, false, w)?);
                }
            }
            sync_parts(&*io, &parts)?;
            Ok(parts)
        })
        .await?;
        let receipts = hot.take_receipts(covered);
        if live.last_visible_ms.is_none() {
            live.last_visible_ms = Some(crate::now_ms());
        }
        let commit = SealCommit { run: hot.run, covered_rev: covered, parts: parts.clone(), receipts, live };
        self.lost(hot.run, self.runs.commit_seal(&commit).await)?;
        let freed = table.read().bytes;
        {
            let mut s = hot.state.write();
            let mut segments = (*s.segments).clone();
            segments.extend(parts.iter().map(|p| Arc::new(Segment::new(p.clone(), self.io.clone()))));
            s.segments = Arc::new(segments);
            s.covered = covered;
            s.sealing = None;
        }
        self.counters.live_bytes.fetch_sub(freed, Relaxed);
        self.seals.fetch_add(1, Relaxed);
        self.retire_wal();
        Ok(parts.len())
    }

    fn retire_wal(&self) {
        // A shared log forgets sealed batches in the same transaction that commits the segments.
        if let Some(Log::Local(wal)) = &self.log {
            // A run with unsealed data is always hot, so one that is not hot needs no WAL.
            let hot = self.hot.read();
            wal.files.lock().retire(|run| hot.get(&run).map(|h| h.state.read().covered));
        }
    }

    pub fn runs(&self) -> &Arc<dyn RunStoreV4> {
        &self.runs
    }
    pub fn io(&self) -> &Arc<dyn SegmentIo> {
        &self.io
    }
    pub fn cache(&self) -> &TileCache {
        &self.cache
    }
}

pub(crate) fn segment_path(run: RunId, attempt: i32, level: i16, covered: i64, serial: u64, kind: &str) -> String {
    // The time makes names unique across restarts, so a file is never overwritten.
    format!("segments/{run}/a{attempt}-l{level}-r{covered}-{:x}-{serial:x}.{kind}.parquet", crate::now_ms())
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn publish(
    io: &dyn SegmentIo,
    staged: &std::path::Path,
    path: String,
    run: RunId,
    attempt: i32,
    kind: PartKind,
    level: i16,
    single: bool,
    w: write::Written,
) -> Result<SegmentPart> {
    let sidecar = w.sidecar.as_ref().map(|_| format!("{path}.trkp"));
    // Together, since object storage takes its time for each.
    let (side, file) = rayon::join(
        || w.sidecar.as_ref().zip(sidecar.as_ref()).map_or(Ok(()), |(bytes, side)| io.put(side, bytes)),
        || io.publish(staged, &path),
    );
    side.and(file)?;
    Ok(SegmentPart {
        path,
        run,
        attempt: GlobalAttemptId(attempt),
        kind,
        level,
        format: "parquet_v1".into(),
        schema_version: 1,
        bytes: w.bytes as i64,
        crc32c: w.crc32c,
        sidecar_bytes: w.sidecar.map_or(0, |s| s.len() as i64),
        sidecar,
        rows: w.rows as i64,
        rev_lo: w.rev_lo,
        rev_hi: w.rev_hi,
        steps: w.steps,
        single,
        created_at: crate::now_ms(),
        retired_at: None,
    })
}

pub(crate) fn sync_parts(io: &dyn SegmentIo, parts: &[SegmentPart]) -> Result<()> {
    let paths: Vec<&str> = parts.iter().flat_map(|p| [Some(p.path.as_str()), p.sidecar.as_deref()]).flatten().collect();
    if paths.is_empty() { Ok(()) } else { io.sync(&paths) }
}

impl Hot {
    fn needs_seal(&self) -> bool {
        let s = self.state.read();
        s.head > s.covered || s.sealing.is_some()
    }

    /// Receipts up to `covered` that the catalog does not have yet, trimming old ones.
    fn take_receipts(&self, covered: i64) -> Vec<ReceiptBlock> {
        let mut s = self.state.write();
        let from = s.covered;
        let mut out = vec![];
        for ((attempt, writer), r) in &mut s.receipts {
            while r.by_seq.len() > RECEIPTS {
                match r.by_seq.first_key_value() {
                    // Never trim one the catalog has not recorded.
                    Some((seq, (rev, _))) if *rev <= from => {
                        r.min_retained_seq = seq + 1;
                        r.by_seq.pop_first();
                    }
                    _ => break,
                }
            }
            let fresh = r.by_seq.iter().filter(|(_, (rev, _))| *rev > from && *rev <= covered);
            let entries: Vec<ReceiptEntry> = fresh
                .map(|(seq, (snapshot, digest))| ReceiptEntry { seq: *seq, snapshot: *snapshot, digest: *digest })
                .collect();
            if !entries.is_empty() {
                out.push(ReceiptBlock {
                    run: self.run,
                    attempt: GlobalAttemptId(*attempt),
                    writer: WriterId(*writer),
                    min_retained_seq: r.min_retained_seq,
                    entries,
                });
            }
        }
        out
    }

    /// Newest sample of every metric in the live tail: highest step of the newest attempt, lowest
    /// writer on ties.
    fn live_summary(&self) -> LiveSummary {
        let (tables, last_step) = {
            let s = self.state.read();
            let tables: Vec<_> = s.sealing.iter().map(|(t, _)| t.clone()).chain([s.active.clone()]).collect();
            (tables, s.steps.last_key_value().map(|(_, s)| s[1]))
        };
        let dict = self.dict.read().clone();
        let mut newest: FxHashMap<i32, (i32, i64, i32, f64)> = FxHashMap::default();
        let mut any = false;
        for t in tables {
            let t = t.read();
            any |= !t.is_empty();
            for ((attempt, metric), (_, writers)) in &t.scalars {
                for (writer, s) in writers {
                    let Some((at, v)) = s.latest() else { continue };
                    let key = (*attempt, at, -*writer);
                    match newest.get_mut(metric) {
                        Some(old) if (old.0, old.1, -old.2) >= key => {}
                        slot => {
                            let new = (*attempt, at, *writer, v);
                            match slot {
                                Some(old) => *old = new,
                                None => drop(newest.insert(*metric, new)),
                            }
                        }
                    }
                }
            }
        }
        let name = |m: i32| dict.by_id.get(&MetricId(m)).map(|d| d.spec.name.clone());
        LiveSummary {
            last_step,
            last_visible_ms: any.then(crate::now_ms),
            spike_count: None,
            nan_count: None,
            latest: newest.into_iter().filter_map(|(m, (_, _, _, v))| name(m).map(|n| (n, v))).collect(),
            ..LiveSummary::default()
        }
    }
}

fn check_scalars(dict: &MetricDict, c: &ScalarColumns) -> Result<()> {
    if c.len() > frame::MAX_POINTS {
        return Err(Error::TooLarge(format!("a batch holds at most {} points", frame::MAX_POINTS)));
    }
    let mut last: Option<(i32, Clock)> = None;
    for i in 0..c.len() {
        let metric = c.metric[i];
        let clock = match last {
            Some((m, clock)) if m == metric => clock,
            _ => {
                let def = dict.by_id.get(&MetricId(metric));
                let def = def.ok_or_else(|| Error::Invalid(format!("metric id {metric} is not interned")))?;
                if def.spec.kind != MetricKind::Scalar {
                    return Err(Error::Invalid(format!("metric '{}' does not hold scalars", def.spec.name)));
                }
                last = Some((metric, def.spec.clock));
                def.spec.clock
            }
        };
        if c.step[i] != NULL {
            check_step(c.step[i])?;
        }
        if c.source_step[i] != NULL {
            check_step(c.source_step[i])?;
        }
        if c.time_ms[i] != NULL && !(0..1 << 53).contains(&c.time_ms[i]) {
            return Err(Error::Invalid(format!("time_ms {} is out of range", c.time_ms[i])));
        }
        let at = if clock == Clock::Step { c.step[i] } else { c.time_ms[i] };
        if at == NULL {
            let need = if clock == Clock::Step { "a step" } else { "time_ms" };
            return Err(Error::Invalid(format!("metric id {metric} needs {need} on every point")));
        }
    }
    Ok(())
}

fn check_counts(dict: &MetricDict, graph: &RunGraph, c: &trk_core::FixedCountsBatch) -> Result<()> {
    for s in &c.series {
        let def = dict.by_id.get(&MetricId(s.metric));
        let def = def.ok_or_else(|| Error::Invalid(format!("metric id {} is not interned", s.metric)))?;
        if def.spec.kind != MetricKind::FixedCounts || def.spec.clock != Clock::Step {
            return Err(Error::Invalid(format!("metric '{}' does not hold counts per step", def.spec.name)));
        }
        let n = s.steps.len();
        if s.width == 0 || s.counts.len() != n.saturating_mul(s.width as usize) || s.times_ms.len() != n {
            return Err(Error::invalid("a count series needs steps × width values"));
        }
        s.steps.iter().try_for_each(|step| check_step(*step))?;
        let expected = match graph.schemas.get(&s.schema_id).map(|s| &**s) {
            Some(SchemaOrPlacementSpec::Histogram { edges }) => edges.len() - 1,
            Some(SchemaOrPlacementSpec::Routing { experts }) => *experts as usize,
            _ => return Err(Error::Invalid(format!("schema {} is not registered on this run", s.schema_id))),
        };
        if expected != s.width as usize {
            return Err(Error::Invalid(format!("schema {} has {expected} slots, not {}", s.schema_id, s.width)));
        }
        if s.placement_id != 0 {
            match graph.schemas.get(&s.placement_id).map(|s| &**s) {
                Some(SchemaOrPlacementSpec::Placement { logical }) if logical.len() == expected => {}
                _ => return Err(Error::Invalid(format!("placement {} does not fit this schema", s.placement_id))),
            }
        }
    }
    Ok(())
}

#[async_trait]
impl MetricStoreV4 for Engine {
    async fn append(&self, batch: BatchV4) -> Result<Receipt> {
        let live = self.counters.live_bytes.load(Relaxed);
        let ring = self.options.live_ring_bytes;
        if live > ring / 10 * 7 {
            self.pressure.notify_one();
        }
        if live > ring / 100 * 95 {
            return Err(Error::Busy("the live ring is full; retry shortly".into()));
        }
        let hot = self.own(batch.run).await?;
        let body = self.prepare(&hot, batch).await?;
        self.submit(hot, body).await
    }

    async fn seal(&self, run: RunId) -> Result<usize> {
        let hot = self.own(run).await?;
        let _guard = hot.maintenance.lock().await;
        let mut sealed = 0;
        // A table left over from a seal that failed goes first.
        let stuck = hot.state.read().sealing.clone();
        if let Some((table, covered)) = stuck {
            sealed += self.flush(&hot, table, covered).await?;
        }
        let taken = {
            let mut s = hot.state.write();
            let covered = s.head;
            (covered > s.covered).then(|| {
                let table = std::mem::take(&mut s.active);
                s.sealing = Some((table.clone(), covered));
                (table, covered)
            })
        };
        if let Some((table, covered)) = taken {
            sealed += self.flush(&hot, table, covered).await?;
        }
        Ok(sealed)
    }

    async fn compact(&self, run: RunId, min_parts: usize) -> Result<usize> {
        self.compact_run(run, min_parts).await
    }

    fn scan_arrow(&self, req: ColumnarScanRequest) -> BoxStream<'_, Result<RecordBatch>> {
        self.scan_stream(req)
    }
    async fn scan_path(&self, scope: &QueryScope) -> Result<ReadPath> {
        let plan = self.plan(scope).await?;
        blocking(move || Ok(plan.origin(&plan.metrics()?, ReadPath::ByteRangeExact))).await
    }
    async fn bands(&self, scope: &QueryScope, max_buckets: u32) -> Result<Answer> {
        let plan = self.plan(scope).await?;
        blocking(move || plan.bands(max_buckets)).await
    }
    async fn chart(&self, scope: &QueryScope, max_buckets: u32) -> Result<Answer> {
        let plan = self.plan(scope).await?;
        blocking(move || plan.chart(max_buckets)).await
    }
    async fn heatmap(&self, scope: &QueryScope, layers: &[Layer], max_buckets: u32) -> Result<Answer> {
        let mut scope = scope.clone();
        scope.metrics = Some(layers.iter().map(|l| l.metric).collect());
        let plan = self.plan(&scope).await?;
        let layers = layers.to_vec();
        blocking(move || plan.heatmap(&layers, max_buckets)).await
    }
    async fn summary(&self, scope: &QueryScope) -> Result<Answer> {
        let plan = self.plan(scope).await?;
        blocking(move || plan.summary()).await
    }
    async fn find(&self, scope: &QueryScope, test: Test, limit: usize) -> Result<Answer> {
        let plan = self.plan(scope).await?;
        let spikes = matches!(test, Test::Spike(_) | Test::Anomaly(_));
        let lineage = if spikes && scope.view == ViewMode::AllAttempts {
            let shown = QueryScope { view: ViewMode::Lineage, pieces: scope.lineage.clone(), ..scope.clone() };
            Some(self.plan(&shown).await?)
        } else {
            None
        };
        blocking(move || plan.find(test, limit, lineage.as_ref())).await
    }
    async fn routing_sum(&self, scope: &QueryScope, layers: &[Layer]) -> Result<Answer> {
        let mut scope = scope.clone();
        scope.metrics = Some(layers.iter().map(|l| l.metric).collect());
        let plan = self.plan(&scope).await?;
        let layers = layers.to_vec();
        blocking(move || plan.routing_sum(&layers)).await
    }
    async fn contents(&self, scope: &QueryScope) -> Result<Vec<MetricInfo>> {
        let plan = self.plan(scope).await?;
        blocking(move || plan.contents()).await
    }

    async fn attempt_steps(&self, run: RunId, attempt: GlobalAttemptId) -> Result<Option<[i64; 2]>> {
        Ok(self.hot(run).await?.state.read().steps.get(&attempt.0).copied())
    }
    async fn head(&self, run: RunId) -> Result<i64> {
        Ok(self.hot(run).await?.head())
    }
    async fn head_at_least(&self, run: RunId, min_snapshot: Option<i64>) -> Result<i64> {
        Ok(self.hot_at_least(run, min_snapshot).await?.head())
    }
    async fn scan_fixed_counts(&self, scope: &QueryScope) -> Result<Vec<(WriterId, trk_core::FixedCountsSeries)>> {
        let plan = self.plan(scope).await?;
        blocking(move || plan.scan_fixed_counts()).await
    }
    async fn watermarks(&self, run: RunId) -> Result<Watermarks> {
        Ok(self.hot(run).await?.watermarks())
    }
    async fn seqs(&self, run: RunId, writer: WriterId) -> Result<Vec<(GlobalAttemptId, [i64; 2])>> {
        let hot = self.hot(run).await?;
        let s = hot.state.read();
        let own = s.receipts.iter().filter(|((_, w), _)| *w == writer.0);
        let window = |r: &WriterReceipts| Some([r.min_retained_seq, *r.by_seq.last_key_value()?.0]);
        let mut out: Vec<_> = own.filter_map(|((a, _), r)| Some((GlobalAttemptId(*a), window(r)?))).collect();
        out.sort_unstable();
        Ok(out)
    }
    async fn bump_revision(&self, run: RunId) -> Result<i64> {
        let hot = self.own(run).await?;
        Ok(self.submit(hot, Body::Bump).await?.snapshot)
    }

    async fn delete_attempt(&self, run: RunId, attempt: GlobalAttemptId) -> Result<()> {
        let hot = self.own(run).await?;
        let _guard = hot.maintenance.lock().await;
        self.lost(run, self.runs.delete_attempt(run, attempt).await)?;
        let mut s = hot.state.write();
        s.segments = Arc::new(s.segments.iter().filter(|p| p.part.attempt != attempt).cloned().collect());
        s.steps.remove(&attempt.0);
        // Accounting stays as it was; the next seal releases the table's bytes as a whole.
        s.active.write().remove_attempt(attempt.0);
        if let Some((t, _)) = &s.sealing {
            t.write().remove_attempt(attempt.0);
        }
        Ok(())
    }

    async fn import_segments(&self, seal: SealCommit) -> Result<()> {
        let hot = self.own(seal.run).await?;
        let _guard = hot.maintenance.lock().await;
        // Covering revisions that only the WAL holds would lose them after a crash.
        if hot.needs_seal() {
            return Err(Error::Conflict("seal the run's live data before importing into it".into()));
        }
        self.lost(seal.run, self.runs.commit_seal(&seal).await)?;
        let mut s = hot.state.write();
        let mut segments = (*s.segments).clone();
        for p in &seal.parts {
            segments.push(Arc::new(Segment::new(p.clone(), self.io.clone())));
            if let Some([lo, hi]) = p.steps {
                let e = s.steps.entry(p.attempt.0).or_insert([lo, hi]);
                *e = [e[0].min(lo), e[1].max(hi)];
            }
        }
        s.segments = Arc::new(segments);
        s.head = s.head.max(seal.covered_rev);
        s.covered = s.covered.max(seal.covered_rev);
        s.applied = s.applied.max(seal.covered_rev);
        Ok(())
    }

    fn stats(&self) -> EngineStats {
        let (range_reads, range_bytes) = self.io.counters();
        // The cache settles its accounts lazily.
        self.cache.run_pending_tasks();
        let (wal_bytes, wal_files) = match &self.log {
            Some(Log::Local(wal)) => wal.files.lock().size(),
            _ => (0, 0),
        };
        EngineStats {
            hot_runs: self.hot.read().len(),
            live_bytes: self.counters.live_bytes.load(Relaxed),
            wal_bytes,
            wal_files,
            batches: self.counters.batches.load(Relaxed),
            points: self.counters.points.load(Relaxed),
            group_commits: self.counters.commits.load(Relaxed),
            seals: self.seals.load(Relaxed),
            compactions: self.compactions.load(Relaxed),
            range_reads,
            range_bytes,
            tile_cache_bytes: self.cache.weighted_size(),
        }
    }

    fn unsealed(&self) -> Vec<RunId> {
        Engine::unsealed(self)
    }
    fn due(&self) -> Vec<RunId> {
        Engine::due(self)
    }
    fn needs_compaction(&self, min_parts: usize) -> Vec<RunId> {
        Engine::needs_compaction(self, min_parts)
    }
    async fn refresh_live(&self) -> Result<()> {
        Engine::refresh_live(self).await
    }
    async fn refresh_live_throttled(&self, min_interval_ms: i64) -> Result<()> {
        Engine::refresh_live_throttled(self, min_interval_ms).await
    }
    fn evict_run(&self, run: RunId) {
        Engine::evict_run(self, run)
    }
    async fn renew_leases(&self) -> Result<()> {
        Engine::renew(self).await
    }
    fn pressure(&self) -> Option<Arc<tokio::sync::Notify>> {
        Some(self.pressure.clone())
    }
    async fn leave(&self) -> Result<()> {
        Engine::leave(self).await
    }
    async fn forget(&self, runs: &[RunId], files: Vec<String>) -> Result<()> {
        Engine::forget(self, runs, files).await
    }
    async fn verify_integrity(&self) -> Result<crate::check::Integrity> {
        crate::check::verify_segments(&self.runs, &self.io).await
    }
    fn events(&self) -> Option<Arc<EventBus>> {
        Some(self.events.clone())
    }
    async fn notify_remote(&self, runs: &[RunId]) {
        Engine::notify_remote(self, runs).await
    }
    fn initial_wal_offsets(&self) -> BTreeMap<u64, u64> {
        Engine::initial_wal_offsets(self)
    }
    async fn tail_wal(
        &self,
        wal_dir: PathBuf,
        offsets: &mut BTreeMap<u64, u64>,
        evicted: &FxHashSet<RunId>,
        evict_all: bool,
    ) -> Result<Vec<StoreEvent>> {
        Engine::tail_wal(self, wal_dir, offsets, evicted, evict_all).await
    }
}
