//! The Draft 4.1 data access layer. The server, CLI and adapters see only these traits and the
//! [`Store`](crate::Store) façade over them; no SQL, path or file format crosses this line.

use crate::catalog::{Op, RunGraph, RunHead};
use arrow_array::RecordBatch;
use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::BoxStream;
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, HashMap},
    ops::Range,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use trk_core::{
    AttemptRecord, BatchV4, Event, FixedCountsSeries, GlobalAttemptId, MetricDef, MetricId, MetricSpec, PieceV4,
    ProjectId, ProjectRecord, Receipt, Result, RunId, RunRecordV4, SchemaOrPlacementSpec, Version, ViewMode,
    Watermarks, WriterId, WriterRecord, WriterSpec,
    api::{MetricInfo, RunsTableQuery, Test},
    rollout::{Healthy, Rollout, RolloutInfo, RolloutPage, RolloutQuery, RolloutUpload},
    schema::PrecisionMode,
    trace::{Flame, Pick, RankTrace, TraceInfo, TraceSummary, TraceUpload},
};

// ------------------------------------------------------------------------------------- queries

/// Everything a metric read needs, resolved once per request, so all panels of a dashboard and
/// every backend agree on what is visible.
#[derive(Clone, Debug)]
pub struct QueryScope {
    pub project: ProjectId,
    pub run: RunId,
    /// Revision of `run` this read is pinned to. Inherited pieces carry their own.
    pub snapshot: i64,
    pub view: ViewMode,
    pub pieces: Vec<PieceV4>,
    /// What the `lineage` view of the same run and snapshot shows, whichever `view` is asked for.
    pub lineage: Vec<PieceV4>,
    /// `None` means every metric.
    pub metrics: Option<Vec<MetricId>>,
    /// Any writer id of the lineage; ranks match across forks by logical slot.
    pub writers: Option<Vec<WriterId>>,
    /// The requested window. It also fixes the bucket width, so panning does not depend on data.
    pub step_range: Option<Range<i64>>,
    pub time_range_ms: Option<Range<i64>>,
    pub since_snapshot: Option<i64>,
    pub precision: PrecisionMode,
}

/// Which code path produced a result (`X-Trk-Path`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ReadPath {
    LiveRing,
    PyramidBand,
    PyramidWriter,
    #[default]
    ByteRangeExact,
    Mixed,
    ClickHouse,
}

impl ReadPath {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::LiveRing => "live_ring",
            Self::PyramidBand => "pyramid_band",
            Self::PyramidWriter => "pyramid_writer",
            Self::ByteRangeExact => "byte_range_exact",
            Self::Mixed => "mixed",
            Self::ClickHouse => "clickhouse",
        }
    }
}

#[derive(Clone, Debug)]
pub struct Answer {
    pub batch: RecordBatch,
    pub path: ReadPath,
    /// Bucket width in steps (or milliseconds when only wall-time metrics were asked for).
    pub width: i64,
    /// Extra facts for the IPC footer, e.g. `missing_layers`.
    pub metadata: Vec<(String, String)>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ColumnId {
    Writer,
    Metric,
    Step,
    Value,
    IsNan,
    TimeMs,
    SourceStep,
    Attempt,
    Seq,
    Revision,
}

impl ColumnId {
    pub const ALL: [Self; 10] = [
        Self::Writer,
        Self::Metric,
        Self::Step,
        Self::Value,
        Self::IsNan,
        Self::TimeMs,
        Self::SourceStep,
        Self::Attempt,
        Self::Seq,
        Self::Revision,
    ];
    pub fn name(self) -> &'static str {
        match self {
            Self::Writer => "writer",
            Self::Metric => "metric",
            Self::Step => "step",
            Self::Value => "value",
            Self::IsNan => "is_nan",
            Self::TimeMs => "time_ms",
            Self::SourceStep => "source_step",
            Self::Attempt => "attempt",
            Self::Seq => "seq",
            Self::Revision => "revision",
        }
    }
}

#[derive(Clone, Debug)]
pub struct ColumnarScanRequest {
    pub scope: QueryScope,
    pub projection: Vec<ColumnId>,
    /// `writer, metric, step` order. Unordered scans still deduplicate.
    pub ordered: bool,
    /// The scan fails with `TooLarge` instead of exceeding this.
    pub memory_budget_bytes: usize,
    pub deadline: Duration,
}

/// A layer of a heatmap or routing matrix and the metric that holds it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Layer {
    pub layer: i32,
    pub metric: MetricId,
}

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
pub struct EngineStats {
    pub hot_runs: usize,
    pub live_bytes: usize,
    pub wal_bytes: u64,
    pub wal_files: usize,
    pub batches: u64,
    pub points: u64,
    pub group_commits: u64,
    pub seals: u64,
    pub compactions: u64,
    pub range_reads: u64,
    pub range_bytes: u64,
    pub tile_cache_bytes: u64,
}

/// Metric history. Every read takes a [`QueryScope`], so snapshot isolation holds uniformly.
#[async_trait]
pub trait MetricStoreV4: Send + Sync {
    /// Returns once the batch is durable and visible.
    async fn append(&self, batch: BatchV4) -> Result<Receipt>;
    /// Moves the live tail into immutable segments; returns how many were written.
    async fn seal(&self, run: RunId) -> Result<usize>;
    /// Merges a run's segments when there are at least `min_parts` per attempt.
    async fn compact(&self, run: RunId, min_parts: usize) -> Result<usize>;

    fn scan_arrow(&self, req: ColumnarScanRequest) -> BoxStream<'_, Result<RecordBatch>>;
    /// Where a scan of this scope finds its rows.
    async fn scan_path(&self, scope: &QueryScope) -> Result<ReadPath>;
    async fn bands(&self, scope: &QueryScope, max_buckets: u32) -> Result<Answer>;
    async fn chart(&self, scope: &QueryScope, max_buckets: u32) -> Result<Answer>;
    async fn heatmap(&self, scope: &QueryScope, layers: &[Layer], max_buckets: u32) -> Result<Answer>;
    async fn summary(&self, scope: &QueryScope) -> Result<Answer>;
    /// The first `limit` winning hits, ordered `metric, step, writer`.
    async fn find(&self, scope: &QueryScope, test: Test, limit: usize) -> Result<Answer>;
    /// Exact totals per logical expert.
    async fn routing_sum(&self, scope: &QueryScope, layers: &[Layer]) -> Result<Answer>;

    /// Metrics with data in the scope.
    async fn contents(&self, scope: &QueryScope) -> Result<Vec<MetricInfo>>;
    /// First and last step logged by an attempt.
    async fn attempt_steps(&self, run: RunId, attempt: GlobalAttemptId) -> Result<Option<[i64; 2]>>;
    /// Newest visible revision.
    async fn head(&self, run: RunId) -> Result<i64>;
    async fn watermarks(&self, run: RunId) -> Result<Watermarks>;
    /// Per attempt that `writer` logged to: the oldest `seq` whose retry is still recognized, and
    /// the newest one accepted.
    async fn seqs(&self, run: RunId, writer: WriterId) -> Result<Vec<(GlobalAttemptId, [i64; 2])>>;
    /// Durably advances the revision without data, to order lifecycle changes among batches.
    async fn bump_revision(&self, run: RunId) -> Result<i64>;
    async fn delete_attempt(&self, run: RunId, attempt: GlobalAttemptId) -> Result<()>;

    /// Publishes finished segments that never went through the WAL (seeders, importers).
    async fn import_segments(&self, seal: SealCommit) -> Result<()>;
    fn stats(&self) -> EngineStats;

    /// Like [`Self::head`], bypassing follower tail-refresh throttling when `min_snapshot` is
    /// ahead of the locally cached head (guaranteeing read-your-writes across replicas).
    async fn head_at_least(&self, run: RunId, _min_snapshot: Option<i64>) -> Result<i64> {
        self.head(run).await
    }

    /// Streams raw deduplicated `FixedCounts` series in `scope`, paired with canonical writer IDs
    /// (used by `copy_store` and analytical mirrors).
    async fn scan_fixed_counts(&self, _scope: &QueryScope) -> Result<Vec<(WriterId, FixedCountsSeries)>> {
        Ok(vec![])
    }

    // ---- Optional lifecycle, integrity & live-streaming hooks (default no-op) ----

    fn unsealed(&self) -> Vec<RunId> {
        vec![]
    }
    fn due(&self) -> Vec<RunId> {
        vec![]
    }
    fn needs_compaction(&self, _min_parts: usize) -> Vec<RunId> {
        vec![]
    }
    async fn refresh_live(&self) -> Result<()> {
        Ok(())
    }
    async fn refresh_live_throttled(&self, _min_interval_ms: i64) -> Result<()> {
        self.refresh_live().await
    }
    fn evict_run(&self, _run: RunId) {}
    async fn renew_leases(&self) -> Result<()> {
        Ok(())
    }
    fn pressure(&self) -> Option<Arc<tokio::sync::Notify>> {
        None
    }
    async fn leave(&self) -> Result<()> {
        Ok(())
    }
    async fn forget(&self, _runs: &[RunId], _files: Vec<String>) -> Result<()> {
        Ok(())
    }
    async fn verify_integrity(&self) -> Result<crate::check::Integrity> {
        Ok(crate::check::Integrity::default())
    }
    fn events(&self) -> Option<Arc<crate::events::EventBus>> {
        None
    }
    async fn notify_remote(&self, _runs: &[RunId]) {}
    fn initial_wal_offsets(&self) -> BTreeMap<u64, u64> {
        BTreeMap::new()
    }
    /// Highest revision mirrored to an analytical replica (e.g. ClickHouse), if mirroring is active.
    fn mirrored_revision(&self, _run: RunId) -> Option<i64> {
        None
    }
    /// Waits for any queued asynchronous analytical mirror work for `run` to finish.
    async fn flush_mirror(&self, _run: RunId) -> Result<()> {
        Ok(())
    }
    async fn tail_wal(
        &self,
        _wal_dir: PathBuf,
        _offsets: &mut BTreeMap<u64, u64>,
        _evicted: &rustc_hash::FxHashSet<RunId>,
        _evict_all: bool,
    ) -> Result<Vec<crate::events::StoreEvent>> {
        Ok(vec![])
    }
}

// -------------------------------------------------------------------------------------- blobs

/// Byte-range access to immutable segment, table, and uploaded run files.
///
/// Implemented by local disk (`LocalIo`), cloud object storage (`ObjectIo`: S3/GCS/Azure), and
/// persistent NVMe caching decorators (`CachedBlobStore`).
pub trait BlobStore: Send + Sync {
    /// Reads several ranges, coalescing neighbours into one request each.
    fn get_ranges(&self, path: &str, ranges: &[Range<u64>]) -> Result<Vec<Bytes>>;
    fn size(&self, path: &str) -> Result<u64>;
    /// Local file to stream a large object into. [`BlobStore::publish`] makes it visible.
    fn staging(&self, path: &str) -> Result<PathBuf>;
    /// Moves a finished object into place; readers never see it half written.
    fn publish(&self, staged: &Path, path: &str) -> Result<()>;
    fn put(&self, path: &str, data: &[u8]) -> Result<()>;
    /// Returns once these published objects would survive a power cut. Call before committing them
    /// to the manifest.
    fn sync(&self, paths: &[&str]) -> Result<()>;
    /// Deletes objects the manifest no longer mentions. Missing ones are fine.
    fn remove(&self, paths: &[String]) -> Result<()>;
    /// Every object below `prefix` with its size and modification time.
    fn list(&self, prefix: &str) -> Result<Vec<(String, u64, i64)>>;
    /// `(requests, bytes)` so far.
    fn counters(&self) -> (u64, u64);
}

// ----------------------------------------------------------------------------- traces & tables

/// GPU profiler traces (`TraceStoreV4`), decoupled from file formats.
#[async_trait]
pub trait TraceStoreV4: Send + Sync {
    async fn put_trace(&self, run: RunId, upload: TraceUpload) -> Result<TraceInfo>;
    async fn traces(&self, run: RunId) -> Result<Vec<TraceInfo>>;
    async fn trace_summary(&self, run: RunId, step: Option<i64>) -> Result<TraceSummary>;
    async fn trace_flame(&self, run: RunId, step: Option<i64>, target: Pick, reference: Pick) -> Result<Flame>;
    async fn rank_trace(&self, run: RunId, step: Option<i64>, pick: Pick) -> Result<(String, i64, RankTrace)>;
}

/// Columnar auxiliary tables & RL rollouts (`TableStoreV4`), decoupled from file formats.
#[async_trait]
pub trait TableStoreV4: Send + Sync {
    async fn put_rollouts(&self, run: RunId, upload: RolloutUpload) -> Result<usize>;
    async fn rollout_steps(&self, run: RunId) -> Result<Vec<RolloutInfo>>;
    async fn rollouts(&self, run: RunId, q: &RolloutQuery) -> Result<RolloutPage>;
    async fn healthy_rollout(&self, run: RunId, step: i64, episode_id: i64) -> Result<Healthy>;
    async fn export_rollouts(&self, run: RunId, q: &RolloutQuery) -> Result<(i64, Vec<u8>)>;
    async fn rollout_index(&self, run: RunId) -> Result<Vec<(i64, Rollout)>>;
    async fn rollout_version(&self, run: RunId) -> Result<i64>;
}

// ------------------------------------------------------------------------------------- catalog

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PartKind {
    #[default]
    Scalars,
    FixedCounts,
}

/// Manifest row for one immutable segment.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct SegmentPart {
    /// Path below the data directory; unique, never reused.
    pub path: String,
    pub run: RunId,
    pub attempt: GlobalAttemptId,
    pub kind: PartKind,
    /// 0 sealed, 1 compacted, 2 final archive of an ended run.
    pub level: i16,
    /// `parquet_v1`.
    pub format: String,
    pub schema_version: i16,
    pub bytes: i64,
    /// CRC32C of the whole file. The sidecar checks itself.
    pub crc32c: u32,
    /// Pyramid and series index. Rebuilt from the Parquet file when missing.
    pub sidecar: Option<String>,
    pub sidecar_bytes: i64,
    pub rows: i64,
    pub rev_lo: i64,
    pub rev_hi: i64,
    /// Steps covered by metrics on the step clock.
    pub steps: Option<[i64; 2]>,
    /// Every value fits `f32`, so the file stores `f32`.
    pub single: bool,
    pub created_at: i64,
    /// Replaced by compaction or deleted with its attempt; kept for readers until GC.
    pub retired_at: Option<i64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReceiptEntry {
    pub seq: i64,
    pub snapshot: i64,
    pub digest: [u8; 32],
}

/// Idempotency receipts of one `(attempt, writer)`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ReceiptBlock {
    pub run: RunId,
    pub attempt: GlobalAttemptId,
    pub writer: WriterId,
    /// Retries below this can no longer be recognized.
    pub min_retained_seq: i64,
    pub entries: Vec<ReceiptEntry>,
}

/// Facts about a run that follow from its data rather than from a user's edit.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct LiveSummary {
    pub last_step: Option<i64>,
    pub last_visible_ms: Option<i64>,
    pub spike_count: Option<i32>,
    pub nan_count: Option<i32>,
    /// Latest sample per metric name.
    pub latest: Vec<(String, f64)>,
    /// Smallest and largest number per metric name, for the metrics the runs table shows.
    pub extremes: Vec<(String, [f64; 2])>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TableKind {
    #[default]
    Trace,
    Rollouts,
}

impl TableKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Trace => "trace",
            Self::Rollouts => "rollouts",
        }
    }
    pub fn parse(s: &str) -> Option<Self> {
        [Self::Trace, Self::Rollouts].into_iter().find(|k| k.as_str() == s)
    }
}

/// Manifest row of one Parquet file that is not metric history: a profile or the rollouts of a step.
/// A run has at most one live file per kind and step.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct TableFile {
    /// Path below the data directory; unique, never reused.
    pub path: String,
    pub run: RunId,
    pub kind: TableKind,
    pub step: i64,
    pub rows: i64,
    pub bytes: i64,
    /// What a list of files shows without opening them.
    pub facts: serde_json::Value,
    pub created_at: i64,
    /// Replaced by a later upload; kept for readers until GC.
    pub retired_at: Option<i64>,
}

/// One atomic publication: segments, receipts and the revision they cover.
#[derive(Clone, Debug, Default)]
pub struct SealCommit {
    pub run: RunId,
    pub covered_rev: i64,
    pub parts: Vec<SegmentPart>,
    pub receipts: Vec<ReceiptBlock>,
    pub live: LiveSummary,
}

#[derive(Clone, Debug, Default)]
pub struct CompactionSwap {
    pub add: Vec<SegmentPart>,
    /// Paths to mark `retired_at = now`.
    pub retire: Vec<String>,
    /// Snapshots below this may have lost superseded rows.
    pub snapshot_floor: i64,
}

#[derive(Clone, Debug, Default)]
pub struct NewAttempt {
    pub spec: trk_core::AttemptSpec,
    pub created_rev: i64,
    /// Last step of the attempts this one follows; decides between `rewind` and `restart`.
    pub previous_last_step: Option<i64>,
}

#[derive(Clone, Debug)]
pub struct RunsPage {
    pub batch: RecordBatch,
    pub total: usize,
    pub matched: usize,
    pub next_cursor: Option<String>,
}

#[derive(Clone, Debug, Default)]
pub struct MetricDict {
    pub by_name: HashMap<Arc<str>, MetricId>,
    pub by_id: HashMap<MetricId, Arc<MetricDef>>,
}

#[derive(Clone, Copy, Debug)]
pub enum IdKind {
    Run,
    Attempt,
    Writer,
}

/// Catalog and operations. Mode 1 journals to `catalog.log`, Modes 2 and 3 to PostgreSQL 17.
#[async_trait]
pub trait RunStoreV4: Send + Sync {
    async fn ensure_project(&self, org: &str, slug: &str) -> Result<ProjectRecord>;
    async fn get_project(&self, slug: &str) -> Result<ProjectRecord>;
    /// Projects with their live run counts.
    async fn list_projects(&self) -> Result<Vec<(ProjectRecord, usize)>>;

    /// Creates when `expected` is `None`, otherwise updates if the version still matches.
    async fn put_run(&self, run: &RunRecordV4, expected: Option<Version>) -> Result<(RunId, Version)>;
    async fn get_run(&self, project: ProjectId, name: &str) -> Result<(RunRecordV4, Version)>;
    async fn get_run_by_id(&self, run: RunId) -> Result<RunRecordV4>;
    async fn query_runs_columns(&self, project: ProjectId, q: &RunsTableQuery) -> Result<RunsPage>;
    /// Attempts, writers and schemas of one run, shared without copying.
    /// Every run of a project, deleted ones included.
    async fn all_runs(&self, project: ProjectId) -> Result<Vec<RunRecordV4>>;
    async fn graph(&self, run: RunId) -> Result<Arc<RunGraph>>;

    async fn create_or_join_attempt(&self, run: RunId, new: &NewAttempt) -> Result<AttemptRecord>;
    async fn find_attempt(&self, run: RunId, token: &str) -> Result<Option<AttemptRecord>>;
    async fn delete_attempt(&self, run: RunId, attempt: GlobalAttemptId) -> Result<()>;
    async fn register_writer(&self, run: RunId, spec: &WriterSpec) -> Result<WriterRecord>;
    async fn heartbeat(&self, run: RunId, writer: WriterId, step_finalized: Option<i64>) -> Result<()>;
    async fn intern_metrics(&self, project: ProjectId, specs: &[MetricSpec]) -> Result<Vec<Arc<MetricDef>>>;
    async fn metrics(&self, project: ProjectId) -> Result<Arc<MetricDict>>;
    async fn register_schema(&self, run: RunId, spec: &SchemaOrPlacementSpec) -> Result<u32>;
    async fn add_event(&self, run: RunId, event: &Event) -> Result<Event>;
    async fn events(&self, run: RunId) -> Result<Vec<Event>>;

    /// The right to write a run, until `ttl` from now. Returns the fencing token: it goes up whenever
    /// the run changes hands, and commits under an older one are refused.
    async fn acquire_or_renew_lease(&self, run: RunId, owner: &str, ttl: Duration) -> Result<i64>;
    async fn release_lease(&self, run: RunId, owner: &str, epoch: i64) -> Result<()>;
    async fn run_head(&self, run: RunId) -> Result<RunHead>;
    /// Persists the highest revision mirrored to an analytical replica for `run`.
    async fn set_mirrored_rev(&self, _run: RunId, _rev: i64) -> Result<()> {
        Ok(())
    }
    /// Segments that are not retired.
    async fn list_parts(&self, run: RunId) -> Result<Vec<SegmentPart>>;
    async fn receipts(&self, run: RunId) -> Result<Vec<ReceiptBlock>>;
    async fn commit_seal(&self, seal: &SealCommit) -> Result<()>;
    async fn commit_compaction(&self, run: RunId, swap: &CompactionSwap) -> Result<()>;
    /// Updates the in-memory summary cache. The next seal makes it durable.
    async fn update_live(&self, run: RunId, live: &LiveSummary) -> Result<()>;

    /// Replaces the file of the same run, kind and step, if there is one.
    async fn put_table(&self, table: &TableFile) -> Result<()>;
    /// Files that are not retired, by step.
    async fn tables(&self, run: RunId, kind: TableKind) -> Result<Vec<TableFile>>;
    /// Every table file, retired or not.
    async fn all_tables(&self) -> Result<Vec<TableFile>>;

    /// Catches up with what other nodes committed. Nothing to do when this is the only one.
    async fn sync(&self) -> Result<()> {
        Ok(())
    }
    /// Like [`Self::sync`], returning `true` when remote catalog changes were applied.
    async fn sync_changed(&self) -> Result<bool> {
        self.sync().await?;
        Ok(false)
    }
    /// Changes whenever the segments, the head or an attempt of the run do.
    async fn manifest_version(&self, run: RunId) -> Result<u64>;

    /// Keeps the live runs of the sample project looking alive, in memory only.
    async fn touch_samples(&self);
    async fn pin_fork_lineage(&self, parent: RunId, child: RunId, pinned_snapshot: i64) -> Result<()>;
    /// Revisions of `parent` that live forks read.
    async fn fork_pins(&self, parent: RunId) -> Result<Vec<i64>>;
    async fn soft_delete_run(&self, run: RunId, force_detach: bool) -> Result<()>;

    /// Reserves `n` consecutive ids for a bulk import.
    async fn reserve(&self, kind: IdKind, n: i32) -> Result<i64>;
    /// Commits prepared records in one transaction.
    async fn import(&self, ops: Vec<Op>) -> Result<()>;
    /// Every segment, retired or not, for GC and checks.
    async fn all_parts(&self) -> Result<Vec<SegmentPart>>;
    async fn all_heads(&self) -> Result<HashMap<RunId, RunHead>>;
    async fn ping(&self) -> Result<()>;
    /// Compact row patch for one active run, matching `/runs/columns` headline aliases.
    async fn run_row_patch(&self, _run: RunId) -> Result<Option<trk_core::watch::RunRowPatch>> {
        Ok(None)
    }
    /// Applies catalog operations tailed incrementally from disk in read-only `--dir` mode.
    async fn apply_tail_ops(&self, _ops: Vec<Op>) -> Result<()> {
        Ok(())
    }
    /// Replaces the in-memory catalog state after a Mode 1 generation rollover in read-only `--dir` mode.
    async fn replace_catalog_state(&self, _state: crate::catalog::State) -> Result<()> {
        Ok(())
    }
    /// O(1) lookup of a project's slug by ID.
    async fn project_slug(&self, project: ProjectId) -> Result<Option<String>> {
        Ok(self.list_projects().await?.into_iter().find(|(p, _)| p.id == project).map(|(p, _)| p.slug))
    }
    /// Attaches the store's [`EventBus`] so remote catalog syncs emit typed [`StoreEvent`]s.
    fn attach_events(&self, _events: Arc<crate::events::EventBus>) {}
    fn now_ms(&self) -> i64 {
        crate::now_ms()
    }
}
