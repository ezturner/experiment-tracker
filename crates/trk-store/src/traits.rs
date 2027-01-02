//! The Draft 4.1 data access layer. The server, CLI and adapters see only these traits and the
//! [`Store`](crate::Store) façade over them; no SQL, path or file format crosses this line.

use crate::catalog::{Op, Replaced, RunGraph, RunHead};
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
    ProjectId, ProjectRecord, Receipt, Result, RunId, RunRecordV4, RunState, SchemaOrPlacementSpec, Version, ViewMode,
    Watermarks, WriterId, WriterRecord, WriterSpec,
    api::{MetricInfo, PatchRun, RunsTableQuery, Spike, Test},
    artifact::{
        ArtifactDetail, ArtifactSummary, ArtifactVersionId, BlobRecord, CreateArtifact, PatchArtifact, SweepRecord,
    },
    auth::{
        ApiKeyId, ApiKeyRecord, CreateUserRequest, PatchUserRequest, ProjectMembership, Role, SessionRecord, UserId,
        UserRecord,
    },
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
    /// Writers that an ancestor knows by another id than the queried run, and that id.
    pub renamed: Arc<BTreeMap<i32, i32>>,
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
}

impl ReadPath {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::LiveRing => "live_ring",
            Self::PyramidBand => "pyramid_band",
            Self::PyramidWriter => "pyramid_writer",
            Self::ByteRangeExact => "byte_range_exact",
            Self::Mixed => "mixed",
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

/// Where one sample was logged.
#[derive(Clone, Copy, Debug)]
pub struct Spot {
    pub metric: i32,
    pub step: i64,
    pub writer: i32,
    pub attempt: i32,
    pub value: f64,
}

/// What the spikes and NaNs of a scope add up to, over all of them.
#[derive(Clone, Debug, Default)]
pub struct Tally {
    pub nans: u64,
    pub spikes: u64,
    /// Attempts that logged a NaN, ascending.
    pub nan_attempts: Vec<i32>,
    /// The NaN at the lowest step.
    pub first_nan: Option<Spot>,
    /// The largest spike.
    pub top: Option<Spot>,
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
    /// The scan fails with `TooLarge` once the rows it has found come to more than this.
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
    /// Counts what [`find`](Self::find) lists, without its limit. Spikes are judged by what the
    /// scope itself shows.
    async fn tally(&self, scope: &QueryScope, spike: Spike) -> Result<Tally>;
    /// Exact totals per logical expert.
    async fn routing_sum(&self, scope: &QueryScope, layers: &[Layer]) -> Result<Answer>;

    /// Metrics with data in the scope.
    async fn contents(&self, scope: &QueryScope) -> Result<Vec<MetricInfo>>;
    /// First and last step an attempt had logged by `snapshot`.
    async fn attempt_steps(&self, run: RunId, attempt: GlobalAttemptId, snapshot: i64) -> Result<Option<[i64; 2]>>;
    /// The first of them alone, which every read of a restarted run needs.
    async fn first_step(&self, run: RunId, attempt: GlobalAttemptId, snapshot: i64) -> Result<Option<i64>>;
    /// Newest visible revision.
    async fn head(&self, run: RunId) -> Result<i64>;
    /// The revision a read of `run` sees: `wanted`, if it can still be read, or else the newest.
    /// Every read asks this first, so what is cached expires together with what is stored.
    async fn pin(&self, run: RunId, wanted: Option<i64>) -> Result<i64>;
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
    /// Configured capacity of the unsealed in-memory live ring, in bytes (`0` when unbounded/absent).
    fn live_ring_bytes(&self) -> usize {
        0
    }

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
    async fn recount_head(&self, run: RunId) -> Result<(Option<i64>, i64)> {
        Ok((None, self.head(run).await?))
    }
    fn forget_lease(&self, _run: RunId, _epoch: i64) {}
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
    fn relieve(&self) {}
    fn lineage_changed(&self, _run: RunId) {}
    async fn borrow(&self, _run: RunId, work: futures::future::BoxFuture<'_, Result<()>>) -> Result<()> {
        work.await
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
    fn exists(&self, path: &str) -> Result<bool> {
        match self.size(path) {
            Ok(_) => Ok(true),
            Err(trk_core::Error::NotFound(_)) => Ok(false),
            Err(e) => Err(e),
        }
    }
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
    /// Metrics the run has logged, but of which nothing is visible any more.
    pub gone: Vec<String>,
    /// Smallest and largest number per metric name, for the metrics the runs table shows.
    pub extremes: Vec<(String, [f64; 2])>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TableKind {
    #[default]
    Trace,
    Rollouts,
    Custom,
}

impl TableKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Trace => "trace",
            Self::Rollouts => "rollouts",
            Self::Custom => "custom",
        }
    }
    pub fn parse(s: &str) -> Option<Self> {
        [Self::Trace, Self::Rollouts, Self::Custom].into_iter().find(|k| k.as_str() == s)
    }
}

/// Manifest row of one Parquet file that is not metric history: a profile, rollouts, or typed table.
/// A run has at most one live file per kind, optional table name, and step.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct TableFile {
    /// Path below the data directory; unique, never reused.
    pub path: String,
    pub run: RunId,
    pub kind: TableKind,
    /// Table name for [`TableKind::Custom`]; `None` for traces and rollouts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    pub step: i64,
    pub rows: i64,
    pub bytes: i64,
    /// What a list of files shows without opening them.
    pub facts: serde_json::Value,
    pub created_at: i64,
    /// Replaced by a later upload; kept for readers until GC.
    pub retired_at: Option<i64>,
}

/// Catalog metadata for one append-only, compressed, secret-redacted console log chunk.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConsoleChunkRecord {
    pub path: String,
    pub run: RunId,
    pub attempt: GlobalAttemptId,
    pub writer: WriterId,
    pub writer_label: String,
    pub chunk_seq: i64,
    #[serde(default)]
    pub ingest_seq: i64,
    #[serde(default)]
    pub base_line: i64,
    pub stream: trk_core::console::ConsoleStream,
    pub lines: i32,
    pub bytes: i64,
    pub time_ms: i64,
    pub blake3: String,
    pub created_at: i64,
}

/// The message of the [`Error::Conflict`] for a change to segments that are not as the caller thinks.
pub const MOVED: &str = "the segments of this run have changed; retry";

/// Cluster lease fence for catalog commits.
///
/// - [`Self::Current`]: enforce whatever lease epoch this node currently holds (default for direct
///   catalog calls and tests).
/// - [`Self::Exact`] with `Some(epoch)`: require PostgreSQL's `trk_run_leases.lease_epoch` for the
///   run to equal `epoch`.
/// - [`Self::Exact`] with `None`: require the run to have never been leased (no row in
///   `trk_run_leases`), as for freshly seeded unleased runs.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum LeaseFence {
    #[default]
    Current,
    Exact(Option<i64>),
}

/// One atomic publication: segments, receipts and the revision they cover.
#[derive(Clone, Debug, Default)]
pub struct SealCommit {
    pub run: RunId,
    pub covered_rev: i64,
    /// Set if `parts` have everything after this revision. They are refused if some of that is in
    /// other segments by now.
    pub from_rev: Option<i64>,
    pub parts: Vec<SegmentPart>,
    pub receipts: Vec<ReceiptBlock>,
    pub live: LiveSummary,
    /// Set if `live` has the counts and extremes of everything up to this revision. They are due
    /// after every commit of segments.
    pub counted_rev: Option<i64>,
    /// Cluster lease fence captured before writing segments; enforced atomically inside commits.
    pub fence: LeaseFence,
}

#[derive(Clone, Debug, Default)]
pub struct CompactionSwap {
    pub add: Vec<SegmentPart>,
    /// Paths to mark `retired_at = now`.
    pub retire: Vec<String>,
    /// Snapshots below this may have lost superseded rows.
    pub snapshot_floor: i64,
    /// Cluster lease fence captured before merging segments; enforced atomically inside commits.
    pub fence: LeaseFence,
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
    /// Like `ensure_project`, and gives the project this external name if it has none. The answer
    /// says whose it is: the first name stays.
    async fn claim_project(&self, org: &str, slug: &str, external_name: &str) -> Result<ProjectRecord>;
    async fn get_project(&self, slug: &str) -> Result<ProjectRecord>;
    /// Projects with their live run counts.
    async fn list_projects(&self) -> Result<Vec<(ProjectRecord, usize)>>;

    /// Creates when `expected` is `None`, otherwise updates if the version still matches.
    async fn put_run(&self, run: &RunRecordV4, expected: Option<Version>) -> Result<(RunId, Version)>;
    /// Changes the fields that are in `patch`, if the version is still the `expected` one. Returns the
    /// state before the change and the new record.
    async fn patch_run(
        &self,
        run: RunId,
        patch: &PatchRun,
        expected: Option<Version>,
    ) -> Result<(RunState, RunRecordV4)>;
    /// Gives a run this external name if it has none. The answer says whose it is.
    async fn claim_run(&self, run: RunId, external_name: &str) -> Result<RunRecordV4>;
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
    /// Like [`Self::delete_attempt`], enforcing `expected_epoch` atomically inside cluster commits.
    async fn delete_attempt_fenced(
        &self,
        run: RunId,
        attempt: GlobalAttemptId,
        _expected_epoch: Option<i64>,
    ) -> Result<()> {
        self.delete_attempt(run, attempt).await
    }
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

    /// Stores metadata for an append-only console log chunk. Returns `true` if inserted, `false`
    /// if an identical chunk already existed at the same `(run, attempt, writer, stream, chunk_seq)`.
    async fn put_console_chunk(&self, chunk: &ConsoleChunkRecord) -> Result<bool>;
    /// Console log chunks recorded for `run`.
    async fn console_chunks(&self, run: RunId) -> Result<Vec<ConsoleChunkRecord>>;
    /// Every console log chunk across all runs, for GC and integrity checks.
    async fn all_console_chunks(&self) -> Result<Vec<ConsoleChunkRecord>>;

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
    /// Runs of a generated project that the next one may replace. Fails if it holds any other.
    async fn sample(&self, project: ProjectId) -> Result<Vec<RunId>>;
    /// Commits a generated project in the place of the last one, unless it holds any other run by
    /// now. The caller deletes the files of what was replaced.
    async fn replace_sample(&self, project: ProjectId, new: Vec<Op>) -> Result<Replaced>;
    /// Somebody is about to add to this run. If it was generated, it is theirs from now on.
    async fn claim(&self, run: RunId) -> Result<()>;
    /// Every segment, retired or not, for GC and checks.
    async fn all_parts(&self) -> Result<Vec<SegmentPart>>;
    async fn all_heads(&self) -> Result<HashMap<RunId, RunHead>>;

    // Content-addressed blobs (org-scoped).
    async fn put_blob(&self, blob: &BlobRecord) -> Result<BlobRecord>;
    async fn get_blob(&self, org: &str, blake3: &str) -> Result<Option<BlobRecord>>;
    async fn pin_blob(&self, org: &str, blake3: &str, pending_until_ms: i64) -> Result<Option<BlobRecord>>;
    /// Maps each cataloged blob's storage path to `None` while live (referenced by an artifact
    /// version or pinned via `pending_until_ms > now_ms`), or `Some(retired_at_ms)` once reclaimable.
    async fn blob_gc_status(&self, now_ms: i64) -> Result<HashMap<String, Option<i64>>>;

    // Artifacts, immutable versions, mutable aliases, and producer/consumer run DAG edges.
    async fn create_artifact_version(&self, project: ProjectId, req: &CreateArtifact) -> Result<ArtifactDetail>;
    async fn get_artifact(&self, project: ProjectId, name: &str, version_or_alias: &str) -> Result<ArtifactDetail>;
    async fn get_artifact_by_version_id(&self, id: ArtifactVersionId) -> Result<ArtifactDetail>;
    async fn list_artifacts(&self, project: ProjectId) -> Result<Vec<ArtifactSummary>>;
    async fn patch_artifact(
        &self,
        project: ProjectId,
        name: &str,
        version_or_alias: &str,
        patch: &PatchArtifact,
    ) -> Result<ArtifactDetail>;
    async fn patch_artifact_by_id(&self, id: ArtifactVersionId, patch: &PatchArtifact) -> Result<ArtifactDetail>;

    // Hyperparameter sweeps (compat & tracking).
    async fn upsert_sweep(
        &self,
        project: ProjectId,
        name: Option<&str>,
        config: Option<serde_json::Value>,
        description: Option<String>,
        state: Option<String>,
    ) -> Result<SweepRecord>;
    async fn get_sweep(&self, project: ProjectId, name: &str) -> Result<SweepRecord>;
    async fn bump_sweep_runs(&self, project: ProjectId, name: &str) -> Result<SweepRecord>;

    // Authentication & RBAC (users, project memberships, scoped API keys, interactive sessions).
    #[allow(clippy::too_many_arguments)]
    async fn upsert_oauth_user(
        &self,
        provider: &str,
        sub: &str,
        email: &str,
        name: Option<String>,
        picture: Option<String>,
        default_role: Role,
        promote_admin: bool,
    ) -> Result<UserRecord>;
    async fn create_user(&self, req: &CreateUserRequest) -> Result<UserRecord>;
    async fn patch_user(&self, id: UserId, patch: &PatchUserRequest) -> Result<UserRecord>;
    async fn patch_user_guarded(
        &self,
        id: UserId,
        patch: &PatchUserRequest,
        forbid_last_admin_removal: bool,
    ) -> Result<UserRecord> {
        let _ = forbid_last_admin_removal;
        self.patch_user(id, patch).await
    }
    async fn get_user(&self, id: UserId) -> Result<UserRecord>;
    async fn get_user_by_email(&self, email: &str) -> Result<Option<UserRecord>>;
    async fn list_users(&self) -> Result<Vec<UserRecord>>;
    async fn set_project_member(&self, project: &str, user_id: UserId, role: Role) -> Result<ProjectMembership>;
    async fn remove_project_member(&self, project: &str, user_id: UserId) -> Result<()>;
    async fn list_project_members(&self, project: &str) -> Result<Vec<ProjectMembership>>;
    async fn user_memberships(&self, user_id: UserId) -> Result<Vec<ProjectMembership>>;
    async fn create_api_key(&self, key: &ApiKeyRecord) -> Result<ApiKeyRecord>;
    async fn revoke_api_key(&self, id: ApiKeyId) -> Result<ApiKeyRecord>;
    async fn get_api_key(&self, id: ApiKeyId) -> Result<ApiKeyRecord>;
    async fn find_api_key_by_hash(&self, key_hash: &str) -> Result<Option<ApiKeyRecord>>;
    async fn list_api_keys(&self, user_id: Option<UserId>) -> Result<Vec<ApiKeyRecord>>;
    async fn touch_api_key(&self, id: ApiKeyId, at_ms: i64) -> Result<()>;
    async fn create_session(&self, session: &SessionRecord) -> Result<SessionRecord>;
    async fn find_session_by_hash(&self, token_hash: &str) -> Result<Option<SessionRecord>>;
    async fn get_session(&self, id: &str) -> Result<SessionRecord>;
    async fn list_sessions(&self, user_id: Option<UserId>) -> Result<Vec<SessionRecord>>;
    async fn revoke_session(&self, id: &str) -> Result<SessionRecord>;
    async fn touch_session(&self, id: &str, at_ms: i64) -> Result<()>;
    async fn prune_sessions(&self, before_ms: i64) -> Result<usize>;

    async fn ping(&self) -> Result<()>;
    /// Whether this catalog is shared across multiple cluster nodes (`postgres-cluster`).
    fn is_shared(&self) -> bool {
        false
    }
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
