//! JSON bodies of the `/v1` API, shared by the server, the CLI and the UI.

use crate::{
    AttemptRecord, CheckpointInput, Clock, Error, Event, GlobalAttemptId, Goal, HistoryParent, MetricId, MetricKind,
    MetricSpec, PieceV4, Result, RunRecordV4, RunState, SchemaOrPlacementSpec, Summary, ViewMode, Watermarks,
    WriterRecord, fold::GroupKind, ingest::MetricRef, rollout::RolloutInfo, schema::PrecisionMode, trace::TraceInfo,
};
use serde::{Deserialize, Deserializer, Serialize, de::DeserializeOwned};
use serde_json::Value as Json;
use std::ops::Range;

/// Response headers on every query.
pub mod headers {
    pub const SNAPSHOT: &str = "x-trk-snapshot";
    pub const LINEAGE_EPOCH: &str = "x-trk-lineage-epoch";
    pub const TRUNCATE_FROM: &str = "x-trk-truncate-from";
    pub const PATH: &str = "x-trk-path";
    pub const WIDTH: &str = "x-trk-width";
    pub const ROWS: &str = "x-trk-rows";
    pub const SERVER_US: &str = "x-trk-server-us";
    pub const INSTANCE: &str = "x-trk-instance";
    pub const STORE_ID: &str = "x-trk-store-id";
    pub const COMPRESSION: &str = "x-trk-arrow-compression";
    /// `/runs/columns`: runs in the project, runs that match the filter, and the next page.
    pub const TOTAL: &str = "x-trk-total";
    pub const MATCHED: &str = "x-trk-matched";
    pub const NEXT_CURSOR: &str = "x-trk-next-cursor";
    /// `/query/sql`: present when the row cap cut the result short.
    pub const TRUNCATED: &str = "x-trk-truncated";
    /// `/query/sql`: tables of the query that show what there is now, not at the snapshot.
    pub const LIVE_TABLES: &str = "x-trk-live-tables";
    pub const ALL: [&str; 15] = [
        SNAPSHOT,
        LINEAGE_EPOCH,
        TRUNCATE_FROM,
        PATH,
        WIDTH,
        ROWS,
        SERVER_US,
        INSTANCE,
        STORE_ID,
        COMPRESSION,
        TOTAL,
        MATCHED,
        NEXT_CURSOR,
        TRUNCATED,
        LIVE_TABLES,
    ];
}

/// Accepts `"x"` and `["x", "y"]`.
fn one_or_many<'de, D: Deserializer<'de>, T: DeserializeOwned>(d: D) -> Result<Vec<T>, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Either<T> {
        Many(Vec<T>),
        One(T),
    }
    Ok(match Either::deserialize(d)? {
        Either::Many(v) => v,
        Either::One(v) => vec![v],
    })
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QueryKind {
    Bands,
    Chart,
    Scan,
    Summary,
    Heatmap,
    Find,
    RoutingSum,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ViewName {
    #[default]
    Lineage,
    #[serde(alias = "exec")]
    Execution,
    #[serde(alias = "all")]
    AllAttempts,
}

/// What `find` looks for.
#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Test {
    Nan,
    Above {
        value: f64,
    },
    Below {
        value: f64,
    },
    /// See [`Spike`].
    Spike(Spike),
    /// Spikes and NaNs together, as the jump table shows them.
    Anomaly(Spike),
}

/// A value is a spike when it exceeds both `ratio × |baseline|` and `baseline + spread × range`.
///
/// Steps are grouped into zero-aligned 256-wide buckets. `baseline` is the larger band median and
/// `range` the larger `max - min` of the nearest non-empty buckets on either side, so a spike
/// cannot raise its own bar. The first bucket has no left neighbour and never contains a spike,
/// which keeps the initial loss drop from counting as one.
///
/// In `all_attempts`, samples the lineage shows are compared with the lineage, and abandoned ones
/// with their own attempt. It therefore reports every spike `lineage` does, plus those left behind.
#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct Spike {
    pub ratio: f64,
    pub spread: f64,
}

impl Default for Spike {
    fn default() -> Self {
        Self { ratio: 2.0, spread: 3.0 }
    }
}

pub const DEFAULT_BUCKETS: u32 = 1024;
pub const MAX_BUCKETS: u32 = 16_384;
pub const MAX_FIND: usize = 100_000;
/// Most runs on one page of `/runs/columns`.
pub const MAX_RUNS: usize = 200_000;

fn default_buckets() -> u32 {
    DEFAULT_BUCKETS
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QueryRequest {
    pub kind: QueryKind,
    #[serde(default)]
    pub view: ViewName,
    /// Required for `execution`; defaults to the newest attempt.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attempt: Option<GlobalAttemptId>,
    /// Omit to pin the current head; echoed in `X-Trk-Snapshot`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot: Option<i64>,
    /// Return only buckets that may have changed after this snapshot.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub since_snapshot: Option<i64>,
    #[serde(default)]
    pub precision: PrecisionMode,
    /// Names or ids. Empty, with no `groups`, means every metric (`find`, `summary` only).
    #[serde(default, alias = "metric", deserialize_with = "one_or_many", skip_serializing_if = "Vec::is_empty")]
    pub metrics: Vec<MetricRef>,
    /// Folded group keys such as `grad/norm/stacked_blocks.N.attn.w_o`.
    #[serde(default, alias = "group", deserialize_with = "one_or_many", skip_serializing_if = "Vec::is_empty")]
    pub groups: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub writers: Option<Vec<i32>>,
    /// Half-open `[a, b)`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub step_range: Option<[i64; 2]>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub time_range_ms: Option<[i64; 2]>,
    #[serde(default = "default_buckets")]
    pub max_buckets: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub test: Option<Test>,
}

impl QueryRequest {
    pub fn new(kind: QueryKind) -> Self {
        Self {
            kind,
            view: ViewName::Lineage,
            attempt: None,
            snapshot: None,
            since_snapshot: None,
            precision: PrecisionMode::Exact,
            metrics: vec![],
            groups: vec![],
            writers: None,
            step_range: None,
            time_range_ms: None,
            max_buckets: DEFAULT_BUCKETS,
            limit: None,
            test: None,
        }
    }

    pub fn check(&self) -> Result<()> {
        if !(1..=MAX_BUCKETS).contains(&self.max_buckets) {
            return Err(Error::Invalid(format!("max_buckets must be between 1 and {MAX_BUCKETS}")));
        }
        for (name, r) in [("step_range", self.step_range), ("time_range_ms", self.time_range_ms)] {
            if r.is_some_and(|[a, b]| a >= b) {
                return Err(Error::Invalid(format!("{name} must be a non-empty [start, end)")));
            }
        }
        if self.kind == QueryKind::Find && self.test.is_none() {
            return Err(Error::invalid("find needs a test"));
        }
        if self.kind != QueryKind::Find && (self.test.is_some() || self.limit.is_some()) {
            return Err(Error::invalid("test and limit only apply to find"));
        }
        let everything = matches!(self.kind, QueryKind::Find | QueryKind::Summary);
        if !everything && self.metrics.is_empty() && self.groups.is_empty() {
            return Err(Error::invalid("name at least one metric or group"));
        }
        Ok(())
    }
}

pub fn range(r: Option<[i64; 2]>) -> Option<Range<i64>> {
    r.map(|[a, b]| a..b)
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct RunsTableQuery {
    /// Space-separated terms, all of which must hold: `lr <= 3e-4 loss < 2.2 state:run moe`.
    #[serde(default)]
    pub filter: String,
    /// `column:asc` or `column:desc`.
    #[serde(default)]
    pub sort: Option<String>,
    #[serde(default)]
    pub limit: Option<usize>,
    #[serde(default)]
    pub cursor: Option<String>,
    /// Comma-separated columns after the fixed ones.
    #[serde(default)]
    pub cols: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ProjectInfo {
    pub id: i64,
    pub org: String,
    pub slug: String,
    pub runs: usize,
    pub created_at: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ProjectList {
    pub mode: String,
    pub projects: Vec<ProjectInfo>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct InternRequest {
    pub metrics: Vec<MetricSpec>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct InternResponse {
    pub ids: Vec<i32>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct ForkSpec {
    /// Name of a run in the same project.
    pub parent_run: String,
    #[serde(alias = "fork_step")]
    pub fork_step_inclusive: i64,
    /// Defaults to the parent's current head.
    #[serde(default)]
    pub pinned_snapshot: Option<i64>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct CreateRun {
    pub name: String,
    /// See [`RunRecordV4::external_name`]. Only the logging adapter sets it.
    #[serde(skip)]
    pub external_name: Option<String>,
    #[serde(default)]
    pub display_name: Option<String>,
    #[serde(default)]
    pub group: Option<String>,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default)]
    pub notes: Option<String>,
    #[serde(default)]
    pub config: Json,
    #[serde(default)]
    pub git_sha: Option<String>,
    #[serde(default)]
    pub git_dirty: bool,
    #[serde(default)]
    pub command: Option<String>,
    #[serde(default)]
    pub host_meta: Json,
    #[serde(default)]
    pub history_parent: Option<ForkSpec>,
    #[serde(default)]
    pub checkpoint_inputs: Vec<CheckpointInput>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CreatedRun {
    pub run_id: i64,
    pub name: String,
    pub version: i64,
    pub created: bool,
}

/// Fields left out stay as they are.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PatchRun {
    #[serde(default)]
    pub state: Option<RunState>,
    #[serde(default)]
    pub display_name: Option<String>,
    #[serde(default)]
    pub group: Option<String>,
    #[serde(default)]
    pub tags: Option<Vec<String>>,
    #[serde(default)]
    pub notes: Option<String>,
    /// Merged key by key.
    #[serde(default)]
    pub config: Option<Json>,
    #[serde(default)]
    pub summary: Option<Summary>,
    /// Cooperative remote cancellation flag (`POST .../stop` sets this to `true`).
    #[serde(default)]
    pub stop_requested: Option<bool>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AttemptCreated {
    pub attempt_id: i32,
    pub attempt_number: i32,
    pub snapshot: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct WriterCreated {
    pub writer_id: i32,
    pub logical_slot: u64,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct SchemaCreated {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schema_id: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub placement_id: Option<u32>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Heartbeat {
    pub writer: i32,
    #[serde(default)]
    pub step_finalized: Option<i64>,
}

/// Response to `POST /v1/projects/{project}/runs/{run}/heartbeat`: watermarks plus cooperative stop flag.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct HeartbeatResponse {
    #[serde(flatten)]
    pub watermarks: Watermarks,
    #[serde(default)]
    pub stop_requested: bool,
}

/// Optional body for `POST /v1/projects/{project}/runs/{run}/stop`.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StopRequest {
    #[serde(default)]
    pub reason: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SealResponse {
    pub sealed: usize,
}

/// What the slots of a count vector stand for.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CountKind {
    /// Experts.
    Routing,
    /// Bins between edges.
    Histogram,
    /// Experts in some of its samples and bins in others.
    Mixed,
}

/// One metric that has data in the queried run.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct MetricInfo {
    pub id: MetricId,
    pub name: String,
    pub kind: MetricKind,
    /// Of a metric that holds counts. Servers before this field leave it out.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub counts: Option<CountKind>,
    pub clock: Clock,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unit: Option<String>,
    /// As registered. Without one, clients go by the name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub goal: Option<Goal>,
    pub writers: u32,
    /// Samples and NaNs across every attempt, before any view masks a rewind.
    pub samples: i64,
    pub nan_count: i64,
    pub first: i64,
    pub last: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct GroupInfo {
    pub key: String,
    pub kind: GroupKind,
    pub metrics: Vec<MetricId>,
    /// Index values of each metric, parallel to `metrics`.
    pub axes: Vec<Vec<i64>>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ParentInfo {
    pub name: String,
    #[serde(flatten)]
    pub link: HistoryParent,
    /// How many checkpoints were averaged into the weights.
    pub weights_averaged: usize,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AttemptInfo {
    #[serde(flatten)]
    pub record: AttemptRecord,
    pub run_name: String,
    /// Belongs to an ancestor run.
    pub inherited: bool,
    /// First and last step this attempt logged.
    pub steps: Option<[i64; 2]>,
    /// First step of this attempt that `lineage` hides because a later attempt rewound past it.
    pub abandoned_from: Option<i64>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct WriterInfo {
    #[serde(flatten)]
    pub record: WriterRecord,
    /// Id used for this rank in every query response, whichever run logged the data.
    pub canonical: i32,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SchemaInfo {
    pub run: i64,
    pub id: u32,
    #[serde(flatten)]
    pub spec: SchemaOrPlacementSpec,
}

/// `GET /v1/projects/{project}/runs/{run}`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RunDetail {
    pub run: RunRecordV4,
    pub snapshot: i64,
    pub lineage_epoch: i64,
    pub watermarks: Watermarks,
    pub parent: Option<ParentInfo>,
    /// This run's attempts and its ancestors', oldest first.
    pub attempts: Vec<AttemptInfo>,
    /// Ranks of this run, then ancestor ranks that map onto them.
    pub writers: Vec<WriterInfo>,
    /// The `lineage` view, resolved.
    pub pieces: Vec<PieceV4>,
    pub metrics: Vec<MetricInfo>,
    pub groups: Vec<GroupInfo>,
    pub schemas: Vec<SchemaInfo>,
    pub events: Vec<Event>,
    /// Steps with a profile and with rollouts, ascending, its ancestors' included.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub traces: Vec<TraceInfo>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub rollouts: Vec<RolloutInfo>,
}

/// Steps of one run that have a file of some kind.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunSteps {
    pub run: String,
    pub steps: Vec<i64>,
}

/// `GET /v1/projects/{project}/tables`: which runs logged profiles and rollouts, latest first.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableList {
    pub traces: Vec<RunSteps>,
    pub rollouts: Vec<RunSteps>,
}

/// One typed table (or `rollouts`) attached to a run.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunTableInfo {
    pub name: String,
    pub steps: Vec<i64>,
    pub latest_rows: i64,
    pub latest_bytes: i64,
}

/// `POST /v1/projects/{project}/runs/{run}/tables/{table}` JSON upload body.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct TableUpload {
    #[serde(default)]
    pub step: i64,
    pub columns: Vec<String>,
    pub rows: Vec<Vec<Json>>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FilterOp {
    #[default]
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
    Contains,
    In,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ColumnFilter {
    pub column: String,
    #[serde(default)]
    pub op: FilterOp,
    pub value: Json,
}

/// `POST /v1/projects/{project}/runs/{run}/tables/{table}/query`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TableQueryRequest {
    /// Step of the table to read; defaults to the newest step for this table.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub step: Option<i64>,
    /// Column projection; omit for all columns.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub columns: Option<Vec<String>>,
    /// Structured column predicates (all must hold).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub filters: Vec<ColumnFilter>,
    /// Case-insensitive text search across string columns.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub q: Option<String>,
    /// Convenience status filter for rollout tables (`all`, `pass`, `fail`, `trunc`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<String>,
    /// `column:asc` or `column:desc` (also accepts `column_asc` / `column_desc`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sort: Option<String>,
    /// Random 0-based row indices to take after filtering/sorting.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub take_rows: Option<Vec<usize>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub offset: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<usize>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TraceQueryKind {
    FlameGraph,
    DiffGpu,
    Timeline,
}

/// `POST /v1/projects/{project}/runs/{run}/traces/{trace}/query`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TraceQueryRequest {
    pub kind: TraceQueryKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<String>,
    #[serde(default, alias = "ref", skip_serializing_if = "Option::is_none")]
    pub reference: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ref_step: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ref_run: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rank: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub time_range_ns: Option<[i64; 2]>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub category: Option<String>,
    #[serde(default)]
    pub changed_only: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<usize>,
}

/// Most rows a SQL query returns.
pub const MAX_SQL_ROWS: usize = 10_000;

/// `POST /v1/query/sql`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SqlRequest {
    /// One `SELECT` or `WITH` statement.
    pub sql: String,
    /// Slug of the project the tables describe. May be left out if there is only one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project: Option<String>,
    /// The run that `anomalies`, `routing` and `metrics` describe.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run: Option<String>,
    /// Reads the run at this snapshot instead of its head.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot: Option<i64>,
}

/// A question worth asking of most projects.
#[derive(Clone, Copy, Debug)]
pub struct Preset {
    pub name: &'static str,
    pub sql: &'static str,
}

pub const SQL_PRESETS: [Preset; 3] = [
    Preset {
        name: "Top Runs by eval_bpb",
        sql: "SELECT run_id, state, step, loss, eval_bpb, grad_max FROM runs ORDER BY eval_bpb ASC LIMIT 50",
    },
    Preset {
        name: "Worst MoE Layers",
        sql: "SELECT layer, max(ratio_to_layer_mean) AS max_over_mean, \
              count(*) FILTER (WHERE is_dead) AS dead_experts, sum(tokens) AS tokens \
              FROM routing GROUP BY layer ORDER BY max_over_mean DESC",
    },
    Preset {
        name: "Anomaly Summary",
        sql: "SELECT metric, writer, count(*) FILTER (WHERE kind = 'nan') AS nans, \
              max(value) FILTER (WHERE kind = 'spike') AS peak_spike, \
              min(step) AS first_step, max(step) AS last_step \
              FROM anomalies GROUP BY metric, writer ORDER BY nans DESC, peak_spike DESC NULLS LAST",
    },
];

/// An expert that gets less than this share of its layer's mean is dead.
pub const DEAD_BELOW: f64 = 0.01;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Verdict {
    #[default]
    Verified,
    /// Nothing failed silently, but something deserves a look.
    Warn,
    Anomaly,
}

/// `GET /v1/projects/{project}/runs/{run}/health`: checks for failures that raise no error, over
/// what the `lineage` view of one snapshot shows.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Health {
    pub run: String,
    pub snapshot: i64,
    /// The snapshot is the newest one.
    pub live: bool,
    pub nans: NanCheck,
    pub spikes: SpikeCheck,
    /// Missing if the run logs no loss, or not yet for [`FROZEN_STEPS`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub loss: Option<LossCheck>,
    /// Missing if the run logs no gradient norm per layer.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub layers: Option<LayerCheck>,
    /// Ranges `[first, last]` of steps that should be there and are not.
    #[serde(default)]
    pub gaps: Vec<[i64; 2]>,
}

/// A loss that has not moved for this many steps is frozen.
pub const FROZEN_STEPS: i64 = 500;

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct NanCheck {
    pub count: usize,
    /// Numbers of the attempts that logged them.
    #[serde(default)]
    pub attempts: Vec<i32>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct SpikeCheck {
    pub count: usize,
    /// The largest one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub top: Option<TopSpike>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct TopSpike {
    pub metric: String,
    pub step: i64,
    pub value: f64,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct LossCheck {
    pub metric: String,
    /// Standard deviation over the last steps on one rank.
    pub sigma: f64,
    pub samples: usize,
    pub frozen: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct LayerCheck {
    pub layers: usize,
    /// Layers with a gradient norm of exactly zero at every recent sample.
    #[serde(default)]
    pub dead: Vec<i32>,
}

impl Health {
    /// The verdict, and how many findings led to it.
    pub fn verdict(&self, run: &RunRecordV4, now_ms: i64) -> (Verdict, usize) {
        let failed = [
            self.nans.count > 0,
            self.loss.as_ref().is_some_and(|l| l.frozen),
            self.layers.as_ref().is_some_and(|l| !l.dead.is_empty()),
            !self.gaps.is_empty(),
        ];
        let doubtful =
            [run.git_dirty, self.spikes.count > 0, crate::filter::is_stale(run.state, run.last_visible_ms, now_ms)];
        let count = |v: &[bool]| v.iter().filter(|x| **x).count();
        let verdict = match (count(&failed), count(&doubtful)) {
            (0, 0) => Verdict::Verified,
            (0, _) => Verdict::Warn,
            _ => Verdict::Anomaly,
        };
        (verdict, count(&failed) + count(&doubtful))
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ErrorBody {
    pub error: String,
    pub message: String,
}

impl QueryRequest {
    /// `latest` stands in when `execution` names no attempt.
    pub fn view_mode(&self, latest: Option<GlobalAttemptId>) -> Result<ViewMode> {
        Ok(match self.view {
            ViewName::Lineage => ViewMode::Lineage,
            ViewName::AllAttempts => ViewMode::AllAttempts,
            ViewName::Execution => ViewMode::Execution(
                self.attempt.or(latest).ok_or_else(|| Error::NotFound("the run has no attempts yet".into()))?,
            ),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_metric_carries_its_goal_if_it_has_one() {
        // What servers sent before there was one.
        let old = r#"{"id":3,"name":"eval/brier","kind":"scalar","clock":"step","writers":1,"samples":2,"nan_count":0,"first":0,"last":9}"#;
        let mut m: MetricInfo = serde_json::from_str(old).unwrap();
        assert_eq!((m.goal, serde_json::to_string(&m).unwrap()), (None, old.to_owned()));
        m.goal = Some(Goal::Minimize);
        let text = serde_json::to_string(&m).unwrap();
        assert!(text.contains(r#""goal":"minimize""#), "{text}");
        assert_eq!(serde_json::from_str::<MetricInfo>(&text).unwrap().goal, m.goal);
    }

    #[test]
    fn requests_accept_the_shapes_the_ui_sends() {
        let q: QueryRequest = serde_json::from_str(
            r#"{"kind":"heatmap","group":"grad.N.w","view":"all","step_range":[0,10],"max_buckets":900}"#,
        )
        .unwrap();
        assert_eq!((q.groups.len(), q.view), (1, ViewName::AllAttempts));
        q.check().unwrap();
        let q: QueryRequest =
            serde_json::from_str(r#"{"kind":"find","test":{"kind":"anomaly"},"limit":1000}"#).unwrap();
        assert_eq!(q.test, Some(Test::Anomaly(Spike::default())));
        q.check().unwrap();
    }

    #[test]
    fn the_verdict_follows_the_worst_finding() {
        let mut run = RunRecordV4 { state: RunState::Running, last_visible_ms: Some(1_000_000), ..Default::default() };
        let mut h = Health { layers: Some(LayerCheck { layers: 4, dead: vec![] }), ..Health::default() };
        assert_eq!(h.verdict(&run, 1_000_000), (Verdict::Verified, 0));
        assert_eq!(h.verdict(&run, 2_000_000), (Verdict::Warn, 1), "nothing arrived for a while");
        run.state = RunState::Finished;
        run.git_dirty = true;
        h.spikes.count = 3;
        assert_eq!(h.verdict(&run, 2_000_000), (Verdict::Warn, 2));
        h.nans.count = 14;
        assert_eq!(h.verdict(&run, 2_000_000), (Verdict::Anomaly, 3));
        let clean = RunRecordV4::default();
        let one = |h: Health| h.verdict(&clean, 0);
        assert_eq!(one(Health { gaps: vec![[5, 9]], ..Health::default() }), (Verdict::Anomaly, 1));
        let dead = Some(LayerCheck { layers: 4, dead: vec![2] });
        assert_eq!(one(Health { layers: dead, ..Health::default() }).0, Verdict::Anomaly);
        let frozen = Some(LossCheck { frozen: true, ..LossCheck::default() });
        assert_eq!(one(Health { loss: frozen, ..Health::default() }).0, Verdict::Anomaly);
    }

    #[test]
    fn bad_requests_are_named() {
        for bad in [
            r#"{"kind":"bands"}"#,
            r#"{"kind":"bands","metrics":["a"],"max_buckets":0}"#,
            r#"{"kind":"bands","metrics":["a"],"step_range":[5,5]}"#,
            r#"{"kind":"find"}"#,
            r#"{"kind":"scan","metrics":["a"],"limit":5}"#,
        ] {
            assert!(serde_json::from_str::<QueryRequest>(bad).unwrap().check().is_err(), "{bad}");
        }
        assert!(serde_json::from_str::<QueryRequest>(r#"{"kind":"bands","metric_names":["a"]}"#).is_err());
    }
}
