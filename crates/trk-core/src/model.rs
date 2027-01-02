//! Catalog entities and identifiers (`spec/data-model.md`).

use crate::{Error, MAX_STEP, Result, float};
use serde::{Deserialize, Serialize};
use serde_json::Value as Json;
use std::{collections::BTreeMap, ops::Range};

macro_rules! ids {
    ($($(#[$doc:meta])* $name:ident($ty:ty);)*) => {$(
        $(#[$doc])*
        #[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
        #[serde(transparent)]
        pub struct $name(pub $ty);
        impl std::fmt::Display for $name {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                self.0.fmt(f)
            }
        }
    )*};
}
ids! {
    ProjectId(i64);
    RunId(i64);
    /// Unique across the store, so a `Piece` can address another run's attempt.
    GlobalAttemptId(i32);
    WriterId(i32);
    MetricId(i32);
}

/// Optimistic concurrency token for a run record.
pub type Version = i64;

/// `[A-Za-z0-9._-]{1,128}`, excluding `.` and `..`. Applies to projects and runs in URLs and paths.
pub fn check_slug(kind: &str, s: &str) -> Result<()> {
    let ok = (1..=128).contains(&s.len())
        && s != "."
        && s != ".."
        && s.bytes().all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b));
    if ok { Ok(()) } else { Err(Error::Invalid(format!("{kind} name must match [A-Za-z0-9._-]{{1,128}}"))) }
}

/// Free text such as metric names and notes. NUL cannot be stored in Postgres text.
pub fn check_text(kind: &str, s: &str, max: usize) -> Result<()> {
    if s.len() > max {
        return Err(Error::TooLarge(format!("{kind} is over {max} bytes")));
    }
    if s.contains('\0') {
        return Err(Error::Invalid(format!("{kind} contains a NUL character")));
    }
    Ok(())
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ProjectRecord {
    pub id: ProjectId,
    pub org: String,
    pub slug: String,
    pub created_at: i64,
    /// `entity/project` as the logging adapter was given it. Two names may lead to one slug, and
    /// then only this one may use it. None until such a client starts a run here.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub external_name: Option<String>,
}

/// The clock a series is deduplicated and bucketed on.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Clock {
    #[default]
    Step,
    WallTime,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MetricKind {
    #[default]
    Scalar,
    FixedCounts,
    Media,
    Table,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Goal {
    Minimize,
    Maximize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SummaryRule {
    Last,
    Min,
    Max,
    Mean,
    Best,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct MetricSpec {
    pub name: String,
    #[serde(default)]
    pub kind: MetricKind,
    #[serde(default)]
    pub clock: Clock,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unit: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub goal: Option<Goal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<SummaryRule>,
    /// `define_metric(step_metric=...)`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub step_metric: Option<String>,
}

impl MetricSpec {
    pub fn scalar(name: impl Into<String>) -> Self {
        Self { name: name.into(), ..Self::default() }
    }
    pub fn wall_time(name: impl Into<String>) -> Self {
        Self { name: name.into(), clock: Clock::WallTime, ..Self::default() }
    }
    pub fn fixed_counts(name: impl Into<String>) -> Self {
        Self { name: name.into(), kind: MetricKind::FixedCounts, ..Self::default() }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct MetricDef {
    pub id: MetricId,
    pub project: ProjectId,
    #[serde(flatten)]
    pub spec: MetricSpec,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunState {
    #[default]
    Created,
    Running,
    Finished,
    Failed,
    Crashed,
    Preempted,
    Killed,
}

impl RunState {
    pub const ALL: [Self; 7] =
        [Self::Created, Self::Running, Self::Finished, Self::Failed, Self::Crashed, Self::Preempted, Self::Killed];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Created => "created",
            Self::Running => "running",
            Self::Finished => "finished",
            Self::Failed => "failed",
            Self::Crashed => "crashed",
            Self::Preempted => "preempted",
            Self::Killed => "killed",
        }
    }
    pub fn parse(s: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|v| v.as_str() == s)
    }
    /// Place in a list sorted by state: by name, as in SQL and any other column of text.
    pub fn rank(self) -> usize {
        Self::ALL.iter().filter(|s| s.as_str() < self.as_str()).count()
    }
    pub fn is_terminal(self) -> bool {
        !matches!(self, Self::Created | Self::Running)
    }
    /// The run state machine. Any ended run may go back to `running` through a new attempt.
    pub fn can_become(self, next: Self) -> bool {
        self == next || next == Self::Running || (!self.is_terminal() && next.is_terminal())
    }
}

/// Where a run's curves continue from. Weight and optimizer provenance live in [`CheckpointInput`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct HistoryParent {
    pub parent_run: RunId,
    /// Last step inherited from the parent, **inclusive**.
    pub fork_step: i64,
    /// The parent revision this fork reads forever, whatever happens to the parent later.
    pub pinned_snapshot: i64,
}

impl HistoryParent {
    /// Half-open end of the parent's piece: `fork_step + 1`.
    pub fn parent_end(&self) -> i64 {
        self.fork_step + 1
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CheckpointRole {
    Weights,
    Optimizer,
    Dataloader,
    EnvState,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CheckpointInput {
    pub uri: String,
    pub role: CheckpointRole,
    /// Blend weight when several checkpoints are averaged.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub weight: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_step: Option<i64>,
}

/// Every summary a run can carry for one metric. The rules stay separate so a table column always
/// says which one produced its number.
#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct SummaryValues {
    /// `latest_sample`: highest step, lowest writer on ties.
    #[serde(default, with = "float::opt", skip_serializing_if = "Option::is_none")]
    pub lst: Option<f64>,
    /// `explicit_summary`: written by the user.
    #[serde(default, with = "float::opt", skip_serializing_if = "Option::is_none")]
    pub sum: Option<f64>,
    /// `checkpoint_score`: bound to a saved checkpoint.
    #[serde(default, with = "float::opt", skip_serializing_if = "Option::is_none")]
    pub ckpt: Option<f64>,
    #[serde(default, with = "float::opt", skip_serializing_if = "Option::is_none")]
    pub min: Option<f64>,
    #[serde(default, with = "float::opt", skip_serializing_if = "Option::is_none")]
    pub max: Option<f64>,
}

impl SummaryValues {
    pub const RULES: [&'static str; 5] = ["lst", "sum", "ckpt", "min", "max"];
    pub fn rules(&self) -> [(&'static str, Option<f64>); 5] {
        [("lst", self.lst), ("sum", self.sum), ("ckpt", self.ckpt), ("min", self.min), ("max", self.max)]
    }
    /// Overwrites with whatever `new` sets and keeps the rest.
    pub fn merge(&mut self, new: &Self) {
        for (old, new) in [
            (&mut self.lst, new.lst),
            (&mut self.sum, new.sum),
            (&mut self.ckpt, new.ckpt),
            (&mut self.min, new.min),
            (&mut self.max, new.max),
        ] {
            if new.is_some() {
                *old = new;
            }
        }
    }
}

pub type Summary = BTreeMap<String, SummaryValues>;

/// Key in [`RunRecordV4::host_meta`]: paths that differed from `git_sha` when the run started.
pub const GIT_DIRTY_FILES: &str = "git_dirty_files";
/// Key in [`RunRecordV4::host_meta`]: redacted, size-capped `git diff HEAD` captured at run start.
pub const GIT_DIFF: &str = "git_diff";
/// Key in [`RunRecordV4::host_meta`]: map of eval benchmark metric name to harness digest.
pub const EVAL_HASHES: &str = "eval_hashes";

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct RunRecordV4 {
    pub id: RunId,
    pub project: ProjectId,
    pub name: String,
    /// The name the logging adapter was given, which `name` may only resemble. Never changes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub external_name: Option<String>,
    #[serde(default)]
    pub display_name: Option<String>,
    #[serde(default)]
    pub group: Option<String>,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default)]
    pub notes: Option<String>,
    pub state: RunState,
    pub version: Version,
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
    pub history_parent: Option<HistoryParent>,
    #[serde(default)]
    pub checkpoint_inputs: Vec<CheckpointInput>,
    #[serde(default)]
    pub summary: Summary,
    /// Highest visible step.
    #[serde(default)]
    pub last_step: Option<i64>,
    #[serde(default)]
    pub spike_count: i32,
    #[serde(default)]
    pub nan_count: i32,
    pub created_at: i64,
    pub updated_at: i64,
    #[serde(default)]
    pub last_visible_ms: Option<i64>,
    #[serde(default)]
    pub finished_at: Option<i64>,
    #[serde(default)]
    pub deleted_at: Option<i64>,
    /// Cooperative remote stop flag polled via `POST .../heartbeat` and `RunHandle::should_stop()`.
    #[serde(default)]
    pub stop_requested: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct AttemptSpec {
    /// Every rank sends the same token, so 64 ranks join one attempt.
    #[serde(default)]
    pub client_attempt_token: Option<String>,
    /// First step this attempt will log. A value at or below an earlier attempt's last step is a
    /// rewind and hides that attempt's suffix from `Lineage`.
    #[serde(default)]
    pub resume_step: Option<i64>,
    #[serde(default)]
    pub started_at: Option<i64>,
    #[serde(default)]
    pub checkpoint_inputs: Vec<CheckpointInput>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct AttemptRecord {
    pub id: GlobalAttemptId,
    pub run: RunId,
    /// 1-based within the run.
    pub number: i32,
    #[serde(default)]
    pub client_token: Option<String>,
    #[serde(default)]
    pub resume_step: Option<i64>,
    /// Run revision at which the attempt appeared. Older snapshots keep the older lineage.
    pub created_rev: i64,
    pub started_at: i64,
    #[serde(default)]
    pub ended_at: Option<i64>,
    #[serde(default)]
    pub exit_reason: Option<String>,
    #[serde(default)]
    pub checkpoint_inputs: Vec<CheckpointInput>,
    #[serde(default)]
    pub deleted: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WriterRole {
    #[default]
    Trainer,
    Orchestrator,
    Sampler,
    Evaluator,
    Hardware,
    #[serde(untagged)]
    Custom(String),
}

impl WriterRole {
    pub fn as_str(&self) -> &str {
        match self {
            Self::Trainer => "trainer",
            Self::Orchestrator => "orchestrator",
            Self::Sampler => "sampler",
            Self::Evaluator => "evaluator",
            Self::Hardware => "hardware",
            Self::Custom(s) => s,
        }
    }
    pub fn parse(s: &str) -> Self {
        match s {
            "trainer" => Self::Trainer,
            "orchestrator" => Self::Orchestrator,
            "sampler" => Self::Sampler,
            "evaluator" => Self::Evaluator,
            "hardware" => Self::Hardware,
            other => Self::Custom(other.to_owned()),
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct WriterSpec {
    pub label: String,
    #[serde(default)]
    pub cluster: Option<String>,
    #[serde(default)]
    pub node: Option<String>,
    #[serde(default)]
    pub rank: Option<i32>,
    #[serde(default)]
    pub local_rank: Option<i32>,
    #[serde(default)]
    pub gpu: Option<i32>,
    #[serde(default)]
    pub role: WriterRole,
}

impl WriterSpec {
    /// Identity that survives attempts and forks: `hash(role, rank_or_label)`. Rank 7 of a fork
    /// merges with rank 7 of its parent. Kept to 63 bits so it fits a Postgres `BIGINT`.
    pub fn logical_slot(&self) -> u64 {
        let key = match self.rank {
            Some(rank) => format!("{}\0rank\0{rank}", self.role.as_str()),
            None => format!("{}\0label\0{}", self.role.as_str(), self.label),
        };
        let hash = blake3::hash(key.as_bytes());
        let mut first = [0; 8];
        first.copy_from_slice(&hash.as_bytes()[..8]);
        u64::from_le_bytes(first) >> 1
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct WriterRecord {
    pub id: WriterId,
    pub run: RunId,
    pub logical_slot: u64,
    #[serde(flatten)]
    pub spec: WriterSpec,
    #[serde(default)]
    pub last_heartbeat_at: Option<i64>,
    #[serde(default)]
    pub step_finalized: Option<i64>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Event {
    /// Assigned by the store.
    #[serde(default)]
    pub id: i64,
    #[serde(default)]
    pub attempt: Option<GlobalAttemptId>,
    #[serde(default)]
    pub time_ms: i64,
    #[serde(default)]
    pub step: Option<i64>,
    /// `fork`, `restart`, `rewind`, `checkpoint`, `state`, `alert`, `note`, ...
    pub kind: String,
    #[serde(default)]
    pub detail: Json,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum SchemaOrPlacementSpec {
    /// Bin edges for a histogram: `edges.len() - 1` counts per sample.
    Histogram { edges: Vec<f64> },
    /// Expert routing counts, one count per expert.
    Routing { experts: u32 },
    /// `logical[p]` is the logical expert living in physical slot `p`.
    Placement { logical: Vec<u32> },
}

impl SchemaOrPlacementSpec {
    pub fn check(&self) -> Result<()> {
        match self {
            Self::Histogram { edges } => {
                if edges.len() < 2
                    || edges.windows(2).any(|w| w[0].partial_cmp(&w[1]) != Some(std::cmp::Ordering::Less))
                {
                    return Err(Error::invalid("histogram edges must be strictly increasing, with at least two"));
                }
            }
            Self::Routing { experts } => {
                if *experts == 0 {
                    return Err(Error::invalid("a routing schema needs at least one expert"));
                }
            }
            Self::Placement { logical } => {
                let mut seen = vec![false; logical.len()];
                for &l in logical {
                    match seen.get_mut(l as usize) {
                        Some(slot) if !*slot => *slot = true,
                        _ => return Err(Error::invalid("a placement must be a permutation of 0..experts")),
                    }
                }
                if logical.is_empty() {
                    return Err(Error::invalid("a placement cannot be empty"));
                }
            }
        }
        Ok(())
    }
}

/// Which attempts a query sees.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ViewMode {
    /// Stitched across forks, with every abandoned suffix masked.
    #[default]
    Lineage,
    /// One attempt only.
    Execution(GlobalAttemptId),
    /// Every attempt, separately, nothing masked.
    AllAttempts,
}

/// A range of one attempt that a query may read.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct PieceV4 {
    pub run: RunId,
    pub attempt: GlobalAttemptId,
    /// Revision of `run` visible through this piece. Revisions count per run, so an inherited piece
    /// carries its fork's `pinned_snapshot`, not the snapshot of the run being queried.
    pub snapshot: i64,
    pub step_range: Option<Range<i64>>,
    pub time_range_ms: Option<Range<i64>>,
}

pub fn check_step(step: i64) -> Result<()> {
    if (0..MAX_STEP).contains(&step) {
        Ok(())
    } else {
        Err(Error::Invalid(format!("step {step} is outside [0, 2^60)")))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fork_step_is_inclusive() {
        let parent = HistoryParent { parent_run: RunId(1), fork_step: 390_250, pinned_snapshot: 9 };
        assert_eq!(parent.parent_end(), 390_251);
    }

    #[test]
    fn logical_slot_ignores_host_but_not_rank_or_role() {
        let spec = |rank, node: &str, role| WriterSpec {
            label: format!("{node}/x"),
            node: Some(node.into()),
            rank: Some(rank),
            role,
            ..WriterSpec::default()
        };
        let a = spec(7, "host-1", WriterRole::Trainer);
        assert_eq!(a.logical_slot(), spec(7, "host-9", WriterRole::Trainer).logical_slot());
        assert_ne!(a.logical_slot(), spec(8, "host-1", WriterRole::Trainer).logical_slot());
        assert_ne!(a.logical_slot(), spec(7, "host-1", WriterRole::Sampler).logical_slot());
        assert!(a.logical_slot() <= i64::MAX as u64);
    }

    #[test]
    fn slugs_cannot_escape_a_directory() {
        for bad in ["", ".", "..", "a/b", "a b", "é", "a\0"] {
            assert!(check_slug("run", bad).is_err(), "{bad:?}");
        }
        assert!(check_slug("run", "marin-535b_v2.1").is_ok());
    }

    #[test]
    fn placements_must_be_permutations() {
        assert!(SchemaOrPlacementSpec::Placement { logical: vec![2, 0, 1] }.check().is_ok());
        assert!(SchemaOrPlacementSpec::Placement { logical: vec![0, 0, 1] }.check().is_err());
        assert!(SchemaOrPlacementSpec::Placement { logical: vec![0, 3] }.check().is_err());
        assert!(SchemaOrPlacementSpec::Histogram { edges: vec![0.0, f64::NAN] }.check().is_err());
    }

    #[test]
    fn custom_roles_round_trip() {
        for role in [WriterRole::Trainer, WriterRole::Custom("critic".into())] {
            let text = serde_json::to_string(&role).unwrap();
            assert_eq!(serde_json::from_str::<WriterRole>(&text).unwrap(), role);
            assert_eq!(WriterRole::parse(role.as_str()), role);
        }
    }

    #[test]
    fn states_only_restart_through_running() {
        assert!(RunState::Running.can_become(RunState::Crashed));
        assert!(RunState::Crashed.can_become(RunState::Running));
        assert!(!RunState::Finished.can_become(RunState::Failed));
    }
}
