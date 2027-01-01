//! Screen 7 (`7:Evals`) and `eval_matrix` MCP tool: checkpoint eval matrix domain model.

use crate::{axis::Viewport, compare, format, link::Align, panels::Strip, scene::last_step};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};
use trk_core::{
    CheckpointRole, Clock, EVAL_HASHES, Goal, MetricKind,
    api::{QueryKind, QueryRequest, RunDetail},
    ingest::MetricRef,
};
use trk_viz_data::{
    RunsTable,
    series::{Bands, Ranks},
};

/// Maximum checkpoint columns shown side by side (`A`..`F`).
pub const MOST: usize = 6;

/// Default triple when opening Screen 7 on the seeded Marin project.
pub const FAVORITES: [&str; 3] = ["marin-535b-v2-parent", "marin-535b-hero", "marin-535b-fork-lr2e4"];

/// Minimum standardized delta (`|z-Δ|`) to count as a Win or Loss rather than a Tie (matches `compare_runs`).
pub const TIE_SIGMA: f64 = 2.0;

/// Per-benchmark z-score clamp when averaging into `mean_z_delta` so one outlier cannot swamp the scorecard.
pub const Z_CLAMP: f64 = 10.0;

/// Reference to a run, optionally pinned to a checkpoint step (`run@396000`) or to one of its snapshots.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct RunRef {
    pub name: String,
    pub at_step: Option<i64>,
    /// `None` follows the run.
    pub snapshot: Option<i64>,
}

impl RunRef {
    pub fn new(name: impl Into<String>, at_step: Option<i64>) -> Self {
        Self { name: name.into(), at_step, snapshot: None }
    }

    /// Parses `run` or `run@step`. Rejects malformed `@step` suffixes (`hero@oops`, `hero@-5`, `hero@390.5k`).
    pub fn parse(raw: &str) -> Option<Self> {
        let s = raw.trim();
        if s.is_empty() {
            return None;
        }
        if let Some((name, suffix)) = s.rsplit_once('@') {
            let name = name.trim();
            if name.is_empty() {
                return None;
            }
            let at_step = parse_step(suffix.trim())?;
            return Some(Self::new(name, Some(at_step)));
        }
        Some(Self::new(s, None))
    }

    pub fn format(&self) -> String {
        match self.at_step {
            Some(step) => format!("{}@{step}", self.name),
            None => self.name.clone(),
        }
    }
}

fn parse_step(s: &str) -> Option<i64> {
    if s.is_empty() {
        return None;
    }
    if let Ok(n) = s.parse::<i64>() {
        return (n >= 0).then_some(n);
    }
    let lower = s.to_ascii_lowercase();
    if let Some(num) = lower.strip_suffix('k')
        && !num.is_empty()
        && let Ok(n) = num.parse::<i64>()
    {
        return (n >= 0).then_some(n.saturating_mul(1_000));
    }
    None
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum EvalGroup {
    #[default]
    All,
    Core,
    MathCode,
    Paloma,
    HeldOut,
}

impl EvalGroup {
    pub const ALL: [Self; 5] = [Self::All, Self::Core, Self::MathCode, Self::Paloma, Self::HeldOut];
    pub const SECTIONS: [Self; 4] = [Self::Core, Self::MathCode, Self::Paloma, Self::HeldOut];

    pub fn word(self) -> &'static str {
        match self {
            Self::All => "all",
            Self::Core => "core",
            Self::MathCode => "math",
            Self::Paloma => "paloma",
            Self::HeldOut => "heldout",
        }
    }

    pub fn label(self) -> &'static str {
        match self {
            Self::All => "All",
            Self::Core => "Core",
            Self::MathCode => "Math/Code",
            Self::Paloma => "Paloma",
            Self::HeldOut => "Held-Out",
        }
    }

    pub fn heading(self) -> &'static str {
        match self {
            Self::All => "ALL BENCHMARKS",
            Self::Core => "CORE & REASONING",
            Self::MathCode => "MATH & CODE",
            Self::Paloma => "PALOMA DROPLESS BPB",
            Self::HeldOut => "HELD-OUT / UNCHEATABLE",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s.to_ascii_lowercase().as_str() {
            "all" => Some(Self::All),
            "core" => Some(Self::Core),
            "math" | "math_code" | "mathcode" | "code" => Some(Self::MathCode),
            "paloma" => Some(Self::Paloma),
            "heldout" | "held_out" | "uncheatable" => Some(Self::HeldOut),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum EvalMode {
    #[default]
    Delta,
    ZScore,
    Raw,
}

impl EvalMode {
    pub const ALL: [Self; 3] = [Self::Delta, Self::ZScore, Self::Raw];

    pub fn word(self) -> &'static str {
        match self {
            Self::Delta => "delta",
            Self::ZScore => "zscore",
            Self::Raw => "raw",
        }
    }

    pub fn label(self) -> &'static str {
        match self {
            Self::Delta => "Δ vs Base",
            Self::ZScore => "z-σ",
            Self::Raw => "Raw",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s.to_ascii_lowercase().as_str() {
            "delta" => Some(Self::Delta),
            "zscore" | "z" | "z_score" => Some(Self::ZScore),
            "raw" => Some(Self::Raw),
            _ => None,
        }
    }

    pub fn cycle(self) -> Self {
        Self::ALL[(self as usize + 1) % Self::ALL.len()]
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum EvalSort {
    #[default]
    Grouped,
    WorstFirst,
    BestFirst,
}

impl EvalSort {
    pub const ALL: [Self; 3] = [Self::WorstFirst, Self::BestFirst, Self::Grouped];

    pub fn word(self) -> &'static str {
        match self {
            Self::WorstFirst => "delta_asc",
            Self::BestFirst => "delta_desc",
            Self::Grouped => "grouped",
        }
    }

    pub fn label(self) -> &'static str {
        match self {
            Self::WorstFirst => "Worst ↓",
            Self::BestFirst => "Best ↑",
            Self::Grouped => "Grouped",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s.to_ascii_lowercase().as_str() {
            "worst" | "worst_first" | "delta_asc" => Some(Self::WorstFirst),
            "best" | "best_first" | "delta_desc" => Some(Self::BestFirst),
            "grouped" | "group" => Some(Self::Grouped),
            _ => None,
        }
    }

    pub fn cycle(self) -> Self {
        match self {
            Self::Grouped => Self::WorstFirst,
            Self::WorstFirst => Self::BestFirst,
            Self::BestFirst => Self::Grouped,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum EvalVerdict {
    Win,
    #[default]
    Tie,
    Loss,
}

/// Whether the held-out suites hold up. Only `Ok` is clean: what is missing or unproven says so.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum HeldoutStatus {
    Ok,
    /// A suite regressed, or ran on another harness than the baseline.
    Failed,
    /// Scores hold, but nothing says that both ran the same harness.
    Unverified,
    #[default]
    Missing,
}

impl HeldoutStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Ok => "ok",
            Self::Failed => "failed",
            Self::Unverified => "unverified",
            Self::Missing => "missing",
        }
    }
}

/// Harness hash verification status across compared columns for one benchmark row.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum HashStatus {
    /// Every column that logged this benchmark carries the exact same non-empty harness hash.
    Verified,
    /// One or more columns with scores lack a harness hash (cannot confirm parity).
    #[default]
    Unverified,
    /// Two columns disagree on the harness hash.
    Drift,
}

/// UI state for Screen 7 (`7:Evals`).
#[derive(Clone, Debug)]
pub struct EvalsState {
    /// Columns in display order; index 0 is the baseline (`A`).
    pub runs: Vec<RunRef>,
    /// Requested baseline index from a deep link before rotation; 0 once normalized.
    pub base: usize,
    pub group: EvalGroup,
    pub mode: EvalMode,
    pub sort: EvalSort,
    /// Metric name of the currently selected benchmark row.
    pub selected: Option<String>,
    /// Whether the docked benchmark progression drawer (`28%`) is open.
    pub drawer: bool,
    /// X-axis alignment in the progression drawer (`Step` or `Fork`).
    pub align: Align,
    /// Zoom viewport in the progression drawer; `None` shows the axis home.
    pub zoom: Option<Viewport>,
    /// Collapsed group sections in `EvalSort::Grouped` mode.
    pub collapsed: Vec<EvalGroup>,
    /// Validation errors from malformed `runs=` link entries (never silently drop the baseline).
    pub errors: Vec<String>,
}

impl Default for EvalsState {
    fn default() -> Self {
        Self {
            runs: vec![],
            base: 0,
            group: EvalGroup::All,
            mode: EvalMode::Delta,
            sort: EvalSort::Grouped,
            selected: None,
            drawer: true,
            align: Align::Fork,
            zoom: None,
            collapsed: vec![],
            errors: vec![],
        }
    }
}

impl EvalsState {
    pub fn add(&mut self, r: RunRef) {
        self.errors.clear();
        if self.runs.len() < MOST && !self.runs.iter().any(|x| (&x.name, x.at_step) == (&r.name, r.at_step)) {
            self.runs.push(r);
        }
    }

    /// Two columns always stay so there is something to compare.
    pub fn remove(&mut self, col: usize) {
        self.errors.clear();
        if self.runs.len() > 2 && col < self.runs.len() {
            self.runs.remove(col);
            self.base = 0;
        }
    }

    /// Moves column `col` to slot `A` (baseline).
    pub fn promote(&mut self, col: usize) {
        self.errors.clear();
        if col > 0 && col < self.runs.len() {
            self.runs[..=col].rotate_right(1);
            self.base = 0;
        }
    }

    /// Applies a `base` index from a URL link by moving that run into slot `A`.
    pub fn normalize_base(&mut self) {
        if self.base > 0 && self.base < self.runs.len() {
            let b = self.base;
            self.promote(b);
        } else {
            self.base = 0;
        }
    }

    pub fn is_pinned(&self) -> bool {
        self.runs.iter().any(|r| r.snapshot.is_some())
    }

    pub fn toggle_group(&mut self, g: EvalGroup) {
        if let Some(pos) = self.collapsed.iter().position(|x| *x == g) {
            self.collapsed.remove(pos);
        } else {
            self.collapsed.push(g);
        }
    }

    pub fn is_collapsed(&self, g: EvalGroup) -> bool {
        self.collapsed.contains(&g)
    }

    pub fn cycle_mode(&mut self) {
        self.mode = self.mode.cycle();
    }

    pub fn cycle_sort(&mut self) {
        self.sort = self.sort.cycle();
    }

    pub fn toggle_align(&mut self) {
        self.align = if self.align == Align::Fork { Align::Step } else { Align::Fork };
        self.zoom = None;
    }

    pub fn reset_zoom(&mut self) {
        self.zoom = None;
    }
}

// -------------------------------------------------------------------------------------- classifier

/// Classifies a metric name into `(EvalGroup, locked)`. Returns `None` for non-eval, timing, or
/// direction-less telemetry metrics so they never count as wins or losses in the scorecard.
pub fn classify(name: &str) -> Option<(EvalGroup, bool)> {
    let lower = name.to_ascii_lowercase();
    let last = lower.rsplit('/').next().unwrap_or(&lower);
    // Skip timing and overhead telemetry.
    if last.ends_with("_time")
        || last.ends_with("_sec")
        || last.ends_with("_ms")
        || last.starts_with("wall_")
        || last == "duration"
        || last == "runtime"
        || last == "elapsed"
        || last == "loading_time"
        || last == "total_time"
        || last == "time"
        || lower.ends_with("/time")
    {
        return None;
    }

    let is_heldout = lower.contains("uncheatable_eval") || lower.contains("heldout") || lower.contains("held_out");
    if is_heldout {
        return Some((EvalGroup::HeldOut, true));
    }
    if lower.contains("paloma/") || lower.starts_with("eval_dropless/") {
        return Some((EvalGroup::Paloma, false));
    }
    let is_math_code = lower.contains("math")
        || lower.contains("gsm8k")
        || lower.contains("aime")
        || lower.contains("code")
        || lower.contains("humaneval")
        || lower.contains("mbpp");
    let is_core = lower.contains("mmlu")
        || lower.contains("arc_")
        || last == "arc"
        || lower.contains("bbh")
        || lower.contains("hellaswag")
        || lower.contains("piqa")
        || lower.contains("winogrande")
        || lower.contains("truthfulqa")
        || lower.contains("gpqa")
        || lower.starts_with("eval/core/");
    let is_eval = lower.starts_with("eval/") || lower.starts_with("eval_") || lower.contains("/eval/");
    if is_math_code
        && (is_eval
            || lower.contains("gsm8k")
            || lower.contains("humaneval")
            || lower.contains("mbpp")
            || lower.contains("math_500"))
    {
        return Some((EvalGroup::MathCode, false));
    }
    if is_core {
        return Some((EvalGroup::Core, false));
    }
    if is_eval {
        return Some((EvalGroup::Core, false));
    }
    None
}

/// True when `name` is a `/loss` (or `macro_loss` / `micro_loss`) metric shadowed by a sibling `bpb` metric.
fn shadowed_by_bpb(name: &str, all: &BTreeSet<&str>) -> bool {
    if !name.starts_with("eval_dropless/") {
        return false;
    }
    if let Some(prefix) = name.strip_suffix("/loss") {
        let sibling = format!("{prefix}/bpb");
        return all.contains(sibling.as_str());
    }
    if let Some(prefix) = name.strip_suffix("/macro_loss") {
        let sibling = format!("{prefix}/macro_bpb");
        return all.contains(sibling.as_str());
    }
    if let Some(prefix) = name.strip_suffix("/micro_loss") {
        let sibling = format!("{prefix}/bpb");
        return all.contains(sibling.as_str());
    }
    false
}

/// Scalar step-clock eval metric IDs for `d`, skipping timing metrics and `/loss` shadowed by `/bpb`.
pub fn eval_metric_ids(d: &RunDetail) -> Vec<i32> {
    let names: BTreeSet<&str> = d
        .metrics
        .iter()
        .filter(|m| m.kind == MetricKind::Scalar && m.clock == Clock::Step)
        .map(|m| m.name.as_str())
        .collect();
    d.metrics
        .iter()
        .filter(|m| {
            m.kind == MetricKind::Scalar
                && m.clock == Clock::Step
                && classify(&m.name).is_some()
                && !shadowed_by_bpb(&m.name, &names)
        })
        .map(|m| m.id.0)
        .collect()
}

/// Compact display label for the `240 px` `BENCHMARK (goal)` column.
pub fn short_name(metric: &str) -> String {
    if let Some(rest) = metric
        .strip_prefix("eval/core/")
        .or_else(|| metric.strip_prefix("eval/math/"))
        .or_else(|| metric.strip_prefix("eval/code/"))
    {
        return rest.to_owned();
    }
    if let Some(rest) = metric.strip_prefix("eval_dropless/uncheatable_eval/") {
        let trimmed = rest.strip_suffix("/bpb").unwrap_or(rest);
        let trimmed = trimmed.strip_suffix("-llama3").unwrap_or(trimmed);
        return format!("uncheatable/{trimmed}");
    }
    if let Some(rest) = metric.strip_prefix("eval_dropless/paloma/") {
        let trimmed = rest.strip_suffix("/bpb").unwrap_or(rest);
        let trimmed = trimmed.strip_suffix("-llama3").unwrap_or(trimmed);
        return format!("paloma/{trimmed}");
    }
    metric.to_owned()
}

/// Compact step label (`390k` only when an exact multiple of 1,000, else exact `390,250` so steps never collide).
pub fn compact_step(step: i64) -> String {
    if step >= 1_000 && step % 1_000 == 0 { format!("{}k", step / 1_000) } else { format::steps(step) }
}

/// Precision (decimal places) for a benchmark value, consistent across score and delta columns.
#[inline]
fn decimals(reference: f64, goal: Option<Goal>) -> usize {
    match goal {
        Some(Goal::Minimize) => 4,
        _ if reference.abs() >= 1.5 => 2,
        _ => 4,
    }
}

/// Formats a benchmark value with consistent tabular precision.
pub fn format_score(v: f64, goal: Option<Goal>) -> String {
    if !v.is_finite() {
        return format::value(v);
    }
    let prec = decimals(v, goal);
    format!("{v:.prec$}")
}

/// Formats a signed delta matching the precision of `ref_val` (typically the baseline score).
pub fn format_delta(d: f64, ref_val: Option<f64>, goal: Option<Goal>) -> String {
    if !d.is_finite() {
        return format::value(d);
    }
    let prec = decimals(ref_val.unwrap_or(d), goal);
    format!("{d:+.prec$}")
}

/// Formats a goal-aligned z-score (`+0.61σ`, `-2.40σ`).
pub fn format_z(z: f64) -> String {
    if !z.is_finite() {
        return "—".into();
    }
    format!("{z:+.2}σ")
}

// ------------------------------------------------------------------------------------------ matrix

/// The sample that a checkpoint is scored by.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Endpoint {
    pub step: i64,
    pub value: f64,
}

/// By metric id.
pub type Endpoints = BTreeMap<i32, Endpoint>;

/// Asks what `d` scored at step `at`, or at its end. [`endpoints`] reads the answer.
pub fn endpoint_query(d: &RunDetail, at: Option<i64>) -> QueryRequest {
    QueryRequest {
        snapshot: Some(d.snapshot),
        step_range: at.map(|s| [0, s.saturating_add(1)]),
        metrics: eval_metric_ids(d).into_iter().map(MetricRef::Id).collect(),
        max_buckets: 1,
        ..QueryRequest::new(QueryKind::Chart)
    }
}

/// The newest sample of each metric, and the lowest writer's where several logged that step: the rule
/// behind `SummaryValues::lst`. A NaN stays one, or an older score would pass for the checkpoint's.
pub fn endpoints(ranks: &Ranks) -> Endpoints {
    let mut out = Endpoints::new();
    // Lines are in order of their writers.
    for line in &ranks.lines {
        for row in line.rows.clone() {
            let new = Endpoint { step: ranks.last_step[row], value: ranks.last[row] };
            let end = out.entry(line.metric).or_insert(new);
            if new.step > end.step {
                *end = new;
            }
        }
    }
    out
}

#[derive(Clone, Debug, PartialEq)]
pub struct ColumnMeta {
    pub name: String,
    pub tag: String,
    pub step: Option<i64>,
    /// Explicit `@step` pin if the user asked for one; `None` when viewing the snapshot/run head.
    pub pinned_step: Option<i64>,
    pub snapshot: i64,
    pub provenance: String,
    /// Step where multi-checkpoint averaged weights were loaded (if any), for the ◆ progression marker.
    pub avg_step: Option<i64>,
    pub dirty: bool,
}

#[derive(Clone, Debug, PartialEq)]
pub struct EvalCell {
    pub value: Option<f64>,
    pub delta: Option<f64>,
    /// Goal-aligned standardized delta (`> 0` is better than baseline, `< 0` is worse).
    pub z_delta: Option<f64>,
    pub verdict: EvalVerdict,
    /// Digest of the harness behind `value`, if both are known.
    pub hash: Option<String>,
    /// It is not the baseline's.
    pub hash_drift: bool,
}

#[derive(Clone, Debug, PartialEq)]
pub struct EvalRow {
    pub metric: String,
    pub short_name: String,
    pub group: EvalGroup,
    pub locked: bool,
    /// Known optimization direction, or `None` for custom benchmarks shown unscored.
    pub goal: Option<Goal>,
    /// The baseline's digest, or the one that all others agree on.
    pub hash: String,
    pub hash_status: HashStatus,
    pub hash_drift: bool,
    pub sigma: f64,
    pub cells: Vec<EvalCell>,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Scorecard {
    pub wins: usize,
    pub ties: usize,
    pub losses: usize,
    /// Number of benchmarks in the matrix missing a comparable score for this column.
    pub missing: usize,
    /// Number of benchmarks present with unknown optimization direction (shown, never scored as W/T/L).
    pub unscored: usize,
    pub mean_z_delta: f64,
    pub heldout: HeldoutStatus,
    pub hash_drifts: usize,
    /// Number of benchmarks for which this column's harness or the baseline's is unknown.
    pub unverified_hashes: usize,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct EvalMatrix {
    pub columns: Vec<ColumnMeta>,
    pub rows: Vec<EvalRow>,
    pub scorecards: Vec<Scorecard>,
    pub total_hash_drifts: usize,
    pub verified_hashes: usize,
}

impl EvalMatrix {
    /// Compares `runs`, the first of them the baseline. `ends` has what each scored, and `curve` the
    /// baseline's history, which says how far its scores scatter. `run.summary` has no part in it: it
    /// is not kept per snapshot.
    pub fn build(runs: &[Arc<RunDetail>], at_steps: &[Option<i64>], ends: &[Endpoints], curve: Option<&Bands>) -> Self {
        if runs.is_empty() {
            return Self::default();
        }
        let n = runs.len();
        let mut all_names: BTreeSet<&str> = BTreeSet::new();
        for d in runs {
            for m in &d.metrics {
                if m.kind == MetricKind::Scalar && m.clock == Clock::Step {
                    all_names.insert(m.name.as_str());
                }
            }
        }
        let mut eval_names: Vec<(String, EvalGroup, bool, Option<Goal>)> = all_names
            .iter()
            .filter_map(|&name| {
                let (group, locked) = classify(name)?;
                if shadowed_by_bpb(name, &all_names) {
                    return None;
                }
                let goal = compare::registered_goal(runs, name).or_else(|| compare::goal(name));
                Some((name.to_owned(), group, locked, goal))
            })
            .collect();
        eval_names.sort_by(|a, b| (a.1 as u8, &a.0).cmp(&(b.1 as u8, &b.0)));

        let id_maps: Vec<BTreeMap<&str, i32>> = runs
            .iter()
            .map(|d| {
                d.metrics
                    .iter()
                    .filter(|m| m.kind == MetricKind::Scalar && m.clock == Clock::Step)
                    .map(|m| (m.name.as_str(), m.id.0))
                    .collect()
            })
            .collect();

        // Build column metadata. Multi-checkpoint weight averaging (`checkpoint_inputs`) applies
        // to the starting/fork step, not to a later trained checkpoint.
        let mut columns = Vec::with_capacity(n);
        for i in 0..n {
            let d = &runs[i];
            let at = at_steps.get(i).copied().flatten();
            let weights = d.run.checkpoint_inputs.iter().filter(|c| c.role == CheckpointRole::Weights).count();
            let avg_step = if weights > 1 {
                d.run
                    .history_parent
                    .as_ref()
                    .map(|p| p.fork_step)
                    .or_else(|| d.run.checkpoint_inputs.iter().filter_map(|c| c.source_step).max())
            } else {
                None
            };
            let newest = || ends.get(i)?.values().map(|e| e.step).max();
            let eff_step = at.or_else(newest).or_else(|| Some(end_step(d)).filter(|s| *s > 0));
            let is_avg_at_step = weights > 1 && avg_step.is_some() && eff_step == avg_step;
            let provenance = if is_avg_at_step { format!("{weights}-avg") } else { "ckpt".into() };
            let short_run = strip_common_prefix(&d.run.name, runs);
            let tag = match (at, provenance.as_str()) {
                (Some(s), p) if p.ends_with("-avg") => format!("{short_run}@{} ({p})", compact_step(s)),
                (Some(s), _) => format!("{short_run}@{}", compact_step(s)),
                (None, p) if p.ends_with("-avg") => format!("{short_run} ({p})"),
                (None, _) => match eff_step {
                    Some(s) => format!("{short_run}@{}", compact_step(s)),
                    None => short_run,
                },
            };
            columns.push(ColumnMeta {
                name: d.run.name.clone(),
                tag,
                step: eff_step,
                pinned_step: at,
                snapshot: d.snapshot,
                provenance,
                avg_step,
                dirty: d.run.git_dirty,
            });
        }

        let mut rows = Vec::with_capacity(eval_names.len());
        let mut total_hash_drifts = 0usize;
        let mut verified_hashes = 0usize;

        for (metric, group, locked, goal) in eval_names {
            let mut values = Vec::with_capacity(n);
            let mut hashes: Vec<Option<String>> = Vec::with_capacity(n);
            for i in 0..n {
                let id = id_maps[i].get(metric.as_str());
                let end = id.and_then(|id| ends.get(i)?.get(id)).filter(|e| e.value.is_finite());
                values.push(end.map(|e| e.value));
                hashes.push(end.and_then(|e| eval_hash(runs, &runs[i], &metric, e.step)));
            }

            if values.iter().all(Option::is_none) {
                continue;
            }

            let base_val = values[0];
            let strip = curve.zip(id_maps[0].get(metric.as_str())).map(|(c, id)| Strip::build(c, *id, &[], |_| None));
            let empirical = strip.as_ref().map_or(0.0, eval_noise);
            let max_mag = values.iter().copied().flatten().map(f64::abs).fold(0.0_f64, f64::max);
            let floor = match goal {
                Some(Goal::Maximize) if max_mag > 1.0 => (max_mag * 0.002).max(0.25),
                Some(Goal::Maximize) => (max_mag * 0.005).max(0.005),
                Some(Goal::Minimize) => (max_mag * 0.002).max(0.001),
                None if max_mag > 1.0 => (max_mag * 0.002).max(0.25),
                None => (max_mag * 0.005).max(0.001),
            };
            let sigma = if empirical.is_finite() { empirical.max(floor) } else { floor };

            // Only scores have a harness, and only two known digests can differ. Each column is held
            // against the baseline alone, so the order of the others means nothing.
            let any_scored = values.iter().flatten().count();
            let known: Vec<&str> = hashes.iter().flatten().map(String::as_str).collect();
            let row_drift = known.windows(2).any(|w| w[0] != w[1]);
            let display_hash = match (&hashes[0], known.first()) {
                (Some(h), _) => short_hash(h),
                (None, Some(h)) if !row_drift => short_hash(h),
                _ => "—".into(),
            };

            let mut cells = Vec::with_capacity(n);
            for i in 0..n {
                let col_drift = hashes[0].as_ref().zip(hashes[i].as_ref()).is_some_and(|(a, b)| a != b);
                if i == 0 {
                    cells.push(EvalCell {
                        value: values[0],
                        delta: None,
                        z_delta: None,
                        verdict: EvalVerdict::Tie,
                        hash: hashes[0].clone(),
                        hash_drift: false,
                    });
                } else {
                    let delta = values[i].zip(base_val).map(|(v, b)| v - b);
                    let z_delta = goal.and_then(|g| {
                        delta.map(|d| {
                            let aligned = match g {
                                Goal::Maximize => d,
                                Goal::Minimize => -d,
                            };
                            aligned / sigma
                        })
                    });
                    let verdict = match z_delta {
                        Some(z) if z > TIE_SIGMA => EvalVerdict::Win,
                        Some(z) if z < -TIE_SIGMA => EvalVerdict::Loss,
                        _ => EvalVerdict::Tie,
                    };
                    cells.push(EvalCell {
                        value: values[i],
                        delta,
                        z_delta,
                        verdict,
                        hash: hashes[i].clone(),
                        hash_drift: col_drift,
                    });
                }
            }

            let hash_status = if row_drift {
                total_hash_drifts += 1;
                HashStatus::Drift
            } else if any_scored >= 2 && known.len() == any_scored {
                verified_hashes += 1;
                HashStatus::Verified
            } else {
                HashStatus::Unverified
            };

            rows.push(EvalRow {
                short_name: short_name(&metric),
                metric,
                group,
                locked,
                goal,
                hash: display_hash,
                hash_status,
                hash_drift: row_drift,
                sigma,
                cells,
            });
        }

        // Compute per-column scorecards with clamped z-scores, missing/unscored/unverified counts,
        // and held-out status.
        let total_locked = rows.iter().filter(|r| r.locked).count();
        let mut scorecards = vec![Scorecard::default(); n];
        for (i, sc) in scorecards.iter_mut().enumerate().skip(1) {
            let (mut z_sum, mut z_n) = (0.0, 0usize);
            let (mut locked_failed, mut locked_missing, mut locked_unverified) = (false, false, false);
            for row in &rows {
                let (base, c) = (&row.cells[0], &row.cells[i]);
                let base_has = base.value.is_some();
                if c.hash_drift {
                    sc.hash_drifts += 1;
                    if row.locked {
                        locked_failed = true;
                    }
                } else if (c.value.is_some() || base_has) && (c.hash.is_none() || base.hash.is_none()) {
                    sc.unverified_hashes += 1;
                    locked_unverified |= row.locked;
                }
                if row.goal.is_none() {
                    if c.value.is_some() && base_has {
                        sc.unscored += 1;
                    } else {
                        sc.missing += 1;
                    }
                    if row.locked {
                        locked_missing = true;
                    }
                    continue;
                }
                if let Some(z) = c.z_delta {
                    z_sum += z.clamp(-Z_CLAMP, Z_CLAMP);
                    z_n += 1;
                    match c.verdict {
                        EvalVerdict::Win => sc.wins += 1,
                        EvalVerdict::Tie => sc.ties += 1,
                        EvalVerdict::Loss => {
                            sc.losses += 1;
                            if row.locked {
                                locked_failed = true;
                            }
                        }
                    }
                } else {
                    sc.missing += 1;
                    if row.locked {
                        locked_missing = true;
                    }
                }
            }
            sc.mean_z_delta = if z_n > 0 { z_sum / z_n as f64 } else { 0.0 };
            sc.heldout = if locked_failed {
                HeldoutStatus::Failed
            } else if total_locked == 0 || locked_missing {
                HeldoutStatus::Missing
            } else if locked_unverified {
                HeldoutStatus::Unverified
            } else {
                HeldoutStatus::Ok
            };
        }

        Self { columns, rows, scorecards, total_hash_drifts, verified_hashes }
    }

    /// Counts per `EvalGroup::ALL` slot (`[All, Core, MathCode, Paloma, HeldOut]`).
    pub fn group_counts(&self) -> [usize; 5] {
        let mut counts = [0usize; 5];
        counts[0] = self.rows.len();
        for row in &self.rows {
            counts[row.group as usize] += 1;
        }
        counts
    }

    /// Indices into `self.rows` matching `group`, ordered according to `sort`.
    pub fn visible_rows(&self, group: EvalGroup, sort: EvalSort) -> Vec<usize> {
        let mut indices: Vec<usize> = self
            .rows
            .iter()
            .enumerate()
            .filter(|(_, r)| group == EvalGroup::All || r.group == group)
            .map(|(i, _)| i)
            .collect();
        let worst_z = |idx: usize| -> f64 {
            self.rows[idx].cells.iter().skip(1).filter_map(|c| c.z_delta).fold(f64::INFINITY, f64::min)
        };
        let best_z = |idx: usize| -> f64 {
            self.rows[idx].cells.iter().skip(1).filter_map(|c| c.z_delta).fold(f64::NEG_INFINITY, f64::max)
        };
        match sort {
            EvalSort::WorstFirst => {
                indices.sort_by(|&a, &b| {
                    worst_z(a).total_cmp(&worst_z(b)).then_with(|| self.rows[a].metric.cmp(&self.rows[b].metric))
                });
            }
            EvalSort::BestFirst => {
                indices.sort_by(|&a, &b| {
                    best_z(b).total_cmp(&best_z(a)).then_with(|| self.rows[a].metric.cmp(&self.rows[b].metric))
                });
            }
            EvalSort::Grouped => {
                indices.sort_by(|&a, &b| {
                    (self.rows[a].group as u8, &self.rows[a].metric)
                        .cmp(&(self.rows[b].group as u8, &self.rows[b].metric))
                });
            }
        }
        indices
    }

    /// Index of the best non-baseline column by `mean_z_delta`.
    pub fn best_column(&self) -> Option<usize> {
        (1..self.scorecards.len())
            .filter(|&i| self.scorecards[i].wins + self.scorecards[i].ties + self.scorecards[i].losses > 0)
            .max_by(|&a, &b| self.scorecards[a].mean_z_delta.total_cmp(&self.scorecards[b].mean_z_delta))
    }

    /// Exports the matrix as tab-separated values with unrounded numeric cells and unique column headers.
    pub fn to_tsv(&self) -> String {
        let mut out = String::new();
        out.push_str("benchmark\tgroup\tgoal\thash\thash_status");
        for (i, col) in self.columns.iter().enumerate() {
            let id = match col.step {
                Some(step) => format!("{}@{step}", col.name),
                None => col.name.clone(),
            };
            out.push('\t');
            out.push_str(&id);
            if i > 0 {
                out.push_str(&format!("\t{id}_delta\t{id}_z"));
            }
        }
        out.push('\n');
        for row in &self.rows {
            let goal = match row.goal {
                Some(Goal::Maximize) => "max",
                Some(Goal::Minimize) => "min",
                None => "?",
            };
            let status = match row.hash_status {
                HashStatus::Verified => "verified",
                HashStatus::Unverified => "unverified",
                HashStatus::Drift => "drift",
            };
            out.push_str(&format!("{}\t{}\t{goal}\t{}\t{status}", row.metric, row.group.word(), row.hash));
            for (i, cell) in row.cells.iter().enumerate() {
                out.push('\t');
                if let Some(v) = cell.value {
                    out.push_str(&v.to_string());
                }
                if i > 0 {
                    out.push('\t');
                    if let Some(d) = cell.delta {
                        out.push_str(&d.to_string());
                    }
                    out.push('\t');
                    if let Some(z) = cell.z_delta {
                        out.push_str(&z.to_string());
                    }
                }
            }
            out.push('\n');
        }
        out
    }

    /// Formats the equivalent `eval_matrix(...)` MCP call for `[Copy MCP]`.
    ///
    /// Includes `@step` only for columns explicitly pinned to a step, and passes per-column
    /// `snapshots=[...]` so every run is pinned to its own snapshot number.
    pub fn mcp_command(&self, project: Option<&str>, snapshots: Option<&[i64]>) -> String {
        let fmt_col = |c: &ColumnMeta| match c.pinned_step {
            Some(step) => format!("{}@{step}", c.name),
            None => c.name.clone(),
        };
        let runs: Vec<String> = self
            .columns
            .iter()
            .map(|c| {
                let s = fmt_col(c);
                serde_json::to_string(&s).unwrap_or_else(|_| format!("\"{s}\""))
            })
            .collect();
        let mut args = vec![];
        if let Some(p) = project {
            args.push(format!("project={}", serde_json::to_string(p).unwrap_or_else(|_| format!("\"{p}\""))));
        }
        args.push(format!("runs=[{}]", runs.join(", ")));
        if let Some(base) = self.columns.first() {
            let base_ref = fmt_col(base);
            args.push(format!(
                "baseline={}",
                serde_json::to_string(&base_ref).unwrap_or_else(|_| format!("\"{base_ref}\""))
            ));
        }
        if let Some(snaps) = snapshots.filter(|s| s.len() == self.columns.len()) {
            let nums: Vec<String> = snaps.iter().map(i64::to_string).collect();
            args.push(format!("snapshots=[{}]", nums.join(", ")));
        }
        format!("eval_matrix({})", args.join(", "))
    }
}

/// Last logged step actually present in `d` (at `d.snapshot`), ignoring catalog-wide `run.last_step`.
pub fn snapshot_last_step(d: &RunDetail) -> Option<i64> {
    d.metrics.iter().filter(|m| m.clock == Clock::Step && m.samples > 0).map(|m| m.last).max()
}

/// The step that a checkpoint of `d` may be at most: what this snapshot holds, not what came later.
pub fn end_step(d: &RunDetail) -> i64 {
    snapshot_last_step(d).unwrap_or_else(|| last_step(d))
}

/// Picks `[marin-535b-v2-parent, marin-535b-hero, marin-535b-fork-lr2e4]` when present, else falls back
/// to `compare::default_pair`.
pub fn default_runs(table: &RunsTable, own: Option<&str>) -> Vec<RunRef> {
    if FAVORITES.iter().all(|name| table.find(name).is_some()) {
        return FAVORITES.into_iter().map(|n| RunRef::new(n, None)).collect();
    }
    compare::default_pair(table, own).into_iter().map(|n| RunRef::new(n, None)).collect()
}

/// Digest of the harness behind what `d` scored at `step`. A score from before a fork is the parent's
/// work, whose harness is only known if the parent is compared, too.
fn eval_hash(runs: &[Arc<RunDetail>], d: &RunDetail, metric: &str, step: i64) -> Option<String> {
    let logged = d.pieces.iter().find(|p| p.step_range.as_ref().is_some_and(|r| r.contains(&step)));
    let by = match logged.map(|p| p.run).filter(|run| *run != d.run.id) {
        Some(run) => runs.iter().find(|r| r.run.id == run)?,
        None => d,
    };
    by.run.host_meta.get(EVAL_HASHES)?.as_object()?.get(metric)?.as_str().filter(|s| !s.is_empty()).map(str::to_owned)
}

fn short_hash(h: &str) -> String {
    h.chars().take(4).collect()
}

/// Robust empirical noise estimate `sigma` for an eval curve.
///
/// Downstream benchmarks climb monotonically during pretraining, so raw first differences measure
/// learning slope rather than checkpoint noise. When at least three finite points are present,
/// second differences `y[i+2] - 2*y[i+1] + y[i]` cancel any linear trend and recover `sigma` via
/// `1.4826 * median(|Δ²y|) / √6`, combined in quadrature with within-bucket rank spread.
fn eval_noise(a: &Strip) -> f64 {
    fn middle(mut v: Vec<f64>) -> f64 {
        v.retain(|x| x.is_finite());
        if v.is_empty() {
            return 0.0;
        }
        let mid = v.len() / 2;
        *v.select_nth_unstable_by(mid, f64::total_cmp).1
    }
    let rows: Vec<_> = a.rows.iter().filter(|r| r.median.is_finite()).collect();
    let ranks = middle(rows.iter().map(|r| (r.max - r.min) / 6.0).collect());
    let jitter = if rows.len() >= 3 {
        let d2 = middle(rows.windows(3).map(|w| (w[2].median - 2.0 * w[1].median + w[0].median).abs()).collect());
        d2 * 1.4826 / 6.0_f64.sqrt()
    } else {
        let d1 = middle(rows.windows(2).map(|w| (w[1].median - w[0].median).abs()).collect());
        d1 * 1.4826 / std::f64::consts::SQRT_2
    };
    ranks.hypot(jitter)
}

/// Trims a shared hyphenated prefix (e.g. `marin-535b-`) on valid UTF-8 char boundaries when all runs share it.
fn strip_common_prefix(name: &str, runs: &[Arc<RunDetail>]) -> String {
    if runs.len() < 2 {
        return name.to_owned();
    }
    let first = runs[0].run.name.as_str();
    let mut prefix_bytes = first.len();
    for r in &runs[1..] {
        let common: usize =
            first.chars().zip(r.run.name.chars()).take_while(|(a, b)| a == b).map(|(c, _)| c.len_utf8()).sum();
        prefix_bytes = prefix_bytes.min(common);
    }
    let prefix = &first[..prefix_bytes];
    let cut = prefix.rfind(['-', '_']).map_or(0, |i| i + 1);
    if cut >= 4
        && runs.iter().all(|r| r.run.name.is_char_boundary(cut) && r.run.name[cut..].chars().count() > 2)
        && name.is_char_boundary(cut)
    {
        name[cut..].to_owned()
    } else {
        name.to_owned()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::panels::tests::detail;
    use serde_json::json;
    use trk_core::{CheckpointInput, HistoryParent, SummaryValues};
    use trk_viz_data::series::{Band, RankLine};

    fn run_with(
        name: &str,
        metrics: &[&str],
        last: i64,
        avg_weights: usize,
        dirty: bool,
        hashes: serde_json::Value,
    ) -> Arc<RunDetail> {
        let mut d = detail(metrics);
        d.run.name = name.into();
        d.run.last_step = Some(last);
        d.watermarks.visible_step = Some(last);
        d.run.git_dirty = dirty;
        d.run.host_meta = json!({ EVAL_HASHES: hashes });
        if avg_weights > 0 {
            d.run.history_parent =
                Some(HistoryParent { parent_run: trk_core::RunId(0), fork_step: last, pinned_snapshot: 1 });
            d.run.checkpoint_inputs = (0..avg_weights)
                .map(|i| CheckpointInput {
                    uri: format!("gs://ckpt/step-{}", last - i as i64 * 1000),
                    role: CheckpointRole::Weights,
                    weight: Some(1.0 / avg_weights as f64),
                    source_step: Some(last - i as i64 * 1000),
                })
                .collect();
        }
        Arc::new(d)
    }

    fn bands_of(pairs: &[(i32, &[(i64, f64)])]) -> Arc<Bands> {
        let series = pairs
            .iter()
            .map(|(id, pts)| Band {
                metric: *id,
                attempt: Some(1),
                bucket: pts.iter().map(|(s, _)| *s).collect(),
                min: pts.iter().map(|(_, v)| *v).collect(),
                max: pts.iter().map(|(_, v)| *v).collect(),
                median: pts.iter().map(|(_, v)| *v).collect(),
                count: vec![1; pts.len()],
                nan_count: vec![0; pts.len()],
                max_step: pts.iter().map(|(s, _)| *s).collect(),
                max_writer: vec![0; pts.len()],
            })
            .collect();
        Arc::new(Bands { width: 1, series })
    }

    /// Matrix of runs that logged `curves`, each read at its end.
    fn build(runs: &[Arc<RunDetail>], curves: &[Arc<Bands>]) -> EvalMatrix {
        let end = |b: &Band| Some((b.metric, Endpoint { step: *b.bucket.last()?, value: *b.median.last()? }));
        let ends: Vec<Endpoints> = curves.iter().map(|c| c.series.iter().filter_map(end).collect()).collect();
        EvalMatrix::build(runs, &vec![None; runs.len()], &ends, Some(&curves[0]))
    }

    #[test]
    fn classifier_filters_timing_unknown_direction_and_prefers_bpb() {
        assert_eq!(classify("eval/core/mmlu_5shot"), Some((EvalGroup::Core, false)));
        assert_eq!(classify("eval/math/math_500"), Some((EvalGroup::MathCode, false)));
        assert_eq!(classify("eval/code/humaneval_plus"), Some((EvalGroup::MathCode, false)));
        assert_eq!(classify("eval_dropless/paloma/c4_en-llama3/bpb"), Some((EvalGroup::Paloma, false)));
        assert_eq!(classify("eval_dropless/uncheatable_eval/wiki/bpb"), Some((EvalGroup::HeldOut, true)));
        // Timing and directionless telemetry are excluded.
        assert_eq!(classify("eval/loading_time"), None);
        assert_eq!(classify("eval_dropless/total_time"), None);
        assert_eq!(classify("eval/runtime"), None);
        assert_eq!(classify("eval/wall_time_sec"), None);
        assert_eq!(classify("train/loss"), None);

        // Existing loss/error_rate metrics under eval/ stay Minimize; trailing accuracy/f1 stay Maximize.
        assert_eq!(compare::goal("eval/gsm8k/loss"), Some(Goal::Minimize));
        assert_eq!(compare::goal("eval/hellaswag/loss"), Some(Goal::Minimize));
        assert_eq!(compare::goal("eval/humaneval/error_rate"), Some(Goal::Minimize));
        assert_eq!(compare::goal("eval/error_detection_f1"), Some(Goal::Maximize));
        assert_eq!(compare::goal("eval/error_correction_accuracy"), Some(Goal::Maximize));
        assert_eq!(compare::goal("eval/math/gsm8k"), Some(Goal::Maximize));
        assert_eq!(compare::goal("eval/code/humaneval_plus"), Some(Goal::Maximize));
        assert_eq!(compare::goal("eval/core/piqa"), Some(Goal::Maximize));
        assert_eq!(compare::goal("eval/math/aime"), Some(Goal::Maximize));
        assert_eq!(compare::goal("eval/core/winogrande"), Some(Goal::Maximize));
        assert_eq!(compare::goal("eval/core/truthfulqa"), Some(Goal::Maximize));
        assert_eq!(compare::goal("eval/custom/mystery_bench"), None);
        assert_eq!(classify("eval/custom/mystery_bench"), Some((EvalGroup::Core, false)));

        let all: BTreeSet<&str> = [
            "eval_dropless/paloma/c4_en/bpb",
            "eval_dropless/paloma/c4_en/loss",
            "eval_dropless/paloma/only_loss/loss",
        ]
        .into_iter()
        .collect();
        assert!(shadowed_by_bpb("eval_dropless/paloma/c4_en/loss", &all));
        assert!(!shadowed_by_bpb("eval_dropless/paloma/c4_en/bpb", &all));
        assert!(!shadowed_by_bpb("eval_dropless/paloma/only_loss/loss", &all));
    }

    #[test]
    fn run_ref_rejects_bad_step_suffixes_and_compact_step_avoids_collisions() {
        assert_eq!(RunRef::parse("hero@390k"), Some(RunRef::new("hero", Some(390_000))));
        assert_eq!(RunRef::parse("hero@390250"), Some(RunRef::new("hero", Some(390_250))));
        assert_eq!(RunRef::parse("hero@oops"), None);
        assert_eq!(RunRef::parse("hero@-5"), None);
        assert_eq!(RunRef::parse("hero@390.5k"), None);
        assert_eq!(RunRef::parse("hero@"), None);
        assert_eq!(compact_step(390_000), "390k");
        assert_eq!(compact_step(390_250), "390,250");
        assert_ne!(compact_step(390_000), compact_step(390_250));
    }

    #[test]
    fn non_ascii_run_names_never_panic_in_prefix_stripping() {
        let a = run_with("expé", &[], 10, 0, false, json!({}));
        let b = run_with("expè", &[], 10, 0, false, json!({}));
        assert_eq!(strip_common_prefix("expé", &[a.clone(), b.clone()]), "expé");
        let c = run_with("préfix-alpha", &[], 10, 0, false, json!({}));
        let d = run_with("préfix-beta", &[], 10, 0, false, json!({}));
        assert_eq!(strip_common_prefix("préfix-alpha", &[c, d]), "alpha");
    }

    #[test]
    fn zero_baseline_is_clamped_and_missing_evals_or_hashes_are_flagged() {
        let metrics = [
            "eval/math/gsm8k",
            "eval/core/mmlu_5shot",
            "eval/core/arc_challenge",
            "eval_dropless/uncheatable_eval/q4/bpb",
        ];
        // Baseline has 0.0 on gsm8k; candidate improves +0.1 on gsm8k, loses heavily on mmlu/arc, skips heldout.
        let base = run_with(
            "base",
            &metrics,
            1000,
            0,
            false,
            json!({
                "eval/math/gsm8k": "1111abcd",
                "eval/core/mmlu_5shot": "2222abcd",
                "eval/core/arc_challenge": "3333abcd",
                "eval_dropless/uncheatable_eval/q4/bpb": "4444abcd",
            }),
        );
        // Candidate omits heldout hash and score.
        let cand = run_with(
            "cand",
            &metrics[..3],
            1000,
            0,
            false,
            json!({
                "eval/math/gsm8k": "1111abcd",
                "eval/core/mmlu_5shot": "2222abcd",
            }),
        );
        let b0 = bands_of(&[(1, &[(1000, 0.0)]), (2, &[(1000, 74.0)]), (3, &[(1000, 86.0)]), (4, &[(1000, 0.70)])]);
        let b1 = bands_of(&[(1, &[(1000, 0.1)]), (2, &[(1000, 60.0)]), (3, &[(1000, 70.0)])]);
        let m = build(&[base, cand], &[b0, b1]);
        let sc = &m.scorecards[1];
        assert!(sc.mean_z_delta < 0.0, "zero baseline must not swamp two large regressions: {sc:?}");
        assert_eq!(sc.missing, 1, "skipped held-out benchmark counted as missing");
        assert_eq!(sc.unverified_hashes, 2, "arc + heldout lack verified hashes across both runs");
        assert_eq!(sc.heldout, HeldoutStatus::Missing, "skipped held-out is Missing, not Ok");
        let arc_row = m.rows.iter().find(|r| r.metric == "eval/core/arc_challenge").unwrap();
        assert_eq!(arc_row.hash_status, HashStatus::Unverified, "missing candidate hash is Unverified, not Verified");
    }

    #[test]
    fn a_checkpoint_is_scored_by_its_newest_sample() {
        let mut r = Ranks::default();
        let mut line = |metric: i32, writer: i32, samples: &[(i64, f64)]| {
            let from = r.last.len();
            for (step, value) in samples {
                r.last_step.push(*step);
                r.last.push(*value);
            }
            r.lines.push(RankLine { metric, writer, attempt: None, rows: from..r.last.len() });
        };
        line(1, 0, &[(99_000, 99.0), (100_000, 5.0)]);
        // One writer is ahead of the other, and two finish together.
        line(2, 0, &[(3_000, 60.0)]);
        line(2, 1, &[(3_001, 80.0)]);
        line(3, 2, &[(1_000, 80.0)]);
        line(3, 5, &[(1_000, 60.0)]);
        line(3, 6, &[(1_000, 50.0)]);
        line(4, 0, &[(900, 80.0), (1_000, f64::NAN)]);
        let e = endpoints(&r);
        assert_eq!([1, 2, 3].map(|m| (e[&m].step, e[&m].value)), [(100_000, 5.0), (3_001, 80.0), (1_000, 80.0)]);
        assert!(e[&4].step == 1_000 && e[&4].value.is_nan(), "{:?}", e[&4]);

        let d = run_with("a", &["eval/core/piqa", "train/loss"], 1000, 0, false, json!({}));
        let q = endpoint_query(&d, Some(400));
        assert_eq!((q.snapshot, q.step_range, q.metrics.len()), (Some(d.snapshot), Some([0, 401]), 1));
        assert_eq!(endpoint_query(&d, None).step_range, None);
    }

    #[test]
    fn a_score_that_came_out_as_nan_is_missing() {
        let metrics = ["eval/core/mmlu_5shot"];
        let runs = ["base", "broke"].map(|n| run_with(n, &metrics, 1000, 0, false, json!({})));
        let m = build(&runs, &[bands_of(&[(1, &[(1000, 70.0)])]), bands_of(&[(1, &[(900, 80.0), (1000, f64::NAN)])])]);
        assert_eq!((m.rows[0].cells[1].value, m.columns[1].step), (None, Some(1000)));
        assert_eq!((m.scorecards[1].missing, m.scorecards[1].wins), (1, 0));
    }

    #[test]
    fn a_harness_is_held_against_the_baselines_alone() {
        const LOCK: &str = "eval/heldout/accuracy";
        let run = |name: &str, digest: &str| run_with(name, &[LOCK], 1000, 0, false, json!({ LOCK: digest }));
        let (unknown, one, two, again) = (run("u", ""), run("one", "h111"), run("two", "h222"), run("again", "h111"));
        let score = |runs: &[&Arc<RunDetail>]| {
            let runs: Vec<_> = runs.iter().map(|r| Arc::clone(r)).collect();
            build(&runs, &vec![bands_of(&[(1, &[(1000, 70.0)])]); runs.len()])
        };
        use HeldoutStatus::{Failed, Ok, Unverified};
        let of = |m: &EvalMatrix| m.scorecards[1..].iter().map(|s| (s.heldout, s.hash_drifts)).collect::<Vec<_>>();

        // The others disagree, which the row says. Neither is known to differ from the baseline.
        let (ab, ba) = (score(&[&unknown, &one, &two]), score(&[&unknown, &two, &one]));
        assert_eq!(of(&ab), [(Unverified, 0), (Unverified, 0)]);
        assert_eq!(ab.scorecards[1..], ba.scorecards[1..]);
        for m in [&ab, &ba] {
            assert_eq!((m.rows[0].hash_status, m.rows[0].hash.as_str()), (HashStatus::Drift, "—"));
        }
        let m = score(&[&one, &two, &unknown, &again]);
        assert_eq!(of(&m), [(Failed, 1), (Unverified, 0), (Ok, 0)]);
        assert_eq!((m.rows[0].hash_status, m.rows[0].hash.as_str()), (HashStatus::Drift, "h111"));
        let m = score(&[&unknown, &one, &again]);
        assert_eq!((m.rows[0].hash_status, m.rows[0].hash.as_str()), (HashStatus::Unverified, "h111"));
    }

    #[test]
    fn a_benchmark_of_unknown_direction_stays_visible() {
        let metrics = ["eval/core/mmlu_5shot", "eval/custom/mystery_bench"];
        let base = run_with("base", &metrics, 100_000, 0, false, json!({}));
        let cand = run_with("sparse", &metrics, 100_000, 0, false, json!({}));
        let b0 = bands_of(&[(1, &[(100_000, 30.0)]), (2, &[(100_000, 80.0)])]);
        let b1 = bands_of(&[(1, &[(99_000, 99.0), (100_000, 5.0)]), (2, &[(100_000, 20.0)])]);
        let m = build(&[base, cand], &[b0, b1]);
        let mmlu = m.rows.iter().find(|r| r.metric == "eval/core/mmlu_5shot").unwrap();
        assert_eq!(mmlu.cells[1].value, Some(5.0));
        assert_eq!(mmlu.cells[1].verdict, EvalVerdict::Loss);

        let custom = m.rows.iter().find(|r| r.metric == "eval/custom/mystery_bench").unwrap();
        assert_eq!(custom.goal, None);
        assert_eq!(custom.cells[1].value, Some(20.0));
        assert_eq!(custom.cells[1].delta, Some(-60.0));
        assert_eq!(custom.cells[1].z_delta, None);
        assert_eq!(m.scorecards[1].losses, 1);
        assert_eq!(m.scorecards[1].unscored, 1);
        assert_eq!(m.scorecards[1].unverified_hashes, 2);
    }

    #[test]
    fn the_summary_never_stands_in_for_a_logged_sample() {
        let metrics = ["eval/core/mmlu_5shot"];
        let mut base = (*run_with("base", &metrics, 1000, 0, false, json!({}))).clone();
        base.run
            .summary
            .insert("eval/core/mmlu_5shot".into(), SummaryValues { ckpt: Some(99.0), ..SummaryValues::default() });
        let cand = run_with("cand", &metrics, 1000, 0, false, json!({}));
        let m = build(&[Arc::new(base), cand], &[bands_of(&[(1, &[(500, 50.0)])]), bands_of(&[(1, &[(500, 55.0)])])]);
        assert_eq!((m.rows[0].cells[0].value, m.columns[0].step), (Some(50.0), Some(500)));
    }

    #[test]
    fn matrix_detects_wins_losses_hash_drift_and_provenance() {
        let metrics = [
            "eval/core/mmlu_5shot",
            "eval/code/humaneval_plus",
            "eval_dropless/paloma/c4_en-llama3/bpb",
            "eval_dropless/uncheatable_eval/2026_q4/bpb",
        ];
        let base = run_with(
            "marin-535b-v2-parent",
            &metrics,
            390_250,
            0,
            false,
            json!({
                "eval/core/mmlu_5shot": "9a1f0000",
                "eval/code/humaneval_plus": "2b880000",
                "eval_dropless/paloma/c4_en-llama3/bpb": "11d40000",
                "eval_dropless/uncheatable_eval/2026_q4/bpb": "a4c90000",
            }),
        );
        let hero = run_with(
            "marin-535b-hero",
            &metrics,
            393_216,
            11,
            true,
            json!({
                "eval/core/mmlu_5shot": "9a1f0000",
                "eval/code/humaneval_plus": "2b880000",
                "eval_dropless/paloma/c4_en-llama3/bpb": "11d40000",
                "eval_dropless/uncheatable_eval/2026_q4/bpb": "a4c90000",
            }),
        );
        let fork = run_with(
            "marin-535b-fork-lr2e4",
            &metrics,
            396_000,
            0,
            false,
            json!({
                "eval/core/mmlu_5shot": "9a1f0000",
                "eval/code/humaneval_plus": "deadbeef",
                "eval_dropless/paloma/c4_en-llama3/bpb": "11d40000",
                "eval_dropless/uncheatable_eval/2026_q4/bpb": "a4c90000",
            }),
        );
        let b_base = bands_of(&[
            (1, &[(380_000, 74.0), (390_250, 74.20)]),
            (2, &[(380_000, 71.2), (390_250, 71.30)]),
            (3, &[(380_000, 0.6160), (390_250, 0.6155)]),
            (4, &[(380_000, 0.7020), (390_250, 0.7012)]),
        ]);
        let b_hero = bands_of(&[
            (1, &[(393_216, 75.50)]),
            (2, &[(393_216, 71.40)]),
            (3, &[(393_216, 0.6120)]),
            (4, &[(393_216, 0.6970)]),
        ]);
        let b_fork = bands_of(&[
            (1, &[(396_000, 76.20)]),
            (2, &[(396_000, 68.50)]),
            (3, &[(396_000, 0.6100)]),
            (4, &[(396_000, 0.6940)]),
        ]);

        let m = build(&[base, hero, fork], &[b_base, b_hero, b_fork]);
        assert_eq!(m.columns[0].provenance, "ckpt");
        assert_eq!(m.columns[1].provenance, "11-avg");
        assert!(m.columns[1].dirty);
        assert_eq!(m.total_hash_drifts, 1);
        assert_eq!(m.verified_hashes, 3);
        assert_eq!(m.scorecards[2].hash_drifts, 1);
        assert_eq!(m.scorecards[2].heldout, HeldoutStatus::Ok);
        assert_eq!(m.scorecards[2].losses, 1);
        assert_eq!(m.scorecards[2].wins, 3);

        let worst = m.visible_rows(EvalGroup::All, EvalSort::WorstFirst);
        assert_eq!(m.rows[worst[0]].metric, "eval/code/humaneval_plus");

        assert_eq!(format_delta(0.02, Some(0.7420), Some(Goal::Maximize)), "+0.0200");
        assert_eq!(format_delta(0.004, Some(74.20), Some(Goal::Maximize)), "+0.00");

        let tsv = m.to_tsv();
        assert!(tsv.contains("eval/code/humaneval_plus\tmath\tmax\t2b88\tdrift"));
        assert!(!tsv.contains('σ'), "TSV z column must be numeric without σ suffix");
        let mcp = m.mcp_command(Some("east"), Some(&[74, 2, 2]));
        assert!(mcp.starts_with("eval_matrix(project=\"east\"") && mcp.contains("snapshots=[74, 2, 2]"), "{mcp}");
        assert!(!mcp.contains("@390250"), "unpinned columns should not force @step: {mcp}");
    }
}
