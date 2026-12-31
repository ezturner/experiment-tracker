//! Screen 7 (`7:Evals`) and `eval_matrix` MCP tool: checkpoint eval matrix domain model.

use crate::{axis::Viewport, compare, format, link::Align, panels::Strip, scene::last_step};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};
use trk_core::{CheckpointRole, Clock, EVAL_HASHES, Goal, MetricKind, api::RunDetail};
use trk_viz_data::{RunsTable, series::Bands};

/// Maximum checkpoint columns shown side by side (`A`..`F`).
pub const MOST: usize = 6;

/// Default triple when opening Screen 7 on the seeded Marin project.
pub const FAVORITES: [&str; 3] = ["marin-535b-v2-parent", "marin-535b-hero", "marin-535b-fork-lr2e4"];

/// Minimum standardized delta (`|z-Δ|`) to count as a Win or Loss rather than a Tie.
pub const TIE_SIGMA: f64 = 1.0;

/// Reference to a run, optionally pinned to a checkpoint step (`run@396000`).
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct RunRef {
    pub name: String,
    pub at_step: Option<i64>,
}

impl RunRef {
    pub fn new(name: impl Into<String>, at_step: Option<i64>) -> Self {
        Self { name: name.into(), at_step }
    }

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
            let at_step = parse_step(suffix.trim());
            return Some(Self { name: name.to_owned(), at_step });
        }
        Some(Self { name: s.to_owned(), at_step: None })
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
        }
    }
}

impl EvalsState {
    pub fn add(&mut self, r: RunRef) {
        if self.runs.len() < MOST && !self.runs.contains(&r) {
            self.runs.push(r);
        }
    }

    /// Two columns always stay so there is something to compare.
    pub fn remove(&mut self, col: usize) {
        if self.runs.len() > 2 && col < self.runs.len() {
            self.runs.remove(col);
            self.base = 0;
        }
    }

    /// Moves column `col` to slot `A` (baseline).
    pub fn promote(&mut self, col: usize) {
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

    pub fn set_step(&mut self, col: usize, step: Option<i64>) {
        if let Some(r) = self.runs.get_mut(col) {
            r.at_step = step;
        }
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

/// Classifies a metric name into `(EvalGroup, locked)`. Returns `None` for non-eval or timing metrics.
pub fn classify(name: &str) -> Option<(EvalGroup, bool)> {
    let lower = name.to_ascii_lowercase();
    let last = lower.rsplit('/').next().unwrap_or(&lower);
    // Skip timing and overhead telemetry.
    if last.ends_with("_time")
        || last == "duration"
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
        || lower.contains("code")
        || lower.contains("humaneval")
        || lower.contains("mbpp");
    let is_core = lower.contains("mmlu")
        || lower.contains("arc_")
        || last == "arc"
        || lower.contains("bbh")
        || lower.contains("hellaswag")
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

/// Compact step label (`390k` when exact multiple of 1,000, else `390,250`).
pub fn compact_step(step: i64) -> String {
    if step >= 1_000 && step % 1_000 == 0 {
        format!("{}k", step / 1_000)
    } else if step >= 10_000 {
        format!("{}k", (step + 500) / 1_000)
    } else {
        format::steps(step)
    }
}

/// Formats a benchmark value with consistent tabular precision.
pub fn format_score(v: f64, goal: Goal) -> String {
    if !v.is_finite() {
        return format::value(v);
    }
    match goal {
        Goal::Maximize if v.abs() >= 1.5 => format!("{v:.2}"),
        _ => format!("{v:.4}"),
    }
}

/// Formats a signed delta matching the precision of `format_score`.
pub fn format_delta(d: f64, goal: Goal) -> String {
    if !d.is_finite() {
        return format::value(d);
    }
    match goal {
        Goal::Maximize if d.abs() >= 0.005 || d == 0.0 => format!("{d:+.2}"),
        _ => format!("{d:+.4}"),
    }
}

/// Formats a goal-aligned z-score (`+0.61σ`, `-2.40σ`).
pub fn format_z(z: f64) -> String {
    if !z.is_finite() {
        return "—".into();
    }
    format!("{z:+.2}σ")
}

// ------------------------------------------------------------------------------------------ matrix

#[derive(Clone, Debug, PartialEq)]
pub struct ColumnMeta {
    pub name: String,
    pub tag: String,
    pub step: Option<i64>,
    pub provenance: String,
    pub dirty: bool,
    pub checkpoint_steps: Vec<i64>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct EvalCell {
    pub value: Option<f64>,
    pub delta: Option<f64>,
    /// Goal-aligned standardized delta (`> 0` is better than baseline, `< 0` is worse).
    pub z_delta: Option<f64>,
    pub verdict: EvalVerdict,
    pub hash: Option<String>,
    pub hash_drift: bool,
}

#[derive(Clone, Debug, PartialEq)]
pub struct EvalRow {
    pub metric: String,
    pub short_name: String,
    pub group: EvalGroup,
    pub locked: bool,
    pub goal: Goal,
    pub hash: String,
    pub hash_drift: bool,
    pub sigma: f64,
    pub cells: Vec<EvalCell>,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Scorecard {
    pub wins: usize,
    pub ties: usize,
    pub losses: usize,
    pub mean_z_delta: f64,
    pub heldout_ok: bool,
    pub hash_drifts: usize,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct EvalMatrix {
    pub columns: Vec<ColumnMeta>,
    pub rows: Vec<EvalRow>,
    pub scorecards: Vec<Scorecard>,
    pub total_hash_drifts: usize,
}

impl EvalMatrix {
    /// Builds the full eval comparison matrix across `runs` (column 0 is baseline `A`).
    pub fn build(runs: &[Arc<RunDetail>], at_steps: &[Option<i64>], bands: &[Option<Arc<Bands>>]) -> Self {
        if runs.is_empty() {
            return Self::default();
        }
        let n = runs.len();
        // Collect all classified scalar step-clock metric names across runs.
        let mut all_names: BTreeSet<&str> = BTreeSet::new();
        for d in runs {
            for m in &d.metrics {
                if m.kind == MetricKind::Scalar && m.clock == Clock::Step {
                    all_names.insert(m.name.as_str());
                }
            }
        }
        let mut eval_names: Vec<(String, EvalGroup, bool)> = all_names
            .iter()
            .filter_map(|&name| {
                let (group, locked) = classify(name)?;
                if shadowed_by_bpb(name, &all_names) {
                    return None;
                }
                Some((name.to_owned(), group, locked))
            })
            .collect();
        eval_names.sort_by(|a, b| (a.1 as u8, &a.0).cmp(&(b.1 as u8, &b.0)));

        // Index metric name -> metric id per run.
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

        // Build column metadata & collect checkpoint steps per run.
        let mut columns = Vec::with_capacity(n);
        for i in 0..n {
            let d = &runs[i];
            let at = at_steps.get(i).copied().flatten();
            let weights = d.run.checkpoint_inputs.iter().filter(|c| c.role == CheckpointRole::Weights).count();
            let provenance = if at.is_none() && weights > 1 { format!("{weights}-avg") } else { "ckpt".into() };
            let eff_step = at.or_else(|| {
                let last = last_step(d);
                (last > 0).then_some(last)
            });
            let short_run = strip_common_prefix(&d.run.name, runs);
            let tag = match (at, provenance.as_str()) {
                (Some(s), _) => format!("{short_run}@{}", compact_step(s)),
                (None, p) if p.ends_with("-avg") => format!("{short_run} ({p})"),
                (None, _) => match eff_step {
                    Some(s) => format!("{short_run}@{}", compact_step(s)),
                    None => short_run,
                },
            };
            let mut checkpoint_steps = BTreeSet::new();
            for c in &d.run.checkpoint_inputs {
                if let Some(s) = c.source_step {
                    checkpoint_steps.insert(s);
                }
            }
            if let Some(b) = bands.get(i).and_then(|b| b.as_ref()) {
                for s in &b.series {
                    for &step in &s.bucket {
                        checkpoint_steps.insert(step);
                    }
                }
            }
            if let Some(last) = d.watermarks.visible_step.or(d.run.last_step) {
                checkpoint_steps.insert(last);
            }
            columns.push(ColumnMeta {
                name: d.run.name.clone(),
                tag,
                step: eff_step,
                provenance,
                dirty: d.run.git_dirty,
                checkpoint_steps: checkpoint_steps.into_iter().collect(),
            });
        }

        // Build rows.
        let mut rows = Vec::with_capacity(eval_names.len());
        let mut total_hash_drifts = 0usize;
        for (metric, group, locked) in eval_names {
            let goal = compare::goal(&metric).unwrap_or(Goal::Maximize);
            let mut values = Vec::with_capacity(n);
            let mut hashes: Vec<Option<String>> = Vec::with_capacity(n);
            let mut base_strip: Option<Strip> = None;

            for i in 0..n {
                let at = at_steps.get(i).copied().flatten();
                let mid = id_maps[i].get(metric.as_str()).copied();
                let strip = mid.and_then(|id| {
                    let b = bands.get(i)?.as_ref()?;
                    let s = Strip::build(b, id, &[], |_| None);
                    (!s.rows.is_empty()).then_some(s)
                });
                let val = strip
                    .as_ref()
                    .and_then(|s| sample_at(s, at))
                    .or_else(|| {
                        if at.is_none() {
                            runs[i].run.summary.get(&metric).and_then(|sv| sv.ckpt.or(sv.lst).or(sv.sum))
                        } else {
                            None
                        }
                    })
                    .filter(|v| v.is_finite());
                if i == 0 {
                    base_strip = strip;
                }
                values.push(val);
                hashes.push(eval_hash(&runs[i], &metric));
            }

            // Skip metrics that have no finite samples in any compared run.
            if values.iter().all(Option::is_none) {
                continue;
            }

            let base_val = values[0];
            let empirical = base_strip.as_ref().map(compare::noise).unwrap_or(0.0);
            let ref_mag = base_val.or_else(|| values.iter().copied().flatten().next()).unwrap_or(0.0).abs();
            let floor = (ref_mag * 0.002).max(1e-6);
            let sigma = if empirical.is_finite() { empirical.max(floor) } else { floor };

            let base_hash = hashes[0].clone().or_else(|| hashes.iter().flatten().next().cloned());
            let display_hash = base_hash.as_deref().map(short_hash).unwrap_or_else(|| "—".into());
            let mut row_drift = false;
            let mut cells = Vec::with_capacity(n);
            for i in 0..n {
                let col_drift = i > 0 && matches!((&base_hash, &hashes[i]), (Some(a), Some(b)) if a != b);
                if col_drift {
                    row_drift = true;
                }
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
                    let z_delta = delta.map(|d| {
                        let aligned = match goal {
                            Goal::Maximize => d,
                            Goal::Minimize => -d,
                        };
                        aligned / sigma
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
            if row_drift {
                total_hash_drifts += 1;
            }
            rows.push(EvalRow {
                short_name: short_name(&metric),
                metric,
                group,
                locked,
                goal,
                hash: display_hash,
                hash_drift: row_drift,
                sigma,
                cells,
            });
        }

        // Compute per-column scorecards.
        let mut scorecards = vec![Scorecard { heldout_ok: true, ..Scorecard::default() }; n];
        for (i, sc) in scorecards.iter_mut().enumerate().skip(1) {
            let (mut z_sum, mut z_n) = (0.0, 0usize);
            for row in &rows {
                let c = &row.cells[i];
                if c.hash_drift {
                    sc.hash_drifts += 1;
                    if row.locked {
                        sc.heldout_ok = false;
                    }
                }
                if let Some(z) = c.z_delta {
                    z_sum += z;
                    z_n += 1;
                    match c.verdict {
                        EvalVerdict::Win => sc.wins += 1,
                        EvalVerdict::Tie => sc.ties += 1,
                        EvalVerdict::Loss => {
                            sc.losses += 1;
                            if row.locked {
                                sc.heldout_ok = false;
                            }
                        }
                    }
                }
            }
            sc.mean_z_delta = if z_n > 0 { z_sum / z_n as f64 } else { 0.0 };
        }

        Self { columns, rows, scorecards, total_hash_drifts }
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
            .max_by(|&a, &b| self.scorecards[a].mean_z_delta.total_cmp(&self.scorecards[b].mean_z_delta))
    }

    /// Exports the matrix as tab-separated values for spreadsheets and notebooks.
    pub fn to_tsv(&self) -> String {
        let mut out = String::new();
        out.push_str("benchmark\tgroup\tgoal\thash\tdrift");
        for (i, col) in self.columns.iter().enumerate() {
            out.push('\t');
            out.push_str(&col.name);
            if let Some(step) = col.step {
                out.push_str(&format!("@{step}"));
            }
            if i > 0 {
                out.push_str(&format!("\t{}_delta\t{}_z", col.name, col.name));
            }
        }
        out.push('\n');
        for row in &self.rows {
            let goal = if row.goal == Goal::Maximize { "max" } else { "min" };
            let drift = if row.hash_drift { "drift" } else { "ok" };
            out.push_str(&format!("{}\t{}\t{goal}\t{}\t{drift}", row.metric, row.group.word(), row.hash));
            for (i, cell) in row.cells.iter().enumerate() {
                let val = cell.value.map_or_else(|| "—".into(), |v| format_score(v, row.goal));
                out.push('\t');
                out.push_str(&val);
                if i > 0 {
                    let delta = cell.delta.map_or_else(|| "—".into(), |d| format_delta(d, row.goal));
                    let z = cell.z_delta.map_or_else(|| "—".into(), format_z);
                    out.push('\t');
                    out.push_str(&delta);
                    out.push('\t');
                    out.push_str(&z);
                }
            }
            out.push('\n');
        }
        out
    }

    /// Formats the equivalent `eval_matrix(...)` MCP call for `[Copy MCP]`.
    pub fn mcp_command(&self, project: Option<&str>) -> String {
        let runs: Vec<String> = self
            .columns
            .iter()
            .map(|c| {
                let s = match c.step {
                    Some(step) if c.provenance == "ckpt" => format!("{}@{step}", c.name),
                    _ => c.name.clone(),
                };
                serde_json::to_string(&s).unwrap_or_else(|_| format!("\"{s}\""))
            })
            .collect();
        let mut args = vec![];
        if let Some(p) = project {
            args.push(format!("project={}", serde_json::to_string(p).unwrap_or_else(|_| format!("\"{p}\""))));
        }
        args.push(format!("runs=[{}]", runs.join(", ")));
        if let Some(base) = self.columns.first() {
            args.push(format!(
                "baseline={}",
                serde_json::to_string(&base.name).unwrap_or_else(|_| format!("\"{}\"", base.name))
            ));
        }
        format!("eval_matrix({})", args.join(", "))
    }
}

/// Picks `[marin-535b-v2-parent, marin-535b-hero, marin-535b-fork-lr2e4]` when present, else falls back
/// to `compare::default_pair`.
pub fn default_runs(table: &RunsTable, own: Option<&str>) -> Vec<RunRef> {
    if FAVORITES.iter().all(|name| table.find(name).is_some()) {
        return FAVORITES.into_iter().map(|n| RunRef::new(n, None)).collect();
    }
    compare::default_pair(table, own).into_iter().map(|n| RunRef::new(n, None)).collect()
}

fn sample_at(strip: &Strip, at_step: Option<i64>) -> Option<f64> {
    let mut finite = strip.rows.iter().filter(|r| r.median.is_finite());
    match at_step {
        Some(step) => finite.rfind(|r| r.bucket <= step).map(|r| r.median),
        None => finite.next_back().map(|r| r.median),
    }
}

fn eval_hash(d: &RunDetail, metric: &str) -> Option<String> {
    d.run.host_meta.get(EVAL_HASHES)?.as_object()?.get(metric)?.as_str().filter(|s| !s.is_empty()).map(str::to_owned)
}

fn short_hash(h: &str) -> String {
    h.chars().take(4).collect()
}

/// Trims a shared hyphenated prefix (e.g. `marin-535b-`) when all runs share it and the remainder is non-empty.
fn strip_common_prefix(name: &str, runs: &[Arc<RunDetail>]) -> String {
    if runs.len() < 2 {
        return name.to_owned();
    }
    let first = runs[0].run.name.as_str();
    let mut prefix_len = first.len();
    for r in &runs[1..] {
        let common = first.bytes().zip(r.run.name.bytes()).take_while(|(a, b)| a == b).count();
        prefix_len = prefix_len.min(common);
    }
    // Cut at a `-` or `_` separator so words stay whole.
    let prefix = &first[..prefix_len];
    let cut = prefix.rfind(['-', '_']).map_or(0, |i| i + 1);
    if cut >= 4 && runs.iter().all(|r| r.run.name.len() > cut + 2) { name[cut..].to_owned() } else { name.to_owned() }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::panels::tests::detail;
    use serde_json::json;
    use trk_core::CheckpointInput;
    use trk_viz_data::series::Band;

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
        d.run.checkpoint_inputs = (0..avg_weights)
            .map(|i| CheckpointInput {
                uri: format!("gs://ckpt/step-{}", last - i as i64 * 1000),
                role: CheckpointRole::Weights,
                weight: Some(1.0 / avg_weights as f64),
                source_step: Some(last - i as i64 * 1000),
            })
            .collect();
        Arc::new(d)
    }

    fn bands_of(d: &RunDetail, series: &[(&str, &[(i64, f64)])]) -> Arc<Bands> {
        let mut out = Bands { width: 1, series: vec![] };
        for (name, pts) in series {
            let id = d.metrics.iter().find(|m| m.name == *name).unwrap().id.0;
            out.series.push(Band {
                metric: id,
                attempt: None,
                bucket: pts.iter().map(|p| p.0).collect(),
                min: pts.iter().map(|p| p.1).collect(),
                max: pts.iter().map(|p| p.1).collect(),
                median: pts.iter().map(|p| p.1).collect(),
                count: vec![1; pts.len()],
                nan_count: vec![0; pts.len()],
                max_step: pts.iter().map(|p| p.0).collect(),
                max_writer: vec![0; pts.len()],
            });
        }
        Arc::new(out)
    }

    #[test]
    fn run_ref_parses_and_formats() {
        let plain = RunRef::parse("marin-535b-hero").unwrap();
        assert_eq!(plain, RunRef { name: "marin-535b-hero".into(), at_step: None });
        assert_eq!(plain.format(), "marin-535b-hero");

        let pinned = RunRef::parse("marin-535b-fork-lr2e4@396000").unwrap();
        assert_eq!(pinned, RunRef { name: "marin-535b-fork-lr2e4".into(), at_step: Some(396_000) });
        assert_eq!(pinned.format(), "marin-535b-fork-lr2e4@396000");

        let kilo = RunRef::parse("v2-parent@390k").unwrap();
        assert_eq!(kilo.at_step, Some(390_000));
        assert_eq!(RunRef::parse(&kilo.format()), Some(kilo));

        assert_eq!(RunRef::parse(""), None);
        assert_eq!(RunRef::parse("@390k"), None);
    }

    #[test]
    fn classifier_filters_timing_and_prefers_bpb() {
        assert_eq!(classify("eval_dropless/loading_time"), None);
        assert_eq!(classify("eval_dropless/total_time"), None);
        assert_eq!(classify("eval/duration"), None);
        assert_eq!(classify("train/loss"), None);
        assert_eq!(classify("eval/core/mmlu_5shot"), Some((EvalGroup::Core, false)));
        assert_eq!(classify("eval/math/math_500"), Some((EvalGroup::MathCode, false)));
        assert_eq!(classify("eval/code/humaneval_plus"), Some((EvalGroup::MathCode, false)));
        assert_eq!(classify("eval_dropless/paloma/c4_en-llama3/bpb"), Some((EvalGroup::Paloma, false)));
        assert_eq!(
            classify("eval_dropless/uncheatable_eval/github_python-llama3/bpb"),
            Some((EvalGroup::HeldOut, true))
        );

        let d = detail(&[
            "eval_dropless/bpb",
            "eval_dropless/loss",
            "eval_dropless/loading_time",
            "eval_dropless/paloma/c4_en-llama3/bpb",
            "eval_dropless/paloma/c4_en-llama3/loss",
            "eval/core/mmlu_5shot",
        ]);
        let ids = eval_metric_ids(&d);
        let kept: Vec<&str> =
            ids.iter().map(|id| d.metrics.iter().find(|m| m.id.0 == *id).unwrap().name.as_str()).collect();
        assert_eq!(kept, ["eval_dropless/bpb", "eval_dropless/paloma/c4_en-llama3/bpb", "eval/core/mmlu_5shot"]);
    }

    #[test]
    fn matrix_handles_zero_variance_drift_and_scorecard() {
        let metrics = [
            "eval/core/mmlu_5shot",
            "eval/code/humaneval_plus",
            "eval_dropless/paloma/c4_en-llama3/bpb",
            "eval_dropless/uncheatable_eval/github_python-llama3/bpb",
        ];
        let a = run_with(
            "marin-535b-v2-parent",
            &metrics,
            390_250,
            0,
            false,
            json!({
                "eval/core/mmlu_5shot": "9a1f0001",
                "eval/code/humaneval_plus": "5c140002",
                "eval_dropless/paloma/c4_en-llama3/bpb": "11d40003",
                "eval_dropless/uncheatable_eval/github_python-llama3/bpb": "a4c90004"
            }),
        );
        let b = run_with(
            "marin-535b-fork-lr2e4",
            &metrics,
            396_000,
            11,
            true,
            json!({
                "eval/core/mmlu_5shot": "9a1f0001",
                "eval/code/humaneval_plus": "dead0002",
                "eval_dropless/paloma/c4_en-llama3/bpb": "11d40003",
                "eval_dropless/uncheatable_eval/github_python-llama3/bpb": "a4c90004"
            }),
        );
        // Zero-variance baseline series (constant values) must not divide by zero!
        let ba = bands_of(
            &a,
            &[
                ("eval/core/mmlu_5shot", &[(100, 74.20), (200, 74.20)]),
                ("eval/code/humaneval_plus", &[(100, 71.30), (200, 71.30)]),
                ("eval_dropless/paloma/c4_en-llama3/bpb", &[(100, 0.6155), (200, 0.6155)]),
                ("eval_dropless/uncheatable_eval/github_python-llama3/bpb", &[(100, 0.7012), (200, 0.7012)]),
            ],
        );
        let bb = bands_of(
            &b,
            &[
                ("eval/core/mmlu_5shot", &[(100, 74.20), (300, 75.42)]),
                ("eval/code/humaneval_plus", &[(100, 71.30), (300, 68.90)]),
                ("eval_dropless/paloma/c4_en-llama3/bpb", &[(100, 0.6155), (300, 0.6130)]),
                ("eval_dropless/uncheatable_eval/github_python-llama3/bpb", &[(100, 0.7012), (300, 0.6974)]),
            ],
        );

        let m = EvalMatrix::build(&[a, b], &[None, None], &[Some(ba), Some(bb)]);
        assert_eq!(m.rows.len(), 4);
        assert_eq!(m.total_hash_drifts, 1);
        assert_eq!(m.columns[0].provenance, "ckpt");
        assert_eq!(m.columns[1].provenance, "11-avg");
        assert!(m.columns[1].dirty);

        for r in &m.rows {
            assert!(r.sigma > 0.0 && r.sigma.is_finite(), "{}: {}", r.metric, r.sigma);
            assert!(r.cells[1].z_delta.unwrap().is_finite());
        }
        let he = m.rows.iter().find(|r| r.metric == "eval/code/humaneval_plus").unwrap();
        assert!(he.hash_drift && he.cells[1].hash_drift);
        assert_eq!(he.cells[1].verdict, EvalVerdict::Loss);

        let sc = &m.scorecards[1];
        assert_eq!((sc.wins, sc.ties, sc.losses, sc.hash_drifts), (3, 0, 1, 1));
        assert!(sc.heldout_ok, "held-out improved and had no drift");

        let worst = m.visible_rows(EvalGroup::All, EvalSort::WorstFirst);
        assert_eq!(m.rows[worst[0]].metric, "eval/code/humaneval_plus");
        assert!(m.to_tsv().contains("eval/core/mmlu_5shot\tcore\tmax\t9a1f\tok"));
        assert!(m.mcp_command(Some("east")).starts_with("eval_matrix(project=\"east\", runs=["));
    }
}
