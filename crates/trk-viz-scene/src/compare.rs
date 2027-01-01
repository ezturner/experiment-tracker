//! Screen 4: runs on one axis, what separates them, and where they part.

use crate::{
    axis::{Viewport, step_ticks, tick_label},
    format,
    link::Align,
    panels::{self, Strip},
    scene::last_step,
};
use serde_json::Value;
use std::{
    collections::BTreeMap,
    ops::Range,
    sync::{Arc, OnceLock},
};
use trk_core::{CheckpointInput, CheckpointRole, Clock, Goal, MetricKind, api::RunDetail};
use trk_shaders::{BandBucketGpu, FLAG_ALL_NAN};
use trk_viz_data::RunsTable;

/// Most runs side by side: as many as the series palette keeps apart at a glance.
pub const MOST: usize = 5;
/// Steps shown before the fork.
pub const BEFORE: i64 = 1_500;
/// Compared when nothing else was picked and the project has both.
pub const FAVORITES: [&str; 2] = [crate::scene::FAVORITE_RUN, "marin-535b-fork-lr2e4"];

pub fn letter(run: usize) -> char {
    (b'A' + run as u8) as char
}

/// The screen's own state.
#[derive(Clone, Debug)]
pub struct Compare {
    /// Names; the first is the baseline.
    pub runs: Vec<String>,
    pub align: Align,
    pub all_keys: bool,
    pub delta: bool,
    /// Whether the configuration table is open.
    pub config: bool,
    /// In steps of the baseline, so it means the same under every alignment. `None` shows what the
    /// alignment is about.
    pub(crate) zoom: Option<Viewport>,
    /// Viewport of the sweep frame being drawn.
    pub(crate) swaying: Option<Viewport>,
    /// Boxes checked in the table when they were last taken over.
    pub(crate) taken: Vec<i64>,
}

impl Default for Compare {
    fn default() -> Self {
        Self {
            runs: vec![],
            align: Align::Fork,
            all_keys: false,
            delta: true,
            config: true,
            zoom: None,
            swaying: None,
            taken: vec![],
        }
    }
}

impl Compare {
    /// Takes over what is checked in the table, unless that is what is compared already.
    pub fn take(&mut self, checked: &[(i64, String)]) {
        let ids: Vec<i64> = checked.iter().map(|c| c.0).collect();
        if checked.len() >= 2 && ids != self.taken {
            self.runs = checked.iter().take(MOST).map(|c| c.1.clone()).collect();
            self.taken = ids;
            self.zoom = None;
        }
    }
    pub fn add(&mut self, name: &str) {
        if self.runs.len() < MOST && !self.runs.iter().any(|r| r == name) {
            self.runs.push(name.to_owned());
        }
    }
    /// Two always stay.
    pub fn remove(&mut self, run: usize) {
        if self.runs.len() > 2 && run < self.runs.len() {
            self.runs.remove(run);
        }
    }
    pub fn promote(&mut self, run: usize) {
        if run < self.runs.len() {
            self.runs[..=run].rotate_right(1);
        }
    }
    pub fn cycle_align(&mut self) {
        self.align = Align::ALL[(self.align as usize + 1) % 3];
    }

    pub fn viewport(&self, axis: &Axis) -> Viewport {
        self.swaying.or(self.zoom.map(|v| v.clamp(axis.full))).unwrap_or(axis.home)
    }
    pub fn is_zoomed(&self) -> bool {
        self.zoom.is_some()
    }
    pub fn zoom_to(&mut self, v: Viewport, axis: &Axis) {
        self.zoom = Some(v.clamp(axis.full));
    }
    pub fn zoom_at(&mut self, step: f64, factor: f64, axis: &Axis) {
        self.zoom_to(self.viewport(axis).zoom(step, factor, axis.full), axis);
    }
    pub fn pan(&mut self, steps: f64, axis: &Axis) {
        self.zoom_to(self.viewport(axis).pan(steps, axis.full), axis);
    }
    pub fn reset_zoom(&mut self) {
        self.zoom = None;
    }
}

// ----------------------------------------------------------------------------------------- history

/// Last step two runs have in common. `None` if they share no history, or never part.
pub fn common_fork(a: &RunDetail, b: &RunDetail) -> Option<i64> {
    let pieces = |d: &RunDetail| -> Vec<(i64, i32, i64, i64)> {
        let of = |p: &trk_core::PieceV4| {
            let r = p.step_range.clone()?;
            Some((p.run.0, p.attempt.0, r.start, r.end))
        };
        // A fork of a fork at the same step inherits nothing from the one in between.
        d.pieces.iter().filter_map(of).filter(|p| p.2 < p.3).collect()
    };
    let mut end = None;
    for (x, y) in pieces(a).iter().zip(&pieces(b)) {
        if (x.0, x.1, x.2) != (y.0, y.1, y.2) {
            break;
        }
        end = Some(x.3.min(y.3));
        if x.3 != y.3 {
            break;
        }
    }
    end.filter(|e| *e < i64::MAX && *e > 0).map(|e| e - 1)
}

/// Tokens one step trains on, if the configuration says so.
pub fn tokens_per_step(d: &RunDetail) -> Option<f64> {
    const KEYS: [&str; 3] = ["per_step_token_budget", "tokens_per_step", "global_batch_tokens"];
    fn find(v: &Value, key: &str) -> Option<f64> {
        let o = v.as_object()?;
        o.get(key).and_then(Value::as_f64).or_else(|| o.values().find_map(|v| find(v, key)))
    }
    KEYS.iter().find_map(|k| find(&d.run.config, k)).filter(|t| *t > 0.0)
}

// -------------------------------------------------------------------------------------------- axis

/// The axis all plots share. Positions on it are steps of the baseline, whatever it is labeled in.
#[derive(Clone, Debug, PartialEq)]
pub struct Axis {
    /// What was asked for, or [`Align::Step`] where the runs do not allow it.
    pub align: Align,
    /// Last step all of the runs that share history with the baseline have in common.
    pub fork: Option<i64>,
    pub full: Viewport,
    pub home: Viewport,
    /// Tokens per step of the baseline.
    tokens: Option<f64>,
    /// Steps of each run per step of the baseline.
    ratio: Vec<f64>,
}

/// Whether the runs can be lined up like this.
pub fn allows(align: Align, runs: &[Arc<RunDetail>]) -> bool {
    match align {
        Align::Step => true,
        Align::Fork => runs.iter().skip(1).any(|d| common_fork(&runs[0], d).is_some()),
        Align::Tokens => !runs.is_empty() && runs.iter().all(|d| tokens_per_step(d).is_some()),
    }
}

impl Axis {
    pub fn new(wanted: Align, runs: &[Arc<RunDetail>]) -> Self {
        let align = if allows(wanted, runs) { wanted } else { Align::Step };
        let base = runs.first();
        let fork = base.and_then(|a| runs.iter().skip(1).filter_map(|d| common_fork(a, d)).min());
        let tokens = base.and_then(|a| tokens_per_step(a));
        let ratio: Vec<f64> = match (align, tokens) {
            (Align::Tokens, Some(a)) => runs.iter().map(|d| tokens_per_step(d).map_or(1.0, |t| a / t)).collect(),
            _ => vec![1.0; runs.len()],
        };
        let ends = runs.iter().zip(&ratio).map(|(d, r)| (last_step(d) + 1) as f64 / r);
        let end = ends.fold(1.0, f64::max);
        let full = Viewport::new(0.0, end);
        let home = match fork.filter(|_| align == Align::Fork) {
            Some(f) => Viewport::new((f - BEFORE).max(0) as f64, end),
            None => full,
        };
        Self { align, fork, full, home, tokens, ratio }
    }

    /// The steps of one run under a stretch of the axis.
    pub fn own(&self, run: usize, v: Viewport) -> Viewport {
        let r = self.ratio.get(run).copied().unwrap_or(1.0);
        Viewport::new(v.start * r, v.end * r)
    }
    pub fn own_step(&self, run: usize, step: f64) -> f64 {
        step * self.ratio.get(run).copied().unwrap_or(1.0)
    }
    /// Where a step of one run is on the axis.
    pub fn place(&self, run: usize, own: f64) -> f64 {
        own / self.ratio.get(run).copied().unwrap_or(1.0)
    }

    /// Positions of about `n` ticks, and their labels.
    pub fn ticks(&self, v: Viewport, n: usize) -> Vec<(f64, String)> {
        let of = |shift: f64| {
            let steps = step_ticks(Viewport::new(v.start - shift, v.end - shift), n);
            let apart = steps.windows(2).map(|w| w[1] - w[0]).next().unwrap_or(1);
            (steps, apart)
        };
        match (self.align, self.fork, self.tokens) {
            (Align::Fork, Some(f), _) => {
                let (steps, apart) = of(f as f64);
                let text = |s: i64| if apart >= 1000 { tick_label(s as f64, apart as f64) } else { format::steps(s) };
                let sign = |s: i64| if s > 0 { "+" } else { "" };
                steps.into_iter().map(|s| ((s + f) as f64, format!("{}{}", sign(s), text(s)))).collect()
            }
            (Align::Tokens, _, Some(t)) => {
                let (all, apart) = crate::axis::ticks(v.start * t, v.end * t, n);
                all.into_iter().map(|k| (k / t, tokens(k, apart))).collect()
            }
            _ => {
                let (steps, apart) = of(0.0);
                let text = |s: i64| if apart >= 1000 { tick_label(s as f64, apart as f64) } else { format::steps(s) };
                steps.into_iter().map(|s| (s as f64, text(s))).collect()
            }
        }
    }

    /// A position as it is read out: `390,430`, `+180` or `1.637T`.
    pub fn read(&self, step: f64) -> String {
        let step = step.floor();
        match (self.align, self.fork, self.tokens) {
            (Align::Fork, Some(f), _) => match step as i64 - f {
                s if s > 0 => format!("+{}", format::steps(s)),
                s => format::steps(s),
            },
            (Align::Tokens, _, Some(t)) => tokens(step * t, step * t / 1e4),
            _ => format::steps(step as i64),
        }
    }
    /// The longest text [`Self::read`] gives.
    pub fn widest(&self) -> usize {
        self.read(self.full.start).len().max(self.read(self.full.end - 1.0).len()).max(4)
    }
}

/// `1.64T`, `820B`, with enough digits to tell apart numbers `apart` from each other.
fn tokens(v: f64, apart: f64) -> String {
    let (unit, letter) = match v.abs() {
        a if a >= 1e12 => (1e12, "T"),
        a if a >= 1e9 => (1e9, "B"),
        a if a >= 1e6 => (1e6, "M"),
        0.0 => return "0".into(),
        _ => return format::steps(v.round() as i64),
    };
    let decimals = (0..=6).find(|d| apart / unit * 10f64.powi(*d) >= 0.999).unwrap_or(6);
    let text = format!("{:.1$}", v / unit, decimals as usize);
    let text = if text.contains('.') { text.trim_end_matches('0').trim_end_matches('.') } else { &text };
    format!("{text}{letter}")
}

// ------------------------------------------------------------------------------------------ panels

/// One metric in every run. Runs name their metrics themselves, so each has its own number for it.
#[derive(Clone, Debug, PartialEq)]
pub struct Panel {
    pub name: String,
    pub metrics: Vec<Option<i32>>,
    pub goal: Option<Goal>,
}

/// The baseline's overview, as far as the others have it.
pub fn overview(runs: &[Arc<RunDetail>]) -> Vec<Panel> {
    let Some(a) = runs.first() else { return vec![] };
    let id = |d: &RunDetail, name: &str| {
        let m = d.metrics.iter().find(|m| m.name == name)?;
        (m.kind == MetricKind::Scalar && m.clock == Clock::Step).then_some(m.id.0)
    };
    let of = |p: panels::Panel| Panel {
        metrics: runs.iter().map(|d| id(d, &p.name)).collect(),
        goal: registered_goal(runs, &p.name).or_else(|| goal(&p.name)),
        name: p.name,
    };
    panels::overview(a, None).into_iter().map(of).collect()
}

/// Which way a metric should move, if whoever logged it said so. That beats what [`goal`] makes of its name.
pub fn registered_goal(runs: &[Arc<RunDetail>], name: &str) -> Option<Goal> {
    runs.iter().find_map(|d| d.metrics.iter().find(|m| m.name == name)?.goal)
}

/// Which way a metric should move, by its name. `None` where more is neither better nor worse.
pub fn goal(name: &str) -> Option<Goal> {
    const LESS: [&str; 17] = [
        "loss",
        "bpb",
        "perplexity",
        "ppl",
        "grad_norm",
        "drop_fraction",
        "truncation",
        "error",
        "wer",
        "kl",
        "step_time",
        "iteration_time",
        "wait",
        "latency",
        "memory",
        "nan",
        "overflow",
    ];
    const MORE_SUFFIX: [&str; 10] =
        ["f1", "acc", "accuracy", "score", "bleu", "rouge", "pass", "em", "exact_match", "win_rate"];
    const MORE: [&str; 37] = [
        "mfu",
        "reward",
        "accuracy",
        "mmlu",
        "arc",
        "bbh",
        "gsm8k",
        "math_500",
        "aime",
        "humaneval",
        "mbpp",
        "hellaswag",
        "piqa",
        "winogrande",
        "truthfulqa",
        "gpqa",
        "boolq",
        "copa",
        "lambada",
        "openbookqa",
        "triviaqa",
        "siqa",
        "ifeval",
        "livecodebench",
        "bigcodebench",
        "agieval",
        "ceval",
        "cmmlu",
        "squad",
        "exact_match",
        "pass_at",
        "rouge",
        "tokens_per_sec",
        "tflops",
        "per_second",
        "win_rate",
        "f1",
    ];
    const MORE_EXTRA: [&str; 2] = ["bleu", "score"];
    let name = name.to_lowercase();
    let last = name.rsplit('/').next().unwrap_or_default();
    // Short words only on their own: `kl` is not in `weekly`.
    let has_in = |text: &str, w: &str| {
        if w.len() < 4 { text.split(['_', '.', '-']).any(|p| p == w) } else { text.contains(w) }
    };
    let ends_with_token = |text: &str, w: &str| {
        text == w
            || text.strip_suffix(w).is_some_and(|pre| pre.ends_with('_') || pre.ends_with('-') || pre.ends_with('.'))
    };
    let is_more = |text: &str| MORE.iter().chain(&MORE_EXTRA).any(|w| has_in(text, w));
    // Trailing maximize suffixes on the leaf (e.g. `eval/error_detection_f1`, `eval/error_correction_accuracy`)
    // beat an earlier `error` prefix, while leaf minimize metrics (`eval/gsm8k/loss`, `eval/humaneval/error_rate`)
    // beat an earlier benchmark name.
    if MORE_SUFFIX.iter().any(|w| ends_with_token(last, w)) {
        Some(Goal::Maximize)
    } else if LESS.iter().any(|w| has_in(last, w)) {
        Some(Goal::Minimize)
    } else if is_more(last) {
        Some(Goal::Maximize)
    } else if LESS.iter().any(|w| has_in(&name, w)) {
        Some(Goal::Minimize)
    } else if is_more(&name) {
        Some(Goal::Maximize)
    } else {
        None
    }
}

/// `Some(true)` if a change of `delta` is an improvement.
pub fn improves(goal: Option<Goal>, delta: f64) -> Option<bool> {
    let goal = goal.filter(|_| delta != 0.0 && !delta.is_nan())?;
    Some((goal == Goal::Maximize) == (delta > 0.0))
}

// ------------------------------------------------------------------------------------------- delta

/// Two runs at one sample of the baseline. Whoever shows a difference takes its operands from here.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Aligned {
    /// Of the baseline: the middle of its bucket.
    pub step: f64,
    pub a: f64,
    pub b: f64,
    /// The other run has no sample here; `b` lies between two that it has.
    pub interpolated: bool,
}

impl Aligned {
    pub fn delta(&self) -> f64 {
        self.b - self.a
    }
}

/// Another run minus the baseline, at the baseline's samples.
#[derive(Debug, Default)]
pub struct Delta {
    /// `(step of the baseline, difference)`
    pub points: Vec<(f64, f64)>,
    /// Every sample from the first point to the last. NaN where one of the runs has no value.
    samples: Vec<Aligned>,
    /// From the middle of a baseline bucket to its first step.
    half: f64,
    /// Where the baseline's next sample starts, which the other run has no value for.
    end: f64,
    /// The samples in ever larger groups, made when first drawn.
    levels: [OnceLock<Arc<Pairs>>; LEVELS],
}

/// Groups of up to 128 samples: 4,096 buckets on a plot 32 pixels wide.
const LEVELS: usize = 8;

/// Both runs at the same steps, the way `compare_delta` reads them.
#[derive(Debug, Default)]
pub struct Pairs {
    /// Steps are uploaded relative to this, so `f32` stays exact.
    pub origin: i64,
    /// The baseline and the other run, less a constant that the difference does not see.
    pub a: Vec<BandBucketGpu>,
    pub b: Vec<BandBucketGpu>,
    /// `(step, difference)`, parallel to them. NaN where the curve breaks off.
    pub points: Vec<(f64, f64)>,
}

impl Pairs {
    /// The means of every `size` samples. Zero crossings get points of their own, so that the area
    /// changes sides exactly there.
    fn new(samples: &[Aligned], size: usize) -> Self {
        let mut groups: Vec<[f64; 3]> = vec![];
        for group in samples.chunks(size) {
            let (mut sum, mut n) = ([0.0; 3], 0.0);
            for s in group.iter().filter(|s| !s.delta().is_nan()) {
                sum = [sum[0] + s.step, sum[1] + s.a, sum[2] + s.b];
                n += 1.0;
            }
            let next = if n > 0.0 { sum.map(|v| v / n) } else { [group[0].step, f64::NAN, f64::NAN] };
            if let Some([x, a, b]) = groups.last().copied() {
                let (before, after) = (b - a, next[2] - next[1]);
                if before * after < 0.0 {
                    let part = before / (before - after);
                    let at = |from: f64, to: f64| from + (to - from) * part;
                    let value = at(a, next[1]);
                    groups.push([at(x, next[0]), value, value]);
                }
            }
            groups.push(next);
        }
        let origin = groups.first().map_or(0, |g| g[0].floor() as i64);
        let base = groups.iter().map(|g| g[1]).find(|v| !v.is_nan()).unwrap_or(0.0);
        let bucket = |x: f64, v: f64| {
            let (med_v, flags) = if v.is_nan() { (0.0, FLAG_ALL_NAN) } else { ((v - base) as f32, 0) };
            let x_rel = (x - origin as f64) as f32;
            BandBucketGpu { x_rel, min_v: med_v, max_v: med_v, med_v, flags, count: 1, ..BandBucketGpu::default() }
        };
        Self {
            origin,
            a: groups.iter().map(|g| bucket(g[0], g[1])).collect(),
            b: groups.iter().map(|g| bucket(g[0], g[2])).collect(),
            points: groups.iter().map(|g| (g[0], g[2] - g[1])).collect(),
        }
    }
    /// With one more on either side, so the curve reaches the edges.
    pub fn visible(&self, v: Viewport) -> Range<usize> {
        let from = self.points.partition_point(|p| p.0 < v.start).saturating_sub(1);
        let to = (self.points.partition_point(|p| p.0 < v.end) + 1).min(self.points.len());
        from.min(to)..to
    }
}

/// The sign `compare_delta` takes for what is better.
pub fn direction(goal: Option<Goal>) -> i32 {
    match goal {
        Some(Goal::Minimize) => -1,
        Some(Goal::Maximize) => 1,
        None => 0,
    }
}

/// The medians of a strip as a function of the step.
struct Line<'a> {
    rows: Vec<&'a panels::Row>,
    width: i64,
    /// Further apart than this is a hole and not the metric's rhythm.
    reach: f64,
}

impl<'a> Line<'a> {
    fn new(s: &'a Strip) -> Self {
        let rows: Vec<_> = s.rows.iter().collect();
        let mut apart: Vec<i64> = rows.windows(2).map(|w| w[1].bucket - w[0].bucket).collect();
        let mid = apart.len() / 2;
        let usual = if apart.is_empty() { s.width } else { *apart.select_nth_unstable(mid).1 };
        Self { rows, width: s.width, reach: (usual.max(s.width) * 8) as f64 }
    }
    fn center(&self, i: usize) -> f64 {
        panels::center(self.rows[i].bucket, self.width)
    }
    /// The value at `step`, and whether it is between two samples and not one's own. A NaN is a
    /// sample: nothing is read across it.
    fn at(&self, step: f64) -> Option<(f64, bool)> {
        let next = self.rows.partition_point(|r| panels::center(r.bucket, self.width) < step - 1e-6);
        let after = self.rows.get(next).map(|r| (self.center(next), r.median))?;
        if (after.0 - step).abs() <= 1e-6 {
            return Some((after.1, false));
        }
        let before = next.checked_sub(1).map(|i| (self.center(i), self.rows[i].median))?;
        let part = (step - before.0) / (after.0 - before.0);
        (after.0 - before.0 <= self.reach).then_some((before.1 + (after.1 - before.1) * part, true))
    }
}

impl Delta {
    /// `ratio` is steps of `b` per step of `a`.
    pub fn new(a: &Strip, b: &Strip, ratio: f64) -> Self {
        let line = Line::new(b);
        let samples = a.rows.iter().map(|r| {
            let step = panels::center(r.bucket, a.width);
            let (b, interpolated) = line.at(step * ratio).unwrap_or((f64::NAN, false));
            Aligned { step, a: r.median, b, interpolated }
        });
        Self::of(samples.collect(), a.width)
    }
    fn of(mut samples: Vec<Aligned>, width: i64) -> Self {
        let half = (width - 1) as f64 / 2.0;
        let whole = |s: &Aligned| !s.delta().is_nan();
        let from = samples.iter().position(whole).unwrap_or(samples.len());
        let to = samples.iter().rposition(whole).map_or(0, |i| i + 1);
        let end = samples.get(to).map_or(f64::INFINITY, |s| s.step - half);
        samples.truncate(to);
        samples.drain(..from.min(samples.len()));
        let points = samples.iter().filter(|s| whole(s)).map(|s| (s.step, s.delta())).collect();
        Self { points, samples, half, end, levels: Default::default() }
    }
    /// Both runs at the sample of the baseline that [`Strip::at`] finds for `step`. `None` if the other
    /// run has nothing to put beside it, however close its next sample is.
    pub fn at(&self, step: f64) -> Option<Aligned> {
        let i = self.samples.partition_point(|s| s.step - self.half <= step).checked_sub(1)?;
        self.samples.get(i).filter(|s| step < self.end && !s.delta().is_nan()).copied()
    }
    /// Both runs at the last sample in `v` that they both have.
    pub fn last(&self, v: Viewport) -> Option<Aligned> {
        let shown = self.points.partition_point(|p| p.0 < v.end);
        self.at(self.points[..shown].last().filter(|p| p.0 >= v.start)?.0)
    }
    /// What to draw on a plot `pixels` wide: one point per pixel, or up to two. The groups stand
    /// still while panning, so the curve does not flicker and nothing is uploaded again.
    pub fn pairs(&self, v: Viewport, pixels: usize) -> &Arc<Pairs> {
        let from = self.samples.partition_point(|s| s.step < v.start);
        let shown = self.samples.partition_point(|s| s.step < v.end).saturating_sub(from);
        let level = (shown / pixels.max(1)).max(1).ilog2().min(LEVELS as u32 - 1);
        self.levels[level as usize].get_or_init(|| Arc::new(Pairs::new(&self.samples, 1 << level)))
    }
}

/// The axis of a delta pane: always shows zero, and some of either side.
pub fn delta_range(values: impl Iterator<Item = f64>) -> (f64, f64) {
    let (mut lo, mut hi) = (0f64, 0f64);
    for v in values.filter(|v| v.is_finite()) {
        (lo, hi) = (lo.min(v), hi.max(v));
    }
    if lo == 0.0 && hi == 0.0 {
        return (-1.0, 1.0);
    }
    let room = 1.0 + panels::MARGIN;
    let least = (hi - lo) * 0.25;
    (-(-lo * room).max(least), (hi * room).max(least))
}

// -------------------------------------------------------------------------------------- divergence

/// Differences are judged over this many stretches after the fork, or fewer. Single buckets would
/// raise false alarms: with noise in both runs one in six is two sigmas away.
const STRETCHES: i64 = 96;

/// How much the baseline scatters around its own trend: from rank to rank and from bucket to
/// bucket. Robust against spikes.
pub fn noise(a: &Strip) -> f64 {
    fn middle(mut v: Vec<f64>) -> f64 {
        v.retain(|x| x.is_finite());
        if v.is_empty() {
            return 0.0;
        }
        let mid = v.len() / 2;
        *v.select_nth_unstable_by(mid, f64::total_cmp).1
    }
    let rows: Vec<_> = a.rows.iter().filter(|r| !r.median.is_nan()).collect();
    // The range of several dozen samples spans about six standard deviations.
    let ranks = middle(rows.iter().map(|r| (r.max - r.min) / 6.0).collect());
    let moves = middle(rows.windows(2).map(|w| (w[1].median - w[0].median).abs()).collect());
    // Median absolute deviation to standard deviation; two samples differ by √2 of it.
    ranks.hypot(moves * 1.4826 / std::f64::consts::SQRT_2)
}

/// Where `b` leaves `a` for good: the first stretch after `fork` whose mean difference is beyond two
/// sigmas of the baseline's noise, and the next one's too, on the same side.
pub fn divergence(a: &Strip, b: &Strip, fork: i64) -> Option<i64> {
    let sigma = noise(a);
    let delta = Delta::new(a, b, 1.0);
    let after = &delta.points[delta.points.partition_point(|p| p.0 <= fork as f64)..];
    let last = after.last()?.0 as i64;
    let wide = ((last - fork) / STRETCHES).max(a.width).max(1).cast_unsigned().next_power_of_two().cast_signed();
    // `(stretch, sum, samples)`
    let mut parts: BTreeMap<i64, (f64, f64)> = BTreeMap::new();
    for (x, d) in after {
        // Rounded up: the bucket around the fork has its middle after it and belongs there.
        let part = parts.entry((x.ceil() as i64 - fork - 1) / wide).or_default();
        *part = (part.0 + d, part.1 + 1.0);
    }
    let level = a.rows.iter().rev().find(|r| !r.median.is_nan()).map_or(0.0, |r| r.median.abs());
    // Without any noise the last digit of a float still is some.
    let limit = (2.0 * sigma).max(level * 1e-6);
    let beyond: Vec<(i64, f64)> = parts.into_iter().map(|(i, (sum, n))| (i, sum / n)).collect();
    let far = |d: f64| d.abs() > limit;
    let pair = beyond.windows(2).find(|w| far(w[0].1) && far(w[1].1) && (w[0].1 > 0.0) == (w[1].1 > 0.0))?;
    Some(fork + 1 + pair[0].0 * wide)
}

// ------------------------------------------------------------------------------------------ config

#[derive(Clone, Debug, PartialEq)]
pub struct Cell {
    pub text: String,
    /// Not what the baseline has.
    pub differs: bool,
    /// `(-33.3%)`
    pub change: Option<String>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Row {
    pub key: String,
    pub cells: Vec<Cell>,
    pub differs: bool,
}

/// Every configuration key of the runs, and where they come from.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Diff {
    pub rows: Vec<Row>,
    /// Positions in `rows` of the keys that differ.
    pub changed: Vec<usize>,
}

/// `{"a": {"b": 1}}` as `a.b = 1`.
fn flatten(prefix: &str, v: &Value, out: &mut BTreeMap<String, Value>) {
    match v {
        Value::Object(o) if !o.is_empty() => {
            for (k, v) in o {
                let key = if prefix.is_empty() { k.clone() } else { format!("{prefix}.{k}") };
                flatten(&key, v, out);
            }
        }
        Value::Object(_) | Value::Null if prefix.is_empty() => {}
        v => drop(out.insert(prefix.to_owned(), v.clone())),
    }
}

/// As written, except that floats too small to read get an exponent: `3.00e-4`.
fn show(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        Value::Number(n) => match n.as_f64().filter(|_| n.is_f64()) {
            Some(f) if f != 0.0 && !(1e-3..1e9).contains(&f.abs()) => {
                let text = format!("{f:e}");
                let (digits, exponent) = text.split_once('e').unwrap_or((&text, "0"));
                let decimals = digits.split_once('.').map_or(0, |d| d.1.len());
                if decimals >= 2 { text } else { format!("{:.2}e{exponent}", digits.parse().unwrap_or(f)) }
            }
            _ => n.to_string(),
        },
        v => v.to_string(),
    }
}

fn change(a: &Value, b: &Value) -> Option<String> {
    let (a, b) = (a.as_f64().filter(|_| a.is_number())?, b.as_f64().filter(|_| b.is_number())?);
    if a == 0.0 || a == b {
        return None;
    }
    let percent = (b - a) / a.abs() * 100.0;
    Some(match percent.abs() {
        p if p < 0.05 => format!("({}<0.1%)", if percent < 0.0 { '-' } else { '+' }),
        p if p >= 1000.0 => format!("(×{})", format::brief(b / a)),
        _ => format!("({percent:+.1}%)"),
    })
}

/// `11-avg (ckpt-390250) + optim + dataloader`
fn blend(inputs: &[CheckpointInput]) -> String {
    let of = |role: CheckpointRole| inputs.iter().filter(move |c| c.role == role);
    let mut parts: Vec<String> = vec![];
    let weights = of(CheckpointRole::Weights).count();
    if weights > 0 {
        let newest = of(CheckpointRole::Weights).filter_map(|c| c.source_step).max();
        let at = newest.map_or(String::new(), |s| format!(" (ckpt-{s})"));
        parts.push(if weights > 1 { format!("{weights}-avg{at}") } else { format!("weights{at}") });
    }
    for (role, name) in [
        (CheckpointRole::Optimizer, "optim"),
        (CheckpointRole::Dataloader, "dataloader"),
        (CheckpointRole::EnvState, "env"),
    ] {
        if of(role).next().is_some() {
            parts.push(name.into());
        }
    }
    parts.join(" + ")
}

pub fn diff(runs: &[Arc<RunDetail>]) -> Diff {
    let flat: Vec<BTreeMap<String, Value>> = runs
        .iter()
        .map(|d| {
            let mut out = BTreeMap::new();
            flatten("", &d.run.config, &mut out);
            out
        })
        .collect();
    let mut keys: Vec<&String> = flat.iter().flat_map(BTreeMap::keys).collect();
    keys.sort();
    keys.dedup();
    let row = |key: String, cells: Vec<Cell>| Row { differs: cells.iter().any(|c| c.differs), key, cells };
    let mut rows: Vec<Row> = keys
        .into_iter()
        .map(|key| {
            let base = flat[0].get(key);
            let cells = flat.iter().map(|f| {
                let v = f.get(key);
                // `1` and `1.0` are the same setting.
                let same =
                    v == base || matches!((v, base), (Some(a), Some(b)) if a.is_number() && a.as_f64() == b.as_f64());
                Cell {
                    text: v.map_or("—".into(), show),
                    differs: !same,
                    change: base.zip(v).filter(|_| !same).and_then(|(a, b)| change(a, b)),
                }
            });
            row(key.clone(), cells.collect())
        })
        .collect();

    // What no configuration file says: history, weights and code. `(text, everything behind it)`
    let facts = |of: &dyn Fn(&RunDetail) -> (String, String)| -> Vec<Cell> {
        let all: Vec<_> = runs.iter().map(|d| of(d)).collect();
        let cell = |(text, whole): &(String, String)| {
            let differs = *whole != all[0].1;
            // The same summary of different things must not look the same.
            let text = if differs && *text == all[0].0 { format!("{text} [other files]") } else { text.clone() };
            Cell { text: if text.is_empty() { "—".into() } else { text }, differs, change: None }
        };
        all.iter().map(cell).collect()
    };
    if !runs.is_empty() {
        rows.push(row(
            "history_parent".into(),
            facts(&|d| {
                let of = |p: &trk_core::api::ParentInfo| format!("{} @ {}", p.name, format::steps(p.link.fork_step));
                let text = d.parent.as_ref().map(of).unwrap_or_default();
                (text.clone(), text)
            }),
        ));
        rows.push(row(
            "checkpoint_inputs".into(),
            facts(&|d| {
                let inputs = &d.run.checkpoint_inputs;
                let mut whole: Vec<String> = inputs.iter().map(|c| format!("{c:?}")).collect();
                whole.sort();
                (blend(inputs), whole.join("\n"))
            }),
        ));
        rows.push(row(
            "git_sha".into(),
            facts(&|d| {
                let Some(sha) = &d.run.git_sha else { return Default::default() };
                let short: String = sha.chars().take(7).collect();
                let text = if d.run.git_dirty { format!("{short}* (dirty)") } else { format!("{short}  (clean)") };
                (text, format!("{sha} {}", d.run.git_dirty))
            }),
        ));
    }
    let changed = (0..rows.len()).filter(|i| rows[*i].differs).collect();
    Diff { rows, changed }
}

// ------------------------------------------------------------------------------------------ choice

/// Runs to compare when nobody chose any: the favorites, or else `run` and one related to it.
pub fn default_pair(table: &RunsTable, run: Option<&str>) -> Vec<String> {
    let [a, b] = FAVORITES;
    if table.find(a).is_some() && table.find(b).is_some() {
        return vec![a.into(), b.into()];
    }
    let own = run.filter(|r| table.find(r).is_some()).or((!table.is_empty()).then(|| table.name(0)));
    let Some(own) = own else { return vec![] };
    std::iter::once(own.to_owned()).chain(partner(table, own)).collect()
}

/// What to compare `run` with: a fork of it, its parent, or any other run.
pub fn partner(table: &RunsTable, run: &str) -> Option<String> {
    let own = table.find(run);
    let any = |wanted: &dyn Fn(usize) -> bool| (0..table.len()).find(|r| Some(*r) != own && wanted(*r));
    let child = own.and_then(|o| any(&|r| table.parent[r] == table.id[o]));
    let parent = own.and_then(|o| any(&|r| table.id[r] == table.parent[o]));
    child.or(parent).or(any(&|_| true)).map(|r| table.name(r).to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::panels::tests::detail;
    use serde_json::json;
    use trk_viz_data::series::{Band, Bands};

    /// `(run, attempt, start, end)`
    fn run(name: &str, pieces: &[(i64, i32, i64, i64)], last: i64, config: Value) -> Arc<RunDetail> {
        let mut d = detail(&["train/loss", "optim/learning_rate", "throughput/mfu"]);
        d.run.name = name.into();
        d.run.config = config;
        d.watermarks.visible_step = Some(last);
        d.pieces = pieces
            .iter()
            .map(|p| trk_core::PieceV4 {
                run: trk_core::RunId(p.0),
                attempt: trk_core::GlobalAttemptId(p.1),
                snapshot: 1,
                step_range: Some(p.2..p.3),
                time_range_ms: None,
            })
            .collect();
        Arc::new(d)
    }
    const END: i64 = i64::MAX;

    #[test]
    fn the_fork_is_the_last_step_two_runs_share() {
        let none = || json!({});
        let parent = run("p", &[(1, 1, 0, 500), (1, 2, 500, END)], 1200, none());
        let hero = run("h", &[(1, 1, 0, 500), (1, 2, 500, 1000), (2, 3, 1000, END)], 1300, none());
        // Forked off the hero where the hero itself forked: an empty piece in between.
        let fork = run("f", &[(1, 1, 0, 500), (1, 2, 500, 1000), (2, 3, 1000, 1000), (3, 4, 1000, END)], 1500, none());
        let early = run("e", &[(1, 1, 0, 300), (4, 5, 300, END)], 900, none());
        let other = run("o", &[(9, 9, 0, END)], 100, none());
        for (a, b, want) in [
            (&hero, &fork, Some(999)),
            (&fork, &hero, Some(999)),
            (&parent, &hero, Some(999)),
            (&hero, &early, Some(299)),
            (&hero, &other, None),
            (&hero, &hero, None),
        ] {
            assert_eq!(common_fork(a, b), want, "{} {}", a.run.name, b.run.name);
        }

        let axis = Axis::new(Align::Fork, &[hero.clone(), fork.clone()]);
        assert_eq!((axis.align, axis.fork), (Align::Fork, Some(999)));
        assert_eq!((axis.full, axis.home), (Viewport::new(0.0, 1501.0), Viewport::new(0.0, 1501.0)));
        // Three runs line up where the first of them leaves.
        assert_eq!(Axis::new(Align::Fork, &[hero.clone(), fork, early]).fork, Some(299));
        // Strangers fall back to plain steps.
        let axis = Axis::new(Align::Fork, &[hero, other]);
        assert_eq!((axis.align, axis.fork, axis.home), (Align::Step, None, axis.full));
    }

    #[test]
    fn the_axis_reads_in_steps_since_the_fork_or_tokens() {
        let pieces = |own: i64| [(1, 1, 0, 390_251), (own, own as i32, 390_251, END)];
        let config = |t: i64| json!({ "trainer": { "per_step_token_budget": t } });
        let a = run("a", &pieces(2), 393_216, config(4_000_000));
        let b = run("b", &pieces(3), 396_000, config(8_000_000));
        let runs = [a.clone(), b];

        let axis = Axis::new(Align::Fork, &runs);
        assert_eq!(axis.home, Viewport::new(388_750.0, 396_001.0));
        assert_eq!(axis.own(1, axis.home), axis.home);
        let ticks = axis.ticks(axis.home, 6);
        assert!(ticks.contains(&(390_250.0, "0".into())) && ticks.contains(&(392_250.0, "+2k".into())), "{ticks:?}");
        let near = axis.ticks(Viewport::new(390_100.0, 390_600.0), 5);
        assert!(near.contains(&(390_150.0, "-100".into())) && near.contains(&(390_350.0, "+100".into())), "{near:?}");
        assert_eq!([390_430.5, 390_250.0, 388_750.0].map(|s| axis.read(s)), ["+180", "0", "-1,500"]);

        let axis = Axis::new(Align::Step, &runs);
        assert_eq!((axis.home, axis.read(390_430.2)), (axis.full, "390,430".into()));

        // Steps of `b` are twice as large: it is ahead of `a` at the same step.
        let axis = Axis::new(Align::Tokens, &runs);
        assert_eq!((axis.own_step(1, 1000.0), axis.place(1, 500.0)), (500.0, 1000.0));
        assert_eq!(axis.full.end, 792_002.0);
        let ticks = axis.ticks(axis.full, 4);
        assert!(ticks.contains(&(0.0, "0".into())) && ticks.contains(&(250_000.0, "1T".into())), "{ticks:?}");
        assert_eq!((axis.read(390_250.0), axis.read(20_000.0)), ("1.561T".into(), "80B".into()));
        assert!(!allows(Align::Tokens, &[a, run("c", &pieces(4), 10, json!({}))]));
    }

    /// Medians every `width` steps from `start` on.
    fn strip(start: i64, width: i64, values: &[f64], spread: f64) -> Strip {
        let n = values.len();
        let band = Band {
            metric: 1,
            attempt: None,
            bucket: (0..n as i64).map(|i| start + i * width).collect(),
            min: values.iter().map(|v| v - spread).collect(),
            max: values.iter().map(|v| v + spread).collect(),
            median: values.to_vec(),
            count: vec![1; n],
            nan_count: vec![0; n],
            max_step: vec![0; n],
            max_writer: vec![0; n],
        };
        Strip::build(&Bands { width, series: vec![band] }, 1, &[], |_| None)
    }
    /// Uniform in [-1, 1], always the same.
    fn wobble(i: i64, seed: u64) -> f64 {
        let x = (i as u64 ^ seed << 32).wrapping_mul(0x9E37_79B9_7F4A_7C15);
        let x = (x ^ x >> 29).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        ((x ^ x >> 32) as u32) as f64 / f64::from(u32::MAX) * 2.0 - 1.0
    }

    #[test]
    fn a_difference_is_taken_at_the_baselines_samples() {
        let a = strip(0, 2, &[1.0, 2.0, 3.0, f64::NAN, 5.0], 0.0);
        let d = Delta::new(&a, &strip(0, 2, &[1.0, 2.5, 2.0, 4.0], 0.0), 1.0);
        assert_eq!(d.points, [(0.5, 0.0), (2.5, 0.5), (4.5, -1.0)], "where both have values");
        // Coarser samples are read in between; half the ratio reads half as far.
        let b = strip(0, 4, &[0.0, 4.0, 8.0], 0.0);
        assert_eq!(Delta::new(&a, &b, 1.0).points[..2], [(2.5, -1.0), (4.5, 0.0)]);
        assert_eq!(Delta::new(&a, &b, 2.0).points[..2], [(2.5, 1.5), (4.5, 4.5)]);
        let at = |step: f64| d.at(step).map(|s| (s.step, s.a, s.b, s.interpolated));
        assert_eq!((at(2.0), at(3.9)), (Some((2.5, 2.0, 2.5, false)), Some((2.5, 2.0, 2.5, false))));
        // The baseline went on to a NaN and to 5.0, which the other run has nothing for.
        assert_eq!((at(5.9), at(6.0), at(99.0), at(-1.0)), (Some((4.5, 3.0, 2.0, false)), None, None, None));

        // A hole is not bridged.
        let mut holed = strip(0, 1, &(0..100).map(f64::from).collect::<Vec<_>>(), 0.0);
        holed.rows.retain(|r| r.bucket < 20 || r.bucket > 80);
        let whole = strip(0, 1, &[0.0; 100], 0.0);
        let d = Delta::new(&whole, &holed, 1.0);
        assert!(d.points.iter().all(|p| p.0 < 20.0 || p.0 > 80.0) && d.points.len() == 39);

        // The curve breaks off there, too.
        let p = d.pairs(Viewport::new(0.0, 100.0), 400);
        assert_eq!((p.a.len(), p.points.iter().filter(|p| p.1.is_nan()).count()), (100, 61));
        assert!(p.a.iter().zip(&p.b).zip(&p.points).all(|((a, b), p)| p.1.is_nan() == ((a.flags | b.flags) & 1 == 1)));
    }

    #[test]
    fn a_difference_and_its_operands_are_one_sample() {
        let delta = |a: &Strip, b: &Strip| Delta::new(a, b, 1.0);
        let at = |d: &Delta, step: f64| d.at(step).map(|s| (s.step, s.a, s.b, s.interpolated));
        // The next sample starts half a step from where a link puts the crosshair.
        let d = delta(&strip(10, 1, &[10.0, 10.0], 0.0), &strip(10, 1, &[9.0, 11.0], 0.0));
        for step in [10.0, 10.49, 10.5, 10.99] {
            assert_eq!(at(&d, step), Some((10.0, 10.0, 9.0, false)), "{step}");
        }
        assert_eq!((at(&d, 11.0), at(&d, 50.0)), (Some((11.0, 10.0, 11.0, false)), Some((11.0, 10.0, 11.0, false))));
        // A wide bucket counts from its first step on, as it does in the plot.
        let d = delta(&strip(4, 4, &[10.0, 10.0], 0.0), &strip(4, 4, &[11.0, 9.0], 0.0));
        assert_eq!([7.9, 8.0, 8.5, 11.0].map(|s| d.at(s).unwrap().delta()), [1.0, -1.0, -1.0, -1.0]);
        // Read between two samples, and said so.
        let sparse = strip(0, 2, &[1.0, 5.0], 0.0);
        let sparse = Strip { width: 1, ..sparse };
        let d = delta(&strip(0, 1, &[2.0, 2.0], 0.0), &sparse);
        assert_eq!((at(&d, 0.0), at(&d, 1.0)), (Some((0.0, 2.0, 1.0, false)), Some((1.0, 2.0, 3.0, true))));
        assert_eq!(Delta::new(&strip(0, 1, &[2.0, 2.0], 0.0), &sparse, 2.0).at(1.0).map(|s| s.b), Some(5.0));
        // Where the gap is too long to read across, an older difference does not stand in.
        let pick = |values: f64, steps: &[i64]| {
            let mut s = strip(0, 1, &[values; 21], 0.0);
            s.rows.retain(|r| steps.contains(&r.bucket));
            s
        };
        let d = delta(&pick(2.0, &[0, 1, 10, 19]), &pick(1.0, &[0, 1, 2, 19, 20]));
        assert_eq!(d.points, [(0.0, -1.0), (1.0, -1.0), (19.0, -1.0)]);
        assert_eq!((at(&d, 9.0), at(&d, 10.0), at(&d, 18.0)), (Some((1.0, 2.0, 1.0, false)), None, None));
        assert_eq!(d.last(Viewport::new(0.0, 15.0)).map(|s| s.step), Some(1.0));
        assert_eq!(
            (d.last(Viewport::new(5.0, 15.0)), d.last(Viewport::new(0.0, 30.0)).map(|s| s.step)),
            (None, Some(19.0))
        );
        // A NaN is what the run logged. Nothing is read across it either.
        let d = delta(&strip(0, 1, &[2.0; 4], 0.0), &strip(0, 1, &[1.0, f64::NAN, 1.0, 1.0], 0.0));
        assert_eq!((at(&d, 1.0), at(&d, 2.0)), (None, Some((2.0, 2.0, 1.0, false))));
    }

    #[test]
    fn a_wide_view_shows_means_and_a_narrow_one_every_sample() {
        let one = |i: i32| Aligned { step: f64::from(i), a: 5.0, b: 7.0 + f64::from(i % 2), interpolated: false };
        let many = Delta::of((0..1000).map(one).collect(), 1);
        let wide = many.pairs(Viewport::new(0.0, 1000.0), 100);
        assert_eq!((wide.points.len(), wide.points[0]), (125, (3.5, 2.5)), "eight at a time");
        assert!(Arc::ptr_eq(wide, many.pairs(Viewport::new(-100.0, 900.0), 100)), "the same after a pan");
        let narrow = many.pairs(Viewport::new(0.0, 50.0), 100);
        assert_eq!((narrow.points.len(), narrow.visible(Viewport::new(10.0, 50.0))), (1000, 9..51));
        // However many samples there are, no group grows without end.
        assert_eq!(many.pairs(Viewport::new(0.0, 1000.0), 1).points.len(), 8);
        assert!(Delta::default().pairs(Viewport::new(0.0, 9.0), 100).points.is_empty());
    }

    #[test]
    fn the_kernel_computes_what_the_readout_shows() {
        use trk_shaders::{CompareUniforms, FLAG_DELTA_IMPROVE, FLAG_DELTA_REGRESS, run_compare_delta_cpu};
        // A large value with small differences, which `f32` alone would lose.
        let series = |seed: u64| (0..900).map(|i| 4e6 + 0.5 * wobble(i, seed)).collect::<Vec<_>>();
        let (a, b) = (strip(352_000, 2, &series(1), 0.0), strip(352_000, 2, &series(2), 0.0));
        let d = Delta::new(&a, &b, 1.0);
        let view = Viewport::new(352_100.0, 353_500.0);
        for (pixels, goal) in [(900, Some(Goal::Minimize)), (100, Some(Goal::Maximize)), (100, None)] {
            let p = d.pairs(view, pixels);
            let (lo, hi) = delta_range(p.points[p.visible(view)].iter().map(|p| p.1));
            let u = CompareUniforms {
                x_min: (view.start - p.origin as f64) as f32,
                x_span: view.span() as f32,
                y_min: lo as f32,
                y_span: (hi - lo) as f32,
                n_buckets: p.a.len() as u32,
                goal_dir: direction(goal),
                ..CompareUniforms::default()
            };
            let (mut fill, mut line) = (vec![[0.0; 4]; p.a.len() * 2], vec![[0.0; 4]; p.a.len()]);
            run_compare_delta_cpu(&u, &p.a, &p.b, &mut fill, &mut line);
            let zero = ((0.0 - lo) / (hi - lo) * 2.0 - 1.0) as f32;
            for ((l, f), (x, want)) in line.iter().zip(fill.as_chunks::<2>().0).zip(&p.points) {
                assert!((f64::from(l[3]) - want).abs() < 1e-5, "{} is not {want}", l[3]);
                let at = [(x - view.start) / view.span(), (want - lo) / (hi - lo)].map(|v| (v * 2.0 - 1.0) as f32);
                assert!((l[0] - at[0]).abs() < 1e-3 && (l[1] - at[1]).abs() < 1e-3, "{l:?} is not {at:?}");
                // The area reaches from zero to the curve, and its flags say what the colors do.
                let near = |a: f32, b: f32| (a - b).abs() < 1e-6;
                assert!(near(f[0][1], l[1].min(zero)) && near(f[1][1], l[1].max(zero)), "{f:?} {l:?} {zero}");
                let flags = match improves(goal, f64::from(l[3])) {
                    Some(true) => FLAG_DELTA_IMPROVE,
                    Some(false) => FLAG_DELTA_REGRESS,
                    None => 0,
                };
                assert_eq!(l[2], flags as f32);
            }
            // Every change of sides passes through zero itself.
            assert!(line.windows(2).all(|w| w[0][3] * w[1][3] >= 0.0));
        }
    }

    #[test]
    fn a_delta_axis_always_shows_zero_and_both_signs() {
        assert_eq!(delta_range([].into_iter()), (-1.0, 1.0));
        let (lo, hi) = delta_range([-0.04, -0.01, f64::NAN, 0.001].into_iter());
        assert!(lo < -0.045 && hi > 0.010 && hi < 0.015, "{lo} {hi}");
        let (lo, hi) = delta_range([5.0].into_iter());
        assert!(hi > 5.7 && lo < -1.2);
    }

    #[test]
    fn runs_diverge_where_the_difference_outgrows_the_noise() {
        const FORK: i64 = 1_000;
        let series = |seed: u64, shift: &dyn Fn(i64) -> f64| {
            let value = |i: i64| {
                let step = i * 2;
                // The same history up to the fork, then noise of its own.
                let own = if step <= FORK { 0 } else { seed };
                1.8 + 0.02 * wobble(i, own) + if step > FORK { shift(step - FORK) } else { 0.0 }
            };
            strip(0, 2, &(0..3_000).map(value).collect::<Vec<_>>(), 0.01)
        };
        let base = series(1, &|_| 0.0);
        let sigma = noise(&base);
        assert!((0.008..0.02).contains(&sigma), "{sigma}");
        // Never, however long two noisy curves run side by side.
        for seed in 2..12 {
            assert_eq!(divergence(&base, &series(seed, &|_| 0.0), FORK), None, "{seed}");
        }
        // At once.
        assert_eq!(divergence(&base, &series(2, &|_| -0.2), FORK), Some(FORK + 1));
        // Gradually: reported once the shift is about two sigmas.
        let at = divergence(&base, &series(2, &|s| -1e-4 * s as f64), FORK).unwrap() - FORK;
        assert!((sigma * 1.4e4..sigma * 2.8e4).contains(&(at as f64)), "{at}");
        // One wild stretch is a spike and not a divergence.
        assert_eq!(divergence(&base, &series(2, &|s| if (600..620).contains(&s) { 1.0 } else { 0.0 }), FORK), None);
        // A constant that changes has no noise to hide in; one that does not never diverges.
        let lr = |v: f64| strip(0, 2, &(0..3_000).map(|i| if i <= 500 { 3e-4 } else { v }).collect::<Vec<_>>(), 0.0);
        assert_eq!(divergence(&lr(3e-4), &lr(2e-4), FORK), Some(FORK + 1));
        assert_eq!(divergence(&lr(3e-4), &lr(3e-4), FORK), None);
        // The bucket around the fork shows the new value; the change still came after the fork.
        let wide = |v: f64| strip(0, 32, &(0..200).map(|i| if i <= 30 { 3e-4 } else { v }).collect::<Vec<_>>(), 0.0);
        assert_eq!(divergence(&wide(3e-4), &wide(2e-4), FORK), Some(FORK + 1));
        // Nothing after the fork, nothing to say.
        assert_eq!(divergence(&base, &base, 9_000), None);
    }

    #[test]
    fn green_means_better_and_not_lower() {
        for (name, want) in [
            ("train/loss", Some(Goal::Minimize)),
            ("eval_dropless/bpb", Some(Goal::Minimize)),
            ("train/grad_norm", Some(Goal::Minimize)),
            ("moe/drop_fraction", Some(Goal::Minimize)),
            ("throughput/mfu", Some(Goal::Maximize)),
            ("throughput/tokens_per_sec", Some(Goal::Maximize)),
            ("eval/mmlu", Some(Goal::Maximize)),
            ("policy/kl", Some(Goal::Minimize)),
            ("optim/learning_rate", None),
            ("data/weekly", None),
            ("entropy", None),
        ] {
            assert_eq!(goal(name), want, "{name}");
        }
        // What was registered beats the name, in whichever run it is known.
        let mut b = run("b", &[], 10, json!({}));
        let a = run("a", &[], 10, json!({}));
        Arc::make_mut(&mut b).metrics.iter_mut().for_each(|m| m.goal = Some(Goal::Maximize));
        let goals = |runs: &[Arc<RunDetail>]| overview(runs).iter().map(|p| p.goal).collect::<Vec<_>>();
        assert_eq!(goals(std::slice::from_ref(&a)), [Some(Goal::Minimize), None, Some(Goal::Maximize)]);
        assert_eq!(goals(&[a, b]), [Some(Goal::Maximize); 3]);
        assert_eq!(improves(Some(Goal::Minimize), -0.1), Some(true));
        assert_eq!(improves(Some(Goal::Maximize), -0.1), Some(false));
        assert_eq!((improves(None, 1.0), improves(Some(Goal::Minimize), 0.0)), (None, None));
    }

    #[test]
    fn only_what_differs_is_a_difference() {
        let config = |lr: f64, extra: Value| {
            let mut c = json!({
                "optim": { "learning_rate": lr, "name": "adamw", "warmup": 2000 },
                "data": { "mix": ["web", "code"], "seed": 0 }
            });
            c["model"] = extra;
            c
        };
        let a = run("a", &[], 10, config(3e-4, json!({ "layers": 48, "norm": 1.0 })));
        let mut b = (*run("b", &[], 10, config(2e-4, json!({ "layers": 48, "norm": 1, "router": "topk" })))).clone();
        b.run.git_sha = Some("9b4e10d2aa".into());
        let mut c = (*a).clone();
        (c.run.git_sha, c.run.git_dirty) = (Some("8f3a2c1".into()), true);
        let input = |uri: &str| CheckpointInput {
            uri: uri.into(),
            role: CheckpointRole::Weights,
            weight: Some(0.5),
            source_step: Some(390_250),
        };
        b.run.checkpoint_inputs = vec![input("a"), input("b")];
        c.run.checkpoint_inputs = vec![input("a"), input("c")];

        let d = diff(&[a.clone(), Arc::new(b.clone())]);
        let changed: Vec<&str> = d.changed.iter().map(|i| d.rows[*i].key.as_str()).collect();
        assert_eq!(changed, ["model.router", "optim.learning_rate", "checkpoint_inputs", "git_sha"]);
        assert_eq!(d.rows.len(), 5 + 3 + 3, "8 settings of the two, and what they come from");
        let of = |key: &str| &d.rows.iter().find(|r| r.key == key).unwrap().cells;
        assert_eq!(
            (of("optim.learning_rate")[0].text.as_str(), of("optim.learning_rate")[1].text.as_str()),
            ("3.00e-4", "2.00e-4")
        );
        assert_eq!(of("optim.learning_rate")[1].change.as_deref(), Some("(-33.3%)"));
        assert_eq!((of("model.router")[0].text.as_str(), of("model.router")[1].text.as_str()), ("—", "topk"));
        assert_eq!(
            (of("data.mix")[0].text.as_str(), of("git_sha")[1].text.as_str()),
            (r#"["web","code"]"#, "9b4e10d  (clean)")
        );
        assert_eq!(of("checkpoint_inputs")[1].text, "2-avg (ckpt-390250)");

        // Three runs: a key differs as soon as one of them does. The same words for other files say so.
        let d = diff(&[Arc::new(b), a.clone(), Arc::new(c)]);
        let blend = &d.rows.iter().find(|r| r.key == "checkpoint_inputs").unwrap().cells;
        assert_eq!((blend[2].text.as_str(), blend[2].differs), ("2-avg (ckpt-390250) [other files]", true));
        assert!(diff(&[a.clone(), a]).changed.is_empty());
        assert_eq!(diff(&[]), Diff::default());
        assert_eq!(
            [json!(1e-8), json!(3.25e-5), json!(0.05), json!(4_194_304), json!(1e12)].map(|v| show(&v)),
            ["1.00e-8", "3.25e-5", "0.05", "4194304", "1.00e12"]
        );
    }

    #[test]
    fn the_baseline_leads_and_two_always_stay() {
        let mut c = Compare::default();
        let checked = |ids: &[i64]| ids.iter().map(|i| (*i, format!("r{i}"))).collect::<Vec<_>>();
        c.take(&checked(&[1]));
        assert!(c.runs.is_empty());
        c.take(&checked(&[1, 2, 3]));
        c.promote(2);
        assert_eq!(c.runs, ["r3", "r1", "r2"]);
        c.take(&checked(&[1, 2, 3]));
        assert_eq!(c.runs, ["r3", "r1", "r2"], "coming back changes nothing");
        c.remove(1);
        c.remove(1);
        assert_eq!(c.runs, ["r3", "r2"]);
        c.add("r2");
        (4..9).for_each(|i| c.add(&format!("r{i}")));
        assert_eq!(c.runs, ["r3", "r2", "r4", "r5", "r6"]);
        c.take(&checked(&[7, 8]));
        assert_eq!(c.runs, ["r7", "r8"]);
        let align: Vec<Align> = (0..3)
            .map(|_| {
                c.cycle_align();
                c.align
            })
            .collect();
        assert_eq!(align, [Align::Tokens, Align::Step, Align::Fork]);
    }
}
