//! Screen 5: which rank held a step up, and in which call. Layouts and colors of the rank strip and
//! of the flame graph, in units a painter only has to scale.

use trk_core::{
    api::RunDetail,
    trace::{Basis, Category, Flame, FlameNode, Pick, RankTime, Straggler, TraceInfo, TraceSummary},
};

/// Up to this many ranks get a bar each; more of them become columns.
pub const MOST_BARS: usize = 64;
/// From this multiple of the median on, a rank is an outlier; from the second on, a bad one.
const OUTLIER: f64 = 1.15;
const BAD: f64 = 1.20;

/// What the screen shows. `None` and the two words mean "whatever fits", so a link stays short.
#[derive(Clone, Debug, PartialEq)]
pub struct Traces {
    /// The newest profile, when missing.
    pub step: Option<i64>,
    pub target: Pick,
    pub reference: Pick,
    /// Optional other step to compare `reference` against (`None` = same step).
    pub ref_step: Option<i64>,
    /// Colors by kind of work instead of by difference.
    pub absolute: bool,
    pub slowest_first: bool,
    pub filter: String,
    pub table: bool,
    /// Frame that fills the graph.
    pub zoom: Option<u32>,
    /// Function whose frames stand out, picked in the table or in the graph.
    pub pinned: Option<String>,
}

impl Default for Traces {
    fn default() -> Self {
        Self {
            step: None,
            target: Pick::Slowest,
            reference: Pick::Median,
            ref_step: None,
            absolute: false,
            slowest_first: false,
            filter: String::new(),
            table: true,
            zoom: None,
            pinned: None,
        }
    }
}

impl Traces {
    /// Another step: its ranks and frames are not the ones picked before.
    pub fn open(&mut self, step: i64) {
        *self = Self {
            step: Some(step),
            absolute: self.absolute,
            slowest_first: self.slowest_first,
            table: self.table,
            ..Self::default()
        };
    }
    /// Updates `(target, reference)` on the current step (clearing cross-step `ref_step` when
    /// the caller explicitly changed `reference`).
    pub fn compare(&mut self, target: Pick, reference: Pick) {
        let ref_step = if reference != self.reference { None } else { self.ref_step };
        if (target, reference, ref_step) != (self.target, self.reference, self.ref_step) {
            (self.target, self.reference, self.ref_step) = (target, reference, ref_step);
            self.zoom = None;
        }
    }
    pub fn compare_step(&mut self, target: Pick, reference: Pick, ref_step: Option<i64>) {
        let ref_step = ref_step.filter(|rs| Some(*rs) != self.step);
        if (target, reference, ref_step) != (self.target, self.reference, self.ref_step) {
            (self.target, self.reference, self.ref_step) = (target, reference, ref_step);
            self.zoom = None;
        }
    }
    /// Effective cross-step reference (`None` when unset or equal to `current_step`).
    pub fn effective_ref_step(&self, current_step: i64) -> Option<i64> {
        self.ref_step.filter(|rs| *rs != current_step)
    }
    /// The step on screen, out of the ones there are.
    pub fn step_of(&self, all: &[TraceInfo]) -> Option<i64> {
        self.step.or(all.last().map(|t| t.step))
    }
    /// Opens the profile nearest to `step`.
    pub fn nearest(all: &[TraceInfo], step: i64) -> Option<i64> {
        all.iter().map(|t| t.step).min_by_key(|s| (s - step).abs())
    }
}

/// The rank a side stands for; the median of all ranks is none.
pub fn rank_of(pick: Pick, s: &TraceSummary) -> Option<i32> {
    match pick {
        Pick::Rank(r) => Some(r),
        Pick::Slowest => Some(s.straggler_rank),
        Pick::Median => None,
    }
}

// ------------------------------------------------------------------------------------------- strip

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outlier {
    No,
    Slow,
    Bad,
}

pub fn outlier(total: f64, p50: f64) -> Outlier {
    match total / p50 {
        r if r > BAD => Outlier::Bad,
        r if r > OUTLIER => Outlier::Slow,
        _ => Outlier::No,
    }
}

/// Positions in `ranks`, in the order they are drawn.
pub fn order(s: &TraceSummary, slowest_first: bool) -> Vec<usize> {
    let mut out: Vec<usize> = (0..s.ranks.len()).collect();
    if slowest_first {
        out.sort_by(|a, b| s.ranks[*b].took_ms().total_cmp(&s.ranks[*a].took_ms()));
    }
    out
}

/// One rank of the strip: where it is along the axis the ranks share, and how thick.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Lane {
    /// Position in `ranks`.
    pub rank: usize,
    pub at: f32,
    pub thick: f32,
}

/// Bars below each other. A rank worth finding is drawn thicker, as far as there is room; its
/// length is what counts and stays to scale.
pub fn bars(order: &[usize], s: &TraceSummary, important: &[usize], height: f32) -> Option<Vec<Lane>> {
    let n = order.len();
    if n == 0 || n > MOST_BARS {
        return None;
    }
    let pitch = (height / n as f32).floor().min(16.0);
    if pitch < 2.0 {
        return None;
    }
    let gap = if pitch >= 4.0 { 1.0 } else { 0.0 };
    // A thick bar with a pixel of air on either side.
    let (thick, air) = (6.0, 1.0);
    let extra = thick + 2.0 * air - pitch;
    let mut spare = height - pitch * n as f32;
    let mut wide: Vec<usize> = vec![];
    if extra > 0.0 {
        let mut slow: Vec<usize> =
            (0..n).map(|i| order[i]).filter(|r| outlier(s.ranks[*r].took_ms(), s.p50_ms) != Outlier::No).collect();
        slow.sort_by(|a, b| s.ranks[*b].took_ms().total_cmp(&s.ranks[*a].took_ms()));
        for r in important.iter().chain(&slow) {
            if !wide.contains(r) && spare >= extra {
                wide.push(*r);
                spare -= extra;
            }
        }
    }
    let mut at = 0.0;
    let lanes = order.iter().map(|r| {
        let lane = if wide.contains(r) {
            Lane { rank: *r, at: at + air, thick }
        } else {
            Lane { rank: *r, at, thick: pitch - gap }
        };
        at += if wide.contains(r) { pitch + extra } else { pitch };
        lane
    });
    Some(lanes.collect())
}

/// Columns side by side, and the gaps between nodes when ranks are in order.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Columns {
    pub lanes: Vec<Lane>,
    /// Where one node ends and the next begins.
    pub nodes: Vec<f32>,
    pub width: f32,
}

/// Every rank at once, however many, and never a scroll bar: one to three points each, or more in a
/// window too low for the bars of a small job.
pub fn columns(order: &[usize], s: &TraceSummary, by_rank: bool, width: f32) -> Columns {
    let n = order.len();
    let node = |i: usize| s.ranks[order[i]].facts.node.as_str();
    let breaks: Vec<usize> = (1..n).filter(|i| by_rank && node(*i) != node(*i - 1)).collect();
    // Nodes get a gap only if every rank keeps a point of its own.
    let gap = [2.0, 1.0].into_iter().find(|g| n as f32 + g * breaks.len() as f32 <= width).unwrap_or(0.0);
    let most = if n > MOST_BARS { 3.0 } else { 14.0 };
    let thick = ((width - gap * breaks.len() as f32) / n.max(1) as f32).min(most);
    // Whole points when there is one for each, and a full node is a whole number of them: all look the same.
    let whole = thick >= 1.0;
    let starts = || std::iter::once(0).chain(breaks.iter().copied());
    let node = starts().zip(starts().skip(1).chain([n])).map(|(a, b)| b - a).max().unwrap_or(1).max(1) as f32;
    let thick = if whole { (thick * node + 1e-3).floor() / node } else { thick };
    let edge = |i: usize| if whole { (i as f32 * thick + 1e-3).floor() } else { i as f32 * thick };
    let mut out = Columns::default();
    let (mut start, mut first) = (0.0, 0);
    let mut next = breaks.iter().peekable();
    for (i, r) in order.iter().enumerate() {
        if next.next_if(|b| **b == i).is_some() {
            if gap >= 1.0 {
                out.nodes.push(out.width + (gap / 2.0_f32).floor());
            }
            (start, first) = (out.width + gap, i);
        }
        let (at, end) = (start + edge(i - first), start + edge(i - first + 1));
        out.lanes.push(Lane { rank: *r, at, thick: end - at });
        out.width = end;
    }
    out
}

/// The lane at `at`, or the nearest one within a point and a half of it.
pub fn lane_at(lanes: &[Lane], at: f32) -> Option<usize> {
    let away = |l: &Lane| (l.at - at).max(at - l.at - l.thick).max(0.0);
    let best = lanes.iter().min_by(|a, b| away(a).total_cmp(&away(b)))?;
    (away(best) <= 1.5).then_some(best.rank)
}

/// What the numbers that compare ranks are.
pub fn measure(by: Basis) -> &'static str {
    match by {
        Basis::Elapsed => "elapsed",
        Basis::Work => "work",
    }
}

/// `gpu_07 (node-01) │ elapsed 842ms (+36.2% vs p50) │ comm 412ms │ comp 360ms │ io 70ms`, and the
/// work before its parts if it is not the same.
pub fn describe(r: &RankTime, p50: f64) -> String {
    let node = if r.facts.node.is_empty() { String::new() } else { format!(" ({})", r.facts.node) };
    let what = measure(if r.elapsed_ms.is_some() { Basis::Elapsed } else { Basis::Work });
    let over = 100.0 * (r.took_ms() / p50 - 1.0);
    let mut out = format!("{}{node} │ {what} {:.0}ms ({over:+.1}% vs p50)", r.label, r.took_ms());
    if (r.total_ms - r.took_ms()).abs() >= 0.5 {
        out += &format!(" │ work {:.0}ms", r.total_ms);
    }
    out += &format!(" │ comm {:.0}ms │ comp {:.0}ms │ io {:.0}ms", r.nccl_comm_ms, r.compute_ms, r.h2d_ms);
    if r.ckpt_idle_ms >= 0.5 {
        out += &format!(" │ idle {:.0}ms", r.ckpt_idle_ms);
    }
    if let Some(heat) = heat(r) {
        out += &format!(" │ {heat}");
    }
    out
}

/// What the device said about its clock, if heat or power held it down.
pub fn heat(r: &RankTime) -> Option<String> {
    if !r.facts.throttled {
        return None;
    }
    let mut out = r.facts.temp_c.map_or("throttled".into(), |t| format!("therm {t:.0}°C"));
    if let Some(c) = r.facts.clock_mhz {
        out += &format!(" @ {} MHz", crate::format::steps(c.round() as i64));
    }
    Some(out)
}

// ------------------------------------------------------------------------------------------- flame

/// How a frame's own time differs from the reference, as a color and its strength from 0 to 1.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Heat {
    Same,
    Slower(f32),
    /// By more than a fifth.
    Hot(f32),
    Faster,
}

pub fn heat_of(f: &FlameNode) -> Heat {
    let pct = match f.self_delta_pct {
        _ if !f.changed => return Heat::Same,
        Some(p) => p as f32,
        // The reference never ran it.
        None if f.self_delta_ms > 0.0 => return Heat::Hot(1.0),
        None => return Heat::Same,
    };
    match pct {
        p if p > 20.0 => Heat::Hot(((p - 20.0) / 180.0).clamp(0.0, 1.0)),
        p if p >= 2.0 => Heat::Slower((p - 2.0) / 18.0),
        p if p < -5.0 => Heat::Faster,
        _ => Heat::Same,
    }
}

/// A frame on screen: left edge and width as shares of the graph.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Block {
    pub node: usize,
    pub left: f32,
    pub width: f32,
    pub depth: u32,
}

/// Frames with a share of the view, with `zoom` filling it and its callers above it. Frames of the
/// same function beside each other under one caller stay apart: the server has merged what is one.
pub fn blocks(f: &Flame, zoom: Option<u32>) -> Vec<Block> {
    let (from, span) = match zoom.and_then(|z| f.nodes.get(z as usize)) {
        Some(z) if z.width_frac > 0.0 => (z.start_frac, z.width_frac),
        _ => (0.0, 1.0),
    };
    let block = |(node, n): (usize, &FlameNode)| {
        let left = ((n.start_frac - from) / span).max(0.0);
        let right = ((n.start_frac + n.width_frac - from) / span).min(1.0);
        (right - left > 1e-6).then_some(Block { node, left: left as f32, width: (right - left) as f32, depth: n.depth })
    };
    f.nodes.iter().enumerate().filter_map(block).collect()
}

/// Levels of the call tree.
pub fn levels(f: &Flame) -> u32 {
    f.nodes.iter().map(|n| n.depth + 1).max().unwrap_or(1)
}

pub fn matches(name: &str, filter: &str) -> bool {
    filter.split_whitespace().all(|w| trk_core::filter::contains(name, &w.to_lowercase()))
}

/// `+168.3ms (+210%)`
pub fn delta(ms: f64, pct: Option<f64>) -> String {
    let pct = match pct {
        Some(p) if p.abs() >= 99.95 => format!(" ({p:+.0}%)"),
        Some(p) => format!(" ({p:+.1}%)"),
        None if ms > 0.0 => " (new)".into(),
        None => String::new(),
    };
    format!("{}ms{pct}", signed(ms))
}
/// `+168.3`, and plain `0.0` for what rounds to it: neither side was slower.
pub fn signed(v: f64) -> String {
    let text = format!("{v:+.1}");
    if &text[1..] == "0.0" { "0.0".into() } else { text }
}

/// What the two lines above the strip say about the pair of ranks.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Diagnosis {
    /// How much more the target worked: `+224ms (+36.2%)`.
    pub delta: String,
    /// `ncclKernel_AllToAll +168ms`, at most two of them, the largest first.
    pub causes: Vec<String>,
    /// Whether the target is slow enough to be worth a color.
    pub slow: bool,
}

/// Below this share of the step a difference explains nothing.
const CAUSE: f64 = 0.01;

pub fn diagnose(f: &Flame) -> Diagnosis {
    let pct = f.delta_pct.unwrap_or(0.0);
    let cause = |s: &&Straggler| s.delta_ms > CAUSE * f.ref_ms;
    Diagnosis {
        delta: if f.delta_ms.abs() < 10.0 {
            format!("{}ms ({pct:+.1}%)", signed(f.delta_ms))
        } else {
            format!("{:+.0}ms ({pct:+.1}%)", f.delta_ms)
        },
        causes: f.top.iter().filter(cause).take(2).map(|s| format!("{} {:+.0}ms", s.name, s.delta_ms)).collect(),
        slow: pct >= 2.0,
    }
}

/// Position of a category's color among the theme's series; `None` is the muted ink.
pub fn series(c: Category) -> Option<usize> {
    match c {
        Category::Compute => Some(0),
        Category::Comm => Some(1),
        Category::Io => Some(3),
        Category::Ckpt => None,
    }
}

/// `352,318 · 64 GPUs · 26.6k spans`
pub fn title(t: &TraceInfo) -> String {
    format!(
        "step {} · {} GPUs · {} spans",
        crate::format::steps(t.step),
        crate::format::steps(t.ranks),
        crate::format::brief(t.spans as f64)
    )
}

/// How far its slowest rank is behind the median, for the list of profiles.
pub fn spread(t: &TraceInfo) -> f64 {
    100.0 * (t.max_ms / t.p50_ms - 1.0)
}

/// The profile of this run that is most worth a look while the one on screen is calm.
pub fn suspicious(d: &RunDetail, step: i64) -> Option<&TraceInfo> {
    let bad = |t: &&TraceInfo| t.step != step && outlier(t.max_ms, t.p50_ms) != Outlier::No;
    let calm = d.traces.iter().find(|t| t.step == step).is_some_and(|t| outlier(t.max_ms, t.p50_ms) == Outlier::No);
    d.traces.iter().filter(bad).max_by(|a, b| spread(a).total_cmp(&spread(b))).filter(|_| calm)
}

#[cfg(test)]
mod tests {
    use super::*;
    use trk_core::trace::{Profile, RankTrace, Span};

    fn profile(ranks: i32, slow: i32, comm: i64) -> Profile {
        let span = |name: &str, category, start: i64, dur: i64, parent| Span {
            name: name.into(),
            category,
            start_ns: start * 1_000_000,
            dur_ns: dur * 1_000_000,
            parent,
            track: String::new(),
        };
        let rank = |r: i32| {
            let c = if r == slow { comm } else { 100 };
            RankTrace {
                rank: r,
                node: format!("node-{:02}", r / 4),
                temp_c: Some(if r == slow { 83.0 } else { 61.0 }),
                clock_mhz: Some(1410.0),
                throttled: r == slow,
                spans: vec![
                    span("step", Category::Ckpt, 0, 500 + c, None),
                    span("forward", Category::Compute, 0, 300, Some(0)),
                    span("gemm", Category::Compute, 0, 280, Some(1)),
                    span("all_to_all", Category::Comm, 300, c, Some(0)),
                ],
            }
        };
        Profile::fold(9, &(0..ranks).map(rank).collect::<Vec<_>>()).unwrap()
    }

    #[test]
    fn sixty_four_ranks_fit_and_the_outlier_is_easy_to_hit() {
        let s = profile(64, 7, 300).summary();
        let lanes = bars(&order(&s, false), &s, &[7], 146.0).unwrap();
        assert_eq!(lanes.len(), 64);
        let last = lanes.last().unwrap();
        assert!(last.at + last.thick <= 146.0, "{last:?}");
        // Whole points, no overlaps, and all ranks in order.
        assert!(lanes.windows(2).all(|w| w[0].at + w[0].thick <= w[1].at && w[0].rank < w[1].rank));
        assert!(lanes.iter().all(|l| l.at.fract() == 0.0 && l.thick.fract() == 0.0));
        assert_eq!((lanes[7].thick, lanes[6].thick), (6.0, 2.0));
        assert_eq!(lane_at(&lanes, lanes[7].at + 3.0), Some(7));
        assert_eq!(lane_at(&lanes, 400.0), None);
        // Slowest first puts the culprit on top.
        assert_eq!(bars(&order(&s, true), &s, &[], 146.0).unwrap()[0].rank, 7);
        // Too low for bars.
        assert!(bars(&order(&s, false), &s, &[7], 96.0).is_none());
        // Few ranks get bars of a readable size, and not a wall of color.
        let s = profile(8, 1, 300).summary();
        assert_eq!(bars(&order(&s, false), &s, &[1], 146.0).unwrap()[1].thick, 15.0);
    }

    #[test]
    fn every_rank_of_a_large_job_has_its_own_column() {
        for (ranks, width) in [(65, 1380.0), (256, 1380.0), (704, 1380.0), (704, 1040.0), (1024, 1380.0)] {
            let s = profile(ranks, 7, 300).summary();
            let c = columns(&order(&s, false), &s, true, width);
            assert_eq!(c.lanes.len(), ranks as usize);
            assert!(c.width <= width, "{ranks} ranks are {} wide", c.width);
            let full = c.width >= 0.8 * width || c.lanes.iter().all(|l| l.thick == 3.0);
            assert!(full, "{ranks} ranks are only {} of {width} wide", c.width);
            assert!(c.lanes.windows(2).all(|w| w[0].at + w[0].thick <= w[1].at + 1e-3));
            assert!(c.lanes.iter().all(|l| (1.0..=3.0).contains(&l.thick)));
            assert!(c.nodes.iter().all(|x| c.lanes.iter().all(|l| *x >= l.at + l.thick || *x < l.at)));
        }
        let s = profile(256, 7, 300).summary();
        assert_eq!(columns(&order(&s, false), &s, true, 1380.0).nodes.len(), 63);
        assert!(columns(&order(&s, true), &s, false, 1380.0).nodes.is_empty());
        // A small job in a low window.
        let s = profile(64, 7, 300).summary();
        let c = columns(&order(&s, false), &s, true, 880.0);
        assert!((750.0..=880.0).contains(&c.width), "{}", c.width);
        // More ranks than points still fit.
        let s = profile(2048, 7, 300).summary();
        assert!(columns(&order(&s, false), &s, true, 1380.0).width <= 1380.5);
    }

    #[test]
    fn only_a_real_difference_has_a_color() {
        let p = profile(16, 7, 300);
        let f = p.flame(Pick::Slowest, Pick::Median).unwrap();
        let by = |n: &str| f.nodes.iter().find(|x| x.name == n).unwrap();
        assert_eq!(heat_of(by("all_to_all")), Heat::Hot(1.0));
        assert_eq!(
            (heat_of(by("forward")), heat_of(by("gemm")), heat_of(&f.nodes[0])),
            (Heat::Same, Heat::Same, Heat::Same)
        );
        let of =
            |pct: f64| FlameNode { changed: true, self_delta_pct: Some(pct), self_delta_ms: pct, ..by("gemm").clone() };
        assert_eq!(heat_of(&of(2.0)), Heat::Slower(0.0));
        assert!(matches!(heat_of(&of(19.0)), Heat::Slower(s) if s > 0.9));
        assert_eq!((heat_of(&of(-3.0)), heat_of(&of(-9.0))), (Heat::Same, Heat::Faster));
        assert_eq!(heat_of(&FlameNode { self_delta_pct: None, ..of(4.0) }), Heat::Hot(1.0));

        let d = diagnose(&f);
        assert_eq!(
            (d.delta.as_str(), &d.causes[..], d.slow),
            ("+200ms (+33.3%)", &["all_to_all +200ms".to_owned()][..], true)
        );
        let calm = diagnose(&p.flame(Pick::Rank(3), Pick::Median).unwrap());
        assert_eq!((calm.delta.as_str(), calm.causes.len(), calm.slow), ("0.0ms (+0.0%)", 0, false));
        assert_eq!(
            (delta(168.3, Some(210.1)), delta(-1.25, Some(-3.21)), delta(2.0, None)),
            ("+168.3ms (+210%)".into(), "-1.2ms (-3.2%)".into(), "+2.0ms (new)".into())
        );
    }

    #[test]
    fn zooming_fills_the_graph_and_keeps_the_callers() {
        let f = profile(16, 7, 300).flame(Pick::Slowest, Pick::Median).unwrap();
        let all = blocks(&f, None);
        assert_eq!((all.len(), levels(&f)), (4, 3));
        assert_eq!((all[0].left, all[0].width), (0.0, 1.0));
        let gemm = f.nodes.iter().find(|n| n.name == "gemm").unwrap().id;
        let zoomed = blocks(&f, Some(gemm));
        // The step, forward and the kernel; what ran after them is out of view.
        assert_eq!(zoomed.iter().map(|b| b.width).collect::<Vec<_>>(), [1.0, 1.0, 1.0]);
        assert!(matches("ncclKernel_AllToAll", "alltoall nccl") && !matches("gemm", "nccl") && matches("gemm", ""));
    }

    #[test]
    fn a_rank_says_what_is_wrong_with_it() {
        let s = profile(16, 7, 300).summary();
        let slow = describe(&s.ranks[7], s.p50_ms);
        assert_eq!(
            slow,
            "gpu_07 (node-01) │ elapsed 800ms (+33.3% vs p50) │ comm 300ms │ comp 300ms │ io 0ms │ idle 200ms │ therm 83°C @ 1,410 MHz"
        );
        // Two things at once are more work in the same time. An old profile knows the work alone.
        let busy = RankTime { compute_ms: 500.0, total_ms: 1000.0, ..s.ranks[7].clone() };
        assert!(describe(&busy, s.p50_ms).contains("elapsed 800ms (+33.3% vs p50) │ work 1000ms │ comm 300ms"));
        let old = RankTime { elapsed_ms: None, ..busy };
        assert!(describe(&old, 800.0).contains("│ work 1000ms (+25.0% vs p50) │ comm 300ms"));
        assert_eq!(
            (heat(&s.ranks[6]), outlier(800.0, 600.0), outlier(700.0, 600.0)),
            (None, Outlier::Bad, Outlier::Slow)
        );
        assert_eq!((rank_of(Pick::Slowest, &s), rank_of(Pick::Median, &s)), (Some(7), None));
    }

    #[test]
    fn a_new_step_starts_with_its_own_slowest_rank() {
        let mut t = Traces {
            target: Pick::Rank(3),
            zoom: Some(4),
            pinned: Some("x".into()),
            absolute: true,
            ..Traces::default()
        };
        t.compare(Pick::Rank(3), Pick::Median);
        assert_eq!(t.zoom, Some(4));
        t.open(40);
        assert_eq!(t, Traces { step: Some(40), absolute: true, ..Traces::default() });
        let info = |step| TraceInfo { step, ..TraceInfo::default() };
        let all = [info(10), info(50)];
        assert_eq!(
            (Traces::default().step_of(&all), Traces::nearest(&all, 25), Traces::nearest(&[], 1)),
            (Some(50), Some(10), None)
        );
    }
}
