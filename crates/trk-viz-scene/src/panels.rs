//! The six overview panels: which metrics they show, and the geometry behind each curve.

use crate::axis::{Viewport, ticks};
use std::ops::Range;
use trk_core::{
    Clock, MetricKind,
    api::{MetricInfo, RunDetail},
    fold::GroupKind,
};
use trk_shaders::{BandBucketGpu, FLAG_ALL_NAN, FLAG_HAS_NAN, FLAG_IS_SPIKE};
use trk_viz_data::series::{Bands, Hit};

pub const PANELS: usize = 6;

/// What a researcher checks first, in order. Each entry lists one signal's names across Marin,
/// OLMo, prime-rl and TorchTitan; the first name a run has wins.
const PRIORITY: [&[&str]; 19] = [
    &["train/loss", "loss", "loss/avg", "train/ce_loss", "train/cross_entropy_loss"],
    &["train/reward", "reward", "reward/mean"],
    &["train/grad_norm", "grad_norm", "optim/grad_norm", "optim/total_grad_norm"],
    &["optim/learning_rate", "learning_rate", "lr", "optim/lr", "train/lr"],
    &["throughput/mfu", "mfu"],
    &["eval_dropless/bpb", "eval/bpb", "eval/mmlu", "eval/loss", "val/loss", "val/perplexity"],
    &["moe/drop_fraction"],
    &["train/z_loss", "z_loss"],
    &["train/trunc_rate", "truncation"],
    &["train/response_len", "response_len"],
    &["entropy"],
    &["throughput/tokens_per_sec_per_gpu", "throughput/tokens_per_second", "throughput/tokens_per_sec"],
    &["tokens_per_sec_total", "tokens_per_sec"],
    &["tflops_per_gpu"],
    &["step_time", "throughput/iteration_time"],
    &["wait_side"],
    &["memory/max_gib", "memory/peak_gib"],
    &["policy_loss"],
    &["train/kl", "kl"],
];

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Panel {
    pub metric: i32,
    pub name: String,
    /// Position in the series palette. It belongs to the slot, so a pinned metric cannot repaint
    /// the others.
    pub color: usize,
    pub pinned: bool,
}

fn drawable(m: &MetricInfo) -> bool {
    m.kind == MetricKind::Scalar && m.clock == Clock::Step
}

/// Up to six panels. `pinned` takes the last place, if it is a scalar: nothing else has a curve.
pub fn overview(d: &RunDetail, pinned: Option<i32>) -> Vec<Panel> {
    let find = |name: &str| d.metrics.iter().find(|m| m.name == name && drawable(m));
    let mut picked: Vec<&MetricInfo> =
        PRIORITY.iter().filter_map(|names| names.iter().find_map(|n| find(n))).take(PANELS).collect();
    // An unfamiliar run still gets its plain metrics, never one of a folded group.
    let singles = d.groups.iter().filter(|g| g.kind == GroupKind::Single);
    for m in singles.filter_map(|g| d.metrics.iter().find(|m| m.id.0 == g.metrics[0].0)) {
        let wanted = drawable(m) && m.samples > 1 && !m.name.starts_with('_');
        if picked.len() < PANELS && wanted && !picked.iter().any(|p| p.id == m.id) {
            picked.push(m);
        }
    }
    let mut out: Vec<Panel> = picked
        .iter()
        .enumerate()
        .map(|(color, m)| Panel { metric: m.id.0, name: m.name.clone(), color, pinned: false })
        .collect();
    let pinned = pinned.filter(|id| !out.iter().any(|p| p.metric == *id));
    if let Some(m) = pinned.and_then(|id| d.metrics.iter().find(|m| m.id.0 == id && m.kind == MetricKind::Scalar)) {
        out.truncate(PANELS - 1);
        out.push(Panel { metric: m.id.0, name: m.name.clone(), color: out.len(), pinned: true });
    }
    out
}

/// One bucket across all ranks.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Row {
    /// First step it covers.
    pub bucket: i64,
    pub min: f64,
    pub max: f64,
    pub median: f64,
    pub count: i64,
    pub nan_count: i64,
    pub max_step: i64,
    pub max_writer: i32,
}

impl Row {
    pub fn all_nan(&self) -> bool {
        self.min.is_nan()
    }
}

/// The part of an attempt that a later one rewound past.
#[derive(Clone, Debug, PartialEq)]
pub struct Ghost {
    pub attempt: i32,
    /// `(step, median)`
    pub points: Vec<(f64, f64)>,
}

/// Everything needed to draw one metric.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Strip {
    pub metric: i32,
    pub width: i64,
    /// Steps are uploaded relative to this, so `f32` stays exact.
    pub origin: i64,
    pub rows: Vec<Row>,
    /// Parallel to `rows`.
    pub gpu: Vec<BandBucketGpu>,
    pub ghosts: Vec<Ghost>,
}

/// Where a bucket sits on the step axis: its middle sample.
pub fn center(bucket: i64, width: i64) -> f64 {
    bucket as f64 + (width - 1) as f64 / 2.0
}

impl Strip {
    /// `abandoned(attempt)` is the first step a later attempt replaced.
    pub fn build(bands: &Bands, metric: i32, hits: &[Hit], abandoned: impl Fn(i32) -> Option<i64>) -> Self {
        let width = bands.width;
        let mut out = Self { metric, width, ..Self::default() };
        for b in bands.of(metric) {
            let cut = b.attempt.and_then(&abandoned).unwrap_or(i64::MAX);
            let row = |i: usize| Row {
                bucket: b.bucket[i],
                min: b.min[i],
                max: b.max[i],
                median: b.median[i],
                count: b.count[i],
                nan_count: b.nan_count[i],
                max_step: b.max_step[i],
                max_writer: b.max_writer[i],
            };
            // A bucket that straddles the rewind belongs to both sides.
            let live = b.bucket.partition_point(|s| *s < cut);
            out.rows.extend((0..live).map(row));
            let from = b.bucket.partition_point(|s| s.saturating_add(width) <= cut);
            let points = (from..b.len()).map(|i| (center(b.bucket[i], width), b.median[i]));
            let points: Vec<_> = points.filter(|p| !p.1.is_nan()).collect();
            if let Some(attempt) = b.attempt.filter(|_| !points.is_empty()) {
                out.ghosts.push(Ghost { attempt, points });
            }
        }
        out.rows.sort_by_key(|r| r.bucket);
        out.origin = out.rows.first().map_or(0, |r| r.bucket);
        let mut spikes: Vec<i64> =
            hits.iter().filter(|h| h.metric == metric && !h.is_nan).map(|h| h.step.div_euclid(width) * width).collect();
        spikes.sort_unstable();
        out.gpu = out
            .rows
            .iter()
            .map(|r| gpu_bucket(r, out.origin, width, spikes.binary_search(&r.bucket).is_ok()))
            .collect();
        out
    }

    /// Rows whose bucket touches the viewport.
    pub fn visible(&self, v: Viewport) -> Range<usize> {
        let from = self.rows.partition_point(|r| ((r.bucket + self.width) as f64) <= v.start);
        let to = self.rows.partition_point(|r| (r.bucket as f64) < v.end);
        from..to.max(from)
    }

    /// The row under `step`, or the closest one before it.
    pub fn at(&self, step: f64) -> Option<&Row> {
        let i = self.rows.partition_point(|r| (r.bucket as f64) <= step);
        self.rows.get(i.saturating_sub(1))
    }

    /// The last row in the viewport, shown while nothing is hovered.
    pub fn latest(&self, v: Viewport) -> Option<&Row> {
        self.rows[self.visible(v)].last()
    }

    /// Whether it covers all of `v` that has data at all in `all`.
    pub fn covers(&self, v: Viewport, all: &Self) -> bool {
        let (Some(first), Some(last)) = (self.rows.first(), self.rows.last()) else { return false };
        let (Some(a), Some(z)) = (all.rows.first(), all.rows.last()) else { return true };
        let starts = first.bucket as f64 <= v.start.max(a.bucket as f64) + self.width as f64;
        let ends = (last.bucket + self.width) as f64 >= v.end.min(z.bucket as f64) - self.width as f64;
        starts && ends
    }
}

fn gpu_bucket(r: &Row, origin: i64, width: i64, spike: bool) -> BandBucketGpu {
    let zero = |v: f64| if v.is_nan() { 0.0 } else { v as f32 };
    let mut flags = 0;
    if r.all_nan() {
        flags |= FLAG_ALL_NAN;
    }
    if r.nan_count > 0 {
        flags |= FLAG_HAS_NAN;
    }
    if spike {
        flags |= FLAG_IS_SPIKE;
    }
    BandBucketGpu {
        x_rel: center(r.bucket - origin, width) as f32,
        min_v: zero(r.min),
        max_v: zero(r.max),
        // More NaNs than values: the server's median is NaN although the bucket is not empty.
        med_v: if r.median.is_nan() { zero((r.min + r.max) / 2.0) } else { r.median as f32 },
        flags,
        count: r.count.clamp(0, i64::from(u32::MAX)) as u32,
        nan_count: r.nan_count.clamp(0, i64::from(u32::MAX)) as u32,
        _pad: 0,
    }
}

/// The vertical range of a plot.
#[derive(Clone, Debug, PartialEq)]
pub struct YRange {
    pub lo: f64,
    pub hi: f64,
    /// `(step, value)` of each spike that rises above `hi`. The plot must label them.
    pub above: Vec<(i64, f64)>,
    /// Nothing shown is below zero, so an axis that starts there only does so for its margin.
    pub nonnegative: bool,
}

/// How far spikes may stretch the axis beyond the rest of the data.
const SPIKE_STRETCH: f64 = 2.5;
/// Free space above and below the data, as a share of what the data spans.
pub const MARGIN: f64 = 0.15;

impl YRange {
    /// `exact` shows every value. Otherwise a lone spike may not flatten the whole curve: the axis
    /// stops at a multiple of the ordinary range, and the spike is reported in `above`.
    pub fn of(strip: &Strip, v: Viewport, exact: bool, ghosts: bool) -> Self {
        let rows = strip.visible(v);
        let (mut lo, mut hi) = (f64::INFINITY, f64::NEG_INFINITY);
        let mut spikes: Vec<&Row> = vec![];
        for (r, g) in strip.rows[rows.clone()].iter().zip(&strip.gpu[rows]) {
            if r.all_nan() {
                continue;
            }
            lo = lo.min(r.min);
            if g.flags & FLAG_IS_SPIKE != 0 {
                spikes.push(r);
                hi = hi.max(if r.median.is_nan() { r.min } else { r.median });
            } else {
                hi = hi.max(r.max);
            }
        }
        let mut top = hi;
        let limit = if exact { f64::INFINITY } else { lo + (hi - lo).max(hi.abs() * 0.02) * SPIKE_STRETCH };
        let mut above = vec![];
        for r in spikes {
            if r.max > limit {
                above.push((r.max_step, r.max));
                top = top.max(limit);
            } else {
                top = top.max(r.max);
            }
        }
        if ghosts {
            for g in &strip.ghosts {
                let seen = |p: &&(f64, f64)| v.contains(p.0);
                let shown = g.points.iter().filter(seen);
                let wide = (g.points.iter().filter(seen).count() as i64 * strip.width) as f64 > v.span() * 0.1;
                for p in shown {
                    lo = lo.min(p.1);
                    top = top.max(if exact || wide { p.1 } else { p.1.min(limit) });
                }
            }
        }
        if !(lo.is_finite() && top.is_finite()) {
            return Self { lo: 0.0, hi: 1.0, above, nonnegative: true };
        }
        let span = top - lo;
        // Less than an `f32` can tell apart is noise in the last digit, not a slope.
        let flat = span <= lo.abs().max(top.abs()) * 1e-6;
        let pad = match flat {
            false => span * MARGIN,
            true if top != 0.0 => top.abs() * MARGIN,
            true => 1.0,
        };
        Self { lo: lo - pad, hi: top + pad, above, nonnegative: lo >= 0.0 }
    }

    /// Makes room for lines from `lo` to `hi` too.
    pub fn include(&mut self, lo: f64, hi: f64) {
        let pad = ((hi - lo) * MARGIN).max(hi.abs() * 1e-6);
        self.lo = self.lo.min(lo - pad);
        self.hi = self.hi.max(hi + pad);
        self.nonnegative &= lo >= 0.0;
    }

    /// Tick values and their distance. A rate has none below zero, where only the margin is.
    pub fn ticks(&self, count: usize) -> (Vec<f64>, f64) {
        let (mut values, apart) = ticks(self.lo, self.hi, count);
        if self.nonnegative {
            values.retain(|v| *v > -apart / 2.0);
        }
        (values, apart)
    }

    /// How much of the plot's height the band takes, in the middle bucket of those in view.
    pub fn coverage(&self, strip: &Strip, v: Viewport) -> f64 {
        let rows = strip.rows[strip.visible(v)].iter().filter(|r| !r.all_nan());
        let mut spans: Vec<f64> = rows.map(|r| r.max - r.min).collect();
        if spans.is_empty() {
            return 0.0;
        }
        let middle = spans.len() / 2;
        *spans.select_nth_unstable_by(middle, f64::total_cmp).1 / self.span()
    }
    pub fn span(&self) -> f64 {
        self.hi - self.lo
    }
    /// 0 at the bottom, 1 at the top.
    pub fn fraction(&self, value: f64) -> f64 {
        (value - self.lo) / self.span()
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use trk_core::{MetricId, api::GroupInfo};
    use trk_viz_data::series::Band;

    pub fn detail(names: &[&str]) -> RunDetail {
        let info = |i: usize, n: &str| MetricInfo {
            id: MetricId(i as i32 + 1),
            name: n.into(),
            kind: if n.contains("counts") { MetricKind::FixedCounts } else { MetricKind::Scalar },
            counts: None,
            clock: Clock::Step,
            unit: None,
            goal: None,
            writers: 64,
            samples: 100,
            nan_count: 0,
            first: 0,
            last: 1000,
        };
        let groups = trk_core::fold::fold(names).into_iter().map(|g| GroupInfo {
            key: g.key,
            kind: g.kind,
            metrics: g.members.iter().map(|m| MetricId(m.input as i32 + 1)).collect(),
            axes: g.members.into_iter().map(|m| m.axes).collect(),
        });
        RunDetail {
            run: trk_core::RunRecordV4 { last_step: Some(1000), ..Default::default() },
            snapshot: 4,
            lineage_epoch: 0,
            watermarks: Default::default(),
            parent: None,
            attempts: vec![],
            writers: vec![],
            pieces: vec![],
            groups: groups.collect(),
            metrics: names.iter().enumerate().map(|(i, n)| info(i, n)).collect(),
            schemas: vec![],
            events: vec![],
            traces: vec![],
            rollouts: vec![],
        }
    }

    fn names(d: &RunDetail, pinned: Option<i32>) -> Vec<String> {
        overview(d, pinned).into_iter().map(|p| p.name).collect()
    }

    #[test]
    fn each_vocabulary_gets_its_headline_metrics() {
        let marin = [
            "moe/drop_fraction",
            "eval_dropless/bpb",
            "throughput/mfu",
            "train/cross_entropy_loss",
            "optim/learning_rate",
            "train/grad_norm",
            "train/loss",
            "memory/peak_gib",
            "moe/expert_counts",
        ];
        let want = [
            "train/loss",
            "train/grad_norm",
            "optim/learning_rate",
            "throughput/mfu",
            "eval_dropless/bpb",
            "moe/drop_fraction",
        ];
        assert_eq!(names(&detail(&marin), None), want);
        let rl = ["reward", "truncation", "entropy", "grad_norm", "step_time", "wait_side", "zzz"];
        assert_eq!(
            names(&detail(&rl), None),
            ["reward", "grad_norm", "truncation", "entropy", "step_time", "wait_side"]
        );
        // Folded layers never fill a panel by themselves.
        let odd = ["_timestamp", "foo", "blocks.0.x", "blocks.1.x", "blocks.2.x", "blocks.3.x"];
        assert_eq!(names(&detail(&odd), None), ["foo"]);
    }

    #[test]
    fn a_pinned_metric_takes_the_last_place_and_leaves_colors_alone() {
        let all = ["loss", "grad_norm", "lr", "mfu", "eval/bpb", "moe/drop_fraction", "extra"];
        let d = detail(&all);
        let p = overview(&d, Some(7));
        assert_eq!((p.len(), p[5].name.as_str(), p[5].pinned, p[5].color), (6, "extra", true, 5));
        assert_eq!(p[..5], overview(&d, None)[..5]);
        assert_eq!(overview(&d, Some(1)), overview(&d, None), "already shown");
        assert_eq!(overview(&d, Some(99)), overview(&d, None), "unknown");
        let d = detail(&["loss", "moe/expert_counts"]);
        assert_eq!(overview(&d, Some(2)), overview(&d, None), "counts have no curve");
    }

    pub fn band(attempt: Option<i32>, points: &[(i64, f64, f64, f64)]) -> Band {
        Band {
            metric: 1,
            attempt,
            bucket: points.iter().map(|p| p.0).collect(),
            min: points.iter().map(|p| p.1).collect(),
            median: points.iter().map(|p| p.2).collect(),
            max: points.iter().map(|p| p.3).collect(),
            count: vec![64; points.len()],
            nan_count: points.iter().map(|p| if p.1.is_nan() { 64 } else { 0 }).collect(),
            max_step: points.iter().map(|p| p.0 + 1).collect(),
            max_writer: vec![7; points.len()],
        }
    }
    pub fn hit(step: i64, value: f64) -> Hit {
        Hit { metric: 1, step, writer: 7, attempt: 1, value, is_nan: value.is_nan() }
    }

    #[test]
    fn strips_rebase_steps_and_flag_spikes_and_nans() {
        let nan = f64::NAN;
        let bands = Bands {
            width: 4,
            series: vec![band(None, &[(400, 1.0, 1.1, 1.2), (404, nan, nan, nan), (408, 1.0, 1.1, 84.21)])],
        };
        let s = Strip::build(&bands, 1, &[hit(410, 84.21), hit(405, nan)], |_| None);
        assert_eq!((s.origin, s.gpu[0].x_rel, s.gpu[2].x_rel), (400, 1.5, 9.5));
        assert_eq!(s.gpu.iter().map(|g| g.flags).collect::<Vec<_>>(), [0, FLAG_ALL_NAN | FLAG_HAS_NAN, FLAG_IS_SPIKE]);
        assert!(s.gpu.iter().all(|g| g.min_v.is_finite() && g.max_v.is_finite()), "no NaN reaches a shader");
        assert_eq!(s.at(407.0).unwrap().bucket, 404);
        assert_eq!(s.at(0.0).unwrap().bucket, 400);
        assert_eq!(s.visible(Viewport::new(404.0, 408.0)), 1..2);
        assert_eq!(s.latest(Viewport::new(0.0, 1e6)).unwrap().bucket, 408);
        assert!(Strip::build(&bands, 2, &[], |_| None).at(5.0).is_none());
    }

    #[test]
    fn rewound_suffixes_become_ghosts() {
        let one = band(Some(4), &[(0, 1.0, 1.0, 1.0), (8, 1.0, 2.0, 3.0), (16, 1.0, 5.0, 9.0)]);
        let two = band(Some(5), &[(8, 1.0, 1.5, 2.0), (16, 1.0, 1.4, 2.0)]);
        let bands = Bands { width: 8, series: vec![one, two] };
        let s = Strip::build(&bands, 1, &[], |a| (a == 4).then_some(10));
        assert_eq!(
            s.rows.iter().map(|r| (r.bucket, r.median)).collect::<Vec<_>>(),
            [(0, 1.0), (8, 2.0), (8, 1.5), (16, 1.4)]
        );
        assert_eq!(s.ghosts, [Ghost { attempt: 4, points: vec![(11.5, 2.0), (19.5, 5.0)] }]);
        // The ghost counts towards the axis only where it is drawn.
        let v = Viewport::new(0.0, 24.0);
        assert!(YRange::of(&s, v, true, true).hi > 5.0 && YRange::of(&s, v, true, false).hi < 5.0);
    }

    #[test]
    fn a_lone_spike_is_labelled_instead_of_flattening_the_curve() {
        let mut points: Vec<_> = (0..100).map(|i| (i, 0.9, 1.0, 1.1)).collect();
        points[50].3 = 84.21;
        let s = Strip::build(&Bands { width: 1, series: vec![band(None, &points)] }, 1, &[hit(50, 84.21)], |_| None);
        let all = Viewport::new(0.0, 100.0);
        let y = YRange::of(&s, all, false, false);
        assert!(y.hi < 1.7, "{y:?}");
        assert_eq!(y.above, [(51, 84.21)]);
        let y = YRange::of(&s, all, true, false);
        assert!(y.hi > 84.21 && y.above.is_empty());
        // A spike that fits stays on the axis.
        points[50].3 = 1.3;
        let s = Strip::build(&Bands { width: 1, series: vec![band(None, &points)] }, 1, &[hit(50, 1.3)], |_| None);
        let y = YRange::of(&s, all, false, false);
        assert!(y.hi > 1.3 && y.above.is_empty());
    }

    #[test]
    fn flat_and_empty_curves_still_get_an_axis() {
        let flat = Bands { width: 1, series: vec![band(None, &[(0, 3e-4, 3e-4, 3e-4), (1, 3e-4, 3e-4, 3e-4)])] };
        let y = YRange::of(&Strip::build(&flat, 1, &[], |_| None), Viewport::new(0.0, 2.0), false, false);
        assert!((y.fraction(3e-4) - 0.5).abs() < 1e-9 && (y.hi / 3e-4 - 1.15).abs() < 1e-9, "{y:?}");
        let zero = Bands { width: 1, series: vec![band(None, &[(0, 0.0, 0.0, 0.0)])] };
        let y = YRange::of(&Strip::build(&zero, 1, &[], |_| None), Viewport::new(0.0, 2.0), false, false);
        assert_eq!((y.lo, y.hi), (-1.0, 1.0));
        assert!(y.ticks(4).0.iter().all(|v| *v >= 0.0));
        let y = YRange::of(&Strip::default(), Viewport::new(0.0, 2.0), false, false);
        assert_eq!((y.lo, y.hi), (0.0, 1.0));
    }

    #[test]
    fn curves_keep_clear_of_both_edges_without_inventing_negative_rates() {
        // A learning rate: up from zero, then flat at its highest value.
        let p: Vec<_> = (0..100).map(|i| (i, i.min(10) as f64 * 3e-5)).map(|(i, v)| (i, v, v, v)).collect();
        let s = Strip::build(&Bands { width: 1, series: vec![band(None, &p)] }, 1, &[], |_| None);
        let mut y = YRange::of(&s, Viewport::new(0.0, 100.0), false, false);
        let edge = MARGIN / (1.0 + 2.0 * MARGIN);
        assert!((y.fraction(3e-4) - (1.0 - edge)).abs() < 1e-9 && (y.fraction(0.0) - edge).abs() < 1e-9, "{y:?}");
        let (values, _) = y.ticks(4);
        assert!(values.len() >= 3 && values[0].abs() < 1e-12, "{values:?}");
        // Only values that are there bring the ticks back.
        y.include(-3e-4, 3e-4);
        assert!(y.ticks(4).0[0] < 0.0 && y.fraction(-3e-4) > 0.05);
    }

    #[test]
    fn a_band_that_fills_the_plot_is_told_from_one_that_does_not() {
        let of = |spread: f64| {
            let row = |i: i64| (i, i as f64 / 100.0 - spread, i as f64 / 100.0, i as f64 / 100.0 + spread);
            let p: Vec<_> = (0..100).map(row).collect();
            let s = Strip::build(&Bands { width: 1, series: vec![band(None, &p)] }, 1, &[], |_| None);
            let v = Viewport::new(0.0, 100.0);
            YRange::of(&s, v, false, false).coverage(&s, v)
        };
        assert!(of(0.05) < 0.1 && of(2.0) > 0.5, "{} {}", of(0.05), of(2.0));
        assert_eq!(
            YRange::of(&Strip::default(), Viewport::new(0.0, 1.0), false, false)
                .coverage(&Strip::default(), Viewport::new(0.0, 1.0)),
            0.0
        );
    }

    #[test]
    fn a_window_covers_the_view_only_where_there_is_data() {
        let strip = |from: i64, to: i64, width: i64| {
            let p: Vec<_> = (from..to).step_by(width as usize).map(|b| (b, 1.0, 1.0, 1.0)).collect();
            Strip::build(&Bands { width, series: vec![band(None, &p)] }, 1, &[], |_| None)
        };
        let all = strip(0, 1000, 100);
        let fine = strip(400, 600, 2);
        assert!(fine.covers(Viewport::new(420.0, 580.0), &all));
        assert!(!fine.covers(Viewport::new(300.0, 580.0), &all));
        assert!(strip(900, 1000, 2).covers(Viewport::new(920.0, 2000.0), &all), "nothing exists past the end");
    }
}
