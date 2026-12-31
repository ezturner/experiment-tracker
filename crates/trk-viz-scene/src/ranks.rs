//! Which ranks stand out: the five that stray furthest from the others in view.

use crate::{axis::Viewport, panels::center};
use std::collections::HashMap;
use trk_shaders::{BandBucketGpu, FLAG_ALL_NAN, FLAG_HAS_NAN};
use trk_viz_data::series::{Hit, Ranks, median};

pub const OUTLIERS: usize = 5;

/// One rank's stretch of the vertex buffer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Line {
    pub writer: i32,
    pub attempt: Option<i32>,
    /// Vertices `start..end` of [`RankLines::gpu`].
    pub start: usize,
    pub end: usize,
}

/// Every rank of one metric in one vertex buffer. An all-NaN vertex after each rank breaks the line.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct RankLines {
    pub metric: i32,
    pub width: i64,
    pub origin: i64,
    pub lines: Vec<Line>,
    pub gpu: Vec<BandBucketGpu>,
    /// Exact values behind `gpu`.
    pub values: Vec<f64>,
    bucket: Vec<i64>,
    /// Largest distance from the cross-rank median in each bucket.
    strays: Vec<f64>,
    /// `(bucket, median across ranks)`, ascending.
    pub medians: Vec<(i64, f64)>,
}

/// The lines as drawn, vertex for vertex those of [`RankLines::gpu`].
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Drawing {
    pub origin: i64,
    pub lines: Vec<Line>,
    pub gpu: Vec<BandBucketGpu>,
}

/// Pixels over which a rank's noise is averaged. Less turns 64 noisy ranks into one solid block.
const APART: f64 = 4.0;
/// Typical distances from the median beyond which a sample is no noise.
const STANDS_OUT: f64 = 8.0;

impl RankLines {
    /// Buckets to average over for a plot `pixels` wide. Powers of two, so zooming seldom changes it.
    pub fn grain(&self, v: Viewport, pixels: f64) -> i64 {
        let apart = v.span() / self.width.max(1) as f64 / pixels.max(1.0) * APART;
        1 << apart.log2().ceil().clamp(0.0, 40.0) as i64
    }

    /// Each rank as the median of all ranks plus its own distance from it, averaged over `grain`
    /// buckets: only a lasting distance says something about a rank. The curve keeps its shape,
    /// and samples far outside and NaNs stay exactly where they are.
    pub fn draw(&self, grain: i64) -> Drawing {
        let mut out = Drawing { origin: self.origin, lines: self.lines.clone(), gpu: self.gpu.clone() };
        if grain <= 1 {
            return out;
        }
        let medians: HashMap<i64, f64> = self.medians.iter().copied().collect();
        let away: Vec<f64> =
            self.values.iter().zip(&self.bucket).map(|(v, b)| v - medians.get(b).unwrap_or(&f64::NAN)).collect();
        let typical = median(&mut away.iter().map(|a| a.abs()).collect()).unwrap_or(0.0);
        let calm = |i: &usize| away[*i].abs() <= typical * STANDS_OUT;
        let base = self.base(grain, typical);
        for l in &self.lines {
            // `(position, mean distance)` of each stretch.
            let means: Vec<(f64, f64)> = self
                .stretches(l, grain)
                .into_iter()
                .filter_map(|r| {
                    let n = r.clone().filter(calm).count() as f64;
                    let mean = |f: &dyn Fn(usize) -> f64| r.clone().filter(calm).map(f).sum::<f64>() / n;
                    (n > 0.0).then(|| (mean(&|i| f64::from(self.gpu[i].x_rel)), mean(&|i| away[i])))
                })
                .collect();
            let line = Track(&means);
            for i in (l.start..l.end).filter(calm) {
                let distance = line.at(f64::from(self.gpu[i].x_rel));
                let median = base.get(&self.bucket[i]).copied().unwrap_or(self.values[i] - away[i]);
                out.gpu[i].med_v = (median + distance) as f32;
            }
        }
        out
    }

    /// The median of all ranks, without its own noise: straight between the means of `grain`
    /// buckets, except where that misses it by more than a rank typically does.
    fn base(&self, grain: i64, typical: f64) -> HashMap<i64, f64> {
        let known: Vec<(i64, f64)> = self.medians.iter().copied().filter(|m| !m.1.is_nan()).collect();
        let of = |b: i64| (b - self.origin).div_euclid(self.width * grain);
        let means: Vec<(f64, f64)> = known
            .chunk_by(|a, b| of(a.0) == of(b.0))
            .map(|c| {
                let n = c.len() as f64;
                (c.iter().map(|m| m.0 as f64).sum::<f64>() / n, c.iter().map(|m| m.1).sum::<f64>() / n)
            })
            .collect();
        let line = Track(&means);
        known
            .iter()
            .map(|(b, m)| {
                let calm = line.at(*b as f64);
                (*b, if (calm - m).abs() <= typical { calm } else { *m })
            })
            .collect()
    }

    /// Rows of `l` in groups of `grain` buckets. A short rest at either end joins its neighbour:
    /// the mean of two samples next to means of sixteen looks like the rank had moved.
    fn stretches(&self, l: &Line, grain: i64) -> Vec<std::ops::Range<usize>> {
        let of = |i: usize| (self.bucket[i] - self.origin).div_euclid(self.width * grain.max(1));
        let mut out: Vec<std::ops::Range<usize>> = vec![];
        for i in l.start..l.end {
            match out.last_mut() {
                Some(r) if of(r.start) == of(i) => r.end = i + 1,
                _ => out.push(i..i + 1),
            }
        }
        if let [.., before, last] = &mut out[..]
            && last.len() * 2 < before.len()
        {
            before.end = last.end;
            out.pop();
        }
        if let [first, next, ..] = &mut out[..]
            && first.len() * 2 < next.len()
        {
            next.start = first.start;
            out.remove(0);
        }
        out
    }

    /// Whether at least two ranks have numbers to compare.
    pub fn comparable(&self) -> bool {
        let mut with = self.lines.iter().filter(|l| self.values[l.start..l.end].iter().any(|v| !v.is_nan()));
        with.next().is_some_and(|first| with.any(|l| l.writer != first.writer))
    }

    /// `abandoned(attempt)` is the first step a later attempt replaced; ranks end there.
    pub fn build(ranks: &Ranks, metric: i32, hits: &[Hit], abandoned: impl Fn(i32) -> Option<i64>) -> Self {
        let width = ranks.width;
        let lines = ranks.of(metric);
        let cut = |a: Option<i32>| a.and_then(&abandoned).unwrap_or(i64::MAX);
        let mut by_bucket: Vec<(i64, f64)> = vec![];
        for l in lines {
            let live = l.rows.clone().filter(|r| ranks.bucket[*r] < cut(l.attempt));
            by_bucket.extend(live.map(|r| (ranks.bucket[r], ranks.last[r])));
        }
        by_bucket.sort_unstable_by_key(|b| b.0);
        let medians: Vec<(i64, f64)> = by_bucket
            .chunk_by(|a, b| a.0 == b.0)
            .map(|c| (c[0].0, median(&mut c.iter().map(|v| v.1).collect()).unwrap_or(f64::NAN)))
            .collect();
        let median_at = |bucket: i64| medians.binary_search_by_key(&bucket, |m| m.0).map_or(f64::NAN, |i| medians[i].1);
        let mut spikes: Vec<(i32, i64)> = hits
            .iter()
            .filter(|h| h.metric == metric && !h.is_nan)
            .map(|h| (h.writer, h.step.div_euclid(width) * width))
            .collect();
        spikes.sort_unstable();
        let mut out = Self {
            metric,
            width,
            origin: medians.first().map_or(0, |m| m.0),
            medians: medians.clone(),
            ..Self::default()
        };
        for l in lines {
            let start = out.gpu.len();
            for r in l.rows.clone().filter(|r| ranks.bucket[*r] < cut(l.attempt)) {
                let bucket = ranks.bucket[r];
                let (lo, hi, med) = (ranks.min[r], ranks.max[r], median_at(bucket));
                // The last sample stands for the bucket unless this rank spiked in it.
                let spiked = spikes.binary_search(&(l.writer, bucket)).is_ok();
                let v = if spiked || ranks.last[r].is_nan() { hi } else { ranks.last[r] };
                let zero = |v: f64| if v.is_nan() { 0.0 } else { v as f32 };
                let mut flags = 0;
                if hi.is_nan() {
                    flags |= FLAG_ALL_NAN;
                }
                if ranks.nan_count[r] > 0 {
                    flags |= FLAG_HAS_NAN;
                }
                out.gpu.push(BandBucketGpu {
                    x_rel: center(bucket - out.origin, width) as f32,
                    min_v: zero(lo),
                    max_v: zero(hi),
                    med_v: zero(v),
                    flags,
                    count: 1,
                    nan_count: ranks.nan_count[r].clamp(0, i64::from(u32::MAX)) as u32,
                    _pad: 0,
                });
                out.bucket.push(bucket);
                out.values.push(v);
                out.strays.push(if med.is_nan() || hi.is_nan() { 0.0 } else { (hi - med).max(med - lo) });
            }
            let end = out.gpu.len();
            if start == end {
                continue;
            }
            out.lines.push(Line { writer: l.writer, attempt: l.attempt, start, end });
            out.gpu.push(BandBucketGpu { flags: FLAG_ALL_NAN, ..BandBucketGpu::default() });
            out.bucket.push(i64::MAX);
            out.values.push(f64::NAN);
            out.strays.push(0.0);
        }
        out
    }

    fn visible(&self, l: &Line, v: Viewport) -> std::ops::Range<usize> {
        let b = &self.bucket[l.start..l.end];
        let from = b.partition_point(|s| ((s + self.width) as f64) <= v.start);
        let to = b.partition_point(|s| (*s as f64) < v.end);
        l.start + from..l.start + to.max(from)
    }

    /// Up to five writers, the furthest strays in view first. `pinned` always leads.
    pub fn outliers(&self, v: Viewport, pinned: Option<i32>) -> Vec<i32> {
        let mut score: Vec<(i32, f64)> = vec![];
        for l in &self.lines {
            let stray = self.strays[self.visible(l, v)].iter().copied().fold(0.0, f64::max);
            match score.iter_mut().find(|s| s.0 == l.writer) {
                Some(s) => s.1 = s.1.max(stray),
                None => score.push((l.writer, stray)),
            }
        }
        score.retain(|s| s.1 > 0.0 || pinned == Some(s.0));
        score.sort_by(|a, b| {
            let first = |w: i32| pinned == Some(w);
            first(b.0).cmp(&first(a.0)).then(b.1.total_cmp(&a.1)).then(a.0.cmp(&b.0))
        });
        score.into_iter().take(OUTLIERS).map(|s| s.0).collect()
    }

    /// `(value, median)` of one writer at `step`.
    pub fn at(&self, writer: i32, step: f64) -> Option<(f64, f64)> {
        let lines = self.lines.iter().filter(|l| l.writer == writer);
        // Attempts overlap; the latest one that has started by `step` speaks for the rank.
        let l = lines.filter(|l| self.bucket[l.start] as f64 <= step).max_by_key(|l| self.bucket[l.start])?;
        let i = self.bucket[l.start..l.end].partition_point(|b| (*b as f64) <= step);
        let at = l.start + i.saturating_sub(1);
        let m = self.medians.binary_search_by_key(&self.bucket[at], |m| m.0).ok()?;
        Some((self.values[at], self.medians[m].1))
    }
}

/// Straight lines between `(x, y)` points, level beyond both ends.
struct Track<'a>(&'a [(f64, f64)]);

impl Track<'_> {
    fn at(&self, x: f64) -> f64 {
        let next = self.0.partition_point(|p| p.0 < x);
        match (next.checked_sub(1).map(|p| self.0[p]), self.0.get(next)) {
            (Some(a), Some(b)) => a.1 + (b.1 - a.1) * (x - a.0) / (b.0 - a.0),
            (Some(a), None) => a.1,
            (None, Some(b)) => b.1,
            (None, None) => 0.0,
        }
    }
}

impl Drawing {
    /// Lowest and highest point in view.
    pub fn extent(&self, v: Viewport) -> Option<(f64, f64)> {
        let (from, to) = ((v.start - self.origin as f64) as f32, (v.end - self.origin as f64) as f32);
        let points = self.gpu.iter().filter(|g| g.flags & FLAG_ALL_NAN == 0 && (from..=to).contains(&g.x_rel));
        let (lo, hi) = points
            .map(|g| f64::from(g.med_v))
            .fold((f64::INFINITY, f64::NEG_INFINITY), |(a, b), v| (a.min(v), b.max(v)));
        (lo <= hi).then_some((lo, hi))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use trk_viz_data::series::RankLine;

    /// 64 ranks over 50 buckets of 2 steps. Rank 7 spikes once, rank 9 drifts, rank 3 goes NaN.
    fn ranks() -> Ranks {
        let mut r = Ranks { width: 2, ..Ranks::default() };
        for w in 0..64 {
            let start = r.bucket.len();
            for b in 0..50 {
                let base = 1.0 + f64::from(w % 8) * 1e-3 + if w == 9 { f64::from(b) * 0.01 } else { 0.0 };
                let nan = w == 3 && b == 20;
                r.bucket.push(i64::from(b) * 2);
                r.last.push(if nan { f64::NAN } else { base });
                r.min.push(if nan { f64::NAN } else { base - 1e-4 });
                r.max.push(if nan {
                    f64::NAN
                } else if w == 7 && b == 30 {
                    84.21
                } else {
                    base + 1e-4
                });
                r.nan_count.push(if nan { 2 } else { 0 });
            }
            r.lines.push(RankLine { metric: 1, writer: w, attempt: None, rows: start..r.bucket.len() });
        }
        r
    }

    #[test]
    fn the_guilty_rank_leads_where_it_strayed() {
        let hits = [Hit { metric: 1, step: 61, writer: 7, attempt: 1, value: 84.21, is_nan: false }];
        let r = RankLines::build(&ranks(), 1, &hits, |_| None);
        assert_eq!((r.lines.len(), r.gpu.len()), (64, 64 * 51));
        let all = Viewport::new(0.0, 100.0);
        assert_eq!(r.outliers(all, None)[..2], [7, 9]);
        assert_eq!(r.outliers(all, None).len(), OUTLIERS);
        // Out of view, out of mind.
        let early = Viewport::new(0.0, 40.0);
        assert_eq!(r.outliers(early, None)[0], 9);
        assert!(!r.outliers(early, None).contains(&7));
        let pinned = r.outliers(early, Some(42));
        assert_eq!((pinned[0], pinned[1]), (42, 9));

        // The line shows the spike and the readout has its exact value.
        let (v, med) = r.at(7, 61.0).unwrap();
        assert_eq!(v, 84.21);
        assert!((med - 1.004).abs() < 1e-9, "{med}");
        let drawn = r.draw(1);
        assert_eq!((drawn.gpu.len(), &drawn.lines), (r.gpu.len(), &r.lines));
        assert!((drawn.extent(all).unwrap().1 - 84.21).abs() < 1e-4);
        assert!(drawn.extent(early).unwrap().1 < 2.0);
        assert!(r.comparable() && !RankLines::build(&ranks(), 2, &[], |_| None).comparable());
    }

    #[test]
    fn averaging_keeps_spikes_drifts_shapes_and_gaps() {
        // The same ranks on a falling curve, each with its own noise.
        let mut noisy = ranks();
        for i in 0..noisy.last.len() {
            let (w, b) = (i / 50, (i % 50) as f64);
            let noise = if (w * 7 + i % 50 * 13) % 2 == 0 { 0.02 } else { -0.02 };
            for c in [&mut noisy.last, &mut noisy.min, &mut noisy.max] {
                c[i] += noise + 10.0 / (1.0 + b);
            }
        }
        let hits = [Hit { metric: 1, step: 61, writer: 7, attempt: 1, value: 84.21, is_nan: false }];
        let r = RankLines::build(&noisy, 1, &hits, |_| None);
        assert_eq!((r.grain(Viewport::new(0.0, 100.0), 400.0), r.grain(Viewport::new(0.0, 100.0), 50.0)), (1, 4));
        let d = r.draw(16);
        assert_eq!((d.gpu.len(), &d.lines), (r.gpu.len(), &r.lines));
        let of = |g: &[BandBucketGpu], w: i32| -> Vec<f32> {
            let l = r.lines.iter().find(|l| l.writer == w).unwrap();
            g[l.start..l.end].iter().map(|g| g.med_v).collect()
        };
        assert_eq!(of(&d.gpu, 7).iter().filter(|v| **v > 80.0).count(), 1, "the spike is still one bucket wide");
        assert_eq!(of(&d.gpu, 7)[30], of(&r.gpu, 7)[30]);
        let curve = |b: usize| 1.0 + 10.0 / (1.0 + b as f32);
        assert!((of(&d.gpu, 0)[0] - curve(0)).abs() < 0.05, "the steep start keeps its shape");
        assert!(of(&d.gpu, 9)[49] - curve(49) > 0.3, "a drift is not averaged away");
        let wiggle = |v: Vec<f32>| v.windows(2).map(|w| (w[0] - w[1]).abs()).skip(40).sum::<f32>();
        assert!(wiggle(of(&d.gpu, 12)) < wiggle(of(&r.gpu, 12)), "the noise is");
        assert_eq!(d.gpu[r.lines[3].start + 20], r.gpu[r.lines[3].start + 20], "a NaN stays a gap");
    }

    #[test]
    fn ranks_never_connect_to_each_other() {
        let r = RankLines::build(&ranks(), 1, &[], |_| None);
        for w in r.lines.windows(2) {
            assert_eq!(w[1].start, w[0].end + 1);
            assert_eq!(r.gpu[w[0].end].flags, FLAG_ALL_NAN);
        }
        assert_eq!(r.gpu[r.lines[3].start + 20].flags, FLAG_ALL_NAN | FLAG_HAS_NAN);
        assert!(r.gpu.iter().all(|g| g.med_v.is_finite()));
    }

    #[test]
    fn a_rewound_attempt_stops_at_the_rewind() {
        let mut x = Ranks { width: 1, ..Ranks::default() };
        for (attempt, from, to, v) in [(4, 0, 20, 5.0), (5, 10, 30, 1.0)] {
            let start = x.bucket.len();
            for b in from..to {
                x.bucket.push(b);
                for c in [&mut x.last, &mut x.min, &mut x.max] {
                    c.push(v);
                }
                x.nan_count.push(0);
            }
            let rows = start..x.bucket.len();
            x.lines.push(RankLine { metric: 1, writer: 7, attempt: Some(attempt), rows });
        }
        let r = RankLines::build(&x, 1, &[], |a| (a == 4).then_some(10));
        assert_eq!(r.lines.iter().map(|l| (l.start, l.end)).collect::<Vec<_>>(), [(0, 10), (11, 31)]);
        assert_eq!((r.at(7, 5.0), r.at(7, 15.0)), (Some((5.0, 5.0)), Some((1.0, 1.0))));
        assert_eq!(r.at(8, 5.0), None);
        assert!(RankLines::build(&x, 2, &[], |_| None).lines.is_empty());
    }
}
