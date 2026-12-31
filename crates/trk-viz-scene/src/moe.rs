//! Reading a routing matrix: imbalance, dead experts, the hottest one, and placement epochs.

use crate::link::Colormap;
use trk_core::{SchemaOrPlacementSpec, api::RunDetail};
use trk_viz_data::series::{Bands, Placement, Routing};

/// An expert that gets less than this share of its layer's mean is dead.
pub const DEAD_BELOW: f64 = 0.01;
/// Imbalance worth a warning.
pub const HIGH_IMBALANCE: f64 = 2.5;
/// Top of the color scale, in multiples of the layer mean.
pub const SCALE_TOP: f64 = 5.0;

/// A stretch of steps with one placement of experts.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Epoch {
    pub first_step: i64,
    /// `logical[slot]` is the expert in that physical slot.
    pub logical: Vec<u32>,
}

/// Placement epochs in step order. A fork that keeps its parent's placement starts no new epoch.
pub fn epochs(placements: &[Placement], d: &RunDetail) -> Vec<Epoch> {
    let mut out: Vec<Epoch> = vec![];
    for p in placements {
        let spec = d.schemas.iter().find(|s| (s.run, s.id) == (p.run, p.id)).map(|s| &s.spec);
        let logical = match spec {
            Some(SchemaOrPlacementSpec::Placement { logical }) => logical.clone(),
            _ => vec![],
        };
        if out.last().is_none_or(|e| e.logical != logical) {
            out.push(Epoch { first_step: p.first_step, logical });
        }
    }
    out
}

/// Index of the epoch that covers `step`.
pub fn epoch_at(epochs: &[Epoch], step: i64) -> usize {
    epochs.partition_point(|e| e.first_step <= step).saturating_sub(1)
}

/// `P1`, or `P0→P1` when the window spans a change.
pub fn epoch_label(epochs: &[Epoch], window: [i64; 2]) -> String {
    let (a, b) = (epoch_at(epochs, window[0]), epoch_at(epochs, window[1] - 1));
    if a == b { format!("P{a}") } else { format!("P{a}→P{b}") }
}

/// Physical slot that holds `expert`.
pub fn physical(e: &Epoch, expert: usize) -> Option<usize> {
    e.logical.iter().position(|l| *l as usize == expert)
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Matrix {
    pub layers: Vec<i32>,
    pub experts: usize,
    pub counts: Vec<u64>,
    /// Count over its layer's mean, row major.
    pub ratio: Vec<f64>,
    pub kpi: Kpi,
}

#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Kpi {
    pub observed_steps: i64,
    /// Peak over mean, averaged over the layers.
    pub imbalance: f64,
    pub dead: usize,
    /// `(row, expert, ratio)` of the largest cell.
    pub hot: Option<(usize, usize, f64)>,
}

impl Matrix {
    pub fn build(r: &Routing) -> Self {
        let mut out =
            Self { layers: r.layers.clone(), experts: r.experts, counts: r.counts.clone(), ..Self::default() };
        out.kpi.observed_steps = r.observed_steps;
        let mut peaks = vec![];
        for row in 0..r.layers.len() {
            let counts = r.row(row);
            // Totals of `u64` counters can pass `u64::MAX`.
            let mean = counts.iter().map(|c| u128::from(*c)).sum::<u128>() as f64 / r.experts.max(1) as f64;
            let ratio = |c: &u64| if mean > 0.0 { *c as f64 / mean } else { 0.0 };
            out.ratio.extend(counts.iter().map(ratio));
            if mean == 0.0 {
                continue;
            }
            let of_row = &out.ratio[row * r.experts..];
            out.kpi.dead += of_row.iter().filter(|v| **v < DEAD_BELOW).count();
            let (expert, peak) =
                of_row.iter().copied().enumerate().max_by(|a, b| a.1.total_cmp(&b.1)).unwrap_or((0, 0.0));
            peaks.push(peak);
            if out.kpi.hot.is_none_or(|h| peak > h.2) {
                out.kpi.hot = Some((row, expert, peak));
            }
        }
        out.kpi.imbalance = peaks.iter().sum::<f64>() / peaks.len().max(1) as f64;
        out
    }

    pub fn cell(&self, row: usize, expert: usize) -> Option<(u64, f64)> {
        let i = (expert < self.experts).then(|| row * self.experts + expert)?;
        Some((*self.counts.get(i)?, *self.ratio.get(i)?))
    }
    /// Share of the layer's tokens.
    pub fn share(&self, ratio: f64) -> f64 {
        ratio / self.experts.max(1) as f64
    }
}

/// Value a cell is colored by, and the ends of the scale.
pub fn color_value(map: Colormap, ratio: f64) -> f64 {
    match map {
        Colormap::LogRatio => ratio.max(1e-9).log2(),
        _ => ratio,
    }
}
pub fn color_range(map: Colormap) -> (f64, f64) {
    match map {
        Colormap::LogRatio => (-SCALE_TOP.log2(), SCALE_TOP.log2()),
        _ => (0.0, SCALE_TOP),
    }
}

/// Sample-weighted mean of a metric's bucket medians inside `[a, b)`.
pub fn window_mean(bands: &Bands, metric: i32, window: [i64; 2]) -> Option<f64> {
    let (mut sum, mut n) = (0.0, 0.0);
    for b in bands.of(metric) {
        for i in 0..b.len() {
            let inside = b.bucket[i] + bands.width > window[0] && b.bucket[i] < window[1];
            if inside && !b.median[i].is_nan() {
                sum += b.median[i] * b.count[i] as f64;
                n += b.count[i] as f64;
            }
        }
    }
    (n > 0.0).then(|| sum / n)
}

/// The last few percent of a run, starting at a round step.
pub fn default_window(last_step: i64) -> [i64; 2] {
    let (end, span) = (last_step + 1, (last_step + 1) as f64 * 0.035);
    if span < 1.0 {
        return [0, end.max(1)];
    }
    let round = 10f64.powf(span.log10().floor());
    [(((end as f64 - span) / round).round() * round).clamp(0.0, (end - 1) as f64) as i64, end]
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::panels::tests::{band, detail};
    use trk_core::api::SchemaInfo;

    fn routing() -> Routing {
        // Layer 0 is even; layer 19 has a dead expert 2 and a hot expert 3.
        let counts = vec![100, 100, 100, 100, 95, 95, 0, 210];
        Routing { layers: vec![0, 19], experts: 4, counts, observed_steps: 104, ..Routing::default() }
    }

    #[test]
    fn kpis_find_the_hot_and_the_dead() {
        let m = Matrix::build(&routing());
        assert_eq!((m.kpi.dead, m.kpi.observed_steps), (1, 104));
        assert_eq!(m.kpi.hot, Some((1, 3, 2.1)));
        assert!((m.kpi.imbalance - 1.55).abs() < 1e-12);
        assert_eq!(m.cell(1, 3), Some((210, 2.1)));
        assert_eq!((m.cell(1, 4), m.cell(2, 0)), (None, None));
        assert!((m.share(2.1) - 0.525).abs() < 1e-12);
        // Sums past u64::MAX do not wrap.
        let big = Routing { layers: vec![0], experts: 2, counts: vec![u64::MAX; 2], ..Routing::default() };
        assert_eq!(Matrix::build(&big).ratio, [1.0, 1.0]);
        // A layer without tokens has no imbalance to report.
        let idle = Routing { layers: vec![0], experts: 2, counts: vec![0, 0], ..Routing::default() };
        assert_eq!(Matrix::build(&idle).kpi, Kpi::default());
        assert_eq!(Matrix::build(&Routing::default()).kpi.hot, None);
    }

    #[test]
    fn epochs_follow_the_placement_not_the_run() {
        let mut d = detail(&["moe/layer_0/expert_counts"]);
        for (run, id, logical) in [(1, 2, vec![0, 1, 2]), (1, 3, vec![2, 0, 1]), (2, 3, vec![2, 0, 1])] {
            d.schemas.push(SchemaInfo { run, id, spec: SchemaOrPlacementSpec::Placement { logical } });
        }
        let at = |first_step, run, id| Placement { first_step, run, id };
        let e = epochs(&[at(0, 1, 2), at(318_464, 1, 3), at(390_272, 2, 3)], &d);
        assert_eq!(e.iter().map(|e| e.first_step).collect::<Vec<_>>(), [0, 318_464]);
        assert_eq!(epoch_label(&e, [380_000, 393_217]), "P1");
        assert_eq!(epoch_label(&e, [300_000, 393_217]), "P0→P1");
        assert_eq!(epoch_label(&e, [300_000, 318_464]), "P0", "the end is exclusive");
        assert_eq!((physical(&e[1], 0), physical(&e[1], 9)), (Some(1), None));
        assert_eq!(epoch_label(&[], [0, 1]), "P0");
    }

    #[test]
    fn the_first_window_is_the_end_of_the_run_from_a_round_step() {
        assert_eq!(default_window(393_216), [380_000, 393_217]);
        for last in [0, 1, 50, 999, 32_768, 7_000_000] {
            let [a, b] = default_window(last);
            assert!(a < b && a >= 0 && b == last + 1, "{last}: {a}..{b}");
        }
    }

    #[test]
    fn the_drop_rate_is_weighted_by_samples() {
        let mut b =
            band(None, &[(0, 0.0, 0.5, 1.0), (10, 0.0, 0.1, 1.0), (20, 0.0, 0.3, 1.0), (30, f64::NAN, f64::NAN, 1.0)]);
        b.count = vec![1, 1, 3, 1];
        let bands = Bands { width: 10, series: vec![b] };
        assert!((window_mean(&bands, 1, [10, 40]).unwrap() - 0.25).abs() < 1e-12);
        assert_eq!(window_mean(&bands, 1, [100, 200]), None);
        assert_eq!(window_mean(&bands, 2, [0, 40]), None);
        assert_eq!(color_value(Colormap::LogRatio, 2.0), 1.0);
        assert!(color_value(Colormap::LogRatio, 0.0).is_finite());
        assert_eq!(color_range(Colormap::Inferno), (0.0, 5.0));
    }
}
