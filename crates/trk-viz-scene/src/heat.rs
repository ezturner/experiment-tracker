//! Heatmaps as the cells the quantizing kernel colors.

use crate::{
    Viewport,
    axis::ticks,
    link::Colormap,
    moe::{self, DEAD_BELOW, Matrix},
};
use trk_shaders::{HeatmapUniforms, MASK_DEAD, MASK_NAN, MASK_NORMAL};
use trk_viz_data::series::LayerGrid;

/// Row-major cells. Rows are padded to [`Cells::stride`], so a row of colors can be copied into a
/// texture as it is.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Cells {
    pub rows: usize,
    pub columns: usize,
    pub stride: usize,
    pub values: Vec<f32>,
    pub masks: Vec<u32>,
}

/// Bytes per row of a texture copy must be a multiple of 256: 64 colors.
const ROW_CELLS: usize = 64;

impl Cells {
    fn reset(&mut self, rows: usize, columns: usize) {
        (self.rows, self.columns, self.stride) = (rows, columns, columns.next_multiple_of(ROW_CELLS));
        self.values.clear();
        self.values.resize(rows * self.stride, 0.0);
        self.masks.clear();
        self.masks.resize(rows * self.stride, MASK_DEAD);
    }

    /// The whole grid, laid out by `t`. Each cell takes the largest value it covers, so a one-step
    /// explosion never falls between two pixels. A cell with any NaN shows it.
    pub fn layers(&mut self, g: &LayerGrid, t: Tiling, scale: &Scale) {
        self.reset(g.layers.len(), t.columns);
        for row in 0..self.rows {
            for c in 0..g.columns.div_ceil(t.stride) {
                // From the sample that still stands where the cell begins to its last bucket.
                let from = g.shown(c * t.stride);
                let to = ((c + 1) * t.stride).min(g.columns);
                let (mut top, mut seen, mut nans) = (f64::NEG_INFINITY, 0, 0);
                for i in g.cell(row, from)..g.cell(row, from) + (to - from) {
                    top = top.max(g.values[i]);
                    seen += g.count[i];
                    nans += g.nan_count[i];
                }
                let out = row * self.stride + 1 + c;
                if nans > 0 {
                    self.masks[out] = MASK_NAN;
                } else if seen > 0 && top.is_finite() {
                    self.values[out] = scale.of(top) as f32;
                    self.masks[out] = MASK_NORMAL;
                }
            }
        }
    }

    /// Experts, one cell each. Dead ones are masked.
    pub fn experts(&mut self, m: &Matrix, map: Colormap) {
        self.reset(m.layers.len(), m.experts);
        for (row, ratios) in m.ratio.chunks_exact(m.experts.max(1)).enumerate() {
            for (e, ratio) in ratios.iter().enumerate().filter(|(_, r)| **r >= DEAD_BELOW) {
                self.values[row * self.stride + e] = moe::color_value(map, *ratio) as f32;
                self.masks[row * self.stride + e] = MASK_NORMAL;
            }
        }
    }

    pub fn len(&self) -> usize {
        self.values.len()
    }
    pub fn is_empty(&self) -> bool {
        self.values.is_empty()
    }
}

/// How a layer grid lies in its texture: a cell for every `stride` buckets, and one without data at
/// either end for what is before and after them. Panning only moves the window over it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Tiling {
    pub stride: usize,
    /// Cells across, with both ends.
    pub columns: usize,
}

impl Tiling {
    /// As fine as it can be while every cell of `v` still gets one of its `pixels`, and no more than
    /// `limit` cells across.
    pub fn new(g: &LayerGrid, v: Viewport, pixels: usize, limit: usize) -> Self {
        let buckets = v.span() / g.width as f64;
        // Not one more for the last digit, which changes from place to place.
        let sharp = (buckets / pixels.max(1) as f64 * (1.0 - 1e-9)).ceil() as usize;
        let stride = sharp.max(g.columns.div_ceil(limit.saturating_sub(2).max(1))).max(1);
        Self { stride, columns: g.columns.div_ceil(stride) + 2 }
    }
    /// Where `v` begins in the texture and how wide it is, as shares of the texture's width.
    pub fn window(&self, g: &LayerGrid, v: Viewport) -> [f32; 2] {
        let cell = (g.width * self.stride as i64) as f64;
        let at = |step: f64| (1.0 + (step - g.first as f64) / cell) / self.columns as f64;
        [at(v.start) as f32, (v.span() / cell / self.columns as f64) as f32]
    }
}

/// Lowest and highest value of the whole grid: a scale that holds still while panning.
pub fn extent(g: &LayerGrid) -> Option<(f64, f64)> {
    let finite = g.values.iter().copied().filter(|v| v.is_finite());
    let (lo, hi) = finite.fold((f64::INFINITY, f64::NEG_INFINITY), |(a, b), v| (a.min(v), b.max(v)));
    (lo <= hi).then_some((lo, hi))
}

/// The layer that stands out most from the others at one step.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Peak {
    pub row: usize,
    pub column: usize,
    pub value: f64,
    /// Times the median layer at the same step.
    pub times: f64,
}

/// A layer this many times above the others is worth pointing at.
const STANDS_OUT: f64 = 3.0;

/// For each column of `g`, the layer furthest above the median, where that is far enough to matter.
pub fn peaks(g: &LayerGrid) -> Vec<Peak> {
    let of = |column: usize| {
        let median = g.median(column).filter(|m| *m > 0.0)?;
        let rows = (0..g.layers.len()).map(|r| (r, g.values[g.cell(r, column)])).filter(|(_, v)| v.is_finite());
        let (row, value) = rows.max_by(|a, b| a.1.total_cmp(&b.1))?;
        Some(Peak { row, column, value, times: value / median }).filter(|p| p.times >= STANDS_OUT)
    };
    (0..g.columns).filter_map(of).collect()
}

/// The strongest of `peaks` whose steps begin inside `v`.
pub fn strongest(g: &LayerGrid, peaks: &[Peak], v: Viewport) -> Option<Peak> {
    let inside = peaks.iter().filter(|p| v.contains((g.first + p.column as i64 * g.width) as f64));
    inside.copied().max_by(|a, b| a.times.total_cmp(&b.times))
}

/// From values to colors: logarithmic where the data allows it. Norms differ by factors, and one
/// that explodes would otherwise leave all others black.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Scale {
    pub lo: f64,
    pub hi: f64,
    pub log: bool,
}

impl Scale {
    pub fn new((lo, hi): (f64, f64)) -> Self {
        Self { lo, hi, log: lo > 0.0 && hi / lo > 3.0 }
    }
    /// What the kernel gets for `v`.
    fn of(&self, v: f64) -> f64 {
        if self.log { v.max(self.lo).ln() } else { v }
    }
    /// The ends of the scale as the kernel gets them.
    pub fn ends(&self) -> (f64, f64) {
        (self.of(self.lo), self.of(self.hi))
    }
    /// 0 at the lowest color, 1 at the highest.
    pub fn fraction(&self, v: f64) -> f64 {
        let (a, b) = self.ends();
        if b > a { (self.of(v) - a) / (b - a) } else { 0.0 }
    }
    /// Round values inside the scale: 2, 5, 10, 20 … on a logarithmic one.
    pub fn ticks(&self) -> Vec<f64> {
        if !self.log {
            return ticks(self.lo, self.hi, 4).0;
        }
        let decades = self.lo.log10().floor() as i32..=self.hi.log10().ceil() as i32;
        // Several decades have no room for more than their beginnings.
        let steps: &[f64] = if self.hi / self.lo > 300.0 { &[1.0] } else { &[1.0, 2.0, 5.0] };
        let all = decades.flat_map(|d| steps.iter().map(move |s| s * 10f64.powi(d)));
        all.filter(|v| *v > self.lo && *v < self.hi).collect()
    }
}

/// `map` over `lo..hi`, for `cells` cells.
pub fn uniforms(cells: &Cells, map: Colormap, (lo, hi): (f64, f64)) -> HeatmapUniforms {
    HeatmapUniforms {
        rows: cells.rows as u32,
        cols: cells.stride as u32,
        v_min: lo as f32,
        v_max: hi as f32,
        colormap: u32::from(map != Colormap::Inferno),
        ..HeatmapUniforms::default()
    }
}

/// The color scale itself, `n` steps from low to high, through the same kernel as the cells.
pub fn ramp(map: Colormap, n: usize) -> Vec<u32> {
    let values: Vec<f32> = (0..n).map(|i| i as f32 / (n - 1).max(1) as f32).collect();
    let cells = Cells { rows: 1, columns: n, stride: n, masks: vec![MASK_NORMAL; n], values };
    let mut out = vec![0; n];
    let u = uniforms(&cells, map, (0.0, 1.0));
    trk_shaders::run_heatmap_quantize_cpu(&u, &cells.values, &cells.masks, &mut out);
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Two layers, 1,000 buckets of 4 steps from step 400. One bucket explodes, one is NaN, and
    /// steps 2,400 to 2,800 are missing.
    fn grid() -> LayerGrid {
        let columns = 1000;
        let mut g = LayerGrid { width: 4, layers: vec![0, 31], first: 400, columns, ..LayerGrid::default() };
        for row in 0..2 {
            for c in 0..columns {
                let missing = (500..600).contains(&c);
                let nan = row == 1 && c == 300;
                let v = if row == 1 && c == 123 { 14.8 } else { 1.0 };
                g.values.push(if missing || nan { f64::NAN } else { v });
                g.count.push(if missing { 0 } else { 256 });
                g.nan_count.push(i64::from(nan) * 256);
            }
        }
        g
    }

    /// The cell the GPU picks for each pixel.
    fn sampled(g: &LayerGrid, v: Viewport, pixels: usize) -> (Tiling, Vec<usize>) {
        let t = Tiling::new(g, v, pixels, 8192);
        let [start, span] = t.window(g, v);
        let at = |p: usize| start + (p as f32 + 0.5) / pixels as f32 * span;
        (t, (0..pixels).map(|p| (at(p) * t.columns as f32).clamp(0.0, t.columns as f32 - 1.0) as usize).collect())
    }

    #[test]
    fn every_bucket_reaches_a_pixel() {
        let g = grid();
        for (v, pixels) in [
            (Viewport::new(0.0, 4400.0), 333),
            (Viewport::new(0.0, 4400.0), 1100),
            (Viewport::new(400.0, 4400.0), 7),
            (Viewport::new(1234.5, 1834.5), 91),
        ] {
            let (t, seen) = sampled(&g, v, pixels);
            let start = |b: usize| (g.first + b as i64 * g.width) as f64;
            for b in (0..g.columns).filter(|b| start(*b) >= v.start && start(*b) < v.end) {
                let (from, to) = (b / t.stride * t.stride, (b / t.stride + 1) * t.stride);
                if start(from) >= v.start && start(to) <= v.end {
                    assert!(seen.contains(&(1 + b / t.stride)), "bucket {b} is lost at {pixels} pixels");
                }
            }
            assert!(seen.is_sorted());
        }
        // Zoomed in past the buckets, each fills several pixels.
        let (t, seen) = sampled(&g, Viewport::new(400.0, 440.0), 100);
        assert_eq!(t, Tiling { stride: 1, columns: 1002 });
        assert!((0..100).all(|p| seen[p] == 1 + p / 10));
        // Before the data and after it there are only the empty ends.
        assert!(sampled(&g, Viewport::new(0.0, 390.0), 50).1.iter().all(|c| *c == 0));
        let (t, seen) = sampled(&g, Viewport::new(4500.0, 9000.0), 50);
        assert!(seen.iter().all(|c| *c == t.columns - 1), "{t:?} {seen:?}");
    }

    #[test]
    fn panning_moves_the_window_and_leaves_the_cells_alone() {
        let g = grid();
        let of = |start: f64| {
            let v = Viewport::new(start, start + 1160.0);
            (Tiling::new(&g, v, 290, 8192), Tiling::new(&g, v, 290, 8192).window(&g, v))
        };
        let (home, at) = of(400.0);
        assert_eq!((home.stride, at[0]), (1, 1.0 / 1002.0));
        for i in 0..100 {
            let (t, w) = of(400.0 + f64::from(i) * 7.3);
            assert_eq!((t, w[1]), (home, at[1]));
            assert!(w[0] >= at[0]);
        }
        // A device with small textures gets coarser cells, never fewer steps.
        let small = Tiling::new(&g, Viewport::new(400.0, 440.0), 100, 256);
        assert!(small.columns <= 256 && (small.columns - 2) * small.stride >= g.columns, "{small:?}");
    }

    #[test]
    fn norms_get_a_logarithmic_scale() {
        let s = Scale::new((1.3, 14.8));
        assert_eq!((s.log, s.fraction(1.3), s.fraction(14.8)), (true, 0.0, 1.0));
        assert!((s.fraction(4.386) - 0.5).abs() < 1e-3, "the geometric middle");
        assert_eq!(s.ticks(), [2.0, 5.0, 10.0]);
        assert_eq!(Scale::new((1.3, 4596.0)).ticks(), [10.0, 100.0, 1000.0]);
        let flat = Scale::new((-1.0, 3.0));
        assert_eq!((flat.log, flat.fraction(1.0), flat.ticks()), (false, 0.5, vec![-1.0, 0.0, 1.0, 2.0, 3.0]));
        assert_eq!(Scale::new((0.0, 0.0)).fraction(0.0), 0.0);

        let mut cells = Cells::default();
        cells.layers(&grid(), Tiling { stride: 11, columns: 93 }, &Scale::new((1.0, 14.8)));
        let top = cells.values.iter().copied().fold(0.0, f32::max);
        assert!((f64::from(top) - 14.8f64.ln()).abs() < 1e-6);
    }

    #[test]
    fn the_layer_that_leaves_the_others_behind_is_found() {
        // Three layers over four buckets of ten steps. All of them jump at first, one alone later.
        let values = [[9.0, 1.0, 1.0, f64::NAN], [9.5, 1.1, 6.0, 1.0], [9.0, 1.0, 1.2, 1.0]].concat();
        let g = LayerGrid { width: 10, layers: vec![0, 1, 2], columns: 4, values, ..LayerGrid::default() };
        let found = peaks(&g);
        assert_eq!(found, [Peak { row: 1, column: 2, value: 6.0, times: 5.0 }]);
        assert_eq!(strongest(&g, &found, Viewport::new(0.0, 40.0)), Some(found[0]));
        assert_eq!(strongest(&g, &found, Viewport::new(0.0, 20.0)), None);
    }

    #[test]
    fn explosions_nans_and_gaps_survive_any_width() {
        let g = grid();
        let mut cells = Cells::default();
        for pixels in [100, 348, 1160] {
            let v = Viewport::new(0.0, 4400.0);
            let t = Tiling::new(&g, v, pixels, 8192);
            cells.layers(&g, t, &Scale { lo: 1.0, hi: 14.8, log: false });
            assert_eq!((cells.rows, cells.columns, cells.stride % 64), (2, t.columns, 0));
            let second = &cells.values[cells.stride..];
            assert_eq!(second.iter().copied().fold(0.0, f32::max), 14.8);
            assert!(cells.values[..cells.stride].iter().all(|v| *v <= 1.0), "the other layer stays calm");
            assert!(
                cells.masks[cells.stride..].contains(&MASK_NAN) && !cells.masks[..cells.stride].contains(&MASK_NAN)
            );
            // Step 2,600 is missing, and both ends hold nothing.
            let gap = 1 + 550 / t.stride;
            assert_eq!([gap, 0, t.columns - 1].map(|c| cells.masks[c]), [MASK_DEAD; 3]);
        }
        assert_eq!(extent(&g), Some((1.0, 14.8)));
        assert_eq!(extent(&LayerGrid::default()), None);
    }

    #[test]
    fn dead_experts_are_masked_and_the_ramp_ends_differ() {
        let mut m = Matrix { layers: vec![19], experts: 4, ..Matrix::default() };
        m.ratio = vec![0.0, 1.0, 2.0, 1.0];
        let mut cells = Cells::default();
        cells.experts(&m, Colormap::LogRatio);
        assert_eq!(cells.masks[..5], [MASK_DEAD, MASK_NORMAL, MASK_NORMAL, MASK_NORMAL, MASK_DEAD]);
        assert_eq!(cells.values[..4], [0.0, 0.0, 1.0, 0.0]);
        let u = uniforms(&cells, Colormap::Inferno, moe::color_range(Colormap::Inferno));
        assert_eq!((u.rows, u.cols, u.colormap), (1, 64, 0));
        for map in Colormap::ALL {
            let r = ramp(map, 32);
            assert!(r[0] != r[31] && r.len() == 32);
        }
    }
}
