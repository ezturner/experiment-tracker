//! Vector chart shapes and quantized heatmap pixel buffers backed by `trk-shaders` CPU kernels.

use crate::theme::{Colors, with_alpha};
use rune::{Color, LineCap, Pixels, Shape};
use std::sync::Arc;
use trk_core::Goal;
use trk_shaders::{
    BandBucketGpu, BandUniforms, CompareUniforms, DecimateUniforms, FLAG_ALL_NAN, FLAG_DELTA_IMPROVE,
    FLAG_DELTA_REGRESS, FLAG_HAS_NAN, FLAG_IS_SPIKE, run_band_vertex_gen_cpu, run_compare_delta_cpu, run_decimate_cpu,
    run_heatmap_quantize_cpu,
};
use trk_viz_data::series::LayerGrid;
use trk_viz_scene::{
    Viewport,
    compare::{Axis, Delta, direction},
    heat::{self, Cells, Scale, Tiling},
    link::Colormap,
    moe::{self, Matrix},
    panels::{Strip, YRange},
};

/// Virtual coordinate box width & height for `Shape::view_box`.
/// Rune stretches `view_box` to fill the element's laid-out rect while keeping stroke widths in points.
pub const PLOT_VB_W: f32 = 400.0;
pub const PLOT_VB_H: f32 = 160.0;
pub const DELTA_VB_H: f32 = 56.0;

/// Maximum decimated buckets per curve so vector shapes stay fast and crisp.
const MAX_PLOT_BUCKETS: usize = 320;

/// Converts normalized device coordinates `[-1, 1]` from `trk-shaders` into `view_box` coordinates.
#[inline]
fn ndc_to_vb(x_ndc: f32, y_ndc: f32, w: f32, h: f32) -> [f32; 2] {
    let x = ((x_ndc + 1.0) * 0.5).clamp(0.0, 1.0) * w;
    let y = ((1.0 - y_ndc) * 0.5).clamp(0.0, 1.0) * h;
    [x, y]
}

/// Decimates visible `BandBucketGpu` buckets via `trk_shaders::run_decimate_cpu` if needed.
fn prepare_buckets(strip: &Strip, v: Viewport) -> Vec<BandBucketGpu> {
    let range = strip.visible(v);
    let visible = &strip.gpu[range];
    if visible.is_empty() {
        return Vec::new();
    }
    if visible.len() <= MAX_PLOT_BUCKETS {
        return visible.to_vec();
    }
    let u = DecimateUniforms {
        n_input: visible.len() as u32,
        n_output: MAX_PLOT_BUCKETS as u32,
        stride_min: 1,
        _pad0: 0,
        x_min: (v.start - strip.origin as f64) as f32,
        x_span: v.span().max(1.0) as f32,
        spike_threshold: 0.0,
        _pad1: 0.0,
    };
    let mut dst = vec![BandBucketGpu::default(); MAX_PLOT_BUCKETS];
    run_decimate_cpu(&u, visible, &mut dst);
    dst
}

/// Draws a single metric overview panel (gridlines, min-max band, median curve, ghosts, spike & NaN marks).
pub fn build_strip_shape(
    strip: &Strip,
    v: Viewport,
    yrange: &YRange,
    series_idx: usize,
    show_ghosts: bool,
    colors: &Colors,
) -> Shape {
    let w = PLOT_VB_W;
    let h = PLOT_VB_H;
    let mut shape = Shape::new();

    // Subtle horizontal gridlines at Y ticks.
    let (y_ticks, _) = yrange.ticks(4);
    let y_span = (yrange.hi - yrange.lo).max(1e-12);
    for tick in &y_ticks {
        let frac = ((tick - yrange.lo) / y_span) as f32;
        if (0.02..=0.98).contains(&frac) {
            let y = (1.0 - frac) * h;
            shape = shape.segment([0.0, y], [w, y], 1.0, LineCap::Butt, colors.grid_subtle);
        }
    }

    // Subtle vertical gridlines at X ticks.
    let x_ticks = trk_viz_scene::axis::step_ticks(v, 4);
    for step in &x_ticks {
        let frac = v.fraction(*step as f64) as f32;
        if (0.02..=0.98).contains(&frac) {
            let x = frac * w;
            shape = shape.segment([x, 0.0], [x, h], 1.0, LineCap::Butt, colors.grid_subtle);
        }
    }

    // Rewound ghost attempts (drawn behind main curve in amber translucent ink).
    if show_ghosts {
        for ghost in &strip.ghosts {
            let mut pts = Vec::new();
            for &(step, val) in &ghost.points {
                if step >= v.start && step <= v.end && val.is_finite() {
                    let x = v.fraction(step) as f32 * w;
                    let y = (1.0 - ((val - yrange.lo) / y_span).clamp(0.0, 1.0) as f32) * h;
                    pts.push([x, y]);
                }
            }
            if pts.len() >= 2 {
                shape = shape.stroke(pts, 1.1, colors.ghost_attempt);
            }
        }
    }

    let buckets = prepare_buckets(strip, v);
    if buckets.is_empty() {
        return shape.view_box(w, h);
    }

    let u = BandUniforms {
        x_min: (v.start - strip.origin as f64) as f32,
        x_span: v.span().max(1.0) as f32,
        y_min: yrange.lo as f32,
        y_span: y_span as f32,
        n_buckets: buckets.len() as u32,
        smooth_window: 1,
        mode_flags: 0,
        _pad: 0,
    };
    let mut band_verts = vec![[0.0_f32; 4]; buckets.len() * 2];
    let mut line_verts = vec![[0.0_f32; 4]; buckets.len()];
    run_band_vertex_gen_cpu(&u, &buckets, &mut band_verts, &mut line_verts);

    // Determine whether the band spans a large share of plot height (use subtler alpha if wide).
    let mut spread_sum = 0.0_f32;
    let mut spread_n = 0usize;
    for i in 0..buckets.len() {
        if (buckets[i].flags & FLAG_ALL_NAN) == 0 {
            let y_lo = band_verts[i * 2][1];
            let y_hi = band_verts[i * 2 + 1][1];
            spread_sum += (y_hi - y_lo).abs() * 0.5;
            spread_n += 1;
        }
    }
    let wide = spread_n > 0 && (spread_sum / spread_n as f32) > 0.35;
    let band_color = colors.band_fill(series_idx, wide);
    let line_color = colors.series_color(series_idx);

    // Emit min-max band quads as triangles (splitting across NaN gaps).
    let mut tri_pts: Vec<[f32; 2]> = Vec::new();
    for i in 0..buckets.len().saturating_sub(1) {
        let a_nan = (buckets[i].flags & FLAG_ALL_NAN) != 0;
        let b_nan = (buckets[i + 1].flags & FLAG_ALL_NAN) != 0;
        if a_nan || b_nan {
            continue;
        }
        let lo0 = ndc_to_vb(band_verts[i * 2][0], band_verts[i * 2][1], w, h);
        let hi0 = ndc_to_vb(band_verts[i * 2 + 1][0], band_verts[i * 2 + 1][1], w, h);
        let lo1 = ndc_to_vb(band_verts[(i + 1) * 2][0], band_verts[(i + 1) * 2][1], w, h);
        let hi1 = ndc_to_vb(band_verts[(i + 1) * 2 + 1][0], band_verts[(i + 1) * 2 + 1][1], w, h);
        if (lo0[1] - hi0[1]).abs() < 0.3 && (lo1[1] - hi1[1]).abs() < 0.3 {
            continue;
        }
        tri_pts.extend_from_slice(&[lo0, hi0, hi1, lo0, hi1, lo1]);
    }
    if !tri_pts.is_empty() {
        shape = shape.triangles(tri_pts, [band_color]);
    }

    // Emit median polyline segments (breaking across FLAG_ALL_NAN gaps).
    let mut seg: Vec<[f32; 2]> = Vec::new();
    for (i, b) in buckets.iter().enumerate() {
        if (b.flags & FLAG_ALL_NAN) != 0 {
            if seg.len() >= 2 {
                shape = shape.stroke(std::mem::take(&mut seg), 1.5, line_color);
            } else {
                seg.clear();
            }
            continue;
        }
        seg.push(ndc_to_vb(line_verts[i][0], line_verts[i][1], w, h));
    }
    if seg.len() >= 2 {
        shape = shape.stroke(seg, 1.5, line_color);
    }

    // Emit spike vertical ticks and NaN markers.
    for (i, b) in buckets.iter().enumerate() {
        let pt = ndc_to_vb(line_verts[i][0], line_verts[i][1], w, h);
        if (b.flags & FLAG_HAS_NAN) != 0 {
            shape = shape.segment([pt[0], 0.0], [pt[0], h], 1.2, LineCap::Butt, colors.nan_vermilion);
        } else if (b.flags & FLAG_IS_SPIKE) != 0 {
            let hi = ndc_to_vb(band_verts[i * 2 + 1][0], band_verts[i * 2 + 1][1], w, h);
            shape =
                shape.segment([hi[0], hi[1]], [hi[0], (hi[1] - 7.0).max(0.0)], 1.6, LineCap::Butt, colors.spike_amber);
        }
    }

    shape.view_box(w, h)
}

/// Draws overlaid multi-run curves for Screen 4 Compare.
pub fn build_compare_overlay_shape(
    strips: &[Option<Arc<Strip>>],
    axis: &Axis,
    v: Viewport,
    yrange: &YRange,
    colors: &Colors,
) -> Shape {
    let w = PLOT_VB_W;
    let h = PLOT_VB_H;
    let mut shape = Shape::new();
    let y_span = (yrange.hi - yrange.lo).max(1e-12);

    // Subtle horizontal gridlines.
    let (y_ticks, _) = yrange.ticks(4);
    for tick in &y_ticks {
        let frac = ((tick - yrange.lo) / y_span) as f32;
        if (0.02..=0.98).contains(&frac) {
            let y = (1.0 - frac) * h;
            shape = shape.segment([0.0, y], [w, y], 1.0, LineCap::Butt, colors.grid_subtle);
        }
    }

    // Fork marker vertical cyan line if inside viewport.
    if let Some(fork) = axis.fork {
        let fx = v.fraction(fork as f64) as f32;
        if (0.0..=1.0).contains(&fx) {
            shape = shape.segment([fx * w, 0.0], [fx * w, h], 1.2, LineCap::Butt, colors.annotation_cyan);
        }
    }

    for (run_idx, strip_opt) in strips.iter().enumerate() {
        let Some(strip) = strip_opt else { continue };
        let own_v = axis.own(run_idx, v);
        let buckets = prepare_buckets(strip, own_v);
        if buckets.is_empty() {
            continue;
        }
        let stroke_color = colors.series_color(run_idx);
        let stroke_w = if run_idx == 0 { 1.7 } else { 1.4 };
        let mut seg: Vec<[f32; 2]> = Vec::new();
        for b in &buckets {
            if (b.flags & FLAG_ALL_NAN) != 0 {
                if seg.len() >= 2 {
                    shape = shape.stroke(std::mem::take(&mut seg), stroke_w, stroke_color);
                } else {
                    seg.clear();
                }
                continue;
            }
            let own_step = strip.origin as f64 + f64::from(b.x_rel);
            let axis_step = axis.place(run_idx, own_step);
            let x = v.fraction(axis_step).clamp(0.0, 1.0) as f32 * w;
            let y = (1.0 - ((f64::from(b.med_v) - yrange.lo) / y_span).clamp(0.0, 1.0) as f32) * h;
            seg.push([x, y]);
        }
        if seg.len() >= 2 {
            shape = shape.stroke(seg, stroke_w, stroke_color);
        }
    }

    shape.view_box(w, h)
}

/// Draws a `B - A` delta strip via `trk_shaders::run_compare_delta_cpu`.
pub fn build_delta_shape(delta: &Delta, v: Viewport, goal: Option<Goal>, colors: &Colors) -> Shape {
    let w = PLOT_VB_W;
    let h = DELTA_VB_H;
    let mut shape = Shape::new();

    let pairs = delta.pairs(v, MAX_PLOT_BUCKETS);
    let vis = pairs.visible(v);
    if vis.is_empty() {
        return shape.view_box(w, h);
    }
    let a = &pairs.a[vis.clone()];
    let b = &pairs.b[vis.clone()];
    let (lo, hi) = trk_viz_scene::compare::delta_range(pairs.points[vis].iter().map(|p| p.1));
    let y_span = (hi - lo).max(1e-12);

    // Zero baseline.
    let y0 = (1.0 - ((0.0 - lo) / y_span).clamp(0.0, 1.0) as f32) * h;
    shape = shape.segment([0.0, y0], [w, y0], 1.0, LineCap::Butt, colors.hairline_strong);

    let u = CompareUniforms {
        x_min: (v.start - pairs.origin as f64) as f32,
        x_span: v.span().max(1.0) as f32,
        y_min: lo as f32,
        y_span: y_span as f32,
        n_buckets: a.len() as u32,
        goal_dir: direction(goal),
        _pad0: 0,
        _pad1: 0,
    };
    let mut fill_verts = vec![[0.0_f32; 4]; a.len() * 2];
    let mut line_verts = vec![[0.0_f32; 4]; a.len()];
    run_compare_delta_cpu(&u, a, b, &mut fill_verts, &mut line_verts);

    let improve_fill = with_alpha(colors.palette.healthy_green, 64);
    let regress_fill = with_alpha(colors.palette.nan_vermilion, 64);
    let neutral_fill = with_alpha(colors.palette.series[1], 56);

    let mut tri_pts: Vec<[f32; 2]> = Vec::new();
    let mut tri_cols: Vec<Color> = Vec::new();
    let mut line_pts: Vec<[f32; 2]> = Vec::new();

    for i in 0..a.len() {
        let flags = line_verts[i][2] as u32;
        if (flags & FLAG_ALL_NAN) != 0 {
            if line_pts.len() >= 2 {
                shape = shape.stroke(std::mem::take(&mut line_pts), 1.3, colors.ink_secondary);
            } else {
                line_pts.clear();
            }
            continue;
        }
        line_pts.push(ndc_to_vb(line_verts[i][0], line_verts[i][1], w, h));
        if i + 1 < a.len() && (line_verts[i + 1][2] as u32 & FLAG_ALL_NAN) == 0 {
            let lo0 = ndc_to_vb(fill_verts[i * 2][0], fill_verts[i * 2][1], w, h);
            let hi0 = ndc_to_vb(fill_verts[i * 2 + 1][0], fill_verts[i * 2 + 1][1], w, h);
            let lo1 = ndc_to_vb(fill_verts[(i + 1) * 2][0], fill_verts[(i + 1) * 2][1], w, h);
            let hi1 = ndc_to_vb(fill_verts[(i + 1) * 2 + 1][0], fill_verts[(i + 1) * 2 + 1][1], w, h);
            let c = if (flags & FLAG_DELTA_IMPROVE) != 0 {
                improve_fill
            } else if (flags & FLAG_DELTA_REGRESS) != 0 {
                regress_fill
            } else {
                neutral_fill
            };
            tri_pts.extend_from_slice(&[lo0, hi0, hi1, lo0, hi1, lo1]);
            tri_cols.push(c);
            tri_cols.push(c);
        }
    }
    if !tri_pts.is_empty() {
        shape = shape.triangles(tri_pts, tri_cols);
    }
    if line_pts.len() >= 2 {
        shape = shape.stroke(line_pts, 1.3, colors.ink_secondary);
    }

    shape.view_box(w, h)
}

/// Converts packed `u32` RGBA (`R | G<<8 | B<<16 | A<<24`) from `trk-shaders` into straight RGBA8 bytes
/// trimmed to `(rows, cols)` (stripping texture row stride padding).
fn unpack_rgba_trimmed(packed: &[u32], rows: usize, cols: usize, stride: usize, col_offset: usize) -> Vec<u8> {
    let mut out = Vec::with_capacity(rows * cols * 4);
    for r in 0..rows {
        let base = r * stride + col_offset;
        for c in 0..cols {
            let px = packed.get(base + c).copied().unwrap_or(0);
            out.push((px & 0xFF) as u8);
            out.push(((px >> 8) & 0xFF) as u8);
            out.push(((px >> 16) & 0xFF) as u8);
            out.push(((px >> 24) & 0xFF) as u8);
        }
    }
    out
}

/// Quantizes a Screen 2 docked layer grid into a [`Pixels`] RGBA8 texture via `trk_shaders::run_heatmap_quantize_cpu`.
pub fn update_layer_heatmap_pixels(
    pixels: &Pixels,
    grid: &LayerGrid,
    v: Viewport,
    range: (f64, f64),
    map: Colormap,
) -> (usize, usize) {
    if grid.layers.is_empty() || grid.columns == 0 {
        return (0, 0);
    }
    let tiling = Tiling::new(grid, v, 512, 1024);
    let scale = Scale::new(range);
    let mut cells = Cells::default();
    cells.layers(grid, tiling, &scale);
    let u = heat::uniforms(&cells, map, scale.ends());
    let mut packed = vec![0_u32; cells.len()];
    run_heatmap_quantize_cpu(&u, &cells.values, &cells.masks, &mut packed);

    // Strip the 1-cell empty sentinels on left and right when rendering the full grid slice.
    let inner_cols = cells.columns.saturating_sub(2).max(1);
    let rgba = unpack_rgba_trimmed(&packed, cells.rows, inner_cols, cells.stride, 1);
    pixels.set(inner_cols as u32, cells.rows as u32, rgba);
    (inner_cols, cells.rows)
}

/// Quantizes a Screen 3 MoE routing matrix into a [`Pixels`] RGBA8 texture via `trk_shaders::run_heatmap_quantize_cpu`.
pub fn update_routing_heatmap_pixels(pixels: &Pixels, matrix: &Matrix, map: Colormap) -> (usize, usize) {
    if matrix.layers.is_empty() || matrix.experts == 0 {
        return (0, 0);
    }
    let mut cells = Cells::default();
    cells.experts(matrix, map);
    let u = heat::uniforms(&cells, map, moe::color_range(map));
    let mut packed = vec![0_u32; cells.len()];
    run_heatmap_quantize_cpu(&u, &cells.values, &cells.masks, &mut packed);

    let rgba = unpack_rgba_trimmed(&packed, cells.rows, cells.columns, cells.stride, 0);
    pixels.set(cells.columns as u32, cells.rows as u32, rgba);
    (cells.columns, cells.rows)
}

/// Renders a 1D colormap ramp strip (`Inferno` / `Viridis` / `LogRatio`) into a [`Pixels`] texture.
pub fn update_ramp_pixels(pixels: &Pixels, map: Colormap) {
    const N: usize = 64;
    let packed = heat::ramp(map, N);
    let rgba = unpack_rgba_trimmed(&packed, 1, N, N, 0);
    pixels.set(N as u32, 1, rgba);
}
