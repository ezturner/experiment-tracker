//! Single-source Rust GPU compute kernels (`rust-gpu` -> SPIR-V -> `naga` WGSL)
//! AND CPU/WASM reference kernels (`#[cfg_attr(target_arch = "spirv", no_std)]`).
//!
//! Hard WGSL portability guardrails enforced across every struct and entry point:
//! - Strictly 32-bit primitives (`f32`, `u32`, `i32`, `Vec4`) — NO `f64`, `i64`, `u64`, `bool` in buffers.
//! - Uniform buffers only (`#[spirv(uniform)]`) — NO `push_constant` (forbidden in browser WebGPU).
//! - Explicit NaN/Inf bitmask flags (`u32`) — never rely on WGSL fast-math `is_nan()`.

#![cfg_attr(target_arch = "spirv", no_std)]

use spirv_std::glam::{UVec3, Vec4};
use spirv_std::spirv;

/// 32-byte aligned GPU input bucket (rebased `x_rel = (step - viewport_origin) as f32`).
/// `flags`: bit 0 = all_nan, bit 1 = has_nan, bit 2 = is_spike, bit 3 = is_ghost (AllAttempts).
#[repr(C)]
#[derive(Clone, Copy, Debug, Default)]
pub struct BandBucketGpu {
    pub x_rel: f32,
    pub min_v: f32,
    pub max_v: f32,
    pub med_v: f32,
    pub flags: u32,
    pub count: u32,
    pub nan_count: u32,
    pub _pad: u32,
}

/// 32-byte aligned uniform block for `band_vertex_gen_cs`.
#[repr(C)]
#[derive(Clone, Copy, Debug, Default)]
pub struct BandUniforms {
    pub x_min: f32,
    pub x_span: f32,
    pub y_min: f32,
    pub y_span: f32,
    pub n_buckets: u32,
    pub smooth_window: u32,
    pub mode_flags: u32,
    pub _pad: u32,
}

/// 32-byte aligned uniform block for `decimate_buckets_cs`.
#[repr(C)]
#[derive(Clone, Copy, Debug, Default)]
pub struct DecimateUniforms {
    pub n_input: u32,
    pub n_output: u32,
    pub stride_min: u32,
    pub _pad0: u32,
    pub x_min: f32,
    pub x_span: f32,
    pub spike_threshold: f32,
    pub _pad1: f32,
}

/// 32-byte aligned uniform block for `heatmap_quantize_cs`.
#[repr(C)]
#[derive(Clone, Copy, Debug, Default)]
pub struct HeatmapUniforms {
    pub rows: u32,
    pub cols: u32,
    pub v_min: f32,
    pub v_max: f32,
    /// 0 = Inferno, 1 = Viridis, 2 = LogRatio
    pub colormap: u32,
    pub log_scale: u32,
    pub _pad0: u32,
    pub _pad1: u32,
}

/// 32-byte aligned uniform block for `compare_delta_cs` (Screen 4 `B - A` delta strip).
#[repr(C)]
#[derive(Clone, Copy, Debug, Default)]
pub struct CompareUniforms {
    pub x_min: f32,
    pub x_span: f32,
    pub y_min: f32,
    pub y_span: f32,
    pub n_buckets: u32,
    /// -1 = lower is better (loss/bpb/grad), +1 = higher is better (mfu), 0 = neutral
    pub goal_dir: i32,
    pub _pad0: u32,
    pub _pad1: u32,
}

#[inline]
pub fn clamp01(x: f32) -> f32 {
    if x < 0.0 {
        0.0
    } else if x > 1.0 {
        1.0
    } else {
        x
    }
}

/// Convert raw scalar into normalized NDC [-1, 1] with safe division guard.
#[inline]
pub fn norm_ndc(v: f32, lo: f32, span: f32) -> f32 {
    let denom = if span > 1e-12 { span } else { 1.0 };
    ((v - lo) / denom) * 2.0 - 1.0
}

/// Single-bucket band & median vertex packing kernel (shared by GPU & CPU/WASM!).
#[inline]
pub fn band_vertex_gen_one(
    idx: usize,
    u: &BandUniforms,
    buckets: &[BandBucketGpu],
    band_verts: &mut [Vec4],
    line_verts: &mut [Vec4],
) {
    let n = u.n_buckets as usize;
    if idx >= n || idx >= buckets.len() {
        return;
    }
    let b = buckets[idx];
    let x_ndc = norm_ndc(b.x_rel, u.x_min, u.x_span);
    let all_nan = (b.flags & 1) != 0;

    // Optional symmetric local smoothing on median (window <= 7) while keeping exact min/max envelope!
    let mut med = b.med_v;
    if !all_nan && u.smooth_window > 1 {
        let half = (u.smooth_window / 2) as usize;
        let lo_i = idx.saturating_sub(half);
        let hi_i = if idx + half + 1 < n { idx + half + 1 } else { n };
        let mut acc = 0.0_f32;
        let mut cnt = 0.0_f32;
        let mut k = lo_i;
        while k < hi_i {
            let bk = buckets[k];
            if (bk.flags & 1) == 0 {
                acc += bk.med_v;
                cnt += 1.0;
            }
            k += 1;
        }
        if cnt > 0.0 {
            med = acc / cnt;
        }
    }

    let (y_min_ndc, y_max_ndc, y_med_ndc) = if all_nan {
        // Off-screen sentinel; vertex shader / draw pass skips via flags bit 0
        (-2.0_f32, -2.0_f32, -2.0_f32)
    } else {
        (
            norm_ndc(b.min_v, u.y_min, u.y_span),
            norm_ndc(b.max_v, u.y_min, u.y_span),
            norm_ndc(med, u.y_min, u.y_span),
        )
    };

    let f_bits = b.flags as f32;
    let out_base = idx * 2;
    if out_base + 1 < band_verts.len() {
        band_verts[out_base] = Vec4::new(x_ndc, y_min_ndc, f_bits, 0.0);
        band_verts[out_base + 1] = Vec4::new(x_ndc, y_max_ndc, f_bits, 1.0);
    }
    if idx < line_verts.len() {
        line_verts[idx] = Vec4::new(x_ndc, y_med_ndc, f_bits, b.max_v);
    }
}

/// Parallel spike-preserving bucket decimation kernel (N fine buckets -> M screen buckets).
#[inline]
pub fn decimate_one(
    out_idx: usize,
    u: &DecimateUniforms,
    src: &[BandBucketGpu],
    dst: &mut [BandBucketGpu],
) {
    let n_in = u.n_input as usize;
    let n_out = u.n_output as usize;
    if out_idx >= n_out || out_idx >= dst.len() || n_in == 0 || n_out == 0 {
        return;
    }
    let start = (out_idx * n_in) / n_out;
    let mut end = ((out_idx + 1) * n_in) / n_out;
    if end <= start {
        end = if start + 1 <= n_in { start + 1 } else { n_in };
    }

    let mut lo = 3.4028234e38_f32;
    let mut hi = -3.4028234e38_f32;
    let mut last_med = 0.0_f32;
    let mut any_valid = false;
    let mut total_count = 0_u32;
    let mut total_nan = 0_u32;
    let mut flags_or = 0_u32;
    let mut x_acc = 0.0_f32;
    let mut x_cnt = 0.0_f32;

    let mut i = start;
    while i < end && i < src.len() {
        let b = src[i];
        x_acc += b.x_rel;
        x_cnt += 1.0;
        total_count += b.count;
        total_nan += b.nan_count;
        flags_or |= b.flags & !1; // preserve has_nan / is_spike / is_ghost
        if (b.flags & 1) == 0 {
            if b.min_v < lo {
                lo = b.min_v;
            }
            if b.max_v > hi {
                hi = b.max_v;
            }
            last_med = b.med_v;
            any_valid = true;
        }
        i += 1;
    }

    let mut out_flags = flags_or;
    if !any_valid {
        out_flags |= 1;
        lo = 0.0;
        hi = 0.0;
        last_med = 0.0;
    } else if u.spike_threshold > 0.0 && hi > u.spike_threshold {
        out_flags |= 4;
    }
    if total_nan > 0 {
        out_flags |= 2;
    }

    dst[out_idx] = BandBucketGpu {
        x_rel: if x_cnt > 0.0 { x_acc / x_cnt } else { 0.0 },
        min_v: lo,
        max_v: hi,
        med_v: last_med,
        flags: out_flags,
        count: total_count,
        nan_count: total_nan,
        _pad: 0,
    };
}

/// Smooth polynomial approximation of Inferno colormap (t in [0, 1]).
#[inline]
pub fn inferno_rgb(t: f32) -> (f32, f32, f32) {
    let t = clamp01(t);
    let r = clamp01(0.0002 + t * (0.21 + t * (3.18 + t * (-4.05 + t * 1.65))));
    let g = clamp01(0.0016 + t * (-0.08 + t * (0.58 + t * (1.28 + t * (-0.82)))));
    let b = clamp01(0.0139 + t * (1.68 + t * (-1.35 + t * (-2.38 + t * 2.68))));
    (r, g, b)
}

/// Smooth polynomial approximation of Viridis colormap (t in [0, 1]).
#[inline]
pub fn viridis_rgb(t: f32) -> (f32, f32, f32) {
    let t = clamp01(t);
    let r = clamp01(0.267 + t * (-0.31 + t * (0.52 + t * (1.42 + t * (-0.90)))));
    let g = clamp01(0.005 + t * (1.18 + t * (-0.10 + t * (-0.18 + t * 0.01))));
    let b = clamp01(0.329 + t * (1.14 + t * (-2.18 + t * (0.64 + t * 0.22))));
    (r, g, b)
}

#[inline]
pub fn pack_rgba8(r: f32, g: f32, b: f32, a: f32) -> u32 {
    let ri = (clamp01(r) * 255.0 + 0.5) as u32;
    let gi = (clamp01(g) * 255.0 + 0.5) as u32;
    let bi = (clamp01(b) * 255.0 + 0.5) as u32;
    let ai = (clamp01(a) * 255.0 + 0.5) as u32;
    ri | (gi << 8) | (bi << 16) | (ai << 24)
}

/// Single-cell heatmap colormap quantization kernel (shared by GPU & CPU/WASM!).
/// `masks`: 0 = normal, 1 = NaN (vermilion `#EF4444`), 2 = dead/zero (`#14171C`).
#[inline]
pub fn heatmap_quantize_one(
    idx: usize,
    u: &HeatmapUniforms,
    values: &[f32],
    masks: &[u32],
    rgba_out: &mut [u32],
) {
    let total = (u.rows * u.cols) as usize;
    if idx >= total || idx >= values.len() || idx >= rgba_out.len() {
        return;
    }
    let mask = if idx < masks.len() { masks[idx] } else { 0 };
    if mask == 1 {
        // Explicit NaN cell -> high-contrast vermilion #EF4444
        rgba_out[idx] = pack_rgba8(0.937, 0.267, 0.267, 1.0);
        return;
    }
    if mask == 2 {
        // Explicit dead expert / zero cell -> flat panel charcoal #14171C
        rgba_out[idx] = pack_rgba8(0.078, 0.090, 0.110, 1.0);
        return;
    }
    let span = u.v_max - u.v_min;
    let denom = if span > 1e-12 { span } else { 1.0 };
    let mut t = clamp01((values[idx] - u.v_min) / denom);
    if u.log_scale != 0 {
        // Fast monotonic gamma-like compression avoiding transcendental libm issues across targets
        // Approximates log1p(9*t)/log(10) cleanly on [0, 1]
        let t1 = 1.0 - t;
        t = 1.0 - t1 * t1 * t1;
    }
    let (r, g, b) = if u.colormap == 1 {
        viridis_rgb(t)
    } else {
        inferno_rgb(t)
    };
    rgba_out[idx] = pack_rgba8(r, g, b, 1.0);
}

// ============================================================================
// SPIR-V Compute Entry Points (`rust-gpu` -> `.spv` -> `naga` -> `.wgsl`)
// ============================================================================

#[spirv(compute(threads(64)))]
pub fn band_vertex_gen_cs(
    #[spirv(global_invocation_id)] id: UVec3,
    #[spirv(uniform, descriptor_set = 0, binding = 0)] uniforms: &BandUniforms,
    #[spirv(storage_buffer, descriptor_set = 0, binding = 1)] buckets: &[BandBucketGpu],
    #[spirv(storage_buffer, descriptor_set = 0, binding = 2)] band_verts: &mut [Vec4],
    #[spirv(storage_buffer, descriptor_set = 0, binding = 3)] line_verts: &mut [Vec4],
) {
    band_vertex_gen_one(id.x as usize, uniforms, buckets, band_verts, line_verts);
}

#[spirv(compute(threads(64)))]
pub fn decimate_buckets_cs(
    #[spirv(global_invocation_id)] id: UVec3,
    #[spirv(uniform, descriptor_set = 0, binding = 0)] uniforms: &DecimateUniforms,
    #[spirv(storage_buffer, descriptor_set = 0, binding = 1)] src: &[BandBucketGpu],
    #[spirv(storage_buffer, descriptor_set = 0, binding = 2)] dst: &mut [BandBucketGpu],
) {
    decimate_one(id.x as usize, uniforms, src, dst);
}

/// Single-bucket cross-run `B - A` delta strip vertex generation kernel (shared by GPU & CPU/WASM!).
/// Encodes bit 4 (`16`) for goal-aware improvement and bit 5 (`32`) for regression.
#[inline]
pub fn compare_delta_one(
    idx: usize,
    u: &CompareUniforms,
    run_a: &[BandBucketGpu],
    run_b: &[BandBucketGpu],
    fill_verts: &mut [Vec4],
    line_verts: &mut [Vec4],
) {
    let n = u.n_buckets as usize;
    if idx >= n || idx >= run_a.len() || idx >= run_b.len() {
        return;
    }
    let a = run_a[idx];
    let b = run_b[idx];
    let x_ndc = norm_ndc(b.x_rel, u.x_min, u.x_span);
    let invalid = ((a.flags & 1) != 0) || ((b.flags & 1) != 0);

    let (y_lo_ndc, y_hi_ndc, y_line_ndc, delta, out_flags) = if invalid {
        (-2.0_f32, -2.0_f32, -2.0_f32, 0.0_f32, 1_u32)
    } else {
        let d = b.med_v - a.med_v;
        let y0 = norm_ndc(0.0, u.y_min, u.y_span);
        let yd = norm_ndc(d, u.y_min, u.y_span);
        let (lo, hi) = if y0 <= yd { (y0, yd) } else { (yd, y0) };
        let mut f = (a.flags | b.flags) & 2; // preserve has_nan bit
        if u.goal_dir < 0 {
            if d < 0.0 {
                f |= 16; // improvement
            } else if d > 0.0 {
                f |= 32; // regression
            }
        } else if u.goal_dir > 0 {
            if d > 0.0 {
                f |= 16; // improvement
            } else if d < 0.0 {
                f |= 32; // regression
            }
        }
        (lo, hi, yd, d, f)
    };

    let f_bits = out_flags as f32;
    let out_base = idx * 2;
    if out_base + 1 < fill_verts.len() {
        fill_verts[out_base] = Vec4::new(x_ndc, y_lo_ndc, f_bits, 0.0);
        fill_verts[out_base + 1] = Vec4::new(x_ndc, y_hi_ndc, f_bits, 1.0);
    }
    if idx < line_verts.len() {
        line_verts[idx] = Vec4::new(x_ndc, y_line_ndc, f_bits, delta);
    }
}

#[spirv(compute(threads(64)))]
pub fn heatmap_quantize_cs(
    #[spirv(global_invocation_id)] id: UVec3,
    #[spirv(uniform, descriptor_set = 0, binding = 0)] uniforms: &HeatmapUniforms,
    #[spirv(storage_buffer, descriptor_set = 0, binding = 1)] values: &[f32],
    #[spirv(storage_buffer, descriptor_set = 0, binding = 2)] masks: &[u32],
    #[spirv(storage_buffer, descriptor_set = 0, binding = 3)] rgba_out: &mut [u32],
) {
    heatmap_quantize_one(id.x as usize, uniforms, values, masks, rgba_out);
}

#[spirv(compute(threads(64)))]
pub fn compare_delta_cs(
    #[spirv(global_invocation_id)] id: UVec3,
    #[spirv(uniform, descriptor_set = 0, binding = 0)] uniforms: &CompareUniforms,
    #[spirv(storage_buffer, descriptor_set = 0, binding = 1)] run_a: &[BandBucketGpu],
    #[spirv(storage_buffer, descriptor_set = 0, binding = 2)] run_b: &[BandBucketGpu],
    #[spirv(storage_buffer, descriptor_set = 0, binding = 3)] fill_verts: &mut [Vec4],
    #[spirv(storage_buffer, descriptor_set = 0, binding = 4)] line_verts: &mut [Vec4],
) {
    compare_delta_one(id.x as usize, uniforms, run_a, run_b, fill_verts, line_verts);
}
