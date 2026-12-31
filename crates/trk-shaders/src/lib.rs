//! Compiled `rust-gpu` WGSL compute shaders, WebGL2-safe render shaders,
//! shared `#[repr(C)]` GPU/CPU ABI structs, and bit-consistent CPU/WASM fallback kernels.
//!
//! Regenerate the `.wgsl` compute shaders from Rust source (`shaders/trk-gpu-kernels`) via:
//! `cd shaders/build-shaders && cargo run --release --bin trk-build-shaders`

use bytemuck::{Pod, Zeroable};

/// Compiled from `shaders/trk-gpu-kernels` via on-disk `rust-gpu` (`v0.11.0`) -> SPIR-V -> `naga`.
pub const BAND_VERTEX_GEN_WGSL: &str = include_str!("../generated/band_vertex_gen.wgsl");
/// Compiled from `shaders/trk-gpu-kernels` via on-disk `rust-gpu` (`v0.11.0`) -> SPIR-V -> `naga`.
pub const DECIMATE_BUCKETS_WGSL: &str = include_str!("../generated/decimate_buckets.wgsl");
/// Compiled from `shaders/trk-gpu-kernels` via on-disk `rust-gpu` (`v0.11.0`) -> SPIR-V -> `naga`.
pub const HEATMAP_QUANTIZE_WGSL: &str = include_str!("../generated/heatmap_quantize.wgsl");
/// Compiled from `shaders/trk-gpu-kernels` via on-disk `rust-gpu` (`v0.11.0`) -> SPIR-V -> `naga`.
pub const COMPARE_DELTA_WGSL: &str = include_str!("../generated/compare_delta.wgsl");

/// WebGL2 + WebGPU + Native portable band/line render shader (uniforms + vertex attributes only).
pub const BAND_RENDER_WGSL: &str = include_str!("../generated/band_render.wgsl");
/// WebGL2 + WebGPU + Native portable antialiased line shader over the same vertices.
pub const LINE_RENDER_WGSL: &str = include_str!("../generated/line_render.wgsl");
/// WebGL2 + WebGPU + Native portable 2D heatmap quad render shader (2D texture, sampler, and a uniform for the part to show).
pub const HEATMAP_RENDER_WGSL: &str = include_str!("../generated/heatmap_render.wgsl");

/// Bucket flag bits shared between CPU, `rust-gpu` compute shaders, and render shaders.
pub const FLAG_ALL_NAN: u32 = 1 << 0;
pub const FLAG_HAS_NAN: u32 = 1 << 1;
pub const FLAG_IS_SPIKE: u32 = 1 << 2;
pub const FLAG_IS_GHOST: u32 = 1 << 3;
pub const FLAG_DELTA_IMPROVE: u32 = 1 << 4;
pub const FLAG_DELTA_REGRESS: u32 = 1 << 5;

/// Heatmap mask values shared between CPU and `heatmap_quantize_cs`.
pub const MASK_NORMAL: u32 = 0;
pub const MASK_NAN: u32 = 1;
pub const MASK_DEAD: u32 = 2;

/// 32-byte aligned GPU input bucket (rebased `x_rel = (step - viewport_origin) as f32`).
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Pod, Zeroable)]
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
#[derive(Clone, Copy, Debug, Default, PartialEq, Pod, Zeroable)]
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
#[derive(Clone, Copy, Debug, Default, PartialEq, Pod, Zeroable)]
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
#[derive(Clone, Copy, Debug, Default, PartialEq, Pod, Zeroable)]
pub struct HeatmapUniforms {
    pub rows: u32,
    pub cols: u32,
    pub v_min: f32,
    pub v_max: f32,
    /// 0 = Inferno, 1 = Viridis
    pub colormap: u32,
    pub log_scale: u32,
    pub _pad0: u32,
    pub _pad1: u32,
}

/// 32-byte aligned uniform block for `compare_delta_cs` (Screen 4 `B - A` delta strip).
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Pod, Zeroable)]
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

/// 48-byte uniform block for `band_render.wgsl` and `line_render.wgsl`, which read `flags` differently.
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Pod, Zeroable)]
pub struct RenderStyleUniforms {
    pub color: [f32; 4],
    pub spike_color: [f32; 4],
    pub flags: [f32; 4],
}

#[inline]
// Kept explicit to mirror the rust-gpu kernel.
#[allow(clippy::manual_clamp)]
fn clamp01(x: f32) -> f32 {
    if x < 0.0 {
        0.0
    } else if x > 1.0 {
        1.0
    } else {
        x
    }
}

#[inline]
fn norm_ndc(v: f32, lo: f32, span: f32) -> f32 {
    let denom = if span > 1e-12 { span } else { 1.0 };
    ((v - lo) / denom) * 2.0 - 1.0
}

#[inline]
fn inferno_rgb(t: f32) -> (f32, f32, f32) {
    let t = clamp01(t);
    let r = clamp01(0.0002 + t * (0.21 + t * (3.18 + t * (-4.05 + t * 1.65))));
    let g = clamp01(0.0016 + t * (-0.08 + t * (0.58 + t * (1.28 + t * (-0.82)))));
    let b = clamp01(0.0139 + t * (1.68 + t * (-1.35 + t * (-2.38 + t * 2.68))));
    (r, g, b)
}

#[inline]
fn viridis_rgb(t: f32) -> (f32, f32, f32) {
    let t = clamp01(t);
    let r = clamp01(0.267 + t * (-0.31 + t * (0.52 + t * (1.42 + t * (-0.90)))));
    let g = clamp01(0.005 + t * (1.18 + t * (-0.10 + t * (-0.18 + t * 0.01))));
    let b = clamp01(0.329 + t * (1.14 + t * (-2.18 + t * (0.64 + t * 0.22))));
    (r, g, b)
}

#[inline]
fn pack_rgba8(r: f32, g: f32, b: f32, a: f32) -> u32 {
    let ri = (clamp01(r) * 255.0 + 0.5) as u32;
    let gi = (clamp01(g) * 255.0 + 0.5) as u32;
    let bi = (clamp01(b) * 255.0 + 0.5) as u32;
    let ai = (clamp01(a) * 255.0 + 0.5) as u32;
    ri | (gi << 8) | (bi << 16) | (ai << 24)
}

/// CPU/WASM execution of `band_vertex_gen_cs` — identical algorithm to the `rust-gpu` shader.
pub fn run_band_vertex_gen_cpu(
    u: &BandUniforms,
    buckets: &[BandBucketGpu],
    band_verts: &mut [[f32; 4]],
    line_verts: &mut [[f32; 4]],
) {
    let n = (u.n_buckets as usize).min(buckets.len());
    for idx in 0..n {
        let b = buckets[idx];
        let x_ndc = norm_ndc(b.x_rel, u.x_min, u.x_span);
        let all_nan = (b.flags & FLAG_ALL_NAN) != 0;

        let mut med = b.med_v;
        if !all_nan && u.smooth_window > 1 {
            let half = (u.smooth_window / 2) as usize;
            let lo_i = idx.saturating_sub(half);
            let hi_i = (idx + half + 1).min(n);
            let mut acc = 0.0_f32;
            let mut cnt = 0.0_f32;
            for bk in &buckets[lo_i..hi_i] {
                if (bk.flags & FLAG_ALL_NAN) == 0 {
                    acc += bk.med_v;
                    cnt += 1.0;
                }
            }
            if cnt > 0.0 {
                med = acc / cnt;
            }
        }

        let (y_min_ndc, y_max_ndc, y_med_ndc) = if all_nan {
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
            band_verts[out_base] = [x_ndc, y_min_ndc, f_bits, 0.0];
            band_verts[out_base + 1] = [x_ndc, y_max_ndc, f_bits, 1.0];
        }
        if idx < line_verts.len() {
            line_verts[idx] = [x_ndc, y_med_ndc, f_bits, b.max_v];
        }
    }
}

/// CPU/WASM execution of `decimate_buckets_cs` — identical algorithm to the `rust-gpu` shader.
#[allow(clippy::needless_range_loop)]
pub fn run_decimate_cpu(u: &DecimateUniforms, src: &[BandBucketGpu], dst: &mut [BandBucketGpu]) {
    let n_in = (u.n_input as usize).min(src.len());
    let n_out = (u.n_output as usize).min(dst.len());
    if n_in == 0 || n_out == 0 {
        return;
    }
    for out_idx in 0..n_out {
        let start = (out_idx * n_in) / n_out;
        let mut end = ((out_idx + 1) * n_in) / n_out;
        if end <= start {
            end = (start + 1).min(n_in);
        }
        let mut lo = f32::MAX;
        let mut hi = f32::MIN;
        let mut last_med = 0.0_f32;
        let mut any_valid = false;
        let mut total_count = 0_u32;
        let mut total_nan = 0_u32;
        let mut flags_or = 0_u32;
        let mut x_acc = 0.0_f32;
        let mut x_cnt = 0.0_f32;

        for b in &src[start..end] {
            x_acc += b.x_rel;
            x_cnt += 1.0;
            total_count += b.count;
            total_nan += b.nan_count;
            flags_or |= b.flags & !FLAG_ALL_NAN;
            if (b.flags & FLAG_ALL_NAN) == 0 {
                if b.min_v < lo {
                    lo = b.min_v;
                }
                if b.max_v > hi {
                    hi = b.max_v;
                }
                last_med = b.med_v;
                any_valid = true;
            }
        }

        let mut out_flags = flags_or;
        if !any_valid {
            out_flags |= FLAG_ALL_NAN;
            lo = 0.0;
            hi = 0.0;
            last_med = 0.0;
        } else if u.spike_threshold > 0.0 && hi > u.spike_threshold {
            out_flags |= FLAG_IS_SPIKE;
        }
        if total_nan > 0 {
            out_flags |= FLAG_HAS_NAN;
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
}

/// CPU/WASM execution of `heatmap_quantize_cs` — identical algorithm to the `rust-gpu` shader.
pub fn run_heatmap_quantize_cpu(u: &HeatmapUniforms, values: &[f32], masks: &[u32], rgba_out: &mut [u32]) {
    let total = ((u.rows * u.cols) as usize).min(values.len()).min(rgba_out.len());
    let span = u.v_max - u.v_min;
    let denom = if span > 1e-12 { span } else { 1.0 };
    for idx in 0..total {
        let mask = masks.get(idx).copied().unwrap_or(MASK_NORMAL);
        if mask == MASK_NAN {
            rgba_out[idx] = pack_rgba8(0.937, 0.267, 0.267, 1.0);
            continue;
        }
        if mask == MASK_DEAD {
            rgba_out[idx] = pack_rgba8(0.078, 0.090, 0.110, 1.0);
            continue;
        }
        let mut t = clamp01((values[idx] - u.v_min) / denom);
        if u.log_scale != 0 {
            let t1 = 1.0 - t;
            t = 1.0 - t1 * t1 * t1;
        }
        let (r, g, b) = if u.colormap == 1 { viridis_rgb(t) } else { inferno_rgb(t) };
        rgba_out[idx] = pack_rgba8(r, g, b, 1.0);
    }
}

/// CPU/WASM execution of `compare_delta_cs` — identical algorithm to the `rust-gpu` shader.
pub fn run_compare_delta_cpu(
    u: &CompareUniforms,
    run_a: &[BandBucketGpu],
    run_b: &[BandBucketGpu],
    fill_verts: &mut [[f32; 4]],
    line_verts: &mut [[f32; 4]],
) {
    let n = (u.n_buckets as usize).min(run_a.len()).min(run_b.len());
    let y0 = norm_ndc(0.0, u.y_min, u.y_span);
    for idx in 0..n {
        let a = run_a[idx];
        let b = run_b[idx];
        let x_ndc = norm_ndc(b.x_rel, u.x_min, u.x_span);
        let invalid = ((a.flags & FLAG_ALL_NAN) != 0) || ((b.flags & FLAG_ALL_NAN) != 0);
        let (y_lo_ndc, y_hi_ndc, y_line_ndc, delta, out_flags) = if invalid {
            (-2.0_f32, -2.0_f32, -2.0_f32, 0.0_f32, FLAG_ALL_NAN)
        } else {
            let d = b.med_v - a.med_v;
            let yd = norm_ndc(d, u.y_min, u.y_span);
            let (lo, hi) = if y0 <= yd { (y0, yd) } else { (yd, y0) };
            let mut f = (a.flags | b.flags) & FLAG_HAS_NAN;
            if u.goal_dir < 0 {
                if d < 0.0 {
                    f |= FLAG_DELTA_IMPROVE;
                } else if d > 0.0 {
                    f |= FLAG_DELTA_REGRESS;
                }
            } else if u.goal_dir > 0 {
                if d > 0.0 {
                    f |= FLAG_DELTA_IMPROVE;
                } else if d < 0.0 {
                    f |= FLAG_DELTA_REGRESS;
                }
            }
            (lo, hi, yd, d, f)
        };
        let f_bits = out_flags as f32;
        let out_base = idx * 2;
        if out_base + 1 < fill_verts.len() {
            fill_verts[out_base] = [x_ndc, y_lo_ndc, f_bits, 0.0];
            fill_verts[out_base + 1] = [x_ndc, y_hi_ndc, f_bits, 1.0];
        }
        if idx < line_verts.len() {
            line_verts[idx] = [x_ndc, y_line_ndc, f_bits, delta];
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use naga::valid::{Capabilities, ValidationFlags, Validator};

    fn assert_wgsl_portable(name: &str, src: &str) {
        let module = naga::front::wgsl::parse_str(src).unwrap_or_else(|e| {
            panic!("{name} WGSL parse error:\n{}", e.emit_to_string(src));
        });
        let mut validator = Validator::new(ValidationFlags::all(), Capabilities::empty());
        validator
            .validate(&module)
            .unwrap_or_else(|e| panic!("{name} failed Capabilities::empty() validation: {e:#?}"));
        // naga accepts a decimal that only rounds to f32::MAX. Chrome does not, and drops the shader.
        for word in src.split(|c: char| !(c.is_ascii_alphanumeric() || c == '.')) {
            if let Some(Ok(v)) = word.strip_suffix('f').map(str::parse::<f64>) {
                assert!(v <= f32::MAX as f64, "{name}: Chrome rejects the literal {word}");
            }
        }
    }

    #[test]
    fn all_seven_shaders_validate_with_strict_webgpu_baseline() {
        assert_wgsl_portable("band_vertex_gen.wgsl", BAND_VERTEX_GEN_WGSL);
        assert_wgsl_portable("decimate_buckets.wgsl", DECIMATE_BUCKETS_WGSL);
        assert_wgsl_portable("heatmap_quantize.wgsl", HEATMAP_QUANTIZE_WGSL);
        assert_wgsl_portable("compare_delta.wgsl", COMPARE_DELTA_WGSL);
        assert_wgsl_portable("band_render.wgsl", BAND_RENDER_WGSL);
        assert_wgsl_portable("line_render.wgsl", LINE_RENDER_WGSL);
        assert_wgsl_portable("heatmap_render.wgsl", HEATMAP_RENDER_WGSL);
    }

    #[test]
    fn render_shaders_contain_zero_storage_bindings() {
        assert!(!BAND_RENDER_WGSL.contains("var<storage"));
        assert!(!LINE_RENDER_WGSL.contains("var<storage"));
        assert!(!HEATMAP_RENDER_WGSL.contains("var<storage"));
    }

    #[test]
    fn cpu_decimate_preserves_spikes_and_nans() {
        let mut src = Vec::new();
        for i in 0..64 {
            let is_spike = i == 23;
            let is_nan = i == 40;
            src.push(BandBucketGpu {
                x_rel: i as f32,
                min_v: if is_nan { 0.0 } else { 1.0 },
                max_v: if is_spike {
                    99.5
                } else if is_nan {
                    0.0
                } else {
                    2.0
                },
                med_v: 1.5,
                flags: if is_nan { FLAG_ALL_NAN | FLAG_HAS_NAN } else { 0 },
                count: 1,
                nan_count: if is_nan { 1 } else { 0 },
                _pad: 0,
            });
        }
        let u = DecimateUniforms {
            n_input: 64,
            n_output: 8,
            stride_min: 1,
            _pad0: 0,
            x_min: 0.0,
            x_span: 64.0,
            spike_threshold: 10.0,
            _pad1: 0.0,
        };
        let mut dst = vec![BandBucketGpu::default(); 8];
        run_decimate_cpu(&u, &src, &mut dst);

        // Bucket 2 covers [16..24), containing i=23 spike
        assert!((dst[2].max_v - 99.5).abs() < 1e-4);
        assert_ne!(dst[2].flags & FLAG_IS_SPIKE, 0);
        // Bucket 5 covers [40..48), containing i=40 NaN
        assert_eq!(dst[5].nan_count, 1);
        assert_ne!(dst[5].flags & FLAG_HAS_NAN, 0);
        assert_eq!(dst[5].flags & FLAG_ALL_NAN, 0);
    }

    #[test]
    fn cpu_heatmap_distinguishes_nan_dead_and_hot() {
        let u =
            HeatmapUniforms { rows: 1, cols: 4, v_min: 0.0, v_max: 1.0, colormap: 0, log_scale: 0, _pad0: 0, _pad1: 0 };
        let values = [0.0, 1.0, 0.5, 0.0];
        let masks = [MASK_NORMAL, MASK_NORMAL, MASK_NAN, MASK_DEAD];
        let mut out = [0u32; 4];
        run_heatmap_quantize_cpu(&u, &values, &masks, &mut out);
        // NaN -> vermilion #EF4444 (R=239, G=68, B=68)
        assert_eq!(out[2] & 0xFF, 239);
        assert_eq!((out[2] >> 8) & 0xFF, 68);
        assert_eq!((out[2] >> 16) & 0xFF, 68);
        // Dead -> #14171C (R=20, G=23, B=28)
        assert_eq!(out[3] & 0xFF, 20);
        assert_eq!((out[3] >> 8) & 0xFF, 23);
        assert_eq!((out[3] >> 16) & 0xFF, 28);
        // Hot value (1.0) much brighter than cold value (0.0)
        assert!((out[1] & 0xFF) > 200);
        assert!((out[0] & 0xFF) < 20);
    }
}
