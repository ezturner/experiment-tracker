// WebGL2 + WebGPU + native portable shader for the curves on top of the bands: antialiased lines of
// any width in physical pixels. The vertices are the ones `band_vertex_gen` wrote, bound twice so
// that every instance sees both ends of its segment.
// Strictly uses uniforms + vertex attributes only (zero storage bindings).

struct RenderStyle {
    color: vec4<f32>,
    spike_color: vec4<f32>,
    flags: vec4<f32>, // xy: plot size in pixels, z: line width in pixels, w: how far the ends extend
}

@group(0) @binding(0)
var<uniform> style: RenderStyle;

struct VsOut {
    @builtin(position) clip_pos: vec4<f32>,
    @location(0) offset: f32, // pixels from the center of the line
    @location(1) spike: f32,
}

@vertex
fn vs_main(
    @builtin(vertex_index) corner: u32,
    @location(0) a: vec4<f32>, // x=x_ndc, y=y_ndc, z=flags_f32
    @location(1) b: vec4<f32>,
) -> VsOut {
    var out: VsOut;
    let flags = u32(a.z + 0.5) | u32(b.z + 0.5);
    let along = f32(corner & 1u);
    let side = f32((corner >> 1u) & 1u) * 2.0 - 1.0;
    let size = style.flags.xy * 0.5;
    let from_px = a.xy * size;
    let to_px = b.xy * size;
    let d = to_px - from_px;
    let len = length(d);
    let dir = select(vec2<f32>(1.0, 0.0), d / max(len, 1e-6), len > 1e-6);
    let half = style.flags.z * 0.5 + 0.5;
    let end = dir * (along * 2.0 - 1.0) * style.flags.w;
    let p = mix(from_px, to_px, along) + vec2<f32>(-dir.y, dir.x) * side * half + end;
    out.clip_pos = vec4<f32>(p / size, 0.0, 1.0);
    // A bucket without a value ends the line; its segments collapse outside the plot.
    if ((flags & 1u) != 0u) {
        out.clip_pos = vec4<f32>(2.0, 2.0, 0.0, 1.0);
    }
    out.offset = side * half;
    out.spike = select(0.0, 1.0, (flags & 4u) != 0u);
    return out;
}

@fragment
fn fs_main(in: VsOut) -> @location(0) vec4<f32> {
    let color = mix(style.color, style.spike_color, in.spike);
    let coverage = clamp(style.flags.z * 0.5 + 0.5 - abs(in.offset), 0.0, 1.0);
    return vec4<f32>(color.rgb, color.a * coverage);
}
