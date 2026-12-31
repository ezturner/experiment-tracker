// WebGL2 + WebGPU + Native portable render shader for GPU/CPU quantized 2D Heatmaps.
// Strictly uses 2D Texture + Sampler + one small uniform + vertex_index (ZERO storage bindings).

@group(0) @binding(0)
var heat_tex: texture_2d<f32>;
@group(0) @binding(1)
var heat_samp: sampler;
// The part of the texture to show, in texture coordinates: left, top, width, height.
@group(0) @binding(2)
var<uniform> window: vec4<f32>;

struct VsOut {
    @builtin(position) clip_pos: vec4<f32>,
    @location(0) uv: vec2<f32>,
}

@vertex
fn vs_main(@builtin(vertex_index) vid: u32) -> VsOut {
    var pos = array<vec2<f32>, 6>(
        vec2<f32>(-1.0, -1.0),
        vec2<f32>( 1.0, -1.0),
        vec2<f32>(-1.0,  1.0),
        vec2<f32>(-1.0,  1.0),
        vec2<f32>( 1.0, -1.0),
        vec2<f32>( 1.0,  1.0),
    );
    var uvs = array<vec2<f32>, 6>(
        vec2<f32>(0.0, 1.0),
        vec2<f32>(1.0, 1.0),
        vec2<f32>(0.0, 0.0),
        vec2<f32>(0.0, 0.0),
        vec2<f32>(1.0, 1.0),
        vec2<f32>(1.0, 0.0),
    );
    var out: VsOut;
    out.clip_pos = vec4<f32>(pos[vid], 0.0, 1.0);
    out.uv = window.xy + uvs[vid] * window.zw;
    return out;
}

@fragment
fn fs_main(in: VsOut) -> @location(0) vec4<f32> {
    return textureSample(heat_tex, heat_samp, in.uv);
}
