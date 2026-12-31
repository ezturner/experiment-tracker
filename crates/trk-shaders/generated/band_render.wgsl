// WebGL2 + WebGPU + Native portable render shader for GPU-computed Band & Line geometry.
// Strictly uses Uniforms + Vertex Attributes ONLY (ZERO storage bindings).

struct RenderStyle {
    color: vec4<f32>,
    spike_color: vec4<f32>,
    flags: vec4<f32>, // x: mode (0=band, 1=line), y: ghost_alpha, z: unused, w: unused
}

@group(0) @binding(0)
var<uniform> style: RenderStyle;

struct VsIn {
    @location(0) pos_flags: vec4<f32>, // x=x_ndc, y=y_ndc, z=flags_f32, w=extra
}

struct VsOut {
    @builtin(position) clip_pos: vec4<f32>,
    @location(0) v_flags: f32,
    @location(1) v_valid: f32,
    @location(2) v_x_ndc: f32,
}

@vertex
fn vs_main(in: VsIn) -> VsOut {
    var out: VsOut;
    let is_valid = select(0.0, 1.0, in.pos_flags.y > -1.5);
    let clamped_y = clamp(in.pos_flags.y, -1.0, 1.0);
    out.clip_pos = vec4<f32>(in.pos_flags.x, clamped_y, 0.0, 1.0);
    out.v_flags = in.pos_flags.z;
    out.v_valid = is_valid;
    out.v_x_ndc = in.pos_flags.x;
    return out;
}

@fragment
fn fs_main(in: VsOut) -> @location(0) vec4<f32> {
    if (in.v_valid < 0.99) {
        discard;
    }
    let fbits = u32(in.v_flags + 0.5);
    let is_spike = (fbits & 4u) != 0u;
    let is_ghost = (fbits & 8u) != 0u;

    // Dashed cadence for abandoned pre-rewind ghost attempts (AllAttempts view)
    if (is_ghost) {
        let phase = fract((in.v_x_ndc + 1.0) * 32.0);
        if (phase > 0.55) {
            discard;
        }
    }

    var col = style.color;
    if (is_spike && style.flags.x > 0.5) {
        col = style.spike_color;
    }
    if (is_ghost) {
        col.a = col.a * style.flags.y;
    }
    return col;
}
