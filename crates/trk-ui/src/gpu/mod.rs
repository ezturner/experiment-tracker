//! Drawing the plots on the GPU.
//!
//! Kernels run before drawing, and only when something changed: a frame without changes writes
//! nothing. Who fills the vertex buffers and textures is decided once per frame: compute shaders, or
//! the same kernels in Rust followed by an upload. Drawing never knows.
//!
//! In [`prepare`](egui_wgpu::CallbackTrait::prepare) every plot says what it has to compute. In
//! `finish_prepare`, which follows once all have, the [`Router`] knows the frame's total. On the CPU
//! each plot then computes its own. On the GPU they hand in their [`Jobs`], and the last one runs them
//! all in one pass: a pass of its own for each costs more than what most of them compute.

pub mod curves;
pub mod heat;
mod meter;

pub use meter::Meter;

use eframe::egui_wgpu::{RenderState, wgpu};
use meter::{GpuClock, us};
use std::sync::Arc;
use trk_viz_scene::{
    link::{Compute, ComputePolicy},
    router::{Decision, Limits, Load, Router},
};
use web_time::Instant;

/// What this device can do, honestly.
#[derive(Clone)]
pub struct Gpu {
    /// `WebGPU`, `WebGL2`, `Vulkan`, ...
    pub backend: &'static str,
    pub adapter: String,
    /// Whether compute shaders run here at all.
    pub compute: bool,
    pub timestamps: bool,
    pub meter: Arc<Meter>,
}

/// Pipelines shared by every plot.
struct Kernels {
    shaders: Option<Shaders>,
    fill: wgpu::RenderPipeline,
    /// The same for an area whose flags are of no concern.
    area: wgpu::RenderPipeline,
    /// Lines through every vertex, and through every other one: the lower or upper edge of a band.
    line: wgpu::RenderPipeline,
    edge: wgpu::RenderPipeline,
    cells: wgpu::RenderPipeline,
    nearest: wgpu::Sampler,
    /// The surface blends in linear light, so colors have to be converted.
    linear: bool,
    clock: Option<GpuClock>,
    meter: Arc<Meter>,

    router: Router,
    start: Instant,
    /// The frame that is being prepared, what it has to compute, and where it does.
    frame: u64,
    load: Load,
    decision: Option<Decision>,
    jobs: Jobs,
    /// Callbacks that have not finished preparing.
    open: usize,
}

/// What the compute shaders have to do in one frame.
#[derive(Default)]
struct Jobs {
    /// Kernels that read what was uploaded, and then those that read what the first ones wrote. In this
    /// order the GPU waits for results once and not for every plot.
    stages: [Vec<(wgpu::ComputePipeline, wgpu::BindGroup, u32)>; 2],
    /// Results that go into a texture.
    copies: Vec<(wgpu::Buffer, wgpu::TexelCopyBufferLayout, wgpu::Texture)>,
    /// How often to do it all, for a clock that is too coarse for once.
    repeat: u32,
}

impl Jobs {
    /// `n` elements, 64 to a workgroup.
    fn add(&mut self, stage: usize, kernel: &wgpu::ComputePipeline, group: &wgpu::BindGroup, n: usize) {
        self.stages[stage].push((kernel.clone(), group.clone(), (n as u32).div_ceil(64)));
    }

    fn run(&mut self, frame: u64, mut clock: Option<&mut GpuClock>, meter: &Meter, encoder: &mut wgpu::CommandEncoder) {
        if self.stages.iter().all(Vec::is_empty) {
            return;
        }
        let start = Instant::now();
        let repeat = self.repeat.max(1);
        if let (Some(c), Some((kernel, group, _))) = (&mut clock, self.stages.iter().flatten().next()) {
            // wgpu 30 may write the time at which a pass begins long after its first kernels have started.
            // The end of a pass is exact, and the kernels cannot start before it: the first of them
            // writes what this one does.
            let (label, timestamp_writes) = (Some("clock"), Some(c.start()));
            let mut pass = encoder.begin_compute_pass(&wgpu::ComputePassDescriptor { label, timestamp_writes });
            pass.set_pipeline(kernel);
            pass.set_bind_group(0, group, &[]);
            pass.dispatch_workgroups(1, 1, 1);
        }
        let timestamp_writes = clock.as_mut().map(|c| c.stop(frame, repeat));
        let label = Some("plots");
        let mut pass = encoder.begin_compute_pass(&wgpu::ComputePassDescriptor { label, timestamp_writes });
        let mut once = 0.0;
        for i in 0..repeat {
            if i == 1 {
                once = us(start);
            }
            for (kernel, group, n) in self.stages.iter().flatten() {
                pass.set_pipeline(kernel);
                pass.set_bind_group(0, group, &[]);
                pass.dispatch_workgroups(*n, 1, 1);
            }
        }
        drop(pass);
        let extra = if repeat > 1 { us(start) - once } else { 0.0 };
        meter.add_repeats(extra);
        for (buffer, layout, texture) in &self.copies {
            let from = wgpu::TexelCopyBufferInfo { buffer, layout: *layout };
            encoder.copy_buffer_to_texture(from, texture.as_image_copy(), texture.size());
        }
        if let Some(c) = clock {
            c.finish(encoder);
        }
        meter.add(|s| s.encode_us += us(start) - extra);
        self.clear();
    }

    fn clear(&mut self) {
        self.stages.iter_mut().for_each(Vec::clear);
        self.copies.clear();
    }
}

struct Shaders {
    decimate: wgpu::ComputePipeline,
    vertices: wgpu::ComputePipeline,
    quantize: wgpu::ComputePipeline,
    delta: wgpu::ComputePipeline,
}

/// Dynamic uniform offsets are multiples of this on every backend.
const STYLE_STRIDE: u64 = 256;

/// Asks for timestamps where there are any, and for no more than WebGL2 has where that is all.
pub fn device(adapter: &wgpu::Adapter) -> wgpu::DeviceDescriptor<'static> {
    let gl = adapter.get_info().backend == wgpu::Backend::Gl;
    let limits = if gl { wgpu::Limits::downlevel_webgl2_defaults() } else { wgpu::Limits::default() };
    let largest = adapter.limits().max_texture_dimension_2d.min(16_384);
    wgpu::DeviceDescriptor {
        label: Some("trk"),
        required_features: adapter.features() & wgpu::Features::TIMESTAMP_QUERY,
        required_limits: wgpu::Limits { max_texture_dimension_2d: largest, ..limits },
        ..wgpu::DeviceDescriptor::default()
    }
}

pub fn install(rs: &RenderState) -> Gpu {
    let info = rs.adapter.get_info();
    let compute = rs.device.limits().max_compute_workgroups_per_dimension > 0 && info.backend != wgpu::Backend::Gl;
    let timestamps = compute && rs.device.features().contains(wgpu::Features::TIMESTAMP_QUERY);
    let meter = Arc::new(Meter::default());
    let backend = match info.backend {
        wgpu::Backend::BrowserWebGpu => "WebGPU",
        wgpu::Backend::Gl if cfg!(target_arch = "wasm32") => "WebGL2",
        wgpu::Backend::Gl => "OpenGL",
        wgpu::Backend::Vulkan => "Vulkan",
        wgpu::Backend::Metal => "Metal",
        wgpu::Backend::Dx12 => "DX12",
        wgpu::Backend::Noop => "none",
    };
    let kernels = Kernels::new(&rs.device, &rs.queue, rs.target_format, compute, timestamps, meter.clone());
    rs.renderer.write().callback_resources.insert(kernels);
    Gpu { backend, adapter: info.name, compute, timestamps, meter }
}

impl Kernels {
    fn new(
        device: &wgpu::Device,
        queue: &wgpu::Queue,
        target: wgpu::TextureFormat,
        compute: bool,
        timestamps: bool,
        meter: Arc<Meter>,
    ) -> Self {
        let module = |label, code: &'static str| {
            let source = wgpu::ShaderSource::Wgsl(code.into());
            device.create_shader_module(wgpu::ShaderModuleDescriptor { label: Some(label), source })
        };
        let kernel = |entry: &'static str, code| {
            device.create_compute_pipeline(&wgpu::ComputePipelineDescriptor {
                label: Some(entry),
                layout: None,
                module: &module(entry, code),
                entry_point: Some(entry),
                compilation_options: wgpu::PipelineCompilationOptions::default(),
                cache: None,
            })
        };
        let shaders = compute.then(|| Shaders {
            decimate: kernel("decimate_buckets_cs", trk_shaders::DECIMATE_BUCKETS_WGSL),
            vertices: kernel("band_vertex_gen_cs", trk_shaders::BAND_VERTEX_GEN_WGSL),
            quantize: kernel("heatmap_quantize_cs", trk_shaders::HEATMAP_QUANTIZE_WGSL),
            delta: kernel("compare_delta_cs", trk_shaders::COMPARE_DELTA_WGSL),
        });

        let style = device.create_bind_group_layout(&wgpu::BindGroupLayoutDescriptor {
            label: Some("style"),
            entries: &[wgpu::BindGroupLayoutEntry {
                binding: 0,
                visibility: wgpu::ShaderStages::VERTEX_FRAGMENT,
                ty: wgpu::BindingType::Buffer {
                    ty: wgpu::BufferBindingType::Uniform,
                    has_dynamic_offset: true,
                    min_binding_size: wgpu::BufferSize::new(size_of::<trk_shaders::RenderStyleUniforms>() as u64),
                },
                count: None,
            }],
        });
        let layout = device.create_pipeline_layout(&wgpu::PipelineLayoutDescriptor {
            label: Some("curves"),
            bind_group_layouts: &[Some(&style)],
            immediate_size: 0,
        });
        let render = |label, code, layout: Option<&wgpu::PipelineLayout>, topology, buffers: &[_]| {
            let module = module(label, code);
            device.create_render_pipeline(&wgpu::RenderPipelineDescriptor {
                label: Some(label),
                layout,
                vertex: wgpu::VertexState {
                    module: &module,
                    entry_point: Some("vs_main"),
                    compilation_options: wgpu::PipelineCompilationOptions::default(),
                    buffers,
                },
                primitive: wgpu::PrimitiveState { topology, ..wgpu::PrimitiveState::default() },
                depth_stencil: None,
                multisample: wgpu::MultisampleState::default(),
                fragment: Some(wgpu::FragmentState {
                    module: &module,
                    entry_point: Some("fs_main"),
                    compilation_options: wgpu::PipelineCompilationOptions::default(),
                    targets: &[Some(wgpu::ColorTargetState {
                        format: target,
                        blend: Some(wgpu::BlendState::ALPHA_BLENDING),
                        write_mask: wgpu::ColorWrites::ALL,
                    })],
                }),
                multiview_mask: None,
                cache: None,
            })
        };
        let vertex = |location: u32, vertices: u64, step_mode, attributes: &'static [wgpu::VertexAttribute]| {
            debug_assert_eq!(attributes[0].shader_location, location);
            Some(wgpu::VertexBufferLayout { array_stride: vertices * VERTEX, step_mode, attributes })
        };
        const A: [wgpu::VertexAttribute; 1] = wgpu::vertex_attr_array![0 => Float32x4];
        const B: [wgpu::VertexAttribute; 1] = wgpu::vertex_attr_array![1 => Float32x4];
        // Only the position: the shader blends flags across a segment, and between "better" and
        // "worse" lie the ones that dash a curve. Missing components read as zero.
        const PLACE: [wgpu::VertexAttribute; 1] = wgpu::vertex_attr_array![0 => Float32x2];
        let segments = |vertices| {
            let instance = wgpu::VertexStepMode::Instance;
            [vertex(0, vertices, instance, &A), vertex(1, vertices, instance, &B)]
        };
        let strip = wgpu::PrimitiveTopology::TriangleStrip;
        let lines = trk_shaders::LINE_RENDER_WGSL;
        let corners = |attributes| [vertex(0, 1, wgpu::VertexStepMode::Vertex, attributes)];
        let bands = trk_shaders::BAND_RENDER_WGSL;
        Self {
            fill: render("band_render", bands, Some(&layout), strip, &corners(&A)),
            area: render("area_render", bands, Some(&layout), strip, &corners(&PLACE)),
            line: render("line_render", lines, Some(&layout), strip, &segments(1)),
            edge: render("edge_render", lines, Some(&layout), strip, &segments(2)),
            cells: render(
                "heatmap_render",
                trk_shaders::HEATMAP_RENDER_WGSL,
                None,
                wgpu::PrimitiveTopology::TriangleList,
                &[],
            ),
            nearest: device.create_sampler(&wgpu::SamplerDescriptor {
                label: Some("nearest"),
                ..wgpu::SamplerDescriptor::default()
            }),
            linear: target.is_srgb(),
            clock: timestamps.then(|| GpuClock::new(device, queue, meter.clone())),
            router: Router::new(compute.then_some(LIMITS)),
            shaders,
            meter,
            start: Instant::now(),
            frame: 0,
            load: Load::default(),
            decision: None,
            jobs: Jobs::default(),
            open: 0,
        }
    }

    /// First thing in every callback's `prepare`, which then adds to `load` what it has to compute.
    fn begin(&mut self, frame: u64) {
        if self.frame != frame {
            (self.frame, self.load, self.decision, self.open) = (frame, Load::default(), None, 0);
            self.jobs.clear();
            if let Some(c) = &mut self.clock {
                c.poll(frame);
            }
        }
        self.open += 1;
    }
    /// Who computes this frame. Only known once every callback has said what it needs.
    fn route(&mut self, policy: ComputePolicy) -> Compute {
        let d = *self.decision.get_or_insert_with(|| {
            let d = self.router.route(policy, self.load, self.start.elapsed().as_secs_f64());
            self.meter.decided(d);
            d
        });
        d.compute
    }
    /// Last thing in every callback's `finish_prepare`.
    fn end(&mut self, policy: ComputePolicy, encoder: &mut wgpu::CommandEncoder) {
        self.open = self.open.saturating_sub(1);
        if self.open == 0 && self.load != Load::default() {
            self.route(policy);
            self.jobs.run(self.frame, self.clock.as_mut(), &self.meter, encoder);
        }
    }
}

const LIMITS: Limits = if cfg!(target_arch = "wasm32") { Limits::BROWSER } else { Limits::NATIVE };

/// Bytes of one `vec4<f32>` vertex.
const VERTEX: u64 = 16;

fn uniform<T: bytemuck::Pod>(device: &wgpu::Device, label: &str) -> wgpu::Buffer {
    device.create_buffer(&wgpu::BufferDescriptor {
        label: Some(label),
        size: size_of::<T>() as u64,
        usage: wgpu::BufferUsages::UNIFORM | wgpu::BufferUsages::COPY_DST,
        mapped_at_creation: false,
    })
}

/// Makes `slot` hold at least `size` bytes. Returns whether its buffer is new.
fn grow(
    device: &wgpu::Device,
    slot: &mut Option<wgpu::Buffer>,
    label: &str,
    size: u64,
    usage: wgpu::BufferUsages,
) -> bool {
    if slot.as_ref().is_some_and(|b| b.size() >= size) {
        return false;
    }
    *slot = Some(device.create_buffer(&wgpu::BufferDescriptor {
        label: Some(label),
        size: size.next_power_of_two().max(4096),
        usage: usage | wgpu::BufferUsages::COPY_DST,
        mapped_at_creation: false,
    }));
    true
}

fn bind(
    device: &wgpu::Device,
    pipeline: &wgpu::ComputePipeline,
    entries: &[wgpu::BindingResource<'_>],
) -> wgpu::BindGroup {
    let entries: Vec<_> = entries
        .iter()
        .enumerate()
        .map(|(i, r)| wgpu::BindGroupEntry { binding: i as u32, resource: r.clone() })
        .collect();
    device.create_bind_group(&wgpu::BindGroupDescriptor {
        label: None,
        layout: &pipeline.get_bind_group_layout(0),
        entries: &entries,
    })
}

/// Straight-alpha color for the render shaders.
fn color(c: eframe::egui::Color32, linear: bool) -> [f32; 4] {
    let [r, g, b, a] = c.to_srgba_unmultiplied().map(|v| f32::from(v) / 255.0);
    let convert = |v: f32| if v <= 0.04045 { v / 12.92 } else { ((v + 0.055) / 1.055).powf(2.4) };
    if linear { [convert(r), convert(g), convert(b), a] } else { [r, g, b, a] }
}
