//! Drawing the plots on the GPU.
//!
//! Compute runs only in [`CallbackTrait::prepare`](egui_wgpu::CallbackTrait::prepare), and only when
//! something changed: a frame without changes writes nothing. The live GPU/CPU switch swaps who fills the vertex buffers and textures:
//! compute shaders, or the same kernels in Rust followed by an upload. Drawing never knows.

pub mod curves;
pub mod heat;
mod meter;

pub use meter::Meter;

use eframe::egui_wgpu::{RenderState, wgpu};
use meter::GpuClock;
use std::sync::Arc;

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
    compute: Option<Compute>,
    fill: wgpu::RenderPipeline,
    /// Lines through every vertex, and through every other one: the lower or upper edge of a band.
    line: wgpu::RenderPipeline,
    edge: wgpu::RenderPipeline,
    cells: wgpu::RenderPipeline,
    nearest: wgpu::Sampler,
    /// The surface blends in linear light, so colors have to be converted.
    linear: bool,
    clock: Option<GpuClock>,
    meter: Arc<Meter>,
}

struct Compute {
    decimate: wgpu::ComputePipeline,
    vertices: wgpu::ComputePipeline,
    quantize: wgpu::ComputePipeline,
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
        let compute = compute.then(|| Compute {
            decimate: kernel("decimate_buckets_cs", trk_shaders::DECIMATE_BUCKETS_WGSL),
            vertices: kernel("band_vertex_gen_cs", trk_shaders::BAND_VERTEX_GEN_WGSL),
            quantize: kernel("heatmap_quantize_cs", trk_shaders::HEATMAP_QUANTIZE_WGSL),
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
        let segments = |vertices| {
            let instance = wgpu::VertexStepMode::Instance;
            [vertex(0, vertices, instance, &A), vertex(1, vertices, instance, &B)]
        };
        let strip = wgpu::PrimitiveTopology::TriangleStrip;
        let lines = trk_shaders::LINE_RENDER_WGSL;
        let corners = [vertex(0, 1, wgpu::VertexStepMode::Vertex, &A)];
        Self {
            fill: render("band_render", trk_shaders::BAND_RENDER_WGSL, Some(&layout), strip, &corners),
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
            compute,
            meter,
        }
    }

    /// The compute shaders, unless the CPU was asked for or there are none.
    fn on_gpu(&self, wanted: trk_viz_scene::link::Compute) -> bool {
        self.compute.is_some() && wanted == trk_viz_scene::link::Compute::Gpu
    }
}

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
