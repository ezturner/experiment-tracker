//! One panel's curves: `decimate_buckets` → `band_vertex_gen` → bands and antialiased lines. Or
//! `compare_delta` → the difference between two runs, and the area between it and zero.

use super::{Kernels, STYLE_STRIDE, VERTEX, bind, color, grow, meter::us, uniform};
use eframe::{
    egui::{self, Color32, PaintCallbackInfo},
    egui_wgpu::{CallbackResources, CallbackTrait, ScreenDescriptor, wgpu},
};
use std::{collections::HashMap, ops::Range, sync::Arc};
use trk_shaders::{BandBucketGpu, BandUniforms, CompareUniforms, DecimateUniforms, RenderStyleUniforms};
use trk_viz_scene::{
    Viewport,
    compare::Pairs,
    link::{Compute, ComputePolicy},
    panels::Strip,
    ranks::Drawing,
};
use web_time::Instant;

/// Where the buckets come from.
#[derive(Clone)]
pub enum Source {
    Band(Arc<Strip>),
    Ranks(Arc<Drawing>),
    /// Two runs at the same steps, and the sign of an improvement.
    Difference(Arc<Pairs>, i32),
}

impl Source {
    fn buckets(&self) -> &[BandBucketGpu] {
        match self {
            Self::Band(s) => &s.gpu,
            Self::Ranks(r) => &r.gpu,
            Self::Difference(p, _) => &p.a,
        }
    }
    fn origin(&self) -> i64 {
        match self {
            Self::Band(s) => s.origin,
            Self::Ranks(r) => r.origin,
            Self::Difference(p, _) => p.origin,
        }
    }
    fn same(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Band(a), Self::Band(b)) => Arc::ptr_eq(a, b),
            (Self::Ranks(a), Self::Ranks(b)) => Arc::ptr_eq(a, b),
            (Self::Difference(a, i), Self::Difference(b, j)) => Arc::ptr_eq(a, b) && i == j,
            _ => false,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Shape {
    /// From minimum to maximum.
    Fill,
    /// The part of a difference's area above or below this row of pixels, where zero is.
    Above(u32),
    Below(u32),
    Lower,
    Upper,
    /// Through the medians.
    Line,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Stroke {
    pub shape: Shape,
    /// Vertices of a rank's line; `None` for all of them.
    pub vertices: Option<Range<u32>>,
    pub color: Color32,
    pub spike: Color32,
    /// Physical pixels.
    pub width: f32,
}

pub struct Curves {
    pub id: egui::Id,
    pub frame: u64,
    pub policy: ComputePolicy,
    /// Runs the kernels even if nothing changed, this many times.
    pub repeat: Option<u32>,
    pub source: Source,
    pub viewport: Viewport,
    /// Bottom and top of the plot.
    pub range: (f64, f64),
    /// Size of the plot in physical pixels.
    pub size: [f32; 2],
    pub strokes: Vec<Stroke>,
}

/// Copies of the last bucket behind the data, so that every output bucket covers the same number of
/// input buckets.
const PADDING: usize = 256;
/// Buckets between the offsets a storage buffer can be bound at: 256 bytes.
const ALIGN: usize = 8;
/// Where the second kernel's uniforms begin, for the same reason, and the size of both.
const SECOND: usize = 256;
const BOTH: usize = SECOND + size_of::<BandUniforms>();

/// Which buckets a plot needs, and how many of them share a pixel.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Plan {
    start: usize,
    inputs: usize,
    outputs: usize,
    stride: usize,
}

impl Plan {
    /// Buckets always join the same neighbors while panning, or the envelope would shimmer.
    fn new(visible: Range<usize>, len: usize, pixels: f32) -> Self {
        let (from, to) = (visible.start.saturating_sub(1), (visible.end + 1).min(len));
        if from >= to {
            return Self::default();
        }
        let stride = (to - from).div_ceil((pixels as usize).max(1)).min(PADDING);
        let whole = stride * ALIGN / gcd(stride, ALIGN);
        let start = from / whole * whole;
        let outputs = (to - start).div_ceil(stride);
        Self { start, inputs: outputs * stride, outputs, stride }
    }
}

fn gcd(a: usize, b: usize) -> usize {
    if b == 0 { a } else { gcd(b, a % b) }
}

/// Everything the vertices depend on besides the buckets.
#[derive(Clone, Copy, Debug, PartialEq)]
struct Key {
    policy: ComputePolicy,
    plan: Plan,
    band: BandUniforms,
}

/// What a panel was asked to show, besides its source and strokes.
#[derive(Clone, Copy, PartialEq)]
struct View {
    policy: ComputePolicy,
    viewport: Viewport,
    range: (f64, f64),
    size: [f32; 2],
}

#[derive(Default)]
struct Panel {
    source: Option<Source>,
    /// The buckets with padding, which both paths read.
    padded: Vec<BandBucketGpu>,
    uploaded: bool,
    /// The buckets, or those of the baseline, and those of the run it is compared with.
    buckets: Option<wgpu::Buffer>,
    others: Option<wgpu::Buffer>,
    decimated: Option<wgpu::Buffer>,
    bands: Option<wgpu::Buffer>,
    lines: Option<wgpu::Buffer>,
    /// For both kernels, the second one's at [`SECOND`].
    uniforms: Option<wgpu::Buffer>,
    /// Bucket offset the groups were made for, and the groups.
    groups: Option<(usize, Option<wgpu::BindGroup>, wgpu::BindGroup)>,
    styles: Option<(wgpu::Buffer, wgpu::BindGroup)>,
    /// What `styles` and `draws` were made of.
    styled: Option<(Vec<Stroke>, [f32; 2], u32)>,
    done: Option<Key>,
    /// Set from one half of `prepare` to the other: whether anything about the panel changed, and
    /// what to compute then.
    due: bool,
    next: Option<(Plan, DecimateUniforms, BandUniforms)>,
    /// The view last drawn, which is quicker to compare than all that follows from it.
    seen: Option<View>,
    vertices: u32,
    draws: Vec<(Shape, Range<u32>)>,
    cpu: Scratch,
}

/// Buffers of the CPU path, kept to spare it the allocations.
#[derive(Default)]
struct Scratch {
    decimated: Vec<BandBucketGpu>,
    bands: Vec<[f32; 4]>,
    lines: Vec<[f32; 4]>,
}

#[derive(Default)]
struct Panels(HashMap<egui::Id, Panel>);

impl Curves {
    /// Where the buffers of a plot are kept. `place` says where it is drawn and not what it shows: they
    /// are used again for what comes next, and never freed.
    pub fn place(ui: &egui::Ui, place: impl std::hash::Hash + std::fmt::Debug) -> egui::Id {
        let id = ui.scope_id().with(place);
        #[cfg(test)]
        tests::SEEN.with_borrow_mut(|s| s.insert(id));
        id
    }

    fn plan(&self) -> Plan {
        match &self.source {
            Source::Band(s) => Plan::new(s.visible(self.viewport), s.gpu.len(), self.size[0]),
            // One vertex per rank and bucket: ranks have to stay apart.
            Source::Ranks(r) => Plan { start: 0, inputs: r.gpu.len(), outputs: r.gpu.len(), stride: 0 },
            // Already as many as there are pixels.
            Source::Difference(p, _) => {
                let shown = p.visible(self.viewport);
                let start = shown.start / ALIGN * ALIGN;
                Plan { start, inputs: shown.end - start, outputs: shown.end - start, stride: 0 }
            }
        }
    }

    fn uniforms(&self, plan: Plan) -> (DecimateUniforms, BandUniforms) {
        let x_min = (self.viewport.start - self.source.origin() as f64) as f32;
        let x_span = self.viewport.span() as f32;
        let decimate = DecimateUniforms {
            n_input: plan.inputs as u32,
            n_output: plan.outputs as u32,
            stride_min: plan.stride as u32,
            x_min,
            x_span,
            ..DecimateUniforms::default()
        };
        let band = BandUniforms {
            x_min,
            x_span,
            y_min: self.range.0 as f32,
            y_span: (self.range.1 - self.range.0) as f32,
            n_buckets: plan.outputs as u32,
            smooth_window: 1,
            ..BandUniforms::default()
        };
        (decimate, band)
    }

    /// Finds out what there is to compute, if anything.
    fn look(&self, k: &mut Kernels, p: &mut Panel) {
        let Self { policy, viewport, range, size, .. } = *self;
        let view = View { policy, viewport, range, size };
        let same = p.seen == Some(view)
            && p.source.as_ref().is_some_and(|s| s.same(&self.source))
            && p.styled.as_ref().is_some_and(|s| s.0 == self.strokes);
        // Nothing is uploaded, dispatched or counted for a panel that already shows this.
        p.due = self.repeat.is_some() || !same;
        if !p.due {
            return;
        }
        p.seen = Some(view);
        let plan = self.plan();
        let (decimate, band) = self.uniforms(plan);
        if !p.source.as_ref().is_some_and(|s| s.same(&self.source)) {
            p.source = Some(self.source.clone());
            p.padded.clear();
            if !matches!(self.source, Source::Difference(..)) {
                p.padded.extend_from_slice(self.source.buckets());
            }
            if let (Source::Band(_), Some(last)) = (&self.source, p.padded.last().copied()) {
                p.padded.resize(p.padded.len() + PADDING, last);
            }
            (p.uploaded, p.done, p.groups) = (false, None, None);
        }
        // Not who computes it: both get the same result, so a frame that is routed elsewhere is no
        // reason to do it again. A choice by hand is, for the times it shows.
        let key = Key { policy, plan, band };
        if self.repeat.is_none() && p.done == Some(key) {
            return;
        }
        p.done = Some(key);
        p.vertices = plan.outputs as u32;
        if plan.outputs == 0 {
            return;
        }
        let count = if let Source::Difference(..) = self.source { &mut k.load.deltas } else { &mut k.load.scalars };
        *count += plan.inputs as u64;
        p.next = Some((plan, decimate, band));
    }

    fn compute(&self, k: &mut Kernels, p: &mut Panel, by: Compute, device: &wgpu::Device, queue: &wgpu::Queue) {
        use wgpu::BufferUsages as Usage;
        let Some((plan, decimate, band)) = p.next.take() else { return };
        k.meter.ran();
        let decimates = matches!(self.source, Source::Band(_));
        let compared = if let Source::Difference(pairs, goal) = &self.source {
            let BandUniforms { x_min, x_span, y_min, y_span, n_buckets, .. } = band;
            let u = CompareUniforms { x_min, x_span, y_min, y_span, n_buckets, goal_dir: *goal, _pad0: 0, _pad1: 0 };
            Some((pairs, u))
        } else {
            None
        };
        let start = Instant::now();

        // The same vertex buffers for both paths. WebGL2 has no storage buffers at all.
        let vertex = Usage::VERTEX | if k.shaders.is_some() { Usage::STORAGE } else { Usage::empty() };
        let out = plan.outputs as u64;
        let mut fresh = grow(device, &mut p.bands, "band vertices", out * 2 * VERTEX, vertex);
        fresh |= grow(device, &mut p.lines, "line vertices", out * VERTEX, vertex);

        if fresh {
            p.groups = None;
        }
        if let Some(shaders) = k.shaders.as_ref().filter(|_| by == Compute::Gpu) {
            let input = compared.map_or(p.padded.as_slice(), |(pairs, _)| pairs.a.as_slice());
            let bytes = size_of_val(input) as u64;
            fresh |= grow(device, &mut p.buckets, "buckets", bytes, Usage::STORAGE);
            if compared.is_some() {
                fresh |= grow(device, &mut p.others, "other buckets", bytes, Usage::STORAGE);
            }
            if decimates {
                let size = out * size_of::<BandBucketGpu>() as u64;
                fresh |= grow(device, &mut p.decimated, "decimated buckets", size, Usage::STORAGE);
            }
            let (Some(buckets), Some(bands), Some(lines)) = (&p.buckets, &p.bands, &p.lines) else { return };
            if !p.uploaded {
                queue.write_buffer(buckets, 0, bytemuck::cast_slice(input));
                if let (Some(others), Some((pairs, _))) = (&p.others, compared) {
                    queue.write_buffer(others, 0, bytemuck::cast_slice(&pairs.b));
                }
                p.uploaded = true;
            }
            let uniforms = p.uniforms.get_or_insert_with(|| uniform::<[u8; BOTH]>(device, "curves"));
            let mut both = [0; BOTH];
            both[..size_of::<DecimateUniforms>()].copy_from_slice(bytemuck::bytes_of(&decimate));
            match &compared {
                Some((_, u)) => both[SECOND..].copy_from_slice(bytemuck::bytes_of(u)),
                None => both[SECOND..].copy_from_slice(bytemuck::bytes_of(&band)),
            }
            queue.write_buffer(uniforms, 0, &both);
            k.meter.add(|s| s.upload_us += us(start));

            let start = Instant::now();
            if fresh || p.groups.as_ref().is_none_or(|g| g.0 != plan.start) {
                let offset = (plan.start * size_of::<BandBucketGpu>()) as u64;
                let from = |buffer| wgpu::BindingResource::Buffer(wgpu::BufferBinding { buffer, offset, size: None });
                let source = from(buckets);
                let part = |offset: usize, size: usize| {
                    let size = wgpu::BufferSize::new(size as u64);
                    wgpu::BindingResource::Buffer(wgpu::BufferBinding { buffer: uniforms, offset: offset as u64, size })
                };
                let decimated = p.decimated.as_ref().filter(|_| decimates);
                let first = decimated.map(|d| {
                    let own = part(0, size_of::<DecimateUniforms>());
                    let entries = [own, source.clone(), d.as_entire_binding()];
                    bind(device, &shaders.decimate, &entries)
                });
                let input = decimated.map_or(source, wgpu::Buffer::as_entire_binding);
                let own = part(SECOND, size_of::<BandUniforms>());
                let (bands, lines) = (bands.as_entire_binding(), lines.as_entire_binding());
                let second = match p.others.as_ref().filter(|_| compared.is_some()) {
                    Some(others) => bind(device, &shaders.delta, &[own, input, from(others), bands, lines]),
                    None => bind(device, &shaders.vertices, &[own, input, bands, lines]),
                };
                p.groups = Some((plan.start, first, second));
            }
            let Some((_, first, second)) = &p.groups else { return };
            k.jobs.repeat = self.repeat.unwrap_or(1);
            if let Some(first) = first {
                k.jobs.add(0, &shaders.decimate, first, plan.outputs);
            }
            let kernel = if compared.is_some() { &shaders.delta } else { &shaders.vertices };
            k.jobs.add(first.is_some().into(), kernel, second, plan.outputs);
            k.meter.add(|s| s.encode_us += us(start));
        } else {
            let c = &mut p.cpu;
            c.bands.resize(plan.outputs * 2, [0.0; 4]);
            c.lines.resize(plan.outputs, [0.0; 4]);
            if let Some((pairs, u)) = &compared {
                let (a, b) = (&pairs.a[plan.start..], &pairs.b[plan.start..]);
                trk_shaders::run_compare_delta_cpu(u, a, b, &mut c.bands, &mut c.lines);
            } else {
                let input = if decimates {
                    c.decimated.resize(plan.outputs, BandBucketGpu::default());
                    trk_shaders::run_decimate_cpu(&decimate, &p.padded[plan.start..], &mut c.decimated);
                    &c.decimated
                } else {
                    &p.padded
                };
                trk_shaders::run_band_vertex_gen_cpu(&band, input, &mut c.bands, &mut c.lines);
            }
            let took = us(start);
            k.meter.add(|s| *s.compute_us.get_or_insert(0.0) += took);
            let start = Instant::now();
            if let (Some(bands), Some(lines)) = (&p.bands, &p.lines) {
                queue.write_buffer(bands, 0, bytemuck::cast_slice(&c.bands));
                queue.write_buffer(lines, 0, bytemuck::cast_slice(&c.lines));
            }
            k.meter.add(|s| s.upload_us += us(start));
        }
        k.meter.add(|s| s.points += plan.inputs as u64);
    }

    fn style(&self, k: &Kernels, p: &mut Panel, device: &wgpu::Device, queue: &wgpu::Queue) {
        if p.styled.as_ref().is_some_and(|s| s.0 == self.strokes && (s.1, s.2) == (self.size, p.vertices)) {
            return;
        }
        let styles: Vec<RenderStyleUniforms> = self
            .strokes
            .iter()
            .map(|s| RenderStyleUniforms {
                color: color(s.color, k.linear),
                spike_color: color(s.spike, k.linear),
                flags: match s.shape {
                    Shape::Fill | Shape::Above(_) | Shape::Below(_) => [0.0; 4],
                    _ => [self.size[0], self.size[1], s.width, 0.0],
                },
            })
            .collect();
        let vertices = p.vertices;
        p.draws.clear();
        p.draws.extend(self.strokes.iter().map(|s| (s.shape, s.vertices.clone().unwrap_or(0..vertices))));
        let size = STYLE_STRIDE * styles.len().max(1) as u64;
        if p.styles.as_ref().is_none_or(|s| s.0.size() < size) {
            let buffer = device.create_buffer(&wgpu::BufferDescriptor {
                label: Some("styles"),
                size,
                usage: wgpu::BufferUsages::UNIFORM | wgpu::BufferUsages::COPY_DST,
                mapped_at_creation: false,
            });
            let one = wgpu::BufferSize::new(size_of::<RenderStyleUniforms>() as u64);
            let group = device.create_bind_group(&wgpu::BindGroupDescriptor {
                label: Some("styles"),
                layout: &k.fill.get_bind_group_layout(0),
                entries: &[wgpu::BindGroupEntry {
                    binding: 0,
                    resource: wgpu::BindingResource::Buffer(wgpu::BufferBinding {
                        buffer: &buffer,
                        offset: 0,
                        size: one,
                    }),
                }],
            });
            p.styles = Some((buffer, group));
        }
        if let Some((buffer, _)) = &p.styles {
            let mut bytes = vec![0; size as usize];
            for (slot, s) in bytes.as_chunks_mut::<{ STYLE_STRIDE as usize }>().0.iter_mut().zip(&styles) {
                slot[..size_of::<RenderStyleUniforms>()].copy_from_slice(bytemuck::bytes_of(s));
            }
            queue.write_buffer(buffer, 0, &bytes);
        }
        p.styled = Some((self.strokes.clone(), self.size, vertices));
    }
}

impl CallbackTrait for Curves {
    fn prepare(
        &self,
        _: &wgpu::Device,
        _: &wgpu::Queue,
        _: &ScreenDescriptor,
        _: &mut wgpu::CommandEncoder,
        resources: &mut CallbackResources,
    ) -> Vec<wgpu::CommandBuffer> {
        // Out of the map while in use: the pipelines and the panel live side by side.
        let mut panels: Panels = resources.remove().unwrap_or_default();
        if let Some(k) = resources.get_mut::<Kernels>() {
            k.begin(self.frame);
            self.look(k, panels.0.entry(self.id).or_default());
        }
        resources.insert(panels);
        vec![]
    }

    fn finish_prepare(
        &self,
        device: &wgpu::Device,
        queue: &wgpu::Queue,
        encoder: &mut wgpu::CommandEncoder,
        resources: &mut CallbackResources,
    ) -> Vec<wgpu::CommandBuffer> {
        let mut panels: Panels = resources.remove().unwrap_or_default();
        if let Some(k) = resources.get_mut::<Kernels>() {
            if let Some(p) = panels.0.get_mut(&self.id)
                && std::mem::take(&mut p.due)
            {
                if p.next.is_some() {
                    let by = k.route(self.policy);
                    self.compute(k, p, by, device, queue);
                }
                let start = Instant::now();
                self.style(k, p, device, queue);
                k.meter.add(|s| s.upload_us += us(start));
            }
            k.end(self.policy, encoder);
        }
        resources.insert(panels);
        vec![]
    }

    fn paint(&self, info: PaintCallbackInfo, pass: &mut wgpu::RenderPass<'static>, resources: &CallbackResources) {
        let start = Instant::now();
        let (Some(k), Some(panels)) = (resources.get::<Kernels>(), resources.get::<Panels>()) else { return };
        let Some(p) = panels.0.get(&self.id) else { return };
        let (Some(bands), Some(lines), Some((_, styles))) = (&p.bands, &p.lines, &p.styles) else { return };
        let (view, clip) = (info.viewport_in_pixels(), info.clip_rect_in_pixels());
        // The rows of the clip rectangle from one row of the plot to another.
        let rows = |from: i32, to: i32| {
            let top = clip.top_px.max(view.top_px + from);
            let bottom = (clip.top_px + clip.height_px).min(view.top_px + to);
            [clip.left_px, top, clip.width_px, bottom - top].map(|v| u32::try_from(v).unwrap_or(0))
        };
        for (i, (shape, v)) in p.draws.iter().enumerate() {
            let v = v.start..v.end.min(p.vertices);
            // A band or line needs two buckets.
            if v.len() < 2 {
                continue;
            }
            pass.set_bind_group(0, styles, &[i as u32 * STYLE_STRIDE as u32]);
            let segments = v.len() as u32 - 1;
            let (from, to) = (u64::from(v.start) * VERTEX, u64::from(v.end) * VERTEX);
            match shape {
                Shape::Fill => {
                    pass.set_pipeline(&k.fill);
                    pass.set_vertex_buffer(0, bands.slice(from * 2..to * 2));
                    pass.draw(0..v.len() as u32 * 2, 0..1);
                }
                Shape::Above(zero) | Shape::Below(zero) => {
                    let zero = *zero as i32;
                    let part = if let Shape::Above(_) = shape { rows(0, zero) } else { rows(zero, view.height_px) };
                    let [x, y, w, h] = part;
                    if w > 0 && h > 0 {
                        pass.set_scissor_rect(x, y, w, h);
                        pass.set_pipeline(&k.area);
                        pass.set_vertex_buffer(0, bands.slice(from * 2..to * 2));
                        pass.draw(0..v.len() as u32 * 2, 0..1);
                        let [x, y, w, h] = rows(0, view.height_px);
                        pass.set_scissor_rect(x, y, w, h);
                    }
                }
                Shape::Line => {
                    pass.set_pipeline(&k.line);
                    pass.set_vertex_buffer(0, lines.slice(from..to));
                    pass.set_vertex_buffer(1, lines.slice(from + VERTEX..to));
                    pass.draw(0..4, 0..segments);
                }
                Shape::Lower | Shape::Upper => {
                    let edge = if *shape == Shape::Upper { VERTEX } else { 0 };
                    pass.set_pipeline(&k.edge);
                    pass.set_vertex_buffer(0, bands.slice(from * 2 + edge..to * 2));
                    pass.set_vertex_buffer(1, bands.slice(from * 2 + edge + 2 * VERTEX..to * 2));
                    pass.draw(0..4, 0..segments);
                }
            }
        }
        k.meter.add(|s| s.draw_us += us(start));
    }
}

#[cfg(test)]
pub mod tests {
    use super::*;
    use std::{cell::RefCell, collections::HashSet};

    thread_local! {
        /// Every place asked for so far.
        pub static SEEN: RefCell<HashSet<egui::Id>> = RefCell::default();
    }

    #[test]
    fn every_pixel_covers_as_many_buckets_and_the_same_ones_while_panning() {
        for (len, pixels) in [(2048, 348.0), (393, 348.0), (4096, 200.0), (9, 348.0), (100_000, 300.0)] {
            for from in (0..len).step_by(len / 7 + 1) {
                let to = (from + len / 2 + 1).min(len);
                let p = Plan::new(from..to, len, pixels);
                assert_eq!((p.inputs, p.start % p.stride, p.start % ALIGN), (p.outputs * p.stride, 0, 0));
                assert!(p.start <= from.saturating_sub(1) && p.start + p.inputs >= (to + 1).min(len));
                assert!(p.start + p.inputs <= len + PADDING, "the padding reaches");
                assert!(p.outputs <= pixels as usize + 2 + ALIGN || p.stride == PADDING, "{p:?}");
            }
        }
        assert_eq!(Plan::new(5..5, 5, 300.0), Plan { start: 0, inputs: 1, outputs: 1, stride: 1 }.max_for(5));
        assert_eq!(Plan::new(0..0, 0, 300.0), Plan::default());
    }

    impl Plan {
        /// An empty view just past the data still keeps the last bucket for the line that leads there.
        fn max_for(self, len: usize) -> Self {
            Self { inputs: len, outputs: len, ..self }
        }
    }
}
