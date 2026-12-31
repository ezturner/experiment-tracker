//! A heatmap: `heatmap_quantize` fills a texture with one texel per cell, drawn without filtering.
//! The texture holds the whole grid, so panning and most of zooming only move a window over it.

use super::{Kernels, bind, grow, meter::us, uniform};
use eframe::{
    egui::{self, PaintCallbackInfo},
    egui_wgpu::{CallbackResources, CallbackTrait, ScreenDescriptor, wgpu},
};
use std::{collections::HashMap, sync::Arc};
use trk_shaders::HeatmapUniforms;
use trk_viz_data::series::LayerGrid;
use trk_viz_scene::{
    Viewport,
    heat::{self, Cells, Scale, Tiling},
    link::{Colormap, Compute, ComputePolicy},
    moe::{self, Matrix},
};
use web_time::Instant;

#[derive(Clone)]
pub enum Source {
    /// Layers over as many pixel columns.
    Layers {
        grid: Arc<LayerGrid>,
        viewport: Viewport,
        /// Pixels across, which decide how many buckets a cell joins.
        columns: usize,
        scale: Scale,
    },
    Experts(Arc<Matrix>),
}

impl Source {
    /// What the cells depend on besides the data itself, and the part of them to show.
    fn layout(&self, limit: usize) -> (Option<Tiling>, [f32; 4]) {
        match self {
            Self::Layers { grid, viewport, columns, .. } => {
                let t = Tiling::new(grid, *viewport, *columns, limit);
                let [left, width] = t.window(grid, *viewport);
                (Some(t), [left, 0.0, width, 1.0])
            }
            Self::Experts(_) => (None, [0.0, 0.0, 1.0, 1.0]),
        }
    }
    fn fill(&self, tiling: Option<Tiling>, map: Colormap, cells: &mut Cells) -> HeatmapUniforms {
        let ends = match (self, tiling) {
            (Self::Layers { grid, scale, .. }, Some(t)) => {
                cells.layers(grid, t, scale);
                scale.ends()
            }
            (Self::Experts(m), _) => {
                cells.experts(m, map);
                moe::color_range(map)
            }
            (Self::Layers { .. }, None) => unreachable!("a layer grid always has a layout"),
        };
        heat::uniforms(cells, map, ends)
    }
    /// Whether both have the same cells, wherever their windows are.
    fn same(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Layers { grid: a, scale: r, .. }, Self::Layers { grid: b, scale: s, .. }) => {
                Arc::ptr_eq(a, b) && r == s
            }
            (Self::Experts(a), Self::Experts(b)) => Arc::ptr_eq(a, b),
            _ => false,
        }
    }
}

pub struct Heat {
    pub id: egui::Id,
    pub frame: u64,
    pub policy: ComputePolicy,
    /// Runs the kernel even if nothing changed, this many times.
    pub repeat: Option<u32>,
    pub source: Source,
    pub map: Colormap,
}

#[derive(Default)]
struct Map {
    /// What `cells` holds. Only this changing uploads them again.
    filled: Option<(Source, Option<Tiling>, Colormap)>,
    cells: Cells,
    input: HeatmapUniforms,
    /// Whether the buffers hold `cells`, which only the compute shader needs.
    uploaded: bool,
    /// The policy under which the texture was colored, if it shows `cells`.
    colored: Option<ComputePolicy>,
    /// Set from one half of `prepare` to the other when the texture has to be colored.
    due: bool,
    values: Option<wgpu::Buffer>,
    masks: Option<wgpu::Buffer>,
    colors: Option<wgpu::Buffer>,
    uniforms: Option<wgpu::Buffer>,
    group: Option<wgpu::BindGroup>,
    texture: Option<(wgpu::Texture, wgpu::BindGroup)>,
    window: Option<(wgpu::Buffer, [f32; 4])>,
    rgba: Vec<u32>,
}

#[derive(Default)]
struct Maps(HashMap<egui::Id, Map>);

impl Heat {
    /// Joins buckets into cells and finds out whether they have to be colored.
    fn look(&self, k: &mut Kernels, m: &mut Map, device: &wgpu::Device, queue: &wgpu::Queue) {
        let start = Instant::now();
        let (tiling, window) = self.source.layout(device.limits().max_texture_dimension_2d as usize);
        let filled = m.filled.as_ref();
        if !filled.is_some_and(|f| f.0.same(&self.source) && (f.1, f.2) == (tiling, self.map)) {
            // Joining buckets into cells is the same work for both paths and counts as input.
            m.input = self.source.fill(tiling, self.map, &mut m.cells);
            m.filled = Some((self.source.clone(), tiling, self.map));
            (m.uploaded, m.colored) = (false, None);
        }
        let c = &m.cells;
        if c.is_empty() {
            m.texture = None;
            return;
        }
        let shown = m.window.get_or_insert_with(|| (uniform::<[f32; 4]>(device, "heatmap window"), [f32::NAN; 4]));
        let moved = shown.1 != window;
        if moved {
            queue.write_buffer(&shown.0, 0, bytemuck::cast_slice(&window));
            shown.1 = window;
        }
        // As for curves: another processor would paint the same colors.
        m.due = self.repeat.is_some() || m.colored != Some(self.policy);
        if m.due {
            k.load.cells += c.len() as u64;
        }
        if m.due || moved {
            k.meter.add(|s| s.upload_us += us(start));
        }
    }

    fn color(&self, k: &mut Kernels, m: &mut Map, by: Compute, device: &wgpu::Device, queue: &wgpu::Queue) {
        use wgpu::BufferUsages as Usage;
        let start = Instant::now();
        let c = &m.cells;
        let Some((window, _)) = &m.window else { return };
        k.meter.ran();
        let extent = wgpu::Extent3d { width: c.columns as u32, height: c.rows as u32, depth_or_array_layers: 1 };
        if m.texture.as_ref().is_none_or(|t| t.0.size() != extent) {
            m.texture = Some(texture(k, device, extent, window));
        }
        let Some((texture, _)) = &m.texture else { return };
        let layout =
            wgpu::TexelCopyBufferLayout { offset: 0, bytes_per_row: Some(c.stride as u32 * 4), rows_per_image: None };

        if let Some(shaders) = k.shaders.as_ref().filter(|_| by == Compute::Gpu) {
            let size = c.len() as u64 * 4;
            let mut fresh = grow(device, &mut m.values, "cells", size, Usage::STORAGE);
            fresh |= grow(device, &mut m.masks, "masks", size, Usage::STORAGE);
            fresh |= grow(device, &mut m.colors, "colors", size, Usage::STORAGE | Usage::COPY_SRC);
            let uniforms = m.uniforms.get_or_insert_with(|| uniform::<HeatmapUniforms>(device, "quantize"));
            let (Some(values), Some(masks), Some(colors)) = (&m.values, &m.masks, &m.colors) else { return };
            if fresh || !m.uploaded {
                queue.write_buffer(values, 0, bytemuck::cast_slice(&c.values));
                queue.write_buffer(masks, 0, bytemuck::cast_slice(&c.masks));
                queue.write_buffer(uniforms, 0, bytemuck::bytes_of(&m.input));
                m.uploaded = true;
            }
            k.meter.add(|s| s.upload_us += us(start));

            let start = Instant::now();
            if fresh || m.group.is_none() {
                let entries = [uniforms, values, masks, colors].map(wgpu::Buffer::as_entire_binding);
                m.group = Some(bind(device, &shaders.quantize, &entries));
            }
            if let Some(group) = &m.group {
                k.jobs.repeat = self.repeat.unwrap_or(1);
                k.jobs.add(0, &shaders.quantize, group, c.len());
                k.jobs.copies.push((colors.clone(), layout, texture.clone()));
            }
            k.meter.add(|s| s.encode_us += us(start));
        } else {
            k.meter.add(|s| s.upload_us += us(start));
            let start = Instant::now();
            m.rgba.resize(c.len(), 0);
            trk_shaders::run_heatmap_quantize_cpu(&m.input, &c.values, &c.masks, &mut m.rgba);
            let took = us(start);
            k.meter.add(|s| *s.compute_us.get_or_insert(0.0) += took);
            let start = Instant::now();
            queue.write_texture(texture.as_image_copy(), bytemuck::cast_slice(&m.rgba), layout, extent);
            k.meter.add(|s| s.upload_us += us(start));
        }
        m.colored = Some(self.policy);
        k.meter.add(|s| s.points += c.len() as u64);
    }
}

fn texture(
    k: &Kernels,
    device: &wgpu::Device,
    size: wgpu::Extent3d,
    window: &wgpu::Buffer,
) -> (wgpu::Texture, wgpu::BindGroup) {
    let texture = device.create_texture(&wgpu::TextureDescriptor {
        label: Some("heatmap"),
        size,
        mip_level_count: 1,
        sample_count: 1,
        dimension: wgpu::TextureDimension::D2,
        format: if k.linear { wgpu::TextureFormat::Rgba8UnormSrgb } else { wgpu::TextureFormat::Rgba8Unorm },
        usage: wgpu::TextureUsages::TEXTURE_BINDING | wgpu::TextureUsages::COPY_DST,
        view_formats: &[],
    });
    let view = texture.create_view(&wgpu::TextureViewDescriptor::default());
    let group = device.create_bind_group(&wgpu::BindGroupDescriptor {
        label: Some("heatmap"),
        layout: &k.cells.get_bind_group_layout(0),
        entries: &[
            wgpu::BindGroupEntry { binding: 0, resource: wgpu::BindingResource::TextureView(&view) },
            wgpu::BindGroupEntry { binding: 1, resource: wgpu::BindingResource::Sampler(&k.nearest) },
            wgpu::BindGroupEntry { binding: 2, resource: window.as_entire_binding() },
        ],
    });
    (texture, group)
}

impl CallbackTrait for Heat {
    fn prepare(
        &self,
        device: &wgpu::Device,
        queue: &wgpu::Queue,
        _: &ScreenDescriptor,
        _: &mut wgpu::CommandEncoder,
        resources: &mut CallbackResources,
    ) -> Vec<wgpu::CommandBuffer> {
        let mut maps: Maps = resources.remove().unwrap_or_default();
        if let Some(k) = resources.get_mut::<Kernels>() {
            k.begin(self.frame);
            self.look(k, maps.0.entry(self.id).or_default(), device, queue);
        }
        resources.insert(maps);
        vec![]
    }

    fn finish_prepare(
        &self,
        device: &wgpu::Device,
        queue: &wgpu::Queue,
        encoder: &mut wgpu::CommandEncoder,
        resources: &mut CallbackResources,
    ) -> Vec<wgpu::CommandBuffer> {
        let mut maps: Maps = resources.remove().unwrap_or_default();
        if let Some(k) = resources.get_mut::<Kernels>() {
            if let Some(m) = maps.0.get_mut(&self.id)
                && std::mem::take(&mut m.due)
            {
                let by = k.route(self.policy);
                self.color(k, m, by, device, queue);
            }
            k.end(self.policy, encoder);
        }
        resources.insert(maps);
        vec![]
    }

    fn paint(&self, _: PaintCallbackInfo, pass: &mut wgpu::RenderPass<'static>, resources: &CallbackResources) {
        let start = Instant::now();
        let (Some(k), Some(maps)) = (resources.get::<Kernels>(), resources.get::<Maps>()) else { return };
        let Some((_, group)) = maps.0.get(&self.id).and_then(|m| m.texture.as_ref()) else { return };
        pass.set_pipeline(&k.cells);
        pass.set_bind_group(0, group, &[]);
        pass.draw(0..6, 0..1);
        k.meter.add(|s| s.draw_us += us(start));
    }
}
