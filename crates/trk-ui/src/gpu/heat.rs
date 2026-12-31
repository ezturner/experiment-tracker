//! A heatmap: `heatmap_quantize` fills a texture with one texel per cell, drawn without filtering.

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
    heat::{self, Cells, Scale},
    link::{Colormap, Compute},
    moe::{self, Matrix},
};
use web_time::Instant;

#[derive(Clone)]
pub enum Source {
    /// Layers over as many pixel columns.
    Layers {
        grid: Arc<LayerGrid>,
        viewport: Viewport,
        columns: usize,
        scale: Scale,
    },
    Experts(Arc<Matrix>),
}

impl Source {
    fn fill(&self, map: Colormap, cells: &mut Cells) -> HeatmapUniforms {
        match self {
            Self::Layers { grid, viewport, columns, scale } => {
                cells.layers(grid, *viewport, *columns, scale);
                heat::uniforms(cells, map, scale.ends())
            }
            Self::Experts(m) => {
                cells.experts(m, map);
                heat::uniforms(cells, map, moe::color_range(map))
            }
        }
    }
    fn same(&self, other: &Self) -> bool {
        match (self, other) {
            (
                Self::Layers { grid: a, viewport: v, columns: c, scale: r },
                Self::Layers { grid: b, viewport: w, columns: d, scale: s },
            ) => Arc::ptr_eq(a, b) && (v, c, r) == (w, d, s),
            (Self::Experts(a), Self::Experts(b)) => Arc::ptr_eq(a, b),
            _ => false,
        }
    }
}

pub struct Heat {
    pub id: egui::Id,
    pub frame: u64,
    pub compute: Compute,
    /// Runs the kernel even if nothing changed, this many times.
    pub repeat: Option<u32>,
    pub source: Source,
    pub map: Colormap,
}

#[derive(Default)]
struct Map {
    done: Option<(Source, Colormap, bool)>,
    cells: Cells,
    values: Option<wgpu::Buffer>,
    masks: Option<wgpu::Buffer>,
    colors: Option<wgpu::Buffer>,
    uniforms: Option<wgpu::Buffer>,
    group: Option<wgpu::BindGroup>,
    texture: Option<(wgpu::Texture, wgpu::BindGroup)>,
    rgba: Vec<u32>,
}

#[derive(Default)]
struct Maps(HashMap<egui::Id, Map>);

impl Heat {
    fn run(
        &self,
        k: &mut Kernels,
        m: &mut Map,
        device: &wgpu::Device,
        queue: &wgpu::Queue,
        encoder: &mut wgpu::CommandEncoder,
    ) {
        use wgpu::BufferUsages as Usage;
        let on_gpu = k.on_gpu(self.compute);
        let done = m.done.as_ref().is_some_and(|d| d.0.same(&self.source) && (d.1, d.2) == (self.map, on_gpu));
        if self.repeat.is_none() && done {
            return;
        }
        // Picking a cell for each pixel is the same work for both paths and counts as input.
        let start = Instant::now();
        let u = self.source.fill(self.map, &mut m.cells);
        m.done = Some((self.source.clone(), self.map, on_gpu));
        let c = &m.cells;
        if c.is_empty() {
            m.texture = None;
            return;
        }
        k.meter.ran();
        let extent = wgpu::Extent3d { width: c.columns as u32, height: c.rows as u32, depth_or_array_layers: 1 };
        if m.texture.as_ref().is_none_or(|t| t.0.size() != extent) {
            m.texture = Some(texture(k, device, extent));
        }
        let Some((texture, _)) = &m.texture else { return };
        let layout =
            wgpu::TexelCopyBufferLayout { offset: 0, bytes_per_row: Some(c.stride as u32 * 4), rows_per_image: None };

        if let Some(kernels) = k.compute.as_ref().filter(|_| on_gpu) {
            let size = c.len() as u64 * 4;
            let mut fresh = grow(device, &mut m.values, "cells", size, Usage::STORAGE);
            fresh |= grow(device, &mut m.masks, "masks", size, Usage::STORAGE);
            fresh |= grow(device, &mut m.colors, "colors", size, Usage::STORAGE | Usage::COPY_SRC);
            let uniforms = m.uniforms.get_or_insert_with(|| uniform::<HeatmapUniforms>(device, "quantize"));
            let (Some(values), Some(masks), Some(colors)) = (&m.values, &m.masks, &m.colors) else { return };
            queue.write_buffer(values, 0, bytemuck::cast_slice(&c.values));
            queue.write_buffer(masks, 0, bytemuck::cast_slice(&c.masks));
            queue.write_buffer(uniforms, 0, bytemuck::bytes_of(&u));
            k.meter.add(|s| s.upload_us += us(start));

            let start = Instant::now();
            if fresh || m.group.is_none() {
                let entries = [uniforms, values, masks, colors].map(wgpu::Buffer::as_entire_binding);
                m.group = Some(bind(device, &kernels.quantize, &entries));
            }
            let repeat = self.repeat.unwrap_or(1);
            let timestamp_writes = k.clock.as_mut().and_then(|c| c.pass(self.frame, repeat));
            let mut pass =
                encoder.begin_compute_pass(&wgpu::ComputePassDescriptor { label: Some("heatmap"), timestamp_writes });
            pass.set_pipeline(&kernels.quantize);
            pass.set_bind_group(0, &m.group, &[]);
            let mut once = 0.0;
            for i in 0..repeat {
                if i == 1 {
                    once = us(start);
                }
                pass.dispatch_workgroups((c.len() as u32).div_ceil(64), 1, 1);
            }
            drop(pass);
            let extra = if repeat > 1 { us(start) - once } else { 0.0 };
            k.meter.add_repeats(extra);
            encoder.copy_buffer_to_texture(
                wgpu::TexelCopyBufferInfo { buffer: colors, layout },
                texture.as_image_copy(),
                extent,
            );
            k.meter.add(|s| s.encode_us += us(start) - extra);
        } else {
            k.meter.add(|s| s.upload_us += us(start));
            let start = Instant::now();
            m.rgba.resize(c.len(), 0);
            trk_shaders::run_heatmap_quantize_cpu(&u, &c.values, &c.masks, &mut m.rgba);
            let took = us(start);
            k.meter.add(|s| *s.compute_us.get_or_insert(0.0) += took);
            let start = Instant::now();
            queue.write_texture(texture.as_image_copy(), bytemuck::cast_slice(&m.rgba), layout, extent);
            k.meter.add(|s| s.upload_us += us(start));
        }
        k.meter.add(|s| s.points += c.len() as u64);
    }
}

fn texture(k: &Kernels, device: &wgpu::Device, size: wgpu::Extent3d) -> (wgpu::Texture, wgpu::BindGroup) {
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
        encoder: &mut wgpu::CommandEncoder,
        resources: &mut CallbackResources,
    ) -> Vec<wgpu::CommandBuffer> {
        let mut maps: Maps = resources.remove().unwrap_or_default();
        if let Some(k) = resources.get_mut::<Kernels>() {
            if let Some(c) = &mut k.clock {
                c.poll(self.frame);
            }
            self.run(k, maps.0.entry(self.id).or_default(), device, queue, encoder);
        }
        resources.insert(maps);
        vec![]
    }

    fn finish_prepare(
        &self,
        _: &wgpu::Device,
        _: &wgpu::Queue,
        encoder: &mut wgpu::CommandEncoder,
        resources: &mut CallbackResources,
    ) -> Vec<wgpu::CommandBuffer> {
        if let Some(c) = resources.get_mut::<Kernels>().and_then(|k| k.clock.as_mut()) {
            c.finish(encoder);
        }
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
