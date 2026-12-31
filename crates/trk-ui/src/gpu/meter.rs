//! What a frame's plots cost: the CPU's side by its clock, the kernels' by GPU timestamps.

use eframe::egui_wgpu::wgpu;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicU8, Ordering},
};
use trk_viz_scene::{link::Compute, timing::Sample};

/// Collects the cost of a frame across its callbacks, which run after the UI code has returned.
#[derive(Default)]
pub struct Meter(Mutex<State>);

#[derive(Default)]
struct State {
    frame: u64,
    compute: Compute,
    /// Whether any kernel ran in this frame.
    ran: bool,
    sample: Sample,
    /// CPU time spent on recording repeats, which only measuring needs.
    repeats_us: f64,
    gpu: Vec<(u64, f64)>,
    waiting: usize,
    coarse: bool,
}

/// What the frame before this one left behind.
#[derive(Default)]
pub struct Reading {
    /// The frame, if it ran kernels.
    pub frame: Option<(u64, Compute, Sample)>,
    /// What any frame costs, with or without them.
    pub upload_us: f64,
    pub draw_us: f64,
    /// `(frame, microseconds)` of GPU time, which arrives a few frames late.
    pub gpu: Vec<(u64, f64)>,
    /// Time to leave out of the frame's total: it went into repeating kernels for the clock.
    pub repeats_us: f64,
    /// GPU times still on their way.
    pub waiting: bool,
}

impl Meter {
    fn with<T>(&self, f: impl FnOnce(&mut State) -> T) -> T {
        f(&mut self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner))
    }

    /// Before the first callback of a frame.
    pub fn start(&self, frame: u64, compute: Compute) {
        self.with(|s| {
            (s.frame, s.compute, s.ran) = (frame, compute, false);
            s.sample = Sample::default();
            s.repeats_us = 0.0;
        });
    }
    /// After the last one.
    pub fn read(&self) -> Reading {
        self.with(|s| Reading {
            frame: std::mem::take(&mut s.ran).then_some((s.frame, s.compute, s.sample)),
            upload_us: s.sample.upload_us,
            draw_us: s.sample.draw_us,
            gpu: std::mem::take(&mut s.gpu),
            repeats_us: s.repeats_us,
            waiting: s.waiting > 0,
        })
    }
    /// Browsers round GPU timestamps to 65 or 100 µs. A kernel is far faster, so it has to run many times
    /// for a number that means anything.
    pub fn is_coarse(&self) -> bool {
        self.with(|s| s.coarse)
    }

    pub(super) fn add(&self, f: impl FnOnce(&mut Sample)) {
        self.with(|s| f(&mut s.sample));
    }
    pub(super) fn add_repeats(&self, us: f64) {
        self.with(|s| s.repeats_us += us);
    }
    pub(super) fn ran(&self) {
        self.with(|s| s.ran = true);
    }
}

pub(super) fn us(since: web_time::Instant) -> f64 {
    since.elapsed().as_secs_f64() * 1e6
}

/// Compute passes measured per frame.
const PASSES: u32 = 15;
const READBACKS: usize = 4;
const FREE: u8 = 0;
/// Written by a submitted frame, not mapped yet.
const WRITTEN: u8 = 1;
const MAPPING: u8 = 2;
const MAPPED: u8 = 3;
const FAILED: u8 = 4;

/// Times from the start of a frame's first compute pass to the end of its last.
pub(super) struct GpuClock {
    set: wgpu::QuerySet,
    resolved: wgpu::Buffer,
    slots: Vec<Slot>,
    /// Nanoseconds per tick.
    period: f64,
    /// Passes begun in this frame, and how often each kernel repeats.
    open: Option<(u64, u32, u32)>,
    meter: Arc<Meter>,
}

struct Slot {
    buffer: wgpu::Buffer,
    state: Arc<AtomicU8>,
    frame: u64,
    repeat: u32,
    last: usize,
}

impl GpuClock {
    pub fn new(device: &wgpu::Device, queue: &wgpu::Queue, meter: Arc<Meter>) -> Self {
        let size = u64::from(PASSES + 1) * 8;
        let buffer = |usage| {
            let label = Some("timestamps");
            device.create_buffer(&wgpu::BufferDescriptor { label, size, usage, mapped_at_creation: false })
        };
        Self {
            set: device.create_query_set(&wgpu::QuerySetDescriptor {
                label: Some("compute time"),
                ty: wgpu::QueryType::Timestamp,
                count: PASSES + 1,
            }),
            resolved: buffer(wgpu::BufferUsages::QUERY_RESOLVE | wgpu::BufferUsages::COPY_SRC),
            slots: (0..READBACKS)
                .map(|_| Slot {
                    buffer: buffer(wgpu::BufferUsages::MAP_READ | wgpu::BufferUsages::COPY_DST),
                    state: Arc::default(),
                    frame: 0,
                    repeat: 1,
                    last: 0,
                })
                .collect(),
            period: f64::from(queue.get_timestamp_period()),
            open: None,
            meter,
        }
    }

    /// Where the next compute pass of `frame` writes its times.
    pub fn pass(&mut self, frame: u64, repeat: u32) -> Option<wgpu::ComputePassTimestampWrites<'_>> {
        let passes = self.open.filter(|o| o.0 == frame).map_or(0, |o| o.1);
        if passes == PASSES {
            return None;
        }
        self.open = Some((frame, passes + 1, repeat));
        Some(wgpu::ComputePassTimestampWrites {
            query_set: &self.set,
            beginning_of_pass_write_index: (passes == 0).then_some(0),
            end_of_pass_write_index: Some(passes + 1),
        })
    }

    /// Once all of a frame's passes are recorded. Later calls in the same frame do nothing.
    pub fn finish(&mut self, encoder: &mut wgpu::CommandEncoder) {
        let Some((frame, passes, repeat)) = self.open.take() else { return };
        // With every slot in flight this frame goes unmeasured, which beats waiting.
        let Some(slot) = self.slots.iter_mut().find(|s| s.state.load(Ordering::Acquire) == FREE) else { return };
        encoder.resolve_query_set(&self.set, 0..passes + 1, &self.resolved, 0);
        encoder.copy_buffer_to_buffer(&self.resolved, 0, &slot.buffer, 0, u64::from(passes + 1) * 8);
        slot.state.store(WRITTEN, Ordering::Release);
        (slot.frame, slot.repeat, slot.last) = (frame, repeat, passes as usize);
        self.meter.with(|s| s.waiting += 1);
    }

    /// Moves earlier frames' results along. Called once per frame, before its first pass.
    pub fn poll(&mut self, frame: u64) {
        for slot in &mut self.slots {
            match slot.state.load(Ordering::Acquire) {
                // Its commands were submitted at the end of its own frame.
                WRITTEN if slot.frame < frame => {
                    slot.state.store(MAPPING, Ordering::Release);
                    let state = slot.state.clone();
                    slot.buffer.map_async(wgpu::MapMode::Read, .., move |r| {
                        state.store(if r.is_ok() { MAPPED } else { FAILED }, Ordering::Release);
                    });
                }
                MAPPED => {
                    let ticks = slot.buffer.get_mapped_range(..).ok().map(|b| {
                        let at = |i: usize| u64::from_le_bytes(b[i * 8..i * 8 + 8].try_into().unwrap_or_default());
                        at(slot.last).saturating_sub(at(0))
                    });
                    slot.buffer.unmap();
                    slot.state.store(FREE, Ordering::Release);
                    // Whole multiples of the browsers' rounding are a rounded clock, not a coincidence.
                    let ns = ticks.map(|t| t as f64 * self.period);
                    let round = ns.is_some_and(|t| t % 65_536.0 == 0.0 || t % 100_000.0 == 0.0);
                    self.meter.with(|s| {
                        s.waiting = s.waiting.saturating_sub(1);
                        s.coarse = round;
                        if let Some(t) = ns.filter(|t| *t > 0.0 && (!round || slot.repeat > 1)) {
                            s.gpu.push((slot.frame, t / 1e3 / f64::from(slot.repeat)));
                        }
                    });
                }
                FAILED => {
                    slot.state.store(FREE, Ordering::Release);
                    self.meter.with(|s| s.waiting = s.waiting.saturating_sub(1));
                }
                _ => {}
            }
        }
    }
}
