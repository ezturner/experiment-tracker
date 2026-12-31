//! What a frame's plots cost: the CPU's side by its clock, the kernels' by GPU timestamps.

use eframe::egui_wgpu::wgpu;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicU8, Ordering},
};
use trk_viz_scene::{link::Compute, router::Decision, timing::Sample};

/// Collects the cost of a frame across its callbacks, which run after the UI code has returned.
#[derive(Default)]
pub struct Meter(Mutex<State>);

#[derive(Default)]
struct State {
    frame: u64,
    /// Where this frame's kernels run.
    decision: Option<Decision>,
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
    pub decision: Option<Decision>,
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
    pub fn start(&self, frame: u64) {
        self.with(|s| {
            (s.frame, s.decision, s.ran) = (frame, None, false);
            s.sample = Sample::default();
            s.repeats_us = 0.0;
        });
    }
    /// After the last one.
    pub fn read(&self) -> Reading {
        self.with(|s| Reading {
            frame: s.decision.filter(|_| std::mem::take(&mut s.ran)).map(|d| (s.frame, d.compute, s.sample)),
            decision: s.decision.take(),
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
    pub(super) fn decided(&self, d: Decision) {
        self.with(|s| s.decision = Some(d));
    }
    pub(super) fn ran(&self) {
        self.with(|s| s.ran = true);
    }
}

pub(super) fn us(since: web_time::Instant) -> f64 {
    since.elapsed().as_secs_f64() * 1e6
}

const READBACKS: usize = 4;
const FREE: u8 = 0;
/// Written by a submitted frame, not mapped yet.
const WRITTEN: u8 = 1;
const MAPPING: u8 = 2;
const MAPPED: u8 = 3;
const FAILED: u8 = 4;

/// Times each frame's compute pass from its start to its end.
pub(super) struct GpuClock {
    set: wgpu::QuerySet,
    resolved: wgpu::Buffer,
    slots: Vec<Slot>,
    /// Nanoseconds per tick.
    period: f64,
    /// Frame of the pass that is not read back yet, and how often its kernels repeat.
    open: Option<(u64, u32)>,
    meter: Arc<Meter>,
}

struct Slot {
    buffer: wgpu::Buffer,
    state: Arc<AtomicU8>,
    frame: u64,
    repeat: u32,
}

impl GpuClock {
    pub fn new(device: &wgpu::Device, queue: &wgpu::Queue, meter: Arc<Meter>) -> Self {
        let size = 16;
        let buffer = |usage| {
            let label = Some("timestamps");
            device.create_buffer(&wgpu::BufferDescriptor { label, size, usage, mapped_at_creation: false })
        };
        Self {
            set: device.create_query_set(&wgpu::QuerySetDescriptor {
                label: Some("compute time"),
                ty: wgpu::QueryType::Timestamp,
                count: 2,
            }),
            resolved: buffer(wgpu::BufferUsages::QUERY_RESOLVE | wgpu::BufferUsages::COPY_SRC),
            slots: (0..READBACKS)
                .map(|_| Slot {
                    buffer: buffer(wgpu::BufferUsages::MAP_READ | wgpu::BufferUsages::COPY_DST),
                    state: Arc::default(),
                    frame: 0,
                    repeat: 1,
                })
                .collect(),
            period: f64::from(queue.get_timestamp_period()),
            open: None,
            meter,
        }
    }

    /// For the pass after which the clock starts, and for the one after which it stops.
    pub fn start(&self) -> wgpu::ComputePassTimestampWrites<'_> {
        self.end_of_pass(0)
    }
    pub fn stop(&mut self, frame: u64, repeat: u32) -> wgpu::ComputePassTimestampWrites<'_> {
        self.open = Some((frame, repeat));
        self.end_of_pass(1)
    }
    fn end_of_pass(&self, index: u32) -> wgpu::ComputePassTimestampWrites<'_> {
        wgpu::ComputePassTimestampWrites {
            query_set: &self.set,
            beginning_of_pass_write_index: None,
            end_of_pass_write_index: Some(index),
        }
    }

    /// Once the pass is recorded.
    pub fn finish(&mut self, encoder: &mut wgpu::CommandEncoder) {
        let Some((frame, repeat)) = self.open.take() else { return };
        // With every slot in flight this frame goes unmeasured, which beats waiting.
        let Some(slot) = self.slots.iter_mut().find(|s| s.state.load(Ordering::Acquire) == FREE) else { return };
        encoder.resolve_query_set(&self.set, 0..2, &self.resolved, 0);
        encoder.copy_buffer_to_buffer(&self.resolved, 0, &slot.buffer, 0, 16);
        slot.state.store(WRITTEN, Ordering::Release);
        (slot.frame, slot.repeat) = (frame, repeat);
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
                        at(1).saturating_sub(at(0))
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
