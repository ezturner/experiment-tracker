//! Measured frames: a rolling window, and a deterministic GPU-against-CPU sweep.
//!
//! Only frames that really ran the kernels are recorded, so an idle window keeps its last numbers
//! and none of them is made up. A stage nobody could measure stays `None`.

use crate::{
    axis::Viewport,
    link::{Compute, ComputePolicy},
};
use std::collections::VecDeque;

/// One frame's cost.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Sample {
    /// Writing buffers and textures.
    pub upload_us: f64,
    /// CPU time spent recording compute commands. Zero in CPU mode.
    pub encode_us: f64,
    /// Kernel time: GPU timestamps, or the CPU's clock.
    pub compute_us: Option<f64>,
    /// Recording the draw calls.
    pub draw_us: f64,
    /// CPU time of the whole frame.
    pub frame_ms: Option<f64>,
    /// Buckets and cells processed.
    pub points: u64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Quantiles {
    pub p50: f64,
    pub p95: f64,
    pub mean: f64,
}

pub fn quantiles(values: impl Iterator<Item = f64>) -> Option<Quantiles> {
    let mut v: Vec<f64> = values.filter(|v| v.is_finite()).collect();
    if v.is_empty() {
        return None;
    }
    v.sort_unstable_by(f64::total_cmp);
    let at = |q: f64| v[((v.len() - 1) as f64 * q).round() as usize];
    Some(Quantiles { p50: at(0.5), p95: at(0.95), mean: v.iter().sum::<f64>() / v.len() as f64 })
}

/// Quantiles of every stage.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Stats {
    pub frames: usize,
    pub upload_us: Option<Quantiles>,
    pub encode_us: Option<Quantiles>,
    pub compute_us: Option<Quantiles>,
    pub draw_us: Option<Quantiles>,
    pub frame_ms: Option<Quantiles>,
    pub points: u64,
}

impl Stats {
    fn of<'a>(samples: impl Iterator<Item = &'a Sample> + Clone) -> Self {
        let q = |f: fn(&Sample) -> Option<f64>| quantiles(samples.clone().filter_map(f));
        Self {
            frames: samples.clone().count(),
            upload_us: q(|s| Some(s.upload_us)),
            encode_us: q(|s| Some(s.encode_us)),
            compute_us: q(|s| s.compute_us),
            draw_us: q(|s| Some(s.draw_us)),
            frame_ms: q(|s| s.frame_ms),
            points: samples.last().map_or(0, |s| s.points),
        }
    }
}

pub const WINDOW: usize = 120;

/// The last [`WINDOW`] recorded frames.
#[derive(Clone, Debug, Default)]
pub struct Rolling {
    /// `(frame number, sample)`
    samples: VecDeque<(u64, Sample)>,
}

impl Rolling {
    pub fn push(&mut self, frame: u64, s: Sample) {
        if self.samples.len() == WINDOW {
            self.samples.pop_front();
        }
        self.samples.push_back((frame, s));
    }
    /// GPU timestamps and the frame's total arrive a few frames late.
    pub fn amend(&mut self, frame: u64, f: impl FnOnce(&mut Sample)) {
        if let Some((_, s)) = self.samples.iter_mut().rev().find(|(n, _)| *n == frame) {
            f(s);
        }
    }
    pub fn stats(&self) -> Stats {
        Stats::of(self.samples.iter().map(|(_, s)| s))
    }
    pub fn len(&self) -> usize {
        self.samples.len()
    }
    pub fn is_empty(&self) -> bool {
        self.samples.is_empty()
    }
}

pub const WARMUP: usize = 10;
pub const MEASURED: usize = 100;

/// What the frame being drawn has to do.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct SweepFrame {
    pub compute: Compute,
    pub viewport: Viewport,
}

/// 10 warm-up and 100 measured frames on the GPU, then the same on the CPU, with the same pans.
#[derive(Clone, Debug)]
pub struct Sweep {
    home: Viewport,
    restore: ComputePolicy,
    /// Frames started so far.
    started: usize,
    first_frame: u64,
    gpu: Vec<Option<Sample>>,
    cpu: Vec<Option<Sample>>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct SweepResult {
    pub gpu: Stats,
    pub cpu: Stats,
}

impl SweepResult {
    /// How many times faster the GPU ran the kernels, by median.
    pub fn compute_speedup(&self) -> Option<f64> {
        ratio(self.cpu.compute_us, self.gpu.compute_us)
    }
    /// The same for whole frames, which is what a person notices.
    pub fn frame_speedup(&self) -> Option<f64> {
        ratio(self.cpu.frame_ms, self.gpu.frame_ms)
    }

    pub fn tsv(&self, backend: &str) -> String {
        let mut out = String::from("stage\tgpu_p50\tgpu_p95\tgpu_mean\tcpu_p50\tcpu_p95\tcpu_mean\n");
        let cell = |q: Option<Quantiles>| match q {
            Some(q) => format!("{:.3}\t{:.3}\t{:.3}", q.p50, q.p95, q.mean),
            None => "n/a\tn/a\tn/a".into(),
        };
        for (name, g, c) in [
            ("upload_us", self.gpu.upload_us, self.cpu.upload_us),
            ("encode_us", self.gpu.encode_us, self.cpu.encode_us),
            ("compute_us", self.gpu.compute_us, self.cpu.compute_us),
            ("draw_us", self.gpu.draw_us, self.cpu.draw_us),
            ("frame_ms", self.gpu.frame_ms, self.cpu.frame_ms),
        ] {
            out += &format!("{name}\t{}\t{}\n", cell(g), cell(c));
        }
        out += &format!("frames\t{}\t\t\t{}\t\t\n", self.gpu.frames, self.cpu.frames);
        out += &format!("points\t{}\t\t\t{}\t\t\n", self.gpu.points, self.cpu.points);
        for (name, v) in [("compute_speedup", self.compute_speedup()), ("frame_speedup", self.frame_speedup())] {
            out += &format!("{name}\t{}\t\t\t\t\t\n", v.map_or("n/a".into(), |v| format!("{v:.2}")));
        }
        out + &format!("backend\t{backend}\t\t\t\t\t\n")
    }
}

pub fn ratio(slow: Option<Quantiles>, fast: Option<Quantiles>) -> Option<f64> {
    let of = |f: fn(&Quantiles) -> f64| match (slow.as_ref().map(f), fast.as_ref().map(f)) {
        (Some(s), Some(f)) if s > 0.0 && f > 0.0 => Some(s / f),
        _ => None,
    };
    // A browser clock that ticks every 100 µs can report a median of zero; its mean is still sound.
    of(|q| q.p50).or_else(|| of(|q| q.mean))
}

impl Sweep {
    pub fn new(home: Viewport, restore: ComputePolicy) -> Self {
        Self { home, restore, started: 0, first_frame: 0, gpu: vec![None; MEASURED], cpu: vec![None; MEASURED] }
    }

    /// Called once per frame. `None` when every frame has been drawn.
    pub fn next(&mut self, frame: u64) -> Option<SweepFrame> {
        if self.started == 0 {
            self.first_frame = frame;
        }
        let (i, half) = (self.started, WARMUP + MEASURED);
        if i >= 2 * half {
            return None;
        }
        self.started += 1;
        let compute = if i < half { Compute::Gpu } else { Compute::Cpu };
        // Both halves pan alike: ±1% of the span, never the same place twice in a row.
        let shift = (std::f64::consts::TAU * (i % half) as f64 / 20.0).sin() * 0.01 * self.home.span();
        Some(SweepFrame { compute, viewport: Viewport::new(self.home.start + shift, self.home.end + shift) })
    }

    fn slot(&mut self, frame: u64) -> Option<&mut Option<Sample>> {
        let i = usize::try_from(frame.checked_sub(self.first_frame)?).ok()?;
        let half = WARMUP + MEASURED;
        let (all, i) = if i < half { (&mut self.gpu, i) } else { (&mut self.cpu, i - half) };
        all.get_mut(i.checked_sub(WARMUP)?)
    }
    /// Files a sample under its frame; warm-up frames are dropped.
    pub fn record(&mut self, frame: u64, s: Sample) {
        if let Some(slot) = self.slot(frame) {
            *slot = Some(s);
        }
    }
    pub fn amend(&mut self, frame: u64, f: impl FnOnce(&mut Sample)) {
        if let Some(Some(s)) = self.slot(frame) {
            f(s);
        }
    }
    pub fn progress(&self) -> (usize, usize) {
        (self.started, 2 * (WARMUP + MEASURED))
    }
    pub fn home(&self) -> (Viewport, ComputePolicy) {
        (self.home, self.restore)
    }
    pub fn result(&self) -> SweepResult {
        SweepResult { gpu: Stats::of(self.gpu.iter().flatten()), cpu: Stats::of(self.cpu.iter().flatten()) }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample(us: f64) -> Sample {
        Sample {
            upload_us: us,
            compute_us: Some(us),
            draw_us: 1.0,
            frame_ms: Some(us / 1e3),
            points: 9,
            ..Sample::default()
        }
    }

    #[test]
    fn the_window_rolls_and_late_timestamps_find_their_frame() {
        let mut r = Rolling::default();
        assert_eq!(r.stats(), Stats::default());
        for f in 0..200 {
            r.push(f, Sample { compute_us: None, ..sample(f as f64) });
        }
        assert_eq!((r.len(), r.stats().compute_us), (WINDOW, None));
        r.amend(150, |s| s.compute_us = Some(41.0));
        r.amend(3, |_| panic!("frame 3 has left the window"));
        let s = r.stats();
        assert_eq!((s.compute_us.unwrap().p50, s.frames), (41.0, WINDOW));
        assert_eq!(s.upload_us.unwrap(), Quantiles { p50: 140.0, p95: 193.0, mean: 139.5 });
    }

    #[test]
    fn a_sweep_runs_both_halves_alike_and_never_repeats_a_viewport() {
        let home = Viewport::new(1000.0, 2000.0);
        let mut s = Sweep::new(home, ComputePolicy::Auto);
        let mut seen = vec![];
        for frame in 500.. {
            let Some(f) = s.next(frame) else { break };
            // The GPU takes 10 µs and the CPU 140, with outrageous warm-ups.
            let warm = seen.len() % (WARMUP + MEASURED) < WARMUP;
            let us = if warm {
                1e9
            } else if f.compute == Compute::Gpu {
                10.0
            } else {
                140.0
            };
            s.record(frame, Sample { compute_us: None, ..sample(us) });
            if frame >= 503 {
                // Timestamps come back three frames later.
                let of: &SweepFrame = &seen[frame as usize - 503];
                let us = if of.compute == Compute::Gpu { 10.0 } else { 140.0 };
                s.amend(frame - 3, |s| s.compute_us = Some(us));
            }
            seen.push(f);
        }
        assert_eq!(seen.len(), 220);
        assert!(seen[..110].iter().all(|f| f.compute == Compute::Gpu));
        assert!(seen[110..].iter().all(|f| f.compute == Compute::Cpu));
        assert!((0..110).all(|i| seen[i].viewport == seen[i + 110].viewport), "same pans");
        assert!(seen.windows(2).all(|w| w[0] != w[1]), "every frame has work to do");
        assert!(seen.iter().all(|f| (f.viewport.start - home.start).abs() <= 10.0 + 1e-9));
        let r = s.result();
        assert_eq!((r.gpu.frames, r.cpu.frames), (MEASURED, MEASURED));
        assert_eq!((r.gpu.upload_us.unwrap().p95, r.cpu.upload_us.unwrap().p95), (10.0, 140.0), "no warm-ups");
        assert!((r.compute_speedup().unwrap() - 14.0).abs() < 1e-9);
        assert!((r.frame_speedup().unwrap() - 14.0).abs() < 1e-9);
        assert_eq!(s.home(), (home, ComputePolicy::Auto));
    }

    #[test]
    fn unmeasured_stages_say_so() {
        let r = SweepResult::default();
        assert_eq!(r.compute_speedup(), None);
        let tsv = r.tsv("WebGPU");
        assert!(tsv.contains("compute_us\tn/a") && tsv.contains("compute_speedup\tn/a"));
        assert!(tsv.ends_with("backend\tWebGPU\t\t\t\t\t\n"));
        let columns: Vec<usize> = tsv.lines().map(|l| l.split('\t').count()).collect();
        assert!(columns.iter().all(|c| *c == 7), "{columns:?}");
        // A coarse clock: median zero, mean sound.
        let coarse = Some(Quantiles { p50: 0.0, p95: 100.0, mean: 10.0 });
        assert_eq!(ratio(Some(Quantiles { p50: 100.0, p95: 200.0, mean: 100.0 }), coarse), Some(10.0));
    }
}
