//! Which processor runs a frame's kernels.
//!
//! Both give the same numbers, so only time is at stake. Submitting any work to a GPU costs some
//! 12 µs, which a desktop's CPU needs for a few thousand buckets. WASM has no SIMD here and loses
//! far earlier. The crossovers were measured: `spec/adaptive-dispatch.md`.

use crate::{
    format,
    link::{Compute, ComputePolicy},
};

/// What a frame has to compute. Panels that already show the right thing are not in it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Load {
    /// Buckets of scalar curves.
    pub scalars: u64,
    /// Cells of heatmaps.
    pub cells: u64,
    /// Buckets of the differences between runs.
    pub deltas: u64,
}

impl Load {
    pub fn points(&self) -> u64 {
        self.scalars + self.cells + self.deltas
    }
}

/// Curves of at least `gpu` points go to the GPU and of fewer than `cpu` to the CPU. In between
/// they stay where the last ones ran, so that zooming across a limit switches once.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Limits {
    pub gpu: u64,
    pub cpu: u64,
}

impl Limits {
    pub const NATIVE: Self = Self { gpu: 4096, cpu: 2048 };
    pub const BROWSER: Self = Self { gpu: 512, cpu: 256 };
}

/// For so many seconds after a heatmap or a difference, the few curves that follow it stay on the
/// GPU: while zooming, answers arrive between frames that draw everything.
pub const WARM: f64 = 0.3;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Why {
    /// Nothing has been computed yet.
    #[default]
    Idle,
    /// Chosen by hand, or by a sweep.
    Pinned,
    /// There are no compute shaders.
    Only,
    Many(u64),
    Few(u64),
    Heatmap,
    Difference,
    /// Between the limits.
    Kept,
    /// Few, right after a frame that needed the GPU.
    Warm,
}

/// Where a frame's kernels ran, and why.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Decision {
    pub policy: ComputePolicy,
    pub compute: Compute,
    pub load: Load,
    pub why: Why,
}

impl Decision {
    /// `Auto→GPU (47,830 pts >= 4k)`
    pub fn text(&self) -> String {
        let on = match self.compute {
            Compute::Gpu => "GPU",
            Compute::Cpu => "CPU",
        };
        let limit = |n: u64| if n.is_multiple_of(1024) { format!("{}k", n / 1024) } else { n.to_string() };
        let count = |n: u64| format::steps(n.cast_signed());
        let pts = format!("{} pts", count(self.load.points()));
        match self.why {
            Why::Idle => format!("Auto→{on} (nothing to compute yet)"),
            Why::Pinned if self.load == Load::default() => format!("{on} (pinned)"),
            Why::Pinned => format!("{on} (pinned, {pts})"),
            Why::Only => format!("{on} (no compute shaders here)"),
            Why::Many(n) => format!("Auto→{on} ({pts} >= {})", limit(n)),
            Why::Few(n) => format!("Auto→{on} ({pts} < {})", limit(n)),
            Why::Heatmap => format!("Auto→{on} (heatmap, {} cells)", count(self.load.cells)),
            Why::Difference => format!("Auto→{on} (B − A, {} pts)", count(self.load.deltas)),
            Why::Kept => format!("Auto→{on} ({pts}, as before)"),
            Why::Warm => format!("Auto→{on} ({pts}, GPU warm)"),
        }
    }
}

#[derive(Clone, Debug)]
pub struct Router {
    /// `None` without compute shaders.
    limits: Option<Limits>,
    last: Compute,
    /// When a heatmap or a difference was last computed, in seconds.
    needed: Option<f64>,
}

impl Router {
    pub fn new(limits: Option<Limits>) -> Self {
        Self { limits, last: if limits.is_some() { Compute::Gpu } else { Compute::Cpu }, needed: None }
    }

    /// Decides for a frame at `now`, in seconds.
    pub fn route(&mut self, policy: ComputePolicy, load: Load, now: f64) -> Decision {
        let (compute, why) = match (self.limits, policy) {
            (None, _) => (Compute::Cpu, Why::Only),
            (_, ComputePolicy::Gpu) => (Compute::Gpu, Why::Pinned),
            (_, ComputePolicy::Cpu) => (Compute::Cpu, Why::Pinned),
            (Some(l), ComputePolicy::Auto) => self.weigh(l, load, now),
        };
        if policy == ComputePolicy::Auto {
            self.last = compute;
        }
        Decision { policy, compute, load, why }
    }

    fn weigh(&mut self, l: Limits, load: Load, now: f64) -> (Compute, Why) {
        if load.cells + load.deltas > 0 {
            self.needed = Some(now);
        }
        let warm = self.needed.is_some_and(|at| (0.0..WARM).contains(&(now - at)));
        match load.points() {
            n if n >= l.gpu => (Compute::Gpu, Why::Many(l.gpu)),
            _ if load.cells > 0 => (Compute::Gpu, Why::Heatmap),
            _ if load.deltas > 0 => (Compute::Gpu, Why::Difference),
            _ if warm => (Compute::Gpu, Why::Warm),
            n if n < l.cpu => (Compute::Cpu, Why::Few(l.cpu)),
            _ => (self.last, Why::Kept),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ComputePolicy::{Auto, Cpu, Gpu};

    fn curves(scalars: u64) -> Load {
        Load { scalars, ..Load::default() }
    }
    /// How often the processor changes over a series of frames, and where it ends.
    fn switches(r: &mut Router, loads: impl Iterator<Item = Load>) -> (usize, Compute) {
        let all: Vec<Compute> = loads.enumerate().map(|(i, l)| r.route(Auto, l, i as f64 / 60.0).compute).collect();
        (all.windows(2).filter(|w| w[0] != w[1]).count(), *all.last().unwrap())
    }

    #[test]
    fn a_desktop_sends_many_points_to_the_gpu_and_few_to_the_cpu() {
        let mut r = Router::new(Some(Limits::NATIVE));
        let route = |r: &mut Router, n| r.route(Auto, curves(n), 9.0);
        assert_eq!(route(&mut r, 47_830).text(), "Auto→GPU (47,830 pts >= 4k)");
        assert_eq!(route(&mut r, 4_096).compute, Compute::Gpu);
        assert_eq!(route(&mut r, 2_048).text(), "Auto→GPU (2,048 pts, as before)");
        assert_eq!(route(&mut r, 2_047).compute, Compute::Cpu);
        assert_eq!(route(&mut r, 1_280).text(), "Auto→CPU (1,280 pts < 2k)");
        assert_eq!(route(&mut r, 4_095).text(), "Auto→CPU (4,095 pts, as before)");
        assert_eq!(route(&mut r, 4_096).compute, Compute::Gpu);
    }

    #[test]
    fn a_browser_prefers_the_gpu_much_earlier() {
        let mut r = Router::new(Some(Limits::BROWSER));
        assert_eq!(r.route(Auto, curves(255), 0.0).text(), "Auto→CPU (255 pts < 256)");
        assert_eq!(r.route(Auto, curves(511), 0.0).compute, Compute::Cpu);
        assert_eq!(r.route(Auto, curves(512), 0.0).text(), "Auto→GPU (512 pts >= 512)");
        assert_eq!(r.route(Auto, curves(256), 0.0).compute, Compute::Gpu);
    }

    #[test]
    fn zooming_across_a_limit_switches_once() {
        // A wheel that wanders around either limit, by up to a quarter each way.
        for (l, around) in [(Limits::NATIVE, [2_048, 4_096]), (Limits::BROWSER, [256, 512])] {
            for center in around {
                let shaky = (0..600u64).map(|i| {
                    let part = (i as f64 * 0.7).sin() * 0.25;
                    curves((center as f64 * (1.0 + part)) as u64)
                });
                let (n, _) = switches(&mut Router::new(Some(l)), shaky);
                assert!(n <= 1, "{n} switches around {center}");
            }
            // All the way in, and out again: once each way.
            let depth = |i: i32| curves((40_000.0 * 0.95f64.powi(i)) as u64);
            let (n, end) = switches(&mut Router::new(Some(l)), (0..140).chain((0..140).rev()).map(depth));
            assert_eq!((n, end), (2, Compute::Gpu));
        }
    }

    #[test]
    fn heatmaps_and_differences_always_go_to_the_gpu() {
        let mut r = Router::new(Some(Limits::NATIVE));
        let few = Load { scalars: 100, cells: 384, deltas: 0 };
        assert_eq!(r.route(Auto, few, 0.0).text(), "Auto→GPU (heatmap, 384 cells)");
        let map = Load { cells: 48 * 512, ..Load::default() };
        assert_eq!(r.route(Auto, map, 0.0).text(), "Auto→GPU (24,576 pts >= 4k)");
        let delta = Load { scalars: 300, cells: 0, deltas: 150 };
        assert_eq!(r.route(Auto, delta, 0.0).text(), "Auto→GPU (B − A, 150 pts)");
        // One panel that changes on its own later is not worth a submission.
        assert_eq!(r.route(Auto, curves(700), 5.0).compute, Compute::Cpu);
    }

    #[test]
    fn answers_that_arrive_while_a_heatmap_is_zoomed_do_not_flicker() {
        let mut r = Router::new(Some(Limits::NATIVE));
        let frames = (0..120).map(|i| match i % 7 {
            3 => curves(700),
            _ => Load { scalars: 1_800, cells: 48 * 40, deltas: 0 },
        });
        assert_eq!(switches(&mut r, frames), (0, Compute::Gpu));
    }

    #[test]
    fn a_choice_by_hand_wins_and_leaves_auto_as_it_was() {
        let mut r = Router::new(Some(Limits::NATIVE));
        r.route(Auto, curves(100), 0.0);
        assert_eq!(r.route(Gpu, curves(100), 0.0).text(), "GPU (pinned, 100 pts)");
        assert_eq!(r.route(Cpu, curves(90_000), 0.0).compute, Compute::Cpu);
        assert_eq!(r.route(Gpu, curves(90_000), 0.0).compute, Compute::Gpu);
        assert_eq!(r.route(Auto, curves(3_000), 0.0).compute, Compute::Cpu, "as before the choice");
    }

    #[test]
    fn without_compute_shaders_everything_is_the_cpus() {
        let mut r = Router::new(None);
        for policy in ComputePolicy::ALL {
            let load = Load { scalars: 90_000, cells: 24_576, deltas: 9_000 };
            assert_eq!(r.route(policy, load, 0.0).text(), "CPU (no compute shaders here)");
        }
    }
}
