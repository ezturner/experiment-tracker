//! Curves with the shape of a large training run, and the timeline they follow.

use super::names;

/// Steps of the public run; other lengths scale every landmark.
pub const FULL: i64 = 393_216;
/// Shorter runs cannot hold the planted anomalies apart.
pub const MIN_STEPS: i64 = 4_096;
pub const RANKS: i32 = 64;
/// The rank whose memory went bad.
pub const OUTLIER: i32 = 7;
pub const LAYERS: usize = 48;
pub const EXPERTS: usize = 384;
/// The layer that blew up.
pub const HOT_LAYER: usize = 31;

/// Landmarks of the parent run, in steps.
#[derive(Clone, Copy, Debug)]
pub struct Timeline {
    pub steps: i64,
    /// First step after the rewind: attempt 5 starts here.
    pub rewind: i64,
    /// End of the abandoned attempt 4.
    pub crash: i64,
    /// Last step the hero run inherits.
    pub fork: i64,
    /// Where experts move to other devices.
    pub placement: i64,
    /// Layer 31 grows from here until the rewind.
    pub drift: i64,
}

impl Timeline {
    pub fn new(steps: i64) -> Self {
        let mut t = Self { steps, rewind: 0, crash: 0, fork: 0, placement: 0, drift: 0 };
        t.rewind = t.at(352_321);
        t.fork = t.at(390_250);
        t.crash = t.rewind + 4_160.min((t.fork - t.rewind) / 2);
        t.placement = t.at(196_608);
        t.drift = t.rewind - 6_272.min(t.rewind / 4);
        t
    }
    /// A step of the full run on this run's scale.
    pub fn at(&self, step: i64) -> i64 {
        (i128::from(step) * i128::from(self.steps) / i128::from(FULL)) as i64
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Shape {
    Loss,
    Grad,
    LearningRate,
    /// Constant with noise.
    Flat,
    /// Hardware throughput: ranks move together, dip and recover.
    Rate,
    /// Share of tokens dropped: drifts, with bursts when routing goes out of balance.
    Drops,
    /// Slowly growing weights.
    Weights,
    /// Gradient norm of one layer.
    LayerGrad(usize),
    /// Falls with training like the loss, for evals.
    Eval,
    /// Rises smoothly with training toward `[0..100]`, for accuracy / pass@1 benchmarks.
    EvalScore,
    Constant,
    Step,
    Seconds,
    Progress,
    /// 0, 1, 2.
    Stage,
}

#[derive(Clone, Debug)]
pub struct Metric {
    pub id: i32,
    pub shape: Shape,
    pub base: f64,
    /// Relative noise.
    pub noise: f64,
    pub stride: i64,
    pub every_rank: bool,
    pub key: u64,
    /// True when the lower-LR branch regresses on this benchmark instead of improving.
    pub regress_on_fork: bool,
}

pub fn mix(x: u64) -> u64 {
    let mut z = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

/// In `[-1, 1]`, denser around 0.
#[inline]
pub fn noise(key: u64, at: i64) -> f64 {
    let r = mix(key ^ (at as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15));
    ((r & 63) + ((r >> 6) & 63)) as f64 / 63.0 - 1.0
}

pub fn unit(key: u64) -> f64 {
    (mix(key) >> 11) as f64 / (1u64 << 53) as f64
}

/// Smooth noise in `[-1, 1]` that takes a new value at every whole `x`.
fn wander(key: u64, x: f64) -> f64 {
    let (i, f) = (x.floor() as i64, x - x.floor());
    let (a, b) = (noise(key, i), noise(key, i + 1));
    a + (b - a) * f * f * (3.0 - 2.0 * f)
}

/// Now and then something disturbs the machines for a few thousand steps: a sudden onset, then a
/// slow recovery. Returns how bad it is, 0 to 1, and which host it hit if it was only one.
fn disturbance(key: u64, full: f64) -> (f64, Option<i32>) {
    const EVERY: f64 = 14_336.0;
    let cell = (full / EVERY).floor();
    let draw = |k: u64| unit(key ^ (cell as u64) << 8 ^ k);
    if draw(1) > 0.62 {
        return (0.0, None);
    }
    let length = 1_800.0 + 5_200.0 * draw(2);
    let since = full - cell * EVERY - draw(3) * (EVERY - length);
    if !(0.0..length).contains(&since) {
        return (0.0, None);
    }
    // One tenth of the way down, the rest back up.
    let at = since / length;
    let shape = if at < 0.1 { at / 0.1 } else { ((1.0 - at) / 0.9).powi(2) };
    let host = (draw(4) < 0.45).then(|| (draw(5) * f64::from(RANKS / 4)) as i32);
    (shape * (0.35 + 0.65 * draw(6)), host)
}

/// Keeps eleven significant bits: real trainers log no more information than that, and the values
/// compress and stay exact in `f32`.
#[inline]
pub fn coarse(v: f64) -> f64 {
    f64::from(f32::from_bits((v as f32).to_bits() & !0xfff))
}

/// Typical loss and gradient norm at a step of the full run.
pub fn loss(step: f64) -> f64 {
    1.62 + 9.68 * (1.0 + step / 900.0).powf(-0.62)
}
pub fn grad(step: f64) -> f64 {
    0.86 + 3.4 * (1.0 + step / 700.0).powf(-0.58)
}

impl Metric {
    /// What a metric of this name looks like.
    pub fn new(id: i32, name: &str) -> Self {
        let key = u64::from_le_bytes(blake3::hash(name.as_bytes()).as_bytes()[..8].try_into().unwrap_or_default());
        // Members of a layer group share a level, so a heatmap shows structure and not confetti.
        let family = name.split(|c: char| c.is_ascii_digit()).next().unwrap_or(name).len() as u64;
        let tail = name.rsplit(['.', '/']).next().unwrap_or(name);
        let level = 0.4 + 2.4 * unit(family ^ tail.bytes().fold(7, |h, b| mix(h ^ u64::from(b))));
        let mut m = Self {
            id,
            shape: Shape::Flat,
            base: level,
            noise: 0.06,
            stride: 128,
            every_rank: false,
            key,
            regress_on_fork: false,
        };
        let mut set = |shape, base, noise, stride, every_rank| {
            (m.shape, m.base, m.noise, m.stride, m.every_rank) = (shape, base, noise, stride, every_rank);
        };
        match name {
            "train/loss" => set(Shape::Loss, 1.0, 0.018, 1, true),
            "train/grad_norm" => set(Shape::Grad, 1.0, 0.09, 1, true),
            "train/cross_entropy_loss" => set(Shape::Loss, 0.99, 0.01, 128, false),
            "grad/norm/total" => set(Shape::Grad, 1.0, 0.05, 128, false),
            "optim/learning_rate" => set(Shape::LearningRate, 3e-4, 0.0, 1, false),
            "optim/adam_lr" => set(Shape::LearningRate, 1e-4, 0.0, 128, false),
            "throughput/mfu" => set(Shape::Rate, 0.482, 0.011, 8, true),
            "throughput/tokens_per_second" => set(Shape::Rate, 2.41e6, 0.011, 16, true),
            "throughput/total_tokens" => set(Shape::Step, 4_194_304.0, 0.0, 128, false),
            "moe/drop_fraction" => set(Shape::Drops, 0.018, 0.07, 16, true),
            "_step" | "global_step" => set(Shape::Step, 1.0, 0.0, 128, false),
            "_runtime" | "trainer.runtime" => set(Shape::Seconds, 0.0, 0.0, 128, false),
            "_timestamp" => set(Shape::Seconds, 1.0, 0.0, 128, false),
            "run_progress" => set(Shape::Progress, 1.0, 0.0, 128, false),
            "mixture/stage" => set(Shape::Stage, 1.0, 0.0, 128, false),
            "parameter_count" => set(Shape::Constant, 535e9, 0.0, 4096, false),
            "num_devices" => set(Shape::Constant, 256.0, 0.0, 4096, false),
            "num_hosts" => set(Shape::Constant, 64.0, 0.0, 4096, false),
            "eval_dropless/bpb" => set(Shape::Eval, 0.6142, 0.002, 2048, false),
            "eval/core/mmlu_5shot" => set(Shape::EvalScore, 74.20, 0.0018, 2048, false),
            "eval/core/arc_challenge" => set(Shape::EvalScore, 86.10, 0.0016, 2048, false),
            "eval/core/bbh_cot" => set(Shape::EvalScore, 68.40, 0.0020, 2048, false),
            "eval/core/hellaswag" => set(Shape::EvalScore, 84.60, 0.0015, 2048, false),
            "eval/math/math_500" => set(Shape::EvalScore, 62.40, 0.0022, 2048, false),
            "eval/math/gsm8k" => set(Shape::EvalScore, 83.90, 0.0018, 2048, false),
            "eval/code/humaneval_plus" => {
                set(Shape::EvalScore, 71.30, 0.0020, 2048, false);
                m.regress_on_fork = true;
            }
            "eval/code/mbpp_plus" => set(Shape::EvalScore, 75.80, 0.0018, 2048, false),
            _ if name.starts_with("eval_dropless/") => {
                let base = if name.ends_with("bpb") { 0.61 } else { 1.9 } * (0.8 + 0.5 * unit(key));
                set(Shape::Eval, base, 0.003, 2048, false);
                if name.contains("dolma_100_programing_languages") {
                    m.regress_on_fork = true;
                }
            }
            _ if name.starts_with("throughput/") && name.ends_with("mfu") => set(Shape::Flat, 0.48, 0.02, 128, false),
            _ if name.contains("_fraction") || name.contains("overflow_rate") => {
                set(Shape::Flat, 0.02, 0.15, 128, false)
            }
            _ if name.starts_with("mixture/weight/") => set(Shape::Constant, 0.01 * unit(key), 0.0, 4096, false),
            _ if name.starts_with("params/norm/") => set(Shape::Weights, 20.0 * level, 0.004, 128, false),
            _ if name.starts_with("grad/norm/") => {
                if let Some(l) = names::layer(name) {
                    // The group on the overview screen is logged often enough to zoom into.
                    let stride = if name.ends_with(".attn.w_o") { 16 } else { 128 };
                    let base = if name.ends_with(".attn.w_o") { 1.42 } else { level };
                    set(Shape::LayerGrad(l), base, 0.08, stride, false);
                }
            }
            _ => {}
        }
        m
    }
}

/// What changes for a run that left another one at a fork. Both share every sample up to `at`.
#[derive(Clone, Copy, Debug)]
pub struct Branch {
    /// Last shared step.
    pub at: i64,
    /// Draws its own noise from there on.
    pub key: u64,
    /// Relative change of loss and gradients that it settles at.
    pub loss: f64,
    pub grad: f64,
}
/// Steps of the full run in which a branch covers two thirds of the way to where it settles.
const SETTLE: f64 = 700.0;

/// How one run deviates from the common curves.
#[derive(Clone, Copy, Debug)]
pub struct Character {
    pub time: Timeline,
    pub lr: f64,
    /// Scales the loss.
    pub loss: f64,
    /// Epoch seconds of step 0 and seconds per step.
    pub start_s: f64,
    pub step_s: f64,
    /// Steps over which the loss runs away before the end of the run, or 0.
    pub runaway: i64,
    pub last: i64,
    /// Layer 31 grows before the rewind, and everything diverges after it in attempt 4.
    pub incident: bool,
    pub branch: Option<Branch>,
}

impl Character {
    /// Value of `m` on `rank`. `ghost` marks the attempt that was abandoned.
    pub fn value(&self, m: &Metric, step: i64, rank: i32, ghost: bool) -> f64 {
        let t = &self.time;
        // Shorter runs follow the same curves, compressed.
        let full = step as f64 * FULL as f64 / t.steps as f64;
        let branch = self.branch.filter(|b| step > b.at);
        let key = m.key ^ branch.map_or(0, |b| b.key);
        let jitter = |amount: f64| 1.0 + amount * noise(key ^ (rank as u64) << 32, step);
        // How far the branch has moved away from the run it left.
        let (loss_gain, grad_gain) = branch.map_or((1.0, 1.0), |b| {
            let since = (step - b.at) as f64 * FULL as f64 / t.steps as f64;
            let way = 1.0 - (-since / SETTLE).exp();
            (1.0 + b.loss * way, 1.0 + b.grad * way)
        });
        // 0 at the rewind, 1 at the crash; only the abandoned attempt goes there.
        let lost = if ghost { ((step - t.rewind) as f64 / (t.crash - t.rewind) as f64).max(0.0) } else { 0.0 };
        // Rank 7 drifts away from the others while layer 31 grows.
        let drift = if self.incident && step >= t.drift && (step < t.rewind || ghost) {
            ((step - t.drift) as f64 / (t.rewind - t.drift) as f64).min(1.0)
        } else {
            0.0
        };
        let outlier = if rank == OUTLIER { drift } else { 0.0 };
        let runaway = if self.runaway > 0 {
            ((step - self.last + self.runaway) as f64 / self.runaway as f64).max(0.0)
        } else {
            0.0
        };
        match m.shape {
            Shape::Loss => {
                let v = loss(full) * self.loss * loss_gain * m.base * (1.0 + 0.05 * outlier + 1.65 * runaway * runaway);
                coarse((v + 9.0 * (1.0 - (-2.2 * lost).exp())) * jitter(m.noise))
            }
            Shape::Grad => {
                let v = grad(full) * grad_gain * m.base * (1.0 + 0.35 * outlier + 2.0 * runaway * runaway);
                coarse(v * (6.0 * lost).exp() * jitter(m.noise))
            }
            Shape::LearningRate => f64::from((self.lr / 3e-4 * m.base * (full / 2000.0).min(1.0)) as f32),
            Shape::Flat => coarse(m.base * jitter(m.noise)),
            // Everything that reports throughput sees the same machines, hence the fixed keys.
            Shape::Rate => {
                let (depth, host) = disturbance(0x6d66_7500, full);
                let depth = match host {
                    Some(h) if h != rank / 4 => 0.0,
                    Some(_) => 0.13 * depth,
                    None => 0.08 * depth,
                };
                let common = 0.008 * wander(0x6d66_7501, full / 11_000.0) + 0.004 * wander(0x6d66_7502, full / 2_300.0);
                let spread = m.noise * (0.6 + 0.4 * wander(0x6d66_7503, full / 17_000.0));
                // Rank 7 overheats in the last stretch before the rewind, and the others wait for it.
                let heat = drift.powi(6) * if rank == OUTLIER { 0.27 } else { 0.11 };
                coarse(m.base * (1.0 + common - depth) * (1.0 - heat) * jitter(spread))
            }
            Shape::Drops => {
                let (burst, host) = disturbance(0x6d6f_6500, full);
                let burst = if host.is_some_and(|h| h != rank / 4) { 0.0 } else { 0.55 * burst };
                let common = 0.10 * wander(0x6d6f_6501, full / 13_000.0) + 0.04 * wander(0x6d6f_6502, full / 2_900.0);
                let spread = m.noise * (0.65 + 0.35 * wander(0x6d6f_6503, full / 19_000.0));
                coarse(m.base * (1.0 + common + burst) * jitter(spread))
            }
            Shape::Weights => coarse(m.base * (1.0 + 0.35 * (full / FULL as f64).sqrt()) * jitter(m.noise)),
            Shape::LayerGrad(l) => {
                let distance = (l as f64 - HOT_LAYER as f64).abs();
                // Early layers see larger gradients; the hot layer grows eightfold.
                let level = m.base * (1.22 - 0.3 * l as f64 / LAYERS as f64) * (0.55 + 0.45 * grad(full));
                let own = if l == HOT_LAYER { (2.12 * drift * drift).exp() } else { 1.0 };
                let spread = (6.0 * lost * (-distance / 9.0).exp()).exp();
                coarse(level * grad_gain * own * spread * jitter(m.noise))
            }
            Shape::Eval => {
                let eval_gain = if m.regress_on_fork { 2.0 - loss_gain } else { loss_gain };
                coarse(m.base * loss(full) / loss(FULL as f64) * self.loss * eval_gain * jitter(m.noise))
            }
            Shape::EvalScore => {
                let frac = (full / FULL as f64).clamp(0.0, 1.05);
                let curve = 0.30 + 0.70 * frac.powf(0.28);
                // After the fork: hero benefits modestly from 11-ckpt averaging; fork improves more
                // except on planted regressions.
                let post_fork = if step > t.fork {
                    let since = (step - t.fork) as f64 * FULL as f64 / t.steps as f64;
                    let way = 1.0 - (-since / SETTLE).exp();
                    match branch {
                        Some(_) if m.regress_on_fork => 1.0 - 0.036 * way,
                        Some(_) => 1.0 + 0.024 * way,
                        None => 1.0 + 0.009 * way,
                    }
                } else {
                    1.0
                };
                coarse((m.base * curve * post_fork * jitter(m.noise)).clamp(0.0, 100.0))
            }
            Shape::Constant => f64::from(m.base as f32),
            Shape::Step => f64::from((m.base * step as f64) as f32),
            Shape::Seconds => f64::from((m.base * self.start_s + self.step_s * step as f64) as f32),
            Shape::Progress => f64::from((step as f64 / t.steps as f64) as f32),
            Shape::Stage => f64::from(u8::from(step >= t.at(120_000)) + u8::from(step >= t.at(310_000))),
        }
    }
}

/// Mean share of each logical expert, `1.0` being fair, in one placement epoch.
pub fn expert_load(layer: usize, epoch: usize) -> Vec<f64> {
    const DEAD: [(usize, usize); 4] = [(7, 31), (19, 102), (31, 7), (44, 290)];
    let fixed = |e: usize| {
        if DEAD.contains(&(layer, e)) {
            Some(0.0)
        } else if (layer, e) == (19, 214) {
            Some(4.81)
        } else if (layer, e) == (HOT_LAYER, 77) {
            Some(3.42)
        } else {
            None
        }
    };
    // Before the experts were moved the load was less even.
    let spread = if epoch == 0 { 0.55 } else { 0.3 };
    let mut w: Vec<f64> = (0..EXPERTS)
        .map(|e| {
            let key = ((layer * EXPERTS + e) as u64) << 8;
            let n = noise(key, 1) + noise(key, 2) + 0.3 * noise(key ^ epoch as u64 ^ 0x55, 3);
            fixed(e).unwrap_or_else(|| (spread * n).exp())
        })
        .collect();
    let (mut free, mut taken) = (0.0, 0.0);
    for (e, v) in w.iter().enumerate() {
        if fixed(e).is_some() { taken += v } else { free += v }
    }
    let scale = (EXPERTS as f64 - taken) / free;
    w.iter_mut().enumerate().filter(|(e, _)| fixed(*e).is_none()).for_each(|(_, v)| *v *= scale);
    w
}

/// `logical[physical]` after the experts moved.
pub fn moved_placement() -> Vec<u32> {
    let mut p: Vec<u32> = (0..EXPERTS as u32).collect();
    for i in (1..EXPERTS).rev() {
        p.swap(i, (mix(i as u64 ^ 0xe8e7) % (i as u64 + 1)) as usize);
    }
    p
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn landmarks_match_the_public_run_and_keep_their_order() {
        let t = Timeline::new(FULL);
        assert_eq!((t.rewind, t.fork, t.crash), (352_321, 390_250, 356_481));
        for steps in [MIN_STEPS, 32_768, 65_536, 131_072, FULL] {
            let t = Timeline::new(steps);
            assert!(
                t.placement < t.drift
                    && t.drift < t.rewind
                    && t.rewind < t.crash
                    && t.crash < t.fork
                    && t.fork < t.steps
            );
        }
    }

    /// A band as tall as its plot reads as a tinted box, so ranks stay close together and move as
    /// one far enough to leave room around them. Nothing here may count as a spike.
    #[test]
    fn throughput_and_drops_breathe() {
        let time = Timeline::new(FULL);
        let c = Character {
            time,
            lr: 3e-4,
            loss: 1.0,
            start_s: 0.0,
            step_s: 4.0,
            runaway: 0,
            last: FULL,
            incident: false,
            branch: None,
        };
        for name in ["throughput/mfu", "moe/drop_fraction"] {
            let m = Metric::new(1, name);
            let band = |at: i64| {
                let of = |r: i32| (0..8).map(move |k| (r, at + k * m.stride));
                let all = (0..RANKS).flat_map(of).map(|(r, s)| c.value(&m, s, r, false));
                all.fold((f64::INFINITY, f64::NEG_INFINITY), |(a, b), v| (a.min(v), b.max(v)))
            };
            let bands: Vec<(f64, f64)> = (0..384).map(|i| band(i * 1024)).collect();
            let lo = bands.iter().map(|b| b.0).fold(f64::INFINITY, f64::min);
            let hi = bands.iter().map(|b| b.1).fold(0.0, f64::max);
            let mut heights: Vec<f64> = bands.iter().map(|b| (b.1 - b.0) / (hi - lo)).collect();
            heights.sort_by(f64::total_cmp);
            assert!(heights[192] < 0.3, "{name}: half the bands cover {:.2} of the plot", heights[192]);
            assert!(hi / lo < 1.95, "{name}: {lo} to {hi}");
        }
    }

    /// The two runs agree up to the fork; after it the branch is lower, by more than the noise.
    #[test]
    fn a_branch_leaves_gradually() {
        let time = Timeline::new(FULL);
        let a = Character {
            time,
            lr: 3e-4,
            loss: 1.0,
            start_s: 0.0,
            step_s: 4.0,
            runaway: 0,
            last: FULL,
            incident: false,
            branch: None,
        };
        let b = Character { branch: Some(Branch { at: time.fork, key: 9, loss: -0.035, grad: -0.12 }), ..a };
        let m = Metric::new(1, "train/loss");
        let mean = |c: &Character, from: i64| {
            (0..256).map(|i| c.value(&m, from + i, i as i32 % RANKS, false)).sum::<f64>() / 256.0
        };
        assert_eq!(mean(&a, time.fork - 300), mean(&b, time.fork - 300));
        let gap = |at: i64| mean(&b, time.fork + at) / mean(&a, time.fork + at) - 1.0;
        assert!((-0.012..0.0).contains(&gap(1)), "{}", gap(1));
        assert!((-0.037..-0.031).contains(&gap(2600)), "{}", gap(2600));
    }

    #[test]
    fn expert_loads_have_the_planted_extremes() {
        for epoch in 0..2 {
            let all: Vec<Vec<f64>> = (0..LAYERS).map(|l| expert_load(l, epoch)).collect();
            assert!(all.iter().all(|w| (w.iter().sum::<f64>() / EXPERTS as f64 - 1.0).abs() < 1e-9));
            assert_eq!(all.iter().flatten().filter(|v| **v < 0.01).count(), 4);
            assert_eq!(all.iter().flatten().copied().fold(0.0, f64::max), 4.81);
        }
        let mut p = moved_placement();
        assert_ne!(p[0..8], [0, 1, 2, 3, 4, 5, 6, 7]);
        p.sort_unstable();
        assert!(p.iter().enumerate().all(|(i, v)| i == *v as usize));
    }
}
