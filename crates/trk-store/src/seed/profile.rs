//! Profiles of single steps: every rank's calls, from the step itself down to the kernels.

use super::signal::{LAYERS, OUTLIER, mix, noise, unit};
use rayon::prelude::*;
use trk_core::trace::{Category, RankTrace, Span, TraceUpload};

/// Ranks per node.
const NODE: i32 = 4;

/// A call path with its own time per step, summed over all its calls.
struct Kernel {
    name: &'static str,
    category: Category,
    track: &'static str,
    ms: f64,
    calls: usize,
}

const PYTHON: &str = "python (main)";
const LOADER: &str = "dataloader";
const COMPUTE: &str = "stream 7 (compute)";
const NCCL: &str = "stream 13 (nccl)";

const fn kernel(name: &'static str, category: Category, track: &'static str, ms: f64, calls: usize) -> Kernel {
    Kernel { name, category, track, ms, calls }
}

macro_rules! kernels {
    ($($id:ident $name:literal $category:ident $track:ident $ms:literal $calls:expr;)*) => {
        #[allow(clippy::upper_case_acronyms)]
        #[derive(Clone, Copy)]
        enum K { $($id),* }
        const KERNELS: &[Kernel] = &[$(kernel($name, Category::$category, $track, $ms, $calls)),*];
    };
}

// Together 618 ms, the median of the 64 ranks.
kernels! {
    Idle "step" Ckpt PYTHON 5.2 1;
    NextBatch "next_batch" Io LOADER 0.9 1;
    H2d "H2D_prefetch" Io LOADER 14.6 4;
    Forward "forward" Compute PYTHON 1.2 1;
    Layer "layer" Compute PYTHON 3.0 LAYERS;
    Attn "attn" Compute PYTHON 1.4 LAYERS;
    AllGather "ncclKernel_AllGather" Comm NCCL 22.0 LAYERS;
    Norm "rms_norm" Compute COMPUTE 6.2 LAYERS * 2;
    AttnGemm "cutlass_gemm" Compute COMPUTE 38.0 LAYERS * 4;
    Flash "flash_attention" Compute COMPUTE 44.0 LAYERS;
    Moe "moe_dispatch" Compute PYTHON 0.7 LAYERS;
    Exchange "exchange_tokens" Compute PYTHON 0.6 LAYERS * 2;
    Experts "experts" Compute PYTHON 0.6 LAYERS;
    Router "router_topk" Compute COMPUTE 7.4 LAYERS;
    AllToAll "ncclKernel_AllToAll" Comm NCCL 80.1 LAYERS * 2;
    Scatter "scatter_gather" Compute COMPUTE 9.8 LAYERS * 2;
    ExpertGemm "cutlass_gemm" Compute COMPUTE 72.0 LAYERS * 24;
    Loss "loss" Compute PYTHON 0.4 1;
    CrossEntropy "cross_entropy" Compute COMPUTE 5.1 1;
    Backward "backward" Compute PYTHON 1.6 1;
    LayerBwd "layer" Compute PYTHON 3.1 LAYERS;
    MoeBwd "moe_dispatch_bwd" Compute PYTHON 1.0 LAYERS;
    ExpertsBwd "experts_bwd" Compute PYTHON 0.7 LAYERS;
    ExpertGemmBwd "cutlass_gemm" Compute COMPUTE 81.0 LAYERS * 24;
    ScatterBwd "scatter_gather" Compute COMPUTE 11.0 LAYERS * 2;
    AttnBwd "attn_bwd" Compute PYTHON 1.4 LAYERS;
    FlashBwd "flash_attention_bwd" Compute COMPUTE 62.0 LAYERS;
    AttnGemmBwd "cutlass_gemm" Compute COMPUTE 37.0 LAYERS * 4;
    ReduceScatter "ncclKernel_ReduceScatter" Comm NCCL 58.3 LAYERS;
    Optimizer "optimizer" Compute PYTHON 1.5 1;
    Clip "clip_grad_norm" Compute PYTHON 0.4 1;
    AllReduce "ncclKernel_AllReduce" Comm NCCL 18.6 2;
    Adam "foreach_adamw" Compute COMPUTE 23.8 12;
    Barrier "ckpt_barrier" Ckpt NCCL 3.4 1;
}

/// What kind of step was profiled.
#[derive(Clone, Copy, PartialEq)]
pub enum Kind {
    /// Rank 7 overheats and everything it takes part in waits for it.
    Straggler,
    /// All ranks within a few milliseconds.
    Balanced,
    /// Four times the ranks, and one node behind a slow switch port.
    Wide,
}

/// Milliseconds `rank` spends on a kernel beyond the median.
fn extra(kind: Kind, rank: i32, k: usize) -> f64 {
    let gemm = [K::AttnGemm, K::ExpertGemm, K::ExpertGemmBwd, K::AttnGemmBwd].map(|k| k as usize);
    match kind {
        Kind::Straggler if rank == OUTLIER => {
            if k == K::AllToAll as usize {
                168.3
            } else if k == K::H2d as usize {
                41.2
            } else if k == K::Barrier as usize {
                3.1
            } else if gemm.contains(&k) {
                // The clock only limits what is compute-bound: 11.4 ms over all matrix products.
                11.4 * KERNELS[k].ms / gemm.iter().map(|k| KERNELS[*k].ms).sum::<f64>()
            } else {
                0.0
            }
        }
        Kind::Wide if rank / NODE == 29 => {
            let part = 1.0 - 0.06 * f64::from(rank % NODE);
            match k {
                _ if k == K::AllToAll as usize => 71.0 * part,
                _ if k == K::ReduceScatter as usize => 38.0 * part,
                _ if k == K::AllReduce as usize => 9.5 * part,
                _ => 0.0,
            }
        }
        _ => 0.0,
    }
}

/// Durations of every call, by kernel. They add up to the kernel's time exactly.
fn durations(kind: Kind, step: i64, rank: i32, calls: &dyn Fn(usize) -> usize) -> Vec<Vec<i64>> {
    let key = mix(step as u64 ^ 0x7072_6f66);
    // The balanced step stays within 4 ms from the fastest rank to the slowest.
    let (scale, spread) = match kind {
        Kind::Straggler => (1.0, 0.008),
        Kind::Balanced => (611.4 / 618.0, 0.0022),
        Kind::Wide => (0.94, 0.006),
    };
    let of = |(k, kernel): (usize, &Kernel)| {
        // Half of the ranks take the median time, so that it stays the median.
        let draw = mix(key ^ (k as u64) << 32 ^ rank as u64);
        let off = match draw & 3 {
            0 => -spread,
            1 => spread,
            _ => 0.0,
        };
        let more = extra(kind, rank, k);
        let off = if more > 0.0 || (kind == Kind::Straggler && rank == OUTLIER) { 0.0 } else { off };
        let base = kernel.ms * scale * (1.0 + off) * 1e6;
        let n = calls(k);
        let weight = |i: usize| 1.0 + 0.15 * noise(k as u64 * 977, i as i64);
        // What goes wrong in a collective goes wrong around the layer that carries the most tokens.
        let hot = |i: usize| {
            let layer = i * LAYERS / n.max(1);
            if n >= LAYERS { (-(layer as f64 - 31.0).abs() / 4.0).exp() } else { 1.0 }
        };
        let total: f64 = (0..n).map(weight).sum();
        let hottest: f64 = (0..n).map(hot).sum();
        let mut done = 0i64;
        let mut sum = 0.0;
        (0..n)
            .map(|i| {
                sum += base * weight(i) / total + more * 1e6 * hot(i) / hottest;
                let d = sum.round() as i64 - done;
                done += d;
                d
            })
            .collect()
    };
    KERNELS.iter().enumerate().map(of).collect()
}

/// Lays the calls out one after the other, each inside its caller.
struct Tape {
    spans: Vec<Span>,
    now: i64,
    left: Vec<std::vec::IntoIter<i64>>,
}

impl Tape {
    fn next(&mut self, k: K) -> i64 {
        self.left[k as usize].next().unwrap_or(0)
    }
    fn push(&mut self, k: K, name: Option<String>, parent: Option<u32>, dur: i64) -> u32 {
        let kernel = &KERNELS[k as usize];
        self.spans.push(Span {
            name: name.unwrap_or_else(|| kernel.name.into()),
            category: kernel.category,
            start_ns: self.now,
            dur_ns: dur,
            parent,
            track: kernel.track.into(),
        });
        self.spans.len() as u32 - 1
    }
    fn call(&mut self, k: K, parent: u32) {
        let dur = self.next(k);
        self.push(k, None, Some(parent), dur);
        self.now += dur;
    }
    /// A caller: its own time surrounds what it calls.
    fn scope(&mut self, k: K, name: Option<String>, parent: Option<u32>, body: impl FnOnce(&mut Self, u32)) {
        let own = self.next(k);
        let at = self.push(k, name, parent, 0);
        let start = self.now;
        self.now += own / 2;
        body(self, at);
        self.now += own - own / 2;
        self.spans[at as usize].dur_ns = self.now - start;
    }
}

fn rank(kind: Kind, step: i64, rank: i32) -> RankTrace {
    // The wide profile keeps one span per kind of expert product; the others keep every call.
    let shards = if kind == Kind::Wide { 6 } else { 24 };
    let calls = |k: usize| {
        let n = KERNELS[k].calls;
        if n == LAYERS * 24 { LAYERS * shards } else { n }
    };
    let left = durations(kind, step, rank, &calls).into_iter().map(Vec::into_iter).collect();
    let mut t = Tape { spans: Vec::with_capacity(LAYERS * (28 + 2 * shards)), now: 0, left };
    let layer = |l: usize| Some(format!("layer_{l}"));
    t.scope(K::Idle, Some(format!("step_{step}")), None, |t, root| {
        t.scope(K::NextBatch, None, Some(root), |t, p| (0..4).for_each(|_| t.call(K::H2d, p)));
        t.scope(K::Forward, None, Some(root), |t, p| {
            for l in 0..LAYERS {
                t.scope(K::Layer, layer(l), Some(p), |t, p| {
                    t.scope(K::Attn, None, Some(p), |t, p| {
                        t.call(K::AllGather, p);
                        t.call(K::Norm, p);
                        (0..3).for_each(|_| t.call(K::AttnGemm, p));
                        t.call(K::Flash, p);
                        t.call(K::AttnGemm, p);
                    });
                    t.scope(K::Moe, None, Some(p), |t, p| {
                        t.call(K::Norm, p);
                        t.call(K::Router, p);
                        t.scope(K::Exchange, None, Some(p), |t, p| {
                            t.call(K::AllToAll, p);
                            t.call(K::Scatter, p);
                        });
                        t.scope(K::Experts, None, Some(p), |t, p| {
                            (0..shards).for_each(|_| t.call(K::ExpertGemm, p));
                        });
                        t.scope(K::Exchange, None, Some(p), |t, p| {
                            t.call(K::Scatter, p);
                            t.call(K::AllToAll, p);
                        });
                    });
                });
            }
        });
        t.scope(K::Loss, None, Some(root), |t, p| t.call(K::CrossEntropy, p));
        t.scope(K::Backward, None, Some(root), |t, p| {
            for l in (0..LAYERS).rev() {
                t.scope(K::LayerBwd, layer(l), Some(p), |t, p| {
                    t.scope(K::MoeBwd, None, Some(p), |t, p| {
                        t.call(K::ScatterBwd, p);
                        t.scope(K::ExpertsBwd, None, Some(p), |t, p| {
                            (0..shards).for_each(|_| t.call(K::ExpertGemmBwd, p));
                        });
                        t.call(K::ScatterBwd, p);
                    });
                    t.scope(K::AttnBwd, None, Some(p), |t, p| {
                        t.call(K::FlashBwd, p);
                        (0..4).for_each(|_| t.call(K::AttnGemmBwd, p));
                        t.call(K::ReduceScatter, p);
                    });
                });
            }
        });
        t.scope(K::Optimizer, None, Some(root), |t, p| {
            t.scope(K::Clip, None, Some(p), |t, p| (0..2).for_each(|_| t.call(K::AllReduce, p)));
            (0..12).for_each(|_| t.call(K::Adam, p));
        });
        t.call(K::Barrier, root);
    });
    let draw = |salt: u64| unit(mix(step as u64 ^ salt << 32) ^ rank as u64);
    let hot = kind == Kind::Straggler && rank == OUTLIER;
    RankTrace {
        rank,
        node: format!("node-{:02}", rank / NODE),
        temp_c: Some(if hot { 83.0 } else { 61.0 + (draw(1) * 9.0) as f32 }.round()),
        clock_mhz: Some(if hot { 1395.0 } else { 1740.0 + ((draw(2) * 3.0) as f32).floor() * 15.0 }),
        throttled: hot,
        spans: t.spans,
    }
}

pub fn capture(kind: Kind, step: i64) -> TraceUpload {
    let ranks = if kind == Kind::Wide { 256 } else { super::signal::RANKS };
    TraceUpload { step, ranks: (0..ranks).into_par_iter().map(|r| self::rank(kind, step, r)).collect() }
}

#[cfg(test)]
mod tests {
    use super::*;
    use trk_core::trace::{Pick, Profile, Straggler};

    fn flame(kind: Kind) -> (Profile, trk_core::trace::Flame) {
        let up = capture(kind, 352_318);
        let p = Profile::fold(up.step, &up.ranks).unwrap();
        let f = p.flame(Pick::Slowest, Pick::Median).unwrap();
        (p, f)
    }

    #[test]
    fn the_straggler_tells_its_story() {
        let (p, f) = flame(Kind::Straggler);
        let s = p.summary();
        assert_eq!(s.straggler_rank, OUTLIER);
        assert!((s.p50_ms - 618.0).abs() < 0.6 && (s.p99_ms - 842.0).abs() < 0.6, "{} {}", s.p50_ms, s.p99_ms);
        assert!((f.delta_ms - 224.0).abs() < 1e-3 && (f.delta_pct.unwrap() - 36.2).abs() < 0.1, "{f:?}");
        let top: Vec<(&str, f64, Category)> =
            f.top.iter().take(4).map(|t: &Straggler| (t.name.as_str(), t.delta_ms, t.category)).collect();
        let want = [
            ("ncclKernel_AllToAll", 168.3, Category::Comm),
            ("H2D_prefetch", 41.2, Category::Io),
            ("cutlass_gemm", 11.4, Category::Compute),
            ("ckpt_barrier", 3.1, Category::Ckpt),
        ];
        for (got, want) in top.iter().zip(want) {
            assert!(got.0 == want.0 && (got.1 - want.1).abs() < 1e-3 && got.2 == want.2, "{top:?}");
        }
        assert!((f.top[0].delta_pct.unwrap() - 210.1).abs() < 0.1);
        // Nothing else moved, so nothing else may light up.
        let changed: Vec<&str> = f.nodes.iter().filter(|n| n.changed).map(|n| n.name.as_str()).collect();
        assert_eq!(changed.iter().filter(|n| **n == "cutlass_gemm").count(), 4, "{changed:?}");
        assert_eq!(changed.len(), 7);
        let hot = &s.ranks[7].facts;
        assert!(hot.throttled && hot.temp_c == Some(83.0) && s.ranks.iter().filter(|r| r.facts.throttled).count() == 1);
    }

    #[test]
    fn calls_lie_inside_their_callers() {
        let r = rank(Kind::Straggler, 9, 7);
        for s in &r.spans {
            let Some(p) = s.parent.map(|p| &r.spans[p as usize]) else { continue };
            assert!(s.start_ns >= p.start_ns && s.start_ns + s.dur_ns <= p.start_ns + p.dur_ns, "{s:?} in {p:?}");
        }
        assert_eq!(r.spans.iter().filter(|s| s.name == "ncclKernel_AllToAll").count(), 96);
        assert!(r.spans.len() > 3000);
    }

    #[test]
    fn a_healthy_step_is_flat_and_a_wide_one_has_one_slow_node() {
        let (p, f) = flame(Kind::Balanced);
        let s = p.summary();
        let of = |f: fn(f64, f64) -> f64, from: f64| s.ranks.iter().map(|r| r.total_ms).fold(from, f);
        let spread = of(f64::max, 0.0) - of(f64::min, f64::MAX);
        assert!(spread < 4.0, "{spread}");
        assert!(f.nodes.iter().all(|n| !n.changed));
        let (p, _) = flame(Kind::Wide);
        let s = p.summary();
        let slow: Vec<i32> = s.ranks.iter().filter(|r| r.total_ms > 1.15 * s.p50_ms).map(|r| r.facts.rank).collect();
        assert_eq!((s.ranks.len(), slow), (256, vec![116, 117, 118, 119]));
    }
}
