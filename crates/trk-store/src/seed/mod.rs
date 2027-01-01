//! `trk bench seed-marin`: a project shaped like Marin's public 535B run.
//!
//! `marin-535b-hero` continues `marin-535b-v2-parent` from step 390,250. The parent restarted three
//! times, blew up on rank 7 and was rewound to step 352,321. `marin-535b-fork-lr2e4` leaves the hero
//! run at that same step with a lower learning rate, and does better. Around them sit two more large
//! runs and thousands of small ones to filter, and `prime-rl-grpo-32b`, a post-training run whose
//! policy broke. Profiles of the parent and the hero, and the RL run's rollouts, come along. All of it goes through the ordinary segment writer, so
//! every step is stored, indexed and queryable the moment this returns. Same configuration, same
//! data, apart from timestamps. Seeding again replaces the sample with one that is up to date.

mod episodes;
mod light;
pub mod names;
mod policy;
mod profile;
mod signal;

use crate::{
    blocking,
    catalog::{LIVE_SAMPLE, LineageRef, Op, RunHead},
    engine::{
        counts::{CountRow, CountSource, write_counts},
        io::SegmentIo,
        publish,
        rows::Rows,
        segment_path, sync_parts,
        write::{SeriesSource, SeriesSpec, write_scalars},
    },
    now_ms,
    store::Store,
    traits::{IdKind, PartKind, SegmentPart, TableFile, TableKind},
};
use bytes::Bytes;
use rayon::prelude::*;
use serde_json::{Value as Json, json};
use signal::*;
use std::{
    collections::HashSet,
    ops::Range,
    sync::Arc,
    time::{Duration, Instant},
};
use trk_core::{
    AttemptRecord, CheckpointInput, CheckpointRole, Clock, Error, Event, GlobalAttemptId, HistoryParent, MetricSpec,
    ProjectId, Result, RunId, RunRecordV4, RunState, SchemaOrPlacementSpec, SummaryValues, WriterId, WriterRecord,
    WriterSpec,
};

pub const PROJECT: &str = "east";
pub const HERO: &str = "marin-535b-hero";
pub const PARENT: &str = "marin-535b-v2-parent";
pub const FORK: &str = "marin-535b-fork-lr2e4";
pub const POLICY: &str = "prime-rl-grpo-32b";
const STALE: &str = "marin-535b-moe-rebal";
const ABLATION: &str = "marin-535b-ablation-41";

/// Downstream higher-is-better benchmark metrics interned alongside Marin's 3,806 run metrics.
pub const EVAL_BENCHMARKS: [&str; 8] = [
    "eval/core/mmlu_5shot",
    "eval/core/arc_challenge",
    "eval/core/bbh_cot",
    "eval/core/hellaswag",
    "eval/math/math_500",
    "eval/math/gsm8k",
    "eval/code/humaneval_plus",
    "eval/code/mbpp_plus",
];

/// Deterministic eval-harness digests stored in `host_meta[EVAL_HASHES]`.
/// `FORK` intentionally carries one mismatched hash on `eval/code/humaneval_plus` to surface drift.
fn eval_hashes(run_name: &str, metric_names: &[String]) -> Json {
    let mut map = serde_json::Map::new();
    for name in metric_names {
        if !name.starts_with("eval/") && !name.starts_with("eval_dropless/") {
            continue;
        }
        if name.ends_with("_time") || name.ends_with("/loss") || name.ends_with("_loss") {
            continue;
        }
        let seed = if run_name == FORK && name == "eval/code/humaneval_plus" {
            format!("drifted-harness:{name}")
        } else {
            format!("marin-eval-v2:{name}")
        };
        let digest = blake3::hash(seed.as_bytes()).to_hex();
        map.insert(name.clone(), Json::String(digest[..8].to_owned()));
    }
    Json::Object(map)
}

#[derive(Clone, Copy, Debug)]
pub struct SeedConfig {
    /// Small filterable runs, besides the six that have a name.
    pub runs: usize,
    /// Length of the hero run. Every landmark scales with it.
    pub steps: i64,
}

impl Default for SeedConfig {
    fn default() -> Self {
        Self { runs: 10_000, steps: FULL }
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub struct Seeded {
    pub runs: usize,
    /// Runs of an earlier seeding that these took the place of.
    pub replaced: usize,
    pub segments: usize,
    pub rows: u64,
    pub bytes: u64,
    pub took: Duration,
}

/// Steps and revisions one attempt covers. Each writer sends a batch per [`BATCH`] steps, and the
/// batches of all ranks share a group commit and thus a revision.
#[derive(Clone, Copy, Debug)]
struct Stretch {
    id: i32,
    number: i32,
    /// Revision at which the attempt was created; its data follows.
    rev: i64,
    lo: i64,
    /// Exclusive.
    hi: i64,
    ghost: bool,
}
const BATCH: i64 = 1024;
/// Steps between evals around the fork and after it.
const EVALS: i64 = 256;

impl Stretch {
    fn batch(&self, step: i64) -> i64 {
        1 + (step - self.lo) / BATCH
    }
    fn last_rev(&self) -> i64 {
        self.rev + self.batch(self.hi - 1)
    }
    /// Steps' worth of time lost before this attempt: what was abandoned cannot be had back.
    fn delay(&self, t: &Timeline) -> i64 {
        if self.lo >= t.rewind && !self.ghost { t.crash - t.rewind } else { 0 }
    }
}

/// A sample that is not on the curve.
#[derive(Clone, Copy, Debug)]
struct Plant {
    metric: &'static str,
    step: i64,
    rank: i32,
    value: f64,
}

/// One large run and everything needed to generate its segments.
struct Big {
    name: &'static str,
    run: RunId,
    character: Character,
    stretches: Vec<Stretch>,
    ranks: i32,
    first_writer: i32,
    /// Coarser logging for the runs that only fill the table: every metric at this stride at least.
    stride: i64,
    metrics: Arc<Vec<Metric>>,
    names: Arc<Vec<String>>,
    /// Metrics this run logs, by position. `None` is all of them.
    only: Option<Vec<usize>>,
    plants: Vec<Plant>,
    /// Metric and layer of the routing counts, ordered by metric. A name keeps the id it got first,
    /// so the two need not be in the same order.
    routing: Arc<Vec<(i32, usize)>>,
}

/// One series of one attempt.
struct Line {
    metric: usize,
    rank: i32,
    regular: bool,
    plants: Vec<(i64, f64)>,
}

struct Scalars<'a> {
    big: &'a Big,
    at: Stretch,
    lines: Vec<Line>,
    specs: Vec<SeriesSpec>,
}

impl<'a> Scalars<'a> {
    fn new(big: &'a Big, at: Stretch) -> Self {
        let mut lines = vec![];
        let all: Vec<usize> = (0..big.metrics.len()).collect();
        for &metric in big.only.as_ref().unwrap_or(&all) {
            let m = &big.metrics[metric];
            let name = big.names[metric].as_str();
            let ranks = if m.every_rank { big.ranks } else { 1 };
            let planted: Vec<&Plant> =
                big.plants.iter().filter(|p| p.metric == name && (at.lo..at.hi).contains(&p.step)).collect();
            for rank in 0..big.ranks {
                let plants: Vec<(i64, f64)> =
                    planted.iter().filter(|p| p.rank == rank).map(|p| (p.step, p.value)).collect();
                let regular = rank < ranks;
                if regular || !plants.is_empty() {
                    lines.push(Line { metric, rank, regular, plants });
                }
            }
        }
        lines.sort_by_key(|l| (big.metrics[l.metric].id, l.rank));
        let mut out = Self { big, at, specs: vec![], lines };
        out.specs = out
            .lines
            .iter()
            .map(|l| SeriesSpec {
                metric: big.metrics[l.metric].id,
                writer: big.first_writer + l.rank,
                clock: Clock::Step,
                rows: out.steps(l).map_or(0, |(from, stride)| ((at.hi - 1 - from) / stride + 3) as usize)
                    + l.plants.len(),
            })
            .collect();
        // Sparse metrics may have nothing in a short attempt.
        let keep: Vec<bool> = out.lines.iter().map(|l| !l.plants.is_empty() || out.steps(l).is_some()).collect();
        let mut k = keep.iter();
        out.lines.retain(|_| *k.next().unwrap_or(&true));
        let mut k = keep.iter();
        out.specs.retain(|_| *k.next().unwrap_or(&true));
        out
    }

    /// First regular step inside the attempt, and the distance between them.
    fn steps(&self, l: &Line) -> Option<(i64, i64)> {
        let stride = self.big.metrics[l.metric].stride.max(self.big.stride);
        let first = (self.at.lo + stride - 1) / stride * stride;
        let ends = self.at.hi - 1 == self.big.character.last;
        (l.regular && (first < self.at.hi || ends)).then_some((first, stride))
    }

    fn rows(&self, l: &Line) -> Rows {
        let (m, c, at) = (&self.big.metrics[l.metric], &self.big.character, &self.at);
        let mut steps: Vec<i64> = vec![];
        if let Some((first, stride)) = self.steps(l) {
            steps.extend((first..at.hi).step_by(stride as usize));
            if at.hi - 1 == c.last && steps.last() != Some(&c.last) {
                steps.push(c.last);
            }
            // Evals run more often once the branches are under comparison.
            if matches!(m.shape, Shape::Eval | Shape::EvalScore) && self.big.stride < EVALS {
                let from = (c.time.fork - 2048) / EVALS * EVALS;
                steps.extend((from..at.hi).step_by(EVALS as usize).filter(|s| *s >= at.lo));
            }
            // Every step around the incident for the layers on screen, as after raising the log rate.
            if stride == 16 && matches!(m.shape, Shape::LayerGrad(_)) {
                let near = |s: &i64| (at.lo..at.hi).contains(s);
                steps.extend((c.time.rewind - 512..c.time.rewind + 512).filter(near));
            }
        }
        let regular = steps.len();
        steps.extend(l.plants.iter().map(|p| p.0));
        if steps.len() > regular || !steps.is_sorted() {
            steps.sort_unstable();
            steps.dedup();
        }
        let mut val: Vec<f64> = steps.iter().map(|s| c.value(m, *s, l.rank, at.ghost)).collect();
        for (step, value) in &l.plants {
            if let Ok(i) = steps.binary_search(step) {
                val[i] = *value;
            }
        }
        if at.ghost && matches!(m.shape, Shape::Loss | Shape::Grad | Shape::LayerGrad(_)) {
            // Rank 7 goes first, then the all-reduce spreads it to everyone.
            let left = if l.rank == OUTLIER { 48 } else { 8 };
            let from = steps.partition_point(|s| *s < at.hi - left);
            val[from..].fill(f64::NAN);
        }
        let start = (c.start_s * 1000.0) as i64;
        let ms = (c.step_s * 1000.0) as i64;
        let delay = at.delay(&c.time) * ms;
        Rows {
            other: steps.iter().map(|s| start + delay + s * ms).collect(),
            src: vec![],
            seq: steps.iter().map(|s| at.batch(*s)).collect(),
            rev: steps.iter().map(|s| at.rev + at.batch(*s)).collect(),
            val,
            at: steps,
        }
    }
}

impl SeriesSource for Scalars<'_> {
    fn specs(&self) -> &[SeriesSpec] {
        &self.specs
    }
    fn load(&self, range: Range<usize>) -> Result<Vec<Rows>> {
        Ok(self.lines[range].par_iter().map(|l| self.rows(l)).collect())
    }
    fn single(&self) -> bool {
        true
    }
    fn has_source_steps(&self) -> bool {
        false
    }
}

/// Tokens per expert, already summed over ranks, logged by rank 0.
struct Routing<'a> {
    big: &'a Big,
    at: Stretch,
    steps: Vec<i64>,
    specs: Vec<(i32, i32, usize)>,
    placement: Vec<u32>,
}
const ROUTING_STRIDE: usize = 128;
/// Tokens a perfectly fair expert receives per step.
const TOKENS: f64 = 4_194_304.0 * 8.0 / EXPERTS as f64;
/// Schema ids every large run registers, in this order.
const SCHEMA: u32 = 1;
const PLACEMENTS: [u32; 2] = [2, 3];

impl<'a> Routing<'a> {
    fn new(big: &'a Big, at: Stretch) -> Option<Self> {
        let from = (at.lo + ROUTING_STRIDE as i64 - 1) / ROUTING_STRIDE as i64 * ROUTING_STRIDE as i64;
        let steps: Vec<i64> = (from..at.hi).step_by(ROUTING_STRIDE).collect();
        if steps.is_empty() || big.routing.is_empty() {
            return None;
        }
        let bytes = steps.len() * (EXPERTS * 4 + size_of::<CountRow>());
        let specs = big.routing.iter().map(|(metric, _)| (*metric, big.first_writer, bytes)).collect();
        Some(Self { big, at, steps, specs, placement: moved_placement() })
    }
}

impl CountSource for Routing<'_> {
    fn specs(&self) -> &[(i32, i32, usize)] {
        &self.specs
    }
    fn load(&self, range: Range<usize>) -> Result<Vec<Vec<CountRow>>> {
        let c = &self.big.character;
        let layer = |&(_, l): &(i32, usize)| {
            let logical = [expert_load(l, 0), expert_load(l, 1)];
            // The first placement is the identity, the second moves experts to other slots.
            let moved: Vec<f64> = self.placement.iter().map(|e| logical[1][*e as usize]).collect();
            let mut data = Vec::with_capacity(self.steps.len() * EXPERTS * 4);
            for s in &self.steps {
                let load = if *s < c.time.placement { &logical[0] } else { &moved };
                for (slot, w) in load.iter().enumerate() {
                    let r = mix(((l * EXPERTS + slot) as u64) << 40 ^ *s as u64) & 7;
                    let tokens = (w * TOKENS * (0.965 + 0.01 * r as f64) / 64.0) as u32 * 64;
                    data.extend_from_slice(&tokens.to_le_bytes());
                }
            }
            let data = Bytes::from(data);
            let row = |(i, s): (usize, &i64)| CountRow {
                at: *s,
                time_ms: ((c.start_s + c.step_s * *s as f64) * 1000.0) as i64,
                seq: self.at.batch(*s),
                rev: self.at.rev + self.at.batch(*s),
                schema_id: SCHEMA,
                placement_id: PLACEMENTS[usize::from(*s >= c.time.placement)],
                width: EXPERTS as u32,
                data: data.slice(i * EXPERTS * 4..(i + 1) * EXPERTS * 4),
            };
            self.steps.iter().enumerate().map(row).collect()
        };
        Ok(self.big.routing[range].par_iter().map(layer).collect())
    }
}

impl Big {
    fn write(&self, io: &dyn SegmentIo) -> Result<Vec<SegmentPart>> {
        let parts: Vec<Vec<SegmentPart>> = self
            .stretches
            .par_iter()
            .map(|at| {
                let name = |kind| segment_path(self.run, at.id, 2, at.last_rev(), 0, kind);
                let path = name("scalars");
                let staged = io.staging(&path)?;
                let w = write_scalars(&staged, &Scalars::new(self, *at), true)?;
                let mut out = vec![publish(io, &staged, path, self.run, at.id, PartKind::Scalars, 2, true, w)?];
                if let Some(counts) = Routing::new(self, *at) {
                    let path = name("counts");
                    let staged = io.staging(&path)?;
                    let w = write_counts(&staged, &counts, true)?;
                    out.push(publish(io, &staged, path, self.run, at.id, PartKind::FixedCounts, 2, false, w)?);
                }
                Ok(out)
            })
            .collect::<Result<_>>()?;
        Ok(parts.into_iter().flatten().collect())
    }

    fn head(&self) -> i64 {
        self.stretches.last().map_or(0, Stretch::last_rev)
    }
}

fn rank_spec(rank: i32) -> WriterSpec {
    WriterSpec {
        label: format!("r{rank:02}/gpu{}", rank % 4),
        cluster: Some("us-east-02a".into()),
        node: Some(format!("marin-tpu-{:03}", rank / 4)),
        rank: Some(rank),
        local_rank: Some(rank % 4),
        gpu: Some(rank % 4),
        ..WriterSpec::default()
    }
}

/// Fourteen NaNs and three spikes that the `lineage` view of the parent, and so of the hero, shows.
fn incident(t: &Timeline) -> Vec<Plant> {
    let r = t.rewind;
    let nan = |metric, step, rank| Plant { metric, step, rank, value: f64::NAN };
    let hit = |metric, step, rank, value: f64| Plant { metric, step, rank, value: f64::from(value as f32) };
    // The mfu samples sit on its own stride.
    let mfu = t.at(84_000) / 8 * 8;
    vec![
        hit("train/loss", r - 6, OUTLIER, 4.9102),
        hit("train/grad_norm", r - 3, OUTLIER, 84.21),
        hit("train/loss", t.at(231_040), 42, 6.2137),
        hit("grad/norm/stacked_blocks.31.attn.w_o", r - 3, 0, 14.82),
        nan("grad/norm/stacked_blocks.31.attn.w_o", r - 1, OUTLIER),
        nan("grad/norm/stacked_blocks.31.attn.w_o", r - 2, OUTLIER),
        nan("grad/norm/stacked_blocks.31.attn.w_q", r - 1, OUTLIER),
        nan("grad/norm/stacked_blocks.31.attn.w_k", r - 1, OUTLIER),
        nan("grad/norm/stacked_blocks.31.attn.w_v", r - 1, OUTLIER),
        nan("train/loss", r - 1, OUTLIER),
        nan("train/loss", r - 2, OUTLIER),
        nan("train/grad_norm", r - 1, OUTLIER),
        nan("train/router/layer_19/router_z_loss", t.at(310_044), 42),
        nan("train/router/layer_19/router_z_loss", t.at(310_044) + 1, 42),
        nan("train/router/layer_19/load_balancing_loss", t.at(310_044), 42),
        nan("throughput/mfu", mfu, 13),
        nan("throughput/mfu", mfu + 8, 13),
        nan("throughput/mfu", mfu + 16, 13),
    ]
}

/// Final values, so the runs table reads the same after every seeding.
fn finish(last: i64, loss: f64, bpb: f64, grad: f64) -> Vec<Plant> {
    let end = |metric, value: f64| Plant { metric, step: last, rank: 0, value: f64::from(value as f32) };
    vec![
        end("train/loss", loss),
        end("eval_dropless/bpb", bpb),
        end("train/grad_norm", grad),
        end("throughput/mfu", 0.482),
        end("moe/drop_fraction", 0.018),
    ]
}

/// `n` isolated values, far enough apart that none hides another.
fn scatter(metric: &'static str, n: i64, last: i64, stride: i64, value: impl Fn(i64) -> f64) -> Vec<Plant> {
    // A short run leaves less room at its ends.
    let margin = 2048.min(last / 4);
    let gap = (last - 2 * margin) / n;
    let at = |k: i64| (margin + k * gap) / stride * stride;
    let ranks = [7, 3, 5, 1];
    (0..n)
        .map(|k| Plant { metric, step: at(k), rank: ranks[k as usize % 4], value: f64::from(value(k) as f32) })
        .collect()
}

/// The whole recipe of a large run, hyperparameters and data mixture alike.
fn recipe(lr: f64) -> Json {
    let mut all = config(lr);
    let extra = json!({
        "optim": {
            "eps": 1e-8, "max_grad_norm": 1.0, "schedule": "warmup_constant", "min_lr_ratio": 1.0,
            "router_lr_multiplier": 0.5, "decay_norms": false
        },
        "model": {
            "vocab_size": 128_256, "intermediate_dim": 21_504, "num_kv_heads": 8, "head_dim": 128,
            "rope_theta": 500_000.0, "norm_eps": 1e-5, "tie_embeddings": false, "qk_norm": true,
            "init_scale": 0.02, "shared_experts": 2, "expert_dim": 2_688, "router": "sinkhorn_free",
            "router_z_loss": 1e-4, "load_balancing_loss": 1e-2, "router_bias_rate": 1e-3,
            "capacity_factor": 1.25, "dtype": "bf8"
        },
        "trainer": {
            "num_train_steps": 1_000_000, "steps_per_eval": 256, "steps_per_checkpoint": 1000,
            "keep_last_checkpoints": 24, "mp_param": "f32", "mp_compute": "bf16", "remat": "offload",
            "scan_layers": true, "log_every": 1, "watch_every": 16, "loss_scale": "none"
        },
        "checkpoint": { "average_last": 11, "async_save": true, "format": "zarr3", "retain_opt_state": true },
        "eval": { "max_docs": 4096, "dropless": true, "batch_size": 256, "ema": false }
    });
    // Two levels: section, then key.
    if let (Some(all), Json::Object(extra)) = (all.as_object_mut(), extra) {
        for (section, keys) in extra {
            match (all.get_mut(&section).and_then(Json::as_object_mut), keys) {
                (Some(have), Json::Object(keys)) => have.extend(keys),
                (_, keys) => drop(all.insert(section, keys)),
            }
        }
    }
    const SOURCES: [&str; 8] = ["web", "code", "papers", "books", "math", "forums", "wiki", "news"];
    let components = (0..40u64).map(|i| {
        let draw = |k: u64| unit(i << 8 ^ k ^ 0x6d69_7800);
        let name = format!("{}_{:02}", SOURCES[i as usize % 8], i / 8);
        let part = json!({
            "weight": (draw(1) * 5e3).round() / 1e5,
            "quality_floor": (draw(2) * 4.0).floor(),
            "shards": 64 + (draw(3) * 960.0) as i64,
            "max_repeats": 1 + (draw(4) * 3.0) as i64,
            "seed": mix(i) as u16,
            "shuffle_buffer": 1 << (12 + i % 4)
        });
        (name, part)
    });
    all["data"]["components"] = Json::Object(components.collect());
    all
}

fn config(lr: f64) -> Json {
    json!({
        "optim": { "name": "adamw", "learning_rate": lr, "weight_decay": 0.05, "warmup_steps": 2000, "beta1": 0.9, "beta2": 0.95 },
        "model": {
            "hidden_dim": 8192, "num_layers": LAYERS, "num_heads": 64, "num_experts": EXPERTS, "experts_per_token": 8,
            "seq_len": 8192, "parameter_count": 535_000_000_000i64
        },
        "mesh": { "expert": 64, "tensor": 1, "fsdp": 4 },
        "trainer": { "train_batch_size": 512, "seed": 0, "per_step_token_budget": 4_194_304 },
        "data": { "tokenizer": "llama3", "mixture_components": 40 }
    })
}

/// Fills the sample project. Runs of an earlier seeding are replaced in the same commit, but only if
/// the project holds nothing else.
pub async fn marin(store: &Arc<Store>, cfg: SeedConfig) -> Result<Seeded> {
    let start = Instant::now();
    if !(MIN_STEPS..=1 << 30).contains(&cfg.steps) {
        return Err(Error::Invalid(format!("--steps must be between {MIN_STEPS} and {}", 1 << 30)));
    }
    if cfg.runs > 1_000_000 {
        return Err(Error::invalid("--runs must be at most 1,000,000"));
    }
    let project = store.runs.ensure_project("marin", PROJECT).await?.id;
    let old = store.runs.all_runs(project).await?;
    let ours =
        |r: &RunRecordV4| [PARENT, HERO, FORK, STALE, ABLATION, POLICY].contains(&r.name.as_str()) || light::owns(r);
    if let Some(r) = old.iter().find(|r| !ours(r)) {
        return Err(Error::Conflict(format!(
            "project '{PROJECT}' also holds '{}', which is not part of the sample; nothing was changed. Seed another \
             store with --data",
            r.name
        )));
    }
    let old: Vec<RunId> = old.iter().map(|r| r.id).collect();
    let mut names = names::all();
    names.extend(EVAL_BENCHMARKS.into_iter().map(String::from));
    let mut specs: Vec<MetricSpec> = names.iter().map(MetricSpec::scalar).collect();
    specs.extend((0..LAYERS).map(|l| MetricSpec::fixed_counts(format!("moe/layer_{l}/expert_counts"))));
    specs.extend(policy::METRICS.into_iter().map(MetricSpec::scalar));
    let ids: Vec<i32> = store.runs.intern_metrics(project, &specs).await?.iter().map(|m| m.id.0).collect();
    let mut routing: Vec<(i32, usize)> = ids[names.len()..][..LAYERS].iter().copied().zip(0..).collect();
    routing.sort_unstable();
    let of_policy = std::array::from_fn(|i| ids[names.len() + LAYERS + i]);
    let metrics: Vec<Metric> = names.iter().zip(&ids).map(|(n, id)| Metric::new(*id, n)).collect();

    let (big_runs, attempts) = (5, 9);
    // The RL run takes the last id of each kind.
    let small = cfg.runs as i32;
    let runs = store.runs.reserve(IdKind::Run, big_runs + small + 1).await?;
    let first_attempt = store.runs.reserve(IdKind::Attempt, attempts + small + 1).await? as i32;
    let first_writer = store.runs.reserve(IdKind::Writer, 5 * RANKS + small + 1).await? as i32;
    let bigs = Arc::new(bigs(&cfg, runs, first_attempt, first_writer, routing, metrics, names));

    let io = store.engine().io().clone();
    let source = bigs.clone();
    let light = light::Plan {
        project,
        first_run: runs + i64::from(big_runs),
        first_attempt: first_attempt + attempts,
        first_writer: first_writer + 5 * RANKS,
        metrics: names::OVERVIEW
            .map(|n| source[0].names.iter().position(|x| x == n).map_or(0, |i| source[0].metrics[i].id)),
        now: now_ms(),
        count: cfg.runs,
    };
    let policy = policy::Plan {
        name: POLICY,
        project,
        run: RunId(runs + i64::from(big_runs + small)),
        attempt: first_attempt + attempts + small,
        writer: first_writer + 5 * RANKS + small,
        metrics: of_policy,
        now: now_ms(),
    };
    let (parts, small, policy, traces) = blocking(move || {
        let timed = |what: &'static str, from: Instant| tracing::debug!("{what} took {:.2?}", from.elapsed());
        let from = Instant::now();
        let ((big, small), (policy, traces)) = rayon::join(
            || {
                rayon::join(
                    || {
                        let write = |b: &Big| b.write(&*io).inspect(|_| timed(b.name, from));
                        source.par_iter().map(write).collect::<Result<Vec<_>>>()
                    },
                    || light.write(&*io).inspect(|_| timed("the small runs", from)),
                )
            },
            || {
                rayon::join(
                    || policy.write(&*io).inspect(|_| timed(POLICY, from)),
                    || traces(&*io, &source).inspect(|_| timed("the profiles", from)),
                )
            },
        );
        let (big, small, policy, traces) = (big?, small?, policy?, traces?);
        let mut all: Vec<SegmentPart> = big.into_iter().flatten().collect();
        all.extend(small.iter().flat_map(|s| s.part.clone()));
        all.push(policy.part.clone());
        let from = Instant::now();
        sync_parts(&*io, &all)?;
        io.sync(&policy.tables.iter().chain(&traces).map(|t| t.path.as_str()).collect::<Vec<_>>())?;
        timed("syncing", from);
        Ok((all, small, policy, traces))
    })
    .await?;

    let known: HashSet<RunId> = old.iter().copied().collect();
    for run in store.engine().unsealed().into_iter().filter(|r| known.contains(r)) {
        // Whatever was logged to the old runs leaves the WAL before they go.
        store.seal(run).await?;
    }
    let mut files: Vec<String> =
        store.runs.all_parts().await?.into_iter().filter(|p| known.contains(&p.run)).fold(vec![], |mut all, p| {
            all.push(p.path);
            all.extend(p.sidecar);
            all
        });
    files.extend(store.runs.all_tables().await?.into_iter().filter(|t| known.contains(&t.run)).map(|t| t.path));
    let mut ops = vec![];
    if !old.is_empty() {
        ops.push(Op::Purge { runs: old.clone() });
    }
    let now = now_ms();
    for b in bigs.iter() {
        ops.extend(b.records(project, &bigs, now));
    }
    ops.extend(small.into_iter().flat_map(|s| s.records(now)));
    let policy_run = policy.part.run;
    let tables: Vec<TableFile> = policy.tables.iter().chain(&traces).cloned().collect();
    ops.extend(policy.records());
    // A file belongs to a run that is there already.
    ops.extend(tables.into_iter().map(Op::Table));
    let mut out = Seeded {
        runs: big_runs as usize + cfg.runs + 1,
        replaced: old.len(),
        segments: parts.len(),
        ..Seeded::default()
    };
    for p in &parts {
        out.rows += p.rows as u64;
        out.bytes += (p.bytes + p.sidecar_bytes) as u64;
    }
    ops.extend(parts.into_iter().map(Op::Part));
    // One commit, so that a crash leaves either the old sample or the new one.
    let from = Instant::now();
    store.runs.import(ops).await?;
    tracing::debug!("the catalog took {:.2?}", from.elapsed());
    let from = Instant::now();
    let forget = async {
        // The new sample is in place whatever happens here.
        match store.engine().forget(&old, files).await {
            Ok(()) => tracing::debug!("deleting the old files took {:.2?}", from.elapsed()),
            Err(e) => tracing::warn!("files of the old sample are left for `trk store gc`: {e}"),
        }
        Ok::<_, Error>(())
    };
    // Counts and extremes come from the engine itself, never from the generator's intentions.
    let recount = async {
        let named = bigs.iter().map(|b| b.run).chain([policy_run]);
        futures::future::try_join_all(named.map(|r| store.recount(r))).await?;
        tracing::debug!("recounting took {:.2?}", from.elapsed());
        Ok(())
    };
    tokio::try_join!(forget, recount)?;
    out.took = start.elapsed();
    Ok(out)
}

/// Writes one file beside the metric history; its manifest row goes into the same commit.
fn table(
    io: &dyn SegmentIo,
    run: RunId,
    kind: TableKind,
    step: i64,
    data: &[u8],
    rows: i64,
    facts: Json,
) -> Result<TableFile> {
    let path = crate::tables::table_path(run, kind, step);
    io.put(&path, data)?;
    let bytes = data.len() as i64;
    Ok(TableFile { path, run, kind, step, rows, bytes, facts, created_at: now_ms(), retired_at: None })
}

/// The step before the rewind, when rank 7 held everyone up; the hero's last step, with all ranks in
/// line again; and the branch, which profiled all 256 of its devices.
fn traces(io: &dyn SegmentIo, bigs: &[Big]) -> Result<Vec<TableFile>> {
    let wanted = [
        (&bigs[0], bigs[0].character.time.rewind - 3, profile::Kind::Straggler),
        (&bigs[1], bigs[1].character.last, profile::Kind::Balanced),
        (&bigs[2], bigs[2].character.last, profile::Kind::Wide),
    ];
    let write = |(big, step, kind): (&Big, i64, profile::Kind)| {
        let (data, rows, info) = crate::tables::encode_trace(&profile::capture(kind, step))?;
        let facts = serde_json::to_value(info).map_err(|e| Error::Corrupt(e.to_string()))?;
        table(io, big.run, TableKind::Trace, step, &data, rows, facts)
    };
    wanted.into_par_iter().map(write).collect()
}

fn bigs(
    cfg: &SeedConfig,
    run: i64,
    attempt: i32,
    writer: i32,
    routing: Vec<(i32, usize)>,
    metrics: Vec<Metric>,
    names: Vec<String>,
) -> Vec<Big> {
    let t = Timeline::new(cfg.steps);
    let step_s = 4.0;
    // The hero logged its last step just now.
    let now = (now_ms() / 1000) as f64;
    let start_s = now - (cfg.steps + t.crash - t.rewind) as f64 * step_s;
    let base = Character {
        time: t,
        lr: 3e-4,
        loss: 1.0,
        start_s,
        step_s,
        runaway: 0,
        last: cfg.steps,
        incident: false,
        branch: None,
    };
    let (metrics, names, routing) = (Arc::new(metrics), Arc::new(names), Arc::new(routing));
    let coarse: Vec<usize> = names
        .iter()
        .enumerate()
        .filter(|(_, n)| {
            names::OVERVIEW.contains(&n.as_str())
                || (n.starts_with("grad/norm/stacked_blocks.") && n.ends_with(".attn.w_o"))
                || n.ends_with("/routing_entropy")
        })
        .map(|(i, _)| i)
        .collect();
    let big = |k: i32, name, character: Character, plants| Big {
        name,
        run: RunId(run + i64::from(k)),
        character,
        stretches: vec![],
        ranks: RANKS,
        first_writer: writer + k * RANKS,
        stride: 1,
        metrics: metrics.clone(),
        names: names.clone(),
        only: None,
        plants,
        routing: routing.clone(),
    };
    // Attempts in the order they ran, each starting where its predecessor's checkpoint was.
    let chain = |first: i32, ranges: &[(i64, i64, bool)]| {
        let (mut rev, mut out) = (1, vec![]);
        for (i, (lo, hi, ghost)) in ranges.iter().enumerate() {
            let s = Stretch { id: first + i as i32, number: i as i32 + 1, rev, lo: *lo, hi: *hi, ghost: *ghost };
            rev = s.last_rev() + 1;
            out.push(s);
        }
        out
    };

    let mut parent_plants = incident(&t);
    parent_plants.extend(finish(t.fork, 1.846, 0.6155, 0.948));
    let mut parent = big(0, PARENT, Character { last: t.fork, incident: true, ..base }, parent_plants);
    let (a, b, c) = (t.at(121_600), t.at(318_464), t.at(340_992));
    parent.stretches = chain(
        attempt,
        &[(0, a, false), (a, b, false), (b, c, false), (c, t.crash, true), (t.rewind, t.fork + 1, false)],
    );

    let mut hero = big(1, HERO, base, finish(cfg.steps, 1.8421, 0.6142, 0.941));
    hero.stretches = chain(attempt + 5, &[(t.fork + 1, cfg.steps + 1, false)]);

    // Left the hero ten minutes after that started, on twice the hardware, so it is further along.
    let last = t.at(396_000);
    let branch = Branch { at: t.fork, key: 0x6c72_3265, loss: -0.035, grad: -0.12 };
    let mut lower = Character { last, lr: 2e-4, branch: Some(branch), ..base };
    let since = (cfg.steps - t.fork) as f64 * step_s - 600.0f64.min((cfg.steps - t.fork) as f64);
    lower.step_s = since / (last - t.fork) as f64;
    lower.start_s = now - (last + t.crash - t.rewind) as f64 * lower.step_s;
    let mut fork = big(2, FORK, lower, finish(last, 1.7786, 0.5921, 0.831));
    fork.stretches = chain(attempt + 6, &[(t.fork + 1, last + 1, false)]);

    // Two complete runs at a coarse log rate.
    let last = t.at(388_110);
    let mut plants = finish(last, 1.8512, 0.619, 0.957);
    plants.extend(scatter("train/grad_norm", 7, last, 64, |k| 9.0 + 4.0 * k as f64));
    let nan_at = last / 2 / 64 * 64;
    plants.extend([0, 64].map(|d| Plant { metric: "train/loss", step: nan_at + d, rank: 3, value: f64::NAN }));
    let mut stale = Character { last, loss: 1.004, ..base };
    stale.start_s = (now_ms() / 1000) as f64 - 2_520.0 - last as f64 * step_s;
    let mut rebalanced = big(3, STALE, stale, plants);
    rebalanced.stretches = chain(attempt + 7, &[(0, last + 1, false)]);
    rebalanced.routing = Arc::default();

    let last = t.rewind;
    let mut plants = finish(last, 4.9102, 0.0, 3.1);
    plants.retain(|p| p.metric != "eval_dropless/bpb");
    let quiet = last - t.at(24_000);
    plants.extend(scatter("train/grad_norm", 19, quiet, 64, |k| if k == 18 { 84.21 } else { 11.0 + 2.5 * k as f64 }));
    // The last eleven samples of every rank before it gave up.
    for (k, rank) in (0..11).flat_map(|k| (0..8).map(move |r| (k, r))) {
        plants.push(Plant { metric: "throughput/mfu", step: (last / 64 - 2 - k) * 64, rank, value: f64::NAN });
    }
    let mut failing = Character { last, loss: 1.01, runaway: t.at(20_000), ..base };
    failing.start_s -= 40.0 * 86_400.0;
    let mut ablation = big(4, ABLATION, failing, plants);
    ablation.stretches = chain(attempt + 8, &[(0, last + 1, false)]);
    ablation.routing = Arc::default();

    for b in [&mut rebalanced, &mut ablation] {
        b.ranks = 8;
        b.stride = 64;
        b.only = Some(coarse.clone());
    }
    vec![parent, hero, fork, rebalanced, ablation]
}

impl Big {
    fn records(&self, project: ProjectId, all: &[Big], now: i64) -> Vec<Op> {
        let c = &self.character;
        let t = &c.time;
        let time = |step: i64| ((c.start_s + c.step_s * step as f64) * 1000.0) as i64;
        let mut parent = None;
        let mut inputs = vec![];
        let live = self.name == HERO || self.name == FORK;
        if live {
            // The other branch leaves the hero run before that logged a step of its own.
            let p = if self.name == HERO { &all[0] } else { &all[1] };
            let pinned_snapshot = if self.name == HERO { p.head() } else { p.stretches[0].rev };
            parent = Some(HistoryParent { parent_run: p.run, fork_step: t.fork, pinned_snapshot });
            let uri = |step: i64, part: &str| format!("gs://marin-us-east-02a/checkpoints/{PARENT}/step-{step}/{part}");
            inputs.extend((0..11).map(|i| {
                let step = t.fork - (10 - i) * t.at(1000);
                CheckpointInput {
                    uri: uri(step, "model"),
                    role: CheckpointRole::Weights,
                    weight: Some(1.0 / 11.0),
                    source_step: Some(step),
                }
            }));
            let whole =
                |part, role| CheckpointInput { uri: uri(t.fork, part), role, weight: None, source_step: Some(t.fork) };
            // The branch resets the optimizer: its moments belong to the old learning rate.
            if self.name == HERO {
                inputs.push(whole("opt_state", CheckpointRole::Optimizer));
            }
            inputs.push(whole("dataloader", CheckpointRole::Dataloader));
        }
        let (state, notes, reason) = match self.name {
            PARENT => (RunState::Finished, "Rewound after rank 7 corrupted layer 31's gradients.", "finished"),
            HERO => (RunState::Running, "Continues the parent from an average of its last 11 checkpoints.", ""),
            FORK => (RunState::Running, "Same start as the hero run, at two thirds of its learning rate.", ""),
            ABLATION => (RunState::Failed, "Ran away without the router bias.", "loss diverged"),
            _ => (RunState::Running, "", ""),
        };
        let last = self.stretches.last().map_or(0, |s| s.hi - 1);
        let ended = self.stretches.last().map_or(0, |s| time(last + s.delay(t)));
        let seen = if live { now } else { ended };
        let first = self.stretches.first().map_or(0, |s| s.lo + s.delay(t));
        let mut host = json!({ "hosts": 64, "devices": 256, "platform": "tpu" });
        if live {
            host[LIVE_SAMPLE.0] = LIVE_SAMPLE.1.into();
        }
        if self.name == HERO {
            host[trk_core::GIT_DIRTY_FILES] = json!(["experiments/hero_recipe.py", "lib/moe/router.py", "uv.lock"]);
        }
        if matches!(self.name, PARENT | HERO | FORK) {
            host[trk_core::EVAL_HASHES] = eval_hashes(self.name, &self.names);
        }
        let sha = match self.name {
            FORK => "9b4e10d27c5a3f60e81b94d2a7c6f5038e1d4b92",
            _ => "8f3a2c1d5e6b7f8091a2b3c4d5e6f708192a3b4c",
        };
        let mut record = RunRecordV4 {
            id: self.run,
            project,
            name: self.name.into(),
            group: Some("marin-535b".into()),
            tags: vec!["535b".into(), "moe".into()],
            notes: (!notes.is_empty()).then(|| notes.into()),
            state,
            version: 1,
            config: recipe(c.lr),
            git_sha: Some(sha.into()),
            git_dirty: self.name == HERO,
            command: Some(format!("python hero_recipe.py --run-id {}", self.name)),
            host_meta: host,
            history_parent: parent,
            checkpoint_inputs: inputs.clone(),
            last_step: Some(last),
            created_at: time(first),
            updated_at: seen,
            last_visible_ms: Some(seen),
            finished_at: state.is_terminal().then_some(ended),
            ..RunRecordV4::default()
        };
        // Exactly what the segments hold at the last step of rank 0.
        for name in names::OVERVIEW {
            let Some(i) = self.names.iter().position(|n| n == name) else { continue };
            let planted = self.plants.iter().find(|p| p.metric == name && p.step == last && p.rank == 0);
            if name == "eval_dropless/bpb" && planted.is_none() {
                continue;
            }
            let v = planted.map_or_else(|| c.value(&self.metrics[i], last, 0, false), |p| p.value);
            let ckpt = (name == "eval_dropless/bpb").then_some(v);
            record.summary.insert(name.into(), SummaryValues { lst: Some(v), ckpt, ..SummaryValues::default() });
        }
        let mut ops = vec![Op::Run(Box::new(record))];
        let event = |attempt: Option<i32>, step: i64, at: i64, kind: &str, detail: Json| Op::Event {
            run: self.run,
            event: Event {
                id: 0,
                attempt: attempt.map(GlobalAttemptId),
                time_ms: at,
                step: Some(step),
                kind: kind.into(),
                detail,
            },
        };
        if let Some(p) = &parent {
            let link = LineageRef { parent: p.parent_run, child: self.run, pinned_snapshot: p.pinned_snapshot };
            ops.push(Op::LineageRef(link));
            let detail = json!({
                "parent_run": if self.name == HERO { PARENT } else { HERO }, "fork_step": p.fork_step, "pinned_snapshot": p.pinned_snapshot, "weights_averaged": 11
            });
            ops.push(event(None, t.fork, time(first), "fork", detail));
        }
        let reasons = ["preempted", "preempted", "host maintenance", "NaN in train/loss on rank 7", reason];
        for (i, s) in self.stretches.iter().enumerate() {
            let is_last = i + 1 == self.stretches.len();
            let delay = s.delay(t);
            let reason = if is_last { reason } else { reasons[i.min(4)] };
            ops.push(Op::Attempt(AttemptRecord {
                id: GlobalAttemptId(s.id),
                run: self.run,
                number: s.number,
                client_token: Some(format!("{}-{}", self.name, s.number)),
                resume_step: (s.lo > 0).then_some(s.lo),
                created_rev: s.rev,
                started_at: time(s.lo + delay),
                ended_at: (!is_last || state.is_terminal()).then(|| time(s.hi - 1 + delay)),
                exit_reason: (!reason.is_empty()).then(|| reason.into()),
                checkpoint_inputs: if i == 0 { inputs.clone() } else { vec![] },
                deleted: false,
            }));
            if i > 0 {
                let previous = self.stretches[i - 1].hi - 1;
                let kind = if s.lo <= previous { "rewind" } else { "restart" };
                let detail = json!({ "attempt_number": s.number, "abandoned_to": previous });
                ops.push(event(Some(s.id), s.lo, time(s.lo + delay), kind, detail));
            }
            if s.ghost {
                let detail = json!({ "message": "grad_norm 84.21 on r07/gpu3, 89 times its median" });
                ops.push(event(Some(s.id), t.rewind - 3, time(t.rewind - 3), "alert", detail));
            }
        }
        for rank in 0..self.ranks {
            let spec = rank_spec(rank);
            ops.push(Op::Writer(WriterRecord {
                id: WriterId(self.first_writer + rank),
                run: self.run,
                logical_slot: spec.logical_slot(),
                spec,
                last_heartbeat_at: Some(seen),
                step_finalized: Some(last),
            }));
        }
        if !self.routing.is_empty() {
            let identity = (0..EXPERTS as u32).collect();
            let specs = [
                SchemaOrPlacementSpec::Routing { experts: EXPERTS as u32 },
                SchemaOrPlacementSpec::Placement { logical: identity },
                SchemaOrPlacementSpec::Placement { logical: moved_placement() },
            ];
            ops.extend((SCHEMA..).zip(specs).map(|(id, spec)| Op::Schema { run: self.run, id, spec }));
        }
        let rev = self.head();
        ops.push(Op::Head { run: self.run, head: RunHead { head: rev, covered_rev: rev, ..RunHead::default() } });
        ops
    }
}
