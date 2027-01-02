//! `prime-rl-grpo-32b`: a post-training run whose reward collapses between two logged steps.

use super::{
    BATCH, episodes,
    light::Source,
    signal::{coarse, noise},
};
use crate::{
    catalog::{Op, RunHead},
    engine::{
        io::SegmentIo,
        publish,
        rows::Rows,
        segment_path,
        write::{SeriesSpec, write_scalars},
    },
    traits::{PartKind, SegmentPart, TableFile, TableKind},
};
use rayon::prelude::*;
use serde_json::json;
use trk_core::{
    AttemptRecord, Clock, Event, GlobalAttemptId, ProjectId, Result, RunId, RunRecordV4, RunState, SummaryValues,
    WriterId, WriterRecord, WriterRole, WriterSpec, rollout::RolloutUpload,
};

/// In the order of [`super::names`]: the shared ones first.
pub const METRICS: [&str; 8] = [
    "train/reward",
    "train/kl",
    "train/response_len",
    "train/trunc_rate",
    "train/grad_norm",
    "optim/learning_rate",
    "train/entropy",
    "throughput/tokens_per_sec",
];
/// Somebody stopped it soon after.
const LAST: i64 = 12_480;
const STEP_MS: i64 = 21_000;

pub struct Plan {
    pub name: &'static str,
    pub project: ProjectId,
    pub run: RunId,
    pub attempt: i32,
    pub writer: i32,
    /// Ids of [`METRICS`].
    pub metrics: [i32; 8],
    pub now: i64,
}

pub struct Written {
    pub part: SegmentPart,
    pub tables: Vec<TableFile>,
    records: Vec<Op>,
}

impl Written {
    pub fn records(self) -> Vec<Op> {
        self.records
    }
}

/// Goes from `a` to `b` around step `mid`, over about `width` steps.
fn slide(step: i64, a: f64, b: f64, mid: f64, width: f64) -> f64 {
    a + (b - a) / (1.0 + (-(step as f64 - mid) / width).exp())
}

impl Plan {
    /// Without what the rollouts say; `at` holds that for the steps that logged them.
    fn value(metric: usize, step: i64, at: Option<&[f64; 4]>) -> f64 {
        if let Some(v) = at.and_then(|a| a.get(metric)) {
            return coarse(*v);
        }
        // The learning rate was raised at step 11,400, and the policy found its loop 400 steps later.
        let broke = slide(step, 0.0, 1.0, 11_950.0, 130.0);
        let learned = 1.0 - (-(step as f64) / 3_400.0).exp();
        let jitter = |by: f64| 1.0 + by * noise(0x706f_6c69 ^ (metric as u64) << 40, step);
        let v = match metric {
            0 => (0.11 + 0.68 * learned) * (1.0 - 0.53 * broke) * jitter(0.05),
            1 => (0.022 + 0.115 * broke) * jitter(0.22),
            2 => (520.0 + 190.0 * learned + 1_900.0 * broke) * jitter(0.06),
            3 => (0.052 - 0.03 * learned + 0.15 * broke) * jitter(0.25),
            4 => (0.34 + 0.5 / (1.0 + step as f64 / 400.0) + 0.9 * broke) * jitter(0.2),
            5 => (if step < 11_400 { 1e-6 } else { 4e-6 }) * (step as f64 / 200.0).min(1.0),
            6 => (0.62 - 0.27 * learned - 0.17 * broke) * jitter(0.04),
            _ => 41_800.0 * (1.0 - 0.09 * broke) * jitter(0.03),
        };
        coarse(v)
    }

    pub fn write(&self, io: &dyn SegmentIo) -> Result<Written> {
        let uploads: Vec<RolloutUpload> =
            episodes::BATCHES.par_iter().map(|b| episodes::batch(b).finish()).collect::<Result<_>>()?;
        // The curves say what the episodes add up to.
        let means = |u: &RolloutUpload| {
            let n = u.episodes.len() as f64;
            let mean = |f: &dyn Fn(&trk_core::rollout::Rollout) -> f64| u.episodes.iter().map(f).sum::<f64>() / n;
            let cut = |e: &trk_core::rollout::Rollout| f64::from(u8::from(e.tokens >= episodes::MAX_TOKENS));
            [mean(&|e| e.reward), mean(&|e| e.kl_mean.unwrap_or(0.0)), mean(&|e| e.tokens as f64), mean(&cut)]
        };
        let known: Vec<(i64, [f64; 4])> = uploads.iter().map(|u| (u.step, means(u))).collect();
        let started = self.now - 2 * 3_600_000 - LAST * STEP_MS;

        let steps: Vec<i64> = (0..=LAST).collect();
        let mut series: Vec<(usize, i32)> = self.metrics.iter().copied().enumerate().collect();
        series.sort_by_key(|s| s.1);
        let rows = |m: usize| Rows {
            other: steps.iter().map(|s| started + s * STEP_MS).collect(),
            src: vec![],
            seq: steps.iter().map(|s| 1 + s / BATCH).collect(),
            rev: steps.iter().map(|s| 2 + s / BATCH).collect(),
            val: steps.iter().map(|s| Self::value(m, *s, known.iter().find(|k| k.0 == *s).map(|k| &k.1))).collect(),
            at: steps.clone(),
        };
        let rows: Vec<Rows> = series.par_iter().map(|(m, _)| rows(*m)).collect();
        let spec = |(_, id): &(usize, i32)| SeriesSpec {
            metric: *id,
            writer: self.writer,
            clock: Clock::Step,
            rows: steps.len(),
        };
        let source = Source { specs: series.iter().map(spec).collect(), rows };
        let head = 2 + LAST / BATCH;
        let path = segment_path(self.run, self.attempt, 2, head, 0, "scalars");
        let staged = io.staging(&path)?;
        let w = write_scalars(&staged, &source, true)?;
        let part = publish(io, &staged, path, self.run, self.attempt, PartKind::Scalars, 2, true, w)?;

        let store = |u: RolloutUpload| {
            let step = u.step;
            let (data, rows, facts) = crate::tables::encode_rollouts(u)?;
            super::table(io, self.run, TableKind::Rollouts, step, &data, rows, facts)
        };
        let tables: Vec<TableFile> = uploads.into_par_iter().map(store).collect::<Result<_>>()?;
        Ok(Written { part, tables, records: self.describe(started, head) })
    }

    fn describe(&self, started: i64, head: i64) -> Vec<Op> {
        let ended = started + LAST * STEP_MS;
        let mut record = RunRecordV4 {
            id: self.run,
            project: self.project,
            name: self.name.into(),
            group: Some("prime-rl".into()),
            tags: vec!["rl".into(), "grpo".into()],
            notes: Some("Reward fell after the learning rate went up at step 11,400.".into()),
            state: RunState::Killed,
            version: 1,
            config: json!({
                "rl": {
                    "algorithm": "grpo", "group_size": 8, "batch_size": 512, "max_tokens": episodes::MAX_TOKENS,
                    "kl_coef": 0.0, "temperature": 1.0, "async_level": 2,
                    "environments": ["math-500", "gsm-hard", "code_v2"]
                },
                "optim": { "name": "adamw", "learning_rate": 1e-6, "learning_rate_after_11400": 4e-6 },
                "model": { "base": "32b-instruct", "num_layers": 64, "hidden_dim": 5120 }
            }),
            git_sha: Some("51c0f3ab7e92d64480b1a6d5c3f27e98a04bd611".into()),
            command: Some("uv run trainer @ configs/grpo-32b.toml".into()),
            host_meta: json!({ "hosts": 2, "devices": 16, "platform": "gpu" }),
            last_step: Some(LAST),
            created_at: started,
            updated_at: ended,
            last_visible_ms: Some(ended),
            finished_at: Some(ended),
            ..RunRecordV4::default()
        };
        for (m, name) in METRICS.iter().enumerate() {
            let lst = Some(Self::value(m, LAST, None));
            if super::names::OVERVIEW.contains(name) {
                record.summary.insert((*name).into(), SummaryValues { lst, ..SummaryValues::default() });
            }
        }
        let spec = WriterSpec {
            label: "trainer/gpu0".into(),
            rank: Some(0),
            role: WriterRole::Trainer,
            ..WriterSpec::default()
        };
        let attempt = AttemptRecord {
            id: GlobalAttemptId(self.attempt),
            run: self.run,
            number: 1,
            created_rev: 1,
            started_at: started,
            ended_at: Some(ended),
            exit_reason: Some("killed by user".into()),
            ..AttemptRecord::default()
        };
        let writer = WriterRecord {
            id: WriterId(self.writer),
            run: self.run,
            logical_slot: spec.logical_slot(),
            spec,
            last_heartbeat_at: Some(ended),
            step_finalized: Some(LAST),
        };
        let alert = Event {
            id: 0,
            attempt: Some(GlobalAttemptId(self.attempt)),
            time_ms: started + 12_400 * STEP_MS,
            step: Some(12_400),
            kind: "alert".into(),
            detail: json!({ "message": "train/reward is half of what it was 1,200 steps ago" }),
        };
        vec![
            Op::Run(Box::new(record)),
            Op::Attempt(attempt),
            Op::Writer(writer),
            Op::Event { run: self.run, event: alert },
            Op::Head { run: self.run, head: RunHead { head, covered_rev: head, ..RunHead::default() } },
        ]
    }
}
