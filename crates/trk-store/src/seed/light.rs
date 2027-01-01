//! Thousands of small runs: a few sweeps with a wide spread of settings, outcomes and failures.

use super::{
    BATCH,
    signal::{coarse, mix, noise, unit},
};
use crate::{
    catalog::{LIVE_SAMPLE, Op, RunHead},
    engine::{
        io::SegmentIo,
        publish,
        rows::Rows,
        segment_path,
        write::{SeriesSource, SeriesSpec, write_scalars},
    },
    traits::{PartKind, SegmentPart},
};
use rayon::prelude::*;
use serde_json::json;
use std::ops::Range;
use trk_core::{
    AttemptRecord, Clock, GlobalAttemptId, ProjectId, Result, RunId, RunRecordV4, RunState, SummaryValues, WriterId,
    WriterRecord, WriterRole, WriterSpec, api::Spike, bucket::floor_to,
};

const SAMPLES: i64 = 128;

pub struct Plan {
    pub project: ProjectId,
    pub first_run: i64,
    pub first_attempt: i32,
    pub first_writer: i32,
    /// Ids of the overview metrics, in their usual order.
    pub metrics: [i32; 6],
    pub now: i64,
    pub count: usize,
}

pub struct Small {
    /// Pretends to be training right now.
    live: bool,
    record: RunRecordV4,
    attempt: i32,
    writer: i32,
    head: i64,
    pub part: Option<SegmentPart>,
}

pub(super) struct Source {
    pub specs: Vec<SeriesSpec>,
    pub rows: Vec<Rows>,
}

impl SeriesSource for Source {
    fn specs(&self) -> &[SeriesSpec] {
        &self.specs
    }
    fn load(&self, range: Range<usize>) -> Result<Vec<Rows>> {
        Ok(self.rows[range].to_vec())
    }
    fn single(&self) -> bool {
        true
    }
    fn has_source_steps(&self) -> bool {
        false
    }
}

/// Small runs that are still going, whatever the size of the project.
const LIVE: usize = 12;

const SWEEPS: [&str; 8] =
    ["lr-sweep", "wd-sweep", "moe-router", "data-mix", "muon-vs-adamw", "init-scale", "seq-len", "fp8-ablation"];

/// Whether a run is one of ours, judging by its name and group.
pub fn owns(r: &RunRecordV4) -> bool {
    let Some(sweep) = r.group.as_deref().filter(|g| SWEEPS.contains(g)) else { return false };
    let number = r.name.strip_prefix(sweep).and_then(|n| n.strip_prefix('-'));
    number.is_some_and(|n| n.len() >= 5 && n.bytes().all(|b| b.is_ascii_digit()))
}

/// Spikes under the default test, in a single writer's series: what `find` would report.
fn spikes(rows: &Rows) -> i32 {
    let mut buckets: Vec<(i64, f64, f64, Vec<f64>)> = vec![];
    for (at, v) in rows.at.iter().zip(&rows.val).filter(|(_, v)| !v.is_nan()) {
        let bucket = floor_to(*at, 256);
        match buckets.last_mut() {
            Some(b) if b.0 == bucket => {
                (b.1, b.2) = (b.1.min(*v), b.2.max(*v));
                b.3.push(*v);
            }
            _ => buckets.push((bucket, *v, *v, vec![*v])),
        }
    }
    let test = Spike::default();
    let mut found = 0;
    for i in 1..buckets.len() {
        let near = [buckets.get(i - 1), buckets.get(i + 1)];
        // One writer, so a bucket's band median is the median of a single value: its mean cell.
        let baseline = near.iter().flatten().map(|b| middle(b)).fold(f64::MIN, f64::max);
        let range = near.iter().flatten().map(|b| b.2 - b.1).fold(0.0, f64::max);
        let bar = (test.ratio * baseline.abs()).max(baseline + test.spread * range);
        found += buckets[i].3.iter().filter(|v| **v > bar).count() as i32;
    }
    found
}

fn middle(b: &(i64, f64, f64, Vec<f64>)) -> f64 {
    // The band takes each writer's last value in the bucket.
    b.3.last().copied().unwrap_or(f64::NAN)
}

impl Plan {
    pub fn write(&self, io: &dyn SegmentIo) -> Result<Vec<Small>> {
        (0..self.count as i64).into_par_iter().map(|i| self.one(i, io)).collect()
    }

    fn one(&self, i: i64, io: &dyn SegmentIo) -> Result<Small> {
        let key = mix(i as u64 ^ 0x7274_6b00);
        let draw = |k: u64| unit(key ^ (k << 48));
        let run = RunId(self.first_run + i);
        let (attempt, writer) = (self.first_attempt + i as i32, self.first_writer + i as i32);
        let sweep = SWEEPS[i as usize % SWEEPS.len()];
        // Log-uniform between 1e-5 and 3e-3, two significant digits like a person would write.
        let lr = 10f64.powf(-5.0 + 2.48 * draw(1));
        let lr: f64 = format!("{lr:.1e}").parse().unwrap_or(3e-4);
        let decay = [0.0, 0.01, 0.05, 0.1][(draw(2) * 4.0) as usize & 3];
        let layers = [12, 24, 32, 48][(draw(3) * 4.0) as usize & 3];
        let experts = [0, 64, 128, 384][(draw(4) * 4.0) as usize & 3];
        let hidden = [512, 1024, 2048, 4096][(draw(5) * 4.0) as usize & 3];

        let off = (lr / 3e-4).log10();
        let hot = off > 0.55 && draw(6) < 0.6;
        let every = (self.count / LIVE).max(1);
        let live = i as usize % every == every / 2 && (i as usize) < every * LIVE;
        let state = match draw(7) {
            _ if live => RunState::Running,
            _ if hot => [RunState::Crashed, RunState::Failed][usize::from(draw(8) < 0.5)],
            p if p < 0.80 => RunState::Finished,
            p if p < 0.87 => RunState::Preempted,
            p if p < 0.91 => RunState::Failed,
            p if p < 0.94 => RunState::Killed,
            p if p < 0.96 => RunState::Crashed,
            // Their machines went away without a word: running on paper, stale in the table.
            p if p < 0.995 => RunState::Running,
            _ => RunState::Created,
        };
        let stride = [16, 64, 256, 512][(draw(9) * 4.0) as usize & 3];
        let samples = if state == RunState::Finished { SAMPLES } else { 24 + (draw(10) * 100.0) as i64 };
        let last = (samples - 1) * stride;
        let step_ms = 180 + (draw(11) * 900.0) as i64;
        let age = match state {
            RunState::Running if live => 0,
            RunState::Running => 60_000 + (draw(13).powi(2) * 30.0 * 86_400_000.0) as i64,
            RunState::Created => (draw(13) * 7_200_000.0) as i64,
            _ => 60_000 + (draw(13).powi(2) * 90.0 * 86_400_000.0) as i64,
        };
        let seen = self.now - age;
        let started = seen - last * step_ms;

        let end = 2.02 + 0.33 * off * off + 0.05 * (12.0 / f64::from(layers)) + 0.12 * draw(14)
            - if experts > 0 { 0.06 } else { 0.0 }
            - 0.05 * (f64::from(hidden) / 512.0).log2();
        let at: Vec<i64> = (0..samples).map(|k| k * stride).collect();
        let curve = |k: i64| end + (11.0 - end) * (1.0 + k as f64 / 5.0).powf(-1.35);
        let blown = |k: i64| if hot { ((k - samples * 3 / 5) as f64 / samples as f64 * 2.5).max(0.0) } else { 0.0 };
        let wobble = |salt: u64, k: i64, by: f64| 1.0 + by * noise(key ^ salt, k);
        // Numbers stop shortly before a run that diverged is stopped.
        let dead = if hot && draw(15) < 0.7 { samples - 2 - (draw(16) * 6.0) as i64 } else { samples };
        let or_nan = |k: i64, v: f64| if k >= dead { f64::NAN } else { coarse(v) };
        let jumps = if draw(17) < 0.12 { 1 + (draw(18) * 3.0) as i64 } else { 0 };
        let jump = |k: i64| {
            let hit = (1..=jumps).any(|j| k == j * samples / (jumps + 2));
            if hit { 9.0 + 30.0 * unit(key ^ k as u64) } else { 1.0 }
        };
        let values: [Vec<f64>; 6] = [
            (0..samples).map(|k| or_nan(k, (curve(k) + 4.0 * blown(k)) * wobble(1, k, 0.01))).collect(),
            (0..samples)
                .map(|k| {
                    or_nan(
                        k,
                        (0.7 + 3.0 / (1.0 + k as f64 / 6.0)) * (1.0 + 3.0 * blown(k)) * wobble(2, k, 0.1) * jump(k),
                    )
                })
                .collect(),
            (0..samples).map(|k| f64::from((lr * (k as f64 / 6.0).min(1.0)) as f32)).collect(),
            (0..samples).map(|k| coarse((0.32 + 0.2 * draw(19)) * wobble(3, k, 0.02))).collect(),
            (0..samples).map(|k| coarse(curve(k) * 0.334 * wobble(4, k, 0.004))).collect(),
            (0..samples).map(|k| coarse((0.008 + 0.05 * draw(20)) * wobble(5, k, 0.1))).collect(),
        ];
        let head = 2 + last / BATCH;
        let mut series: Vec<(usize, Rows)> = vec![];
        for (m, val) in values.into_iter().enumerate() {
            // Evals are sparse, runs that failed early have none, and dense models drop no tokens.
            let every = if m == 4 { 8 } else { 1 };
            if (m == 4 && (hot || samples < 40)) || (m == 5 && experts == 0) {
                continue;
            }
            let keep: Vec<usize> = (0..at.len()).filter(|k| k % every == 0).collect();
            let at: Vec<i64> = keep.iter().map(|k| at[*k]).collect();
            series.push((
                m,
                Rows {
                    other: at.iter().map(|s| started + s * step_ms).collect(),
                    src: vec![],
                    seq: at.iter().map(|s| 1 + s / BATCH).collect(),
                    rev: at.iter().map(|s| 2 + s / BATCH).collect(),
                    val: keep.iter().map(|k| val[*k]).collect(),
                    at,
                },
            ));
        }
        series.sort_by_key(|(m, _)| self.metrics[*m]);

        let mut record = RunRecordV4 {
            id: run,
            project: self.project,
            name: format!("{sweep}-{i:05}"),
            group: Some(sweep.into()),
            tags: vec![if experts > 0 { "moe" } else { "dense" }.into()],
            state,
            version: 1,
            config: json!({
                "optim": { "name": if sweep == "muon-vs-adamw" && draw(21) < 0.5 { "muon" } else { "adamw" }, "learning_rate": lr, "weight_decay": decay },
                "model": { "hidden_dim": hidden, "num_layers": layers, "num_experts": experts },
                "trainer": { "seed": i % 7, "train_batch_size": 256 << (i % 3) },
            }),
            git_sha: Some(format!("{:016x}", mix(i as u64 / 400))),
            created_at: started,
            updated_at: seen,
            finished_at: state.is_terminal().then_some(seen),
            host_meta: if live { json!({ LIVE_SAMPLE.0: LIVE_SAMPLE.1 }) } else { json!({}) },
            ..RunRecordV4::default()
        };
        let mut part = None;
        if state != RunState::Created {
            record.last_step = Some(last);
            record.last_visible_ms = Some(seen);
            for (m, rows) in &series {
                record.nan_count += rows.val.iter().filter(|v| v.is_nan()).count() as i32;
                record.spike_count += spikes(rows);
                let numbers = || rows.val.iter().copied().filter(|v| !v.is_nan());
                let lst = rows.val.last().copied();
                let s = SummaryValues {
                    lst,
                    ckpt: lst.filter(|_| *m == 4),
                    min: numbers().reduce(f64::min),
                    max: numbers().reduce(f64::max),
                    ..SummaryValues::default()
                };
                record.summary.insert(super::names::OVERVIEW[*m].into(), s);
            }
            let spec = |(m, rows): &(usize, Rows)| SeriesSpec {
                metric: self.metrics[*m],
                writer,
                clock: Clock::Step,
                rows: rows.len(),
            };
            let source =
                Source { specs: series.iter().map(spec).collect(), rows: series.into_iter().map(|s| s.1).collect() };
            let path = segment_path(run, attempt, 2, head, 0, "scalars");
            let staged = io.staging(&path)?;
            let w = write_scalars(&staged, &source, true)?;
            part = Some(publish(io, &staged, path, run, attempt, PartKind::Scalars, 2, true, w)?);
        }
        Ok(Small { live, record, attempt, writer, head: if part.is_some() { head } else { 1 }, part })
    }
}

impl Small {
    pub fn records(mut self, now: i64) -> Vec<Op> {
        if self.live {
            (self.record.last_visible_ms, self.record.updated_at) = (Some(now), now);
        }
        let (r, run) = (&self.record, self.record.id);
        let spec =
            WriterSpec { label: "r00/gpu0".into(), rank: Some(0), role: WriterRole::Trainer, ..WriterSpec::default() };
        let reason = match r.state {
            RunState::Crashed | RunState::Failed if r.nan_count > 0 => Some("loss is NaN"),
            RunState::Crashed => Some("exit code 1"),
            RunState::Failed => Some("out of memory"),
            RunState::Preempted => Some("preempted"),
            RunState::Killed => Some("killed by user"),
            RunState::Finished => Some("finished"),
            _ => None,
        };
        let attempt = AttemptRecord {
            id: GlobalAttemptId(self.attempt),
            run,
            number: 1,
            created_rev: 1,
            started_at: r.created_at,
            ended_at: r.finished_at,
            exit_reason: reason.map(Into::into),
            ..AttemptRecord::default()
        };
        let writer = WriterRecord {
            id: WriterId(self.writer),
            run,
            logical_slot: spec.logical_slot(),
            spec,
            last_heartbeat_at: r.last_visible_ms,
            step_finalized: r.last_step,
        };
        let head = RunHead { head: self.head, covered_rev: self.head, ..RunHead::default() };
        vec![Op::Run(Box::new(self.record)), Op::Attempt(attempt), Op::Writer(writer), Op::Head { run, head }]
    }
}
