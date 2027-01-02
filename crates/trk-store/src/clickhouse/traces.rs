//! ClickHouse OSS [`TraceStoreV4`] (`trk_traces_frames`, `trk_traces_ranks`, `trk_traces_spans`).
//!
//! Batches raw spans across ranks into large Zstd-compressed `ArrowStream` chunks (avoiding
//! per-rank HTTP round-trips on 704-rank jobs), stores `calls` as `UInt32` without truncation,
//! and removes superseded generations on overwrite.

use super::client::ClickHouseClient;
use crate::{
    blocking, now_ms,
    tables::{table_at, table_files},
    traits::{RunStoreV4, TableFile, TableKind, TraceStoreV4},
};
use arrow_array::{
    Array, ArrayRef, Float32Array, Int32Array, Int64Array, RecordBatch, StringArray, UInt8Array, UInt32Array,
    cast::AsArray,
    types::{Float32Type, Int32Type, Int64Type, UInt8Type, UInt32Type},
};
use arrow_schema::{DataType, Field, Schema};
use async_trait::async_trait;
use std::sync::{
    Arc,
    atomic::{AtomicI64, Ordering::Relaxed},
};
use trk_core::{
    Error, Result, RunId,
    trace::{Category, Flame, Frame, Pick, Profile, RankFacts, RankTrace, Span, TraceInfo, TraceSummary, TraceUpload},
};

/// Max raw spans per `ArrowStream` HTTP insert chunk (~500k spans ≈ 12–18 MiB compressed).
const SPAN_CHUNK_ROWS: usize = 500_000;

static GEN: AtomicI64 = AtomicI64::new(1);

fn next_generation() -> i64 {
    let ts = now_ms();
    let seq = GEN.fetch_add(1, Relaxed);
    ts.saturating_mul(1024).saturating_add(seq & 1023)
}

fn bad() -> Error {
    Error::Corrupt("ClickHouse trace query returned unexpected columns".into())
}

fn category_from_code(c: u8) -> Category {
    match c {
        0 => Category::Compute,
        1 => Category::Comm,
        2 => Category::Io,
        _ => Category::Ckpt,
    }
}

pub(crate) fn parse_generation(file: &TableFile) -> Result<i64> {
    if let Some(g) = file.facts.get("clickhouse_generation").and_then(|v| v.as_i64()) {
        return Ok(g);
    }
    file.path
        .rsplit_once('g')
        .and_then(|(_, s)| s.parse::<i64>().ok())
        .ok_or_else(|| Error::Corrupt("missing ClickHouse trace generation in catalog".into()))
}

fn delete_table_name(client: &ClickHouseClient, logical: &str) -> String {
    if client.config().is_distributed() { format!("{logical}_local") } else { logical.to_owned() }
}

/// ClickHouse-backed [`TraceStoreV4`].
pub struct ClickHouseTraceStore {
    runs: Arc<dyn RunStoreV4>,
    client: ClickHouseClient,
    read_only: bool,
}

impl ClickHouseTraceStore {
    pub fn new(runs: Arc<dyn RunStoreV4>, client: ClickHouseClient, read_only: bool) -> Self {
        Self { runs, client, read_only }
    }

    async fn load_profile(&self, run: RunId, step: Option<i64>) -> Result<(String, Profile)> {
        let f = table_at(&*self.runs, run, TableKind::Trace, step).await?;
        let generation = parse_generation(&f.file)?;
        let owner_run = f.file.run.0;
        let step = f.file.step;

        let rank_sql = format!(
            "SELECT rank, node, clock_mhz, temp_c, throttled, spans \
             FROM trk_traces_ranks \
             WHERE run_id = {owner_run} AND step = {step} AND generation = {generation} \
             ORDER BY rank"
        );
        let frame_sql = format!(
            "SELECT rank, frame_id, parent_id, name, category, self_ns, calls \
             FROM trk_traces_frames \
             WHERE run_id = {owner_run} AND step = {step} AND generation = {generation} \
             ORDER BY rank, frame_id"
        );
        let (rank_batches, frame_batches) =
            tokio::try_join!(self.client.query_arrow(&rank_sql, &[]), self.client.query_arrow(&frame_sql, &[]))?;

        let mut ranks: Vec<RankFacts> = vec![];
        for b in &rank_batches {
            let r_col = b.column_by_name("rank").and_then(|c| c.as_primitive_opt::<Int32Type>()).ok_or_else(bad)?;
            let n_col = b.column_by_name("node").and_then(|c| c.as_string_opt::<i32>()).ok_or_else(bad)?;
            let clk =
                b.column_by_name("clock_mhz").and_then(|c| c.as_primitive_opt::<Float32Type>()).ok_or_else(bad)?;
            let tmp = b.column_by_name("temp_c").and_then(|c| c.as_primitive_opt::<Float32Type>()).ok_or_else(bad)?;
            let thr = b.column_by_name("throttled").and_then(|c| c.as_primitive_opt::<UInt8Type>()).ok_or_else(bad)?;
            let sp = b.column_by_name("spans").and_then(|c| c.as_primitive_opt::<Int64Type>()).ok_or_else(bad)?;
            for i in 0..b.num_rows() {
                ranks.push(RankFacts {
                    rank: r_col.value(i),
                    node: n_col.value(i).to_owned(),
                    clock_mhz: clk.is_valid(i).then(|| clk.value(i)),
                    temp_c: tmp.is_valid(i).then(|| tmp.value(i)),
                    throttled: thr.value(i) != 0,
                    spans: sp.value(i),
                });
            }
        }

        let rank_idx: std::collections::HashMap<i32, usize> =
            ranks.iter().enumerate().map(|(i, r)| (r.rank, i)).collect();
        let mut frame_defs: std::collections::BTreeMap<u32, Frame> = std::collections::BTreeMap::new();
        let mut raw_cells: Vec<(usize, u32, i64, u32)> = vec![];

        for b in &frame_batches {
            let r_col = b.column_by_name("rank").and_then(|c| c.as_primitive_opt::<Int32Type>()).ok_or_else(bad)?;
            let fid_col =
                b.column_by_name("frame_id").and_then(|c| c.as_primitive_opt::<UInt32Type>()).ok_or_else(bad)?;
            let p_col =
                b.column_by_name("parent_id").and_then(|c| c.as_primitive_opt::<Int32Type>()).ok_or_else(bad)?;
            let name_col = b.column_by_name("name").and_then(|c| c.as_string_opt::<i32>()).ok_or_else(bad)?;
            let cat_col =
                b.column_by_name("category").and_then(|c| c.as_primitive_opt::<UInt8Type>()).ok_or_else(bad)?;
            let self_col =
                b.column_by_name("self_ns").and_then(|c| c.as_primitive_opt::<Int64Type>()).ok_or_else(bad)?;
            let calls_col =
                b.column_by_name("calls").and_then(|c| c.as_primitive_opt::<UInt32Type>()).ok_or_else(bad)?;
            for i in 0..b.num_rows() {
                let fid = fid_col.value(i);
                frame_defs.entry(fid).or_insert_with(|| {
                    let p = p_col.value(i);
                    Frame {
                        name: name_col.value(i).to_owned(),
                        category: category_from_code(cat_col.value(i)),
                        parent: (p >= 0).then_some(p as u32),
                    }
                });
                if let Some(&ri) = rank_idx.get(&r_col.value(i)) {
                    raw_cells.push((ri, fid, self_col.value(i), calls_col.value(i)));
                }
            }
        }

        let n_frames = frame_defs.len();
        let frames: Vec<Frame> = frame_defs.into_values().collect();
        let mut self_ns = vec![0i64; ranks.len() * n_frames];
        let mut calls = vec![0u32; ranks.len() * n_frames];
        for (ri, fid, ns, c) in raw_cells {
            if (fid as usize) < n_frames {
                let pos = ri * n_frames + fid as usize;
                self_ns[pos] = ns;
                calls[pos] = c;
            }
        }

        Ok((f.run, Profile { step, ranks, frames, self_ns, calls }))
    }
}

#[async_trait]
impl TraceStoreV4 for ClickHouseTraceStore {
    async fn put_trace(&self, run: RunId, up: TraceUpload) -> Result<TraceInfo> {
        if self.read_only {
            return Err(Error::Unsupported("the store is open read-only".into()));
        }
        let name = self.runs.get_run_by_id(run).await?.name;
        let step = up.step;
        let generation = next_generation();
        let profile = blocking({
            let ranks = up.ranks.clone();
            move || Profile::fold(step, &ranks)
        })
        .await?;

        // 1. Insert rank metadata batch.
        let n_ranks = profile.ranks.len();
        let mut r_run = Vec::with_capacity(n_ranks);
        let mut r_step = Vec::with_capacity(n_ranks);
        let mut r_gen = Vec::with_capacity(n_ranks);
        let mut r_rank = Vec::with_capacity(n_ranks);
        let mut r_node = Vec::with_capacity(n_ranks);
        let mut r_clk: Vec<Option<f32>> = Vec::with_capacity(n_ranks);
        let mut r_tmp: Vec<Option<f32>> = Vec::with_capacity(n_ranks);
        let mut r_thr = Vec::with_capacity(n_ranks);
        let mut r_spans = Vec::with_capacity(n_ranks);
        for rf in &profile.ranks {
            r_run.push(run.0);
            r_step.push(step);
            r_gen.push(generation);
            r_rank.push(rf.rank);
            r_node.push(rf.node.as_str());
            r_clk.push(rf.clock_mhz);
            r_tmp.push(rf.temp_c);
            r_thr.push(u8::from(rf.throttled));
            r_spans.push(rf.spans);
        }
        let rank_schema = Arc::new(Schema::new(vec![
            Field::new("run_id", DataType::Int64, false),
            Field::new("step", DataType::Int64, false),
            Field::new("generation", DataType::Int64, false),
            Field::new("rank", DataType::Int32, false),
            Field::new("node", DataType::Utf8, false),
            Field::new("clock_mhz", DataType::Float32, true),
            Field::new("temp_c", DataType::Float32, true),
            Field::new("throttled", DataType::UInt8, false),
            Field::new("spans", DataType::Int64, false),
        ]));
        let rank_batch = RecordBatch::try_new(
            rank_schema,
            vec![
                Arc::new(Int64Array::from(r_run)) as ArrayRef,
                Arc::new(Int64Array::from(r_step)),
                Arc::new(Int64Array::from(r_gen)),
                Arc::new(Int32Array::from(r_rank)),
                Arc::new(StringArray::from(r_node)),
                Arc::new(Float32Array::from(r_clk)),
                Arc::new(Float32Array::from(r_tmp)),
                Arc::new(UInt8Array::from(r_thr)),
                Arc::new(Int64Array::from(r_spans)),
            ],
        )?;
        self.client.insert_arrow("trk_traces_ranks", &rank_batch, None).await?;

        // 2. Insert folded frames batch (`calls` stored as UInt32).
        let n_frames = profile.frames.len();
        let total_cells = n_ranks * n_frames;
        let mut f_run = Vec::with_capacity(total_cells);
        let mut f_step = Vec::with_capacity(total_cells);
        let mut f_gen = Vec::with_capacity(total_cells);
        let mut f_rank = Vec::with_capacity(total_cells);
        let mut f_id = Vec::with_capacity(total_cells);
        let mut f_parent = Vec::with_capacity(total_cells);
        let mut f_name = Vec::with_capacity(total_cells);
        let mut f_cat = Vec::with_capacity(total_cells);
        let mut f_self = Vec::with_capacity(total_cells);
        let mut f_calls = Vec::with_capacity(total_cells);
        for (ri, rf) in profile.ranks.iter().enumerate() {
            for (fi, fr) in profile.frames.iter().enumerate() {
                let idx = ri * n_frames + fi;
                f_run.push(run.0);
                f_step.push(step);
                f_gen.push(generation);
                f_rank.push(rf.rank);
                f_id.push(fi as u32);
                f_parent.push(fr.parent.map_or(-1, |p| p as i32));
                f_name.push(fr.name.as_str());
                f_cat.push(fr.category as u8);
                f_self.push(profile.self_ns[idx]);
                f_calls.push(profile.calls[idx]);
            }
        }
        if !f_run.is_empty() {
            let frame_schema = Arc::new(Schema::new(vec![
                Field::new("run_id", DataType::Int64, false),
                Field::new("step", DataType::Int64, false),
                Field::new("generation", DataType::Int64, false),
                Field::new("rank", DataType::Int32, false),
                Field::new("frame_id", DataType::UInt32, false),
                Field::new("parent_id", DataType::Int32, false),
                Field::new("name", DataType::Utf8, false),
                Field::new("category", DataType::UInt8, false),
                Field::new("self_ns", DataType::Int64, false),
                Field::new("calls", DataType::UInt32, false),
            ]));
            let frame_batch = RecordBatch::try_new(
                frame_schema,
                vec![
                    Arc::new(Int64Array::from(f_run)) as ArrayRef,
                    Arc::new(Int64Array::from(f_step)),
                    Arc::new(Int64Array::from(f_gen)),
                    Arc::new(Int32Array::from(f_rank)),
                    Arc::new(UInt32Array::from(f_id)),
                    Arc::new(Int32Array::from(f_parent)),
                    Arc::new(StringArray::from(f_name)),
                    Arc::new(UInt8Array::from(f_cat)),
                    Arc::new(Int64Array::from(f_self)),
                    Arc::new(UInt32Array::from(f_calls)),
                ],
            )?;
            self.client.insert_arrow("trk_traces_frames", &frame_batch, None).await?;
        }

        // 3. Batch raw spans across ranks into large chunks (SPAN_CHUNK_ROWS per HTTP insert)
        //    instead of one HTTP call per rank.
        let span_schema = Arc::new(Schema::new(vec![
            Field::new("run_id", DataType::Int64, false),
            Field::new("step", DataType::Int64, false),
            Field::new("generation", DataType::Int64, false),
            Field::new("rank", DataType::Int32, false),
            Field::new("span_idx", DataType::UInt32, false),
            Field::new("parent", DataType::Int32, false),
            Field::new("start_ns", DataType::Int64, false),
            Field::new("dur_ns", DataType::Int64, false),
            Field::new("track", DataType::Utf8, false),
            Field::new("name", DataType::Utf8, false),
            Field::new("category", DataType::UInt8, false),
        ]));
        let mut s_run: Vec<i64> = Vec::with_capacity(SPAN_CHUNK_ROWS.min(16_384));
        let mut s_step: Vec<i64> = Vec::with_capacity(SPAN_CHUNK_ROWS.min(16_384));
        let mut s_gen: Vec<i64> = Vec::with_capacity(SPAN_CHUNK_ROWS.min(16_384));
        let mut s_rank: Vec<i32> = Vec::with_capacity(SPAN_CHUNK_ROWS.min(16_384));
        let mut s_idx: Vec<u32> = Vec::with_capacity(SPAN_CHUNK_ROWS.min(16_384));
        let mut s_parent: Vec<i32> = Vec::with_capacity(SPAN_CHUNK_ROWS.min(16_384));
        let mut s_start: Vec<i64> = Vec::with_capacity(SPAN_CHUNK_ROWS.min(16_384));
        let mut s_dur: Vec<i64> = Vec::with_capacity(SPAN_CHUNK_ROWS.min(16_384));
        let mut s_track: Vec<&str> = Vec::with_capacity(SPAN_CHUNK_ROWS.min(16_384));
        let mut s_name: Vec<&str> = Vec::with_capacity(SPAN_CHUNK_ROWS.min(16_384));
        let mut s_cat: Vec<u8> = Vec::with_capacity(SPAN_CHUNK_ROWS.min(16_384));
        let mut total_spans = 0i64;

        let flush_spans = |client: &ClickHouseClient,
                           schema: &Arc<Schema>,
                           s_run: &mut Vec<i64>,
                           s_step: &mut Vec<i64>,
                           s_gen: &mut Vec<i64>,
                           s_rank: &mut Vec<i32>,
                           s_idx: &mut Vec<u32>,
                           s_parent: &mut Vec<i32>,
                           s_start: &mut Vec<i64>,
                           s_dur: &mut Vec<i64>,
                           s_track: &mut Vec<&str>,
                           s_name: &mut Vec<&str>,
                           s_cat: &mut Vec<u8>| {
            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int64Array::from(std::mem::take(s_run))) as ArrayRef,
                    Arc::new(Int64Array::from(std::mem::take(s_step))),
                    Arc::new(Int64Array::from(std::mem::take(s_gen))),
                    Arc::new(Int32Array::from(std::mem::take(s_rank))),
                    Arc::new(UInt32Array::from(std::mem::take(s_idx))),
                    Arc::new(Int32Array::from(std::mem::take(s_parent))),
                    Arc::new(Int64Array::from(std::mem::take(s_start))),
                    Arc::new(Int64Array::from(std::mem::take(s_dur))),
                    Arc::new(StringArray::from(std::mem::take(s_track))),
                    Arc::new(StringArray::from(std::mem::take(s_name))),
                    Arc::new(UInt8Array::from(std::mem::take(s_cat))),
                ],
            );
            let client = client.clone();
            async move {
                let batch = batch?;
                client.insert_arrow("trk_traces_spans", &batch, None).await
            }
        };

        for rt in &up.ranks {
            for (idx, sp) in rt.spans.iter().enumerate() {
                s_run.push(run.0);
                s_step.push(step);
                s_gen.push(generation);
                s_rank.push(rt.rank);
                s_idx.push(idx as u32);
                s_parent.push(sp.parent.map_or(-1, |p| p as i32));
                s_start.push(sp.start_ns);
                s_dur.push(sp.dur_ns);
                s_track.push(sp.track.as_str());
                s_name.push(sp.name.as_str());
                s_cat.push(sp.category as u8);
                total_spans += 1;
                if s_run.len() >= SPAN_CHUNK_ROWS {
                    flush_spans(
                        &self.client,
                        &span_schema,
                        &mut s_run,
                        &mut s_step,
                        &mut s_gen,
                        &mut s_rank,
                        &mut s_idx,
                        &mut s_parent,
                        &mut s_start,
                        &mut s_dur,
                        &mut s_track,
                        &mut s_name,
                        &mut s_cat,
                    )
                    .await?;
                }
            }
        }
        if !s_run.is_empty() {
            flush_spans(
                &self.client,
                &span_schema,
                &mut s_run,
                &mut s_step,
                &mut s_gen,
                &mut s_rank,
                &mut s_idx,
                &mut s_parent,
                &mut s_start,
                &mut s_dur,
                &mut s_track,
                &mut s_name,
                &mut s_cat,
            )
            .await?;
        }

        // 4. Commit catalog pointer atomically; previous generations are now superseded.
        let s = profile.summary();
        let approx_bytes = total_spans * 64 + total_cells as i64 * 48;
        let info = TraceInfo {
            step,
            ranks: s.ranks.len() as i64,
            spans: s.spans,
            bytes: approx_bytes,
            p50_ms: s.p50_ms,
            max_ms: s.ranks.iter().map(|r| r.total_ms).fold(0.0, f64::max),
            straggler_rank: s.straggler_rank,
            ..TraceInfo::default()
        };
        let mut facts = serde_json::to_value(&info).map_err(|e| Error::Unavailable(e.to_string()))?;
        if let Some(obj) = facts.as_object_mut() {
            obj.insert("clickhouse_generation".into(), serde_json::json!(generation));
        }
        let file = TableFile {
            path: format!("clickhouse/traces/{run}/s{step}-g{generation}"),
            run,
            kind: TableKind::Trace,
            step,
            rows: total_spans + total_cells as i64,
            bytes: info.bytes,
            facts,
            created_at: now_ms(),
            retired_at: None,
        };
        self.runs.put_table(&file).await?;

        // 5. Asynchronously delete superseded generations for this (run, step).
        for tbl in ["trk_traces_ranks", "trk_traces_frames", "trk_traces_spans"] {
            let target = delete_table_name(&self.client, tbl);
            let cluster = self
                .client
                .config()
                .cluster
                .as_deref()
                .filter(|_| self.client.config().is_distributed())
                .map_or(String::new(), |c| format!(" ON CLUSTER {c}"));
            let sql = format!(
                "ALTER TABLE {target}{cluster} DELETE WHERE run_id = {} AND step = {step} AND generation < {generation}",
                run.0
            );
            let _ = self.client.exec(&sql, true).await;
        }

        Ok(TraceInfo { run: name, ..info })
    }

    async fn traces(&self, run: RunId) -> Result<Vec<TraceInfo>> {
        let files = table_files(&*self.runs, run, TableKind::Trace).await?;
        files
            .into_iter()
            .map(|f| {
                let info: TraceInfo =
                    serde_json::from_value(f.file.facts).map_err(|_| Error::Corrupt("trace facts".into()))?;
                Ok(TraceInfo { run: f.run, ..info })
            })
            .collect()
    }

    async fn trace_summary(&self, run: RunId, step: Option<i64>) -> Result<TraceSummary> {
        let (run, p) = self.load_profile(run, step).await?;
        Ok(TraceSummary { run, ..p.summary() })
    }

    async fn trace_flame(&self, run: RunId, step: Option<i64>, target: Pick, reference: Pick) -> Result<Flame> {
        self.load_profile(run, step).await?.1.flame(target, reference)
    }

    async fn rank_trace(&self, run: RunId, step: Option<i64>, rank: Pick) -> Result<(String, i64, RankTrace)> {
        let rank_num = match rank {
            Pick::Rank(r) => r,
            Pick::Slowest => self.load_profile(run, step).await?.1.summary().straggler_rank,
            Pick::Median => return Err(Error::invalid("the median is not one rank; name a rank to export")),
        };
        let f = table_at(&*self.runs, run, TableKind::Trace, step).await?;
        let generation = parse_generation(&f.file)?;
        let owner_run = f.file.run.0;
        let step = f.file.step;

        let rank_sql = format!(
            "SELECT rank, node, clock_mhz, temp_c, throttled \
             FROM trk_traces_ranks \
             WHERE run_id = {owner_run} AND step = {step} AND generation = {generation} AND rank = {rank_num} \
             LIMIT 1"
        );
        let span_sql = format!(
            "SELECT parent, start_ns, dur_ns, track, name, category \
             FROM trk_traces_spans \
             WHERE run_id = {owner_run} AND step = {step} AND generation = {generation} AND rank = {rank_num} \
             ORDER BY span_idx"
        );
        let (rb, sb) =
            tokio::try_join!(self.client.query_arrow(&rank_sql, &[]), self.client.query_arrow(&span_sql, &[]))?;

        let meta_batch = rb
            .into_iter()
            .find(|b| b.num_rows() > 0)
            .ok_or_else(|| Error::NotFound(format!("rank {rank_num} is not in the trace at step {step}")))?;
        let node = meta_batch
            .column_by_name("node")
            .and_then(|c| c.as_string_opt::<i32>())
            .ok_or_else(bad)?
            .value(0)
            .to_owned();
        let clk_col =
            meta_batch.column_by_name("clock_mhz").and_then(|c| c.as_primitive_opt::<Float32Type>()).ok_or_else(bad)?;
        let tmp_col =
            meta_batch.column_by_name("temp_c").and_then(|c| c.as_primitive_opt::<Float32Type>()).ok_or_else(bad)?;
        let thr_col =
            meta_batch.column_by_name("throttled").and_then(|c| c.as_primitive_opt::<UInt8Type>()).ok_or_else(bad)?;

        let mut spans = vec![];
        for b in &sb {
            let par = b.column_by_name("parent").and_then(|c| c.as_primitive_opt::<Int32Type>()).ok_or_else(bad)?;
            let st = b.column_by_name("start_ns").and_then(|c| c.as_primitive_opt::<Int64Type>()).ok_or_else(bad)?;
            let du = b.column_by_name("dur_ns").and_then(|c| c.as_primitive_opt::<Int64Type>()).ok_or_else(bad)?;
            let tr = b.column_by_name("track").and_then(|c| c.as_string_opt::<i32>()).ok_or_else(bad)?;
            let nm = b.column_by_name("name").and_then(|c| c.as_string_opt::<i32>()).ok_or_else(bad)?;
            let ct = b.column_by_name("category").and_then(|c| c.as_primitive_opt::<UInt8Type>()).ok_or_else(bad)?;
            for i in 0..b.num_rows() {
                let p = par.value(i);
                spans.push(Span {
                    track: tr.value(i).to_owned(),
                    name: nm.value(i).to_owned(),
                    category: category_from_code(ct.value(i)),
                    start_ns: st.value(i),
                    dur_ns: du.value(i),
                    parent: (p >= 0).then_some(p as u32),
                });
            }
        }
        Ok((
            f.run,
            step,
            RankTrace {
                rank: rank_num,
                node,
                clock_mhz: clk_col.is_valid(0).then(|| clk_col.value(0)),
                temp_c: tmp_col.is_valid(0).then(|| tmp_col.value(0)),
                throttled: thr_col.value(0) != 0,
                spans,
            },
        ))
    }
}
