//! Authoritative OSS ClickHouse [`MetricStoreV4`] backend (`trk_scalars`, `trk_fixed_counts`,
//! `trk_rollups`).
//!
//! Architecture & guarantees:
//! - **Cluster sync & lease fencing:** Holds `Option<Arc<Node>>`; acquires/renews per-run leases
//!   before writing, syncs catalog state on `manifest_version` changes and `head_at_least()`, and
//!   never mutates local state before `RunStoreV4::commit_seal()` succeeds.
//! - **Bounded group-commit batcher & incremental receipts:** Coalesces concurrent `append()`
//!   calls through a bounded channel into one Zstd-compressed `ArrowStream` insert per table and
//!   writes only incremental delta receipts to the catalog.
//! - **Rollups & SQL pushdown:** `seal()` materializes attempt-scoped power-of-two `trk_rollups`
//!   (`width = 256, 1024`); reads push metric/writer/range filters and aggregations into ClickHouse
//!   SQL and use `trk_rollups` for clean interior buckets of sealed runs.
//! - **Exact semantics & cleanup:** Deduplicates via a single `argMax(tuple(...), tuple(seq, row_idx))`
//!   in an inner subquery, uses clock-aware positioning (`if(clock = 0, ifNull(step, 0), ifNull(time_ms, 0))`),
//!   and propagates `delete_attempt()` / `forget()` deletions to ClickHouse.

use super::client::ClickHouseClient;
use crate::{
    catalog::RunGraph,
    cluster::{self, Node},
    engine::rows::Cell,
    events::{EventBus, StoreEvent},
    now_ms,
    traits::*,
};
use arrow_array::{
    Array, ArrayRef, Float64Array, Int32Array, Int64Array, RecordBatch, UInt8Array, UInt32Array,
    builder::{ListBuilder, UInt64Builder},
    cast::AsArray,
    types::{Float64Type, Int32Type, Int64Type, UInt8Type, UInt32Type, UInt64Type},
};
use arrow_schema::{DataType, Field, Schema};
use async_trait::async_trait;
use futures::{StreamExt, stream::BoxStream};
use parking_lot::RwLock;
use rustc_hash::{FxHashMap, FxHashSet};
use std::{
    collections::{BTreeMap, HashMap},
    ops::Range,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    time::Instant,
};
use tokio::sync::{mpsc, oneshot};
use trk_core::{
    BatchV4, Clock, Counts, Error, FixedCountsBatch, FixedCountsSeries, GlobalAttemptId, MetricId, MetricKind, NULL,
    PieceV4, Receipt, Result, RunId, ScalarColumns, ScalarView, SchemaOrPlacementSpec, ViewMode, Watermarks, WriterId,
    api::{MetricInfo, Spike, Test},
    bucket::{floor_to, lower_median, width_for},
    check_step,
    frame::{self, Key},
    schema::{Bands, Chart, Find, Heatmap, RoutingSum, Scan, SummaryRows},
};

const RECEIPTS: usize = 4096;
const WHOLE: i64 = 1 << 62;
const SPIKE_WIDTH: i64 = 256;
const GROUP_MAX_JOBS: usize = 64;
const GROUP_MAX_BYTES: usize = 4 << 20;
const ROLLUP_WIDTHS: [i64; 2] = [256, 1024];

#[derive(Clone, Default)]
struct WriterReceipts {
    min_retained_seq: i64,
    by_seq: BTreeMap<i64, (i64, [u8; 32])>,
}

#[derive(Clone, Default)]
struct RunState {
    project: trk_core::ProjectId,
    manifest_version: u64,
    head: i64,
    rollup_rev: i64,
    receipts: FxHashMap<(i32, i32), WriterReceipts>,
    steps: BTreeMap<i32, [i64; 2]>,
    latest: FxHashMap<i32, (i32, i64, i32, f64)>,
    dirty: bool,
}

impl RunState {
    fn watermarks(&self) -> Watermarks {
        let step = self.steps.last_key_value().map(|(_, s)| s[1]);
        Watermarks { received_step: step, durable_step: step, visible_step: step, remote_step: None }
    }

    fn check_receipt(&self, attempt: i32, writer: i32, seq: i64) -> Result<Option<(i64, [u8; 32])>> {
        let Some(r) = self.receipts.get(&(attempt, writer)) else { return Ok(None) };
        if let Some(found) = r.by_seq.get(&seq) {
            return Ok(Some(*found));
        }
        if seq < r.min_retained_seq {
            return Err(Error::Conflict(format!("seq {seq} is older than the receipts kept for this writer")));
        }
        Ok(None)
    }

    fn live_summary(&self, dict: &MetricDict) -> LiveSummary {
        let last_step = self.steps.last_key_value().map(|(_, s)| s[1]);
        let latest = self
            .latest
            .iter()
            .filter_map(|(m, (_, _, _, v))| dict.by_id.get(&MetricId(*m)).map(|d| (d.spec.name.clone(), *v)))
            .collect();
        LiveSummary { last_step, last_visible_ms: Some(now_ms()), latest, ..LiveSummary::default() }
    }
}

struct WriteJob {
    project: trk_core::ProjectId,
    run: RunId,
    attempt: GlobalAttemptId,
    writer: WriterId,
    seq: i64,
    digest: [u8; 32],
    scalars: ScalarColumns,
    counts: FixedCountsBatch,
    dict: Arc<MetricDict>,
    approx_bytes: usize,
    reply: oneshot::Sender<Result<Receipt>>,
}

struct BumpJob {
    run: RunId,
    reply: oneshot::Sender<Result<i64>>,
}

enum CommitJob {
    Append(Box<WriteJob>),
    Bump(BumpJob),
}

struct Shared {
    runs: Arc<dyn RunStoreV4>,
    client: ClickHouseClient,
    node: Option<Arc<Node>>,
    state: RwLock<FxHashMap<RunId, RunState>>,
    loading: tokio::sync::Mutex<()>,
    events: Arc<EventBus>,
    batches: AtomicU64,
    points: AtomicU64,
    group_commits: AtomicU64,
    seals: AtomicU64,
    read_only: bool,
}

/// Authoritative OSS ClickHouse [`MetricStoreV4`] implementation.
pub struct ClickHouseMetricStore {
    shared: Arc<Shared>,
    tx: mpsc::Sender<CommitJob>,
    worker: parking_lot::Mutex<Option<tokio::task::JoinHandle<()>>>,
}

impl ClickHouseMetricStore {
    pub fn new(runs: Arc<dyn RunStoreV4>, client: ClickHouseClient, node: Option<Arc<Node>>, read_only: bool) -> Self {
        let shared = Arc::new(Shared {
            runs,
            client,
            node,
            state: RwLock::default(),
            loading: tokio::sync::Mutex::default(),
            events: Arc::new(EventBus::new()),
            batches: AtomicU64::new(0),
            points: AtomicU64::new(0),
            group_commits: AtomicU64::new(0),
            seals: AtomicU64::new(0),
            read_only,
        });
        let (tx, rx) = mpsc::channel(256);
        let handle = tokio::spawn(commit_worker(shared.clone(), rx));
        Self { shared, tx, worker: parking_lot::Mutex::new(Some(handle)) }
    }

    pub fn client(&self) -> &ClickHouseClient {
        &self.shared.client
    }
}

impl Drop for ClickHouseMetricStore {
    fn drop(&mut self) {
        if let Some(h) = self.worker.lock().take() {
            h.abort();
        }
    }
}

impl Shared {
    fn evict(&self, run: RunId) {
        self.state.write().remove(&run);
    }

    fn lost<T>(&self, run: RunId, result: Result<T>) -> Result<T> {
        if let (Some(node), Err(Error::Conflict(m))) = (&self.node, &result)
            && m == cluster::FENCED
        {
            node.forget(run);
            self.evict(run);
        }
        result
    }

    /// Ensures `run`'s cached metadata is loaded and current. In cluster mode, followers re-check
    /// `manifest_version` (and force a catalog sync when `force_sync` is set).
    async fn ensure_loaded(&self, run: RunId, force_sync: bool) -> Result<RunState> {
        let is_follower = self.node.as_ref().is_some_and(|n| !n.holds(run));
        if is_follower && force_sync {
            self.runs.sync().await?;
        }
        let cached = self.state.read().get(&run).cloned();
        if let Some(st) = cached {
            if !is_follower {
                return Ok(st);
            }
            if st.manifest_version == self.runs.manifest_version(run).await? {
                return Ok(st);
            }
        }
        let _guard = self.loading.lock().await;
        let cached2 = self.state.read().get(&run).cloned();
        if let Some(st) = cached2
            && (!is_follower || st.manifest_version == self.runs.manifest_version(run).await?)
        {
            return Ok(st);
        }
        let graph = self.runs.graph(run).await?;
        let manifest_version = self.runs.manifest_version(run).await?;
        let head = self.runs.run_head(run).await?;
        let receipt_blocks = self.runs.receipts(run).await?;
        let mut receipts: FxHashMap<(i32, i32), WriterReceipts> = FxHashMap::default();
        for b in receipt_blocks {
            let by_seq = b.entries.iter().map(|e| (e.seq, (e.snapshot, e.digest))).collect();
            receipts.insert((b.attempt.0, b.writer.0), WriterReceipts { min_retained_seq: b.min_retained_seq, by_seq });
        }
        let mut steps: BTreeMap<i32, [i64; 2]> = BTreeMap::new();
        if head.head > 0 {
            let sql = format!(
                "SELECT attempt_id, min(step) AS lo, max(step) AS hi FROM ( \
                    SELECT attempt_id, step FROM trk_scalars WHERE run_id = {} AND clock = 0 AND step IS NOT NULL \
                    UNION ALL \
                    SELECT attempt_id, step FROM trk_fixed_counts WHERE run_id = {} \
                 ) GROUP BY attempt_id",
                run.0, run.0
            );
            for b in self.client.query_arrow(&sql, &[]).await? {
                let att = b.column_by_name("attempt_id").and_then(|c| c.as_primitive_opt::<Int32Type>());
                let lo = b.column_by_name("lo").and_then(|c| c.as_primitive_opt::<Int64Type>());
                let hi = b.column_by_name("hi").and_then(|c| c.as_primitive_opt::<Int64Type>());
                if let (Some(att), Some(lo), Some(hi)) = (att, lo, hi) {
                    for i in 0..b.num_rows() {
                        if lo.is_valid(i) && hi.is_valid(i) {
                            steps.insert(att.value(i), [lo.value(i), hi.value(i)]);
                        }
                    }
                }
            }
        }
        // Check existing rollup generation in ClickHouse if any.
        let rollup_rev = if head.head > 0 {
            let rsql = format!("SELECT max(generation) AS g FROM trk_rollups WHERE run_id = {}", run.0);
            self.client
                .query_arrow(&rsql, &[])
                .await
                .ok()
                .and_then(|bs| {
                    bs.first()
                        .filter(|b| b.num_rows() > 0)
                        .and_then(|b| b.column_by_name("g"))
                        .and_then(|c| c.as_primitive_opt::<Int64Type>())
                        .map(|a| a.value(0))
                })
                .unwrap_or(0)
        } else {
            0
        };
        let st = RunState {
            project: graph.project,
            manifest_version,
            head: head.head.max(head.covered_rev),
            rollup_rev,
            receipts,
            steps,
            latest: FxHashMap::default(),
            dirty: false,
        };
        self.state.write().insert(run, st.clone());
        Ok(st)
    }

    /// Acquires write ownership (cluster lease + fresh catalog state) for `run`.
    async fn own(&self, run: RunId) -> Result<RunState> {
        if self.read_only {
            return Err(Error::Unsupported("the store is open read-only".into()));
        }
        if let Some(node) = &self.node
            && !node.holds(run)
        {
            let _guard = node.acquiring.lock().await;
            if !node.holds(run) {
                self.runs.graph(run).await?;
                let epoch = node.acquire(run).await?;
                self.runs.sync().await?;
                self.evict(run);
                self.ensure_loaded(run, false).await?;
                node.hold(run, epoch);
            }
        }
        self.ensure_loaded(run, false).await
    }
}

/// Group-commit worker: drains immediately available write jobs (up to `GROUP_MAX_JOBS` or
/// `GROUP_MAX_BYTES`), builds one combined ArrowStream insert per ClickHouse table, commits
/// incremental delta receipts to the catalog, and only THEN updates in-memory state.
async fn commit_worker(shared: Arc<Shared>, mut rx: mpsc::Receiver<CommitJob>) {
    while let Some(first) = rx.recv().await {
        let mut group = vec![first];
        let mut bytes = match &group[0] {
            CommitJob::Append(j) => j.approx_bytes,
            CommitJob::Bump(_) => 64,
        };
        while group.len() < GROUP_MAX_JOBS && bytes < GROUP_MAX_BYTES {
            match rx.try_recv() {
                Ok(job) => {
                    bytes += match &job {
                        CommitJob::Append(j) => j.approx_bytes,
                        CommitJob::Bump(_) => 64,
                    };
                    group.push(job);
                }
                Err(_) => break,
            }
        }
        process_group(&shared, group).await;
    }
}

struct PlannedRunCommit {
    run: RunId,
    project: trk_core::ProjectId,
    new_head: i64,
    delta_receipts: Vec<ReceiptBlock>,
    live: LiveSummary,
    updated_state: RunState,
    total_points: u64,
    batch_count: u64,
    replies: Vec<(oneshot::Sender<Result<Receipt>>, Receipt)>,
    bump_replies: Vec<(oneshot::Sender<Result<i64>>, i64)>,
}

async fn process_group(shared: &Arc<Shared>, group: Vec<CommitJob>) {
    // Prepare per-run scratch copies so we never mutate shared.state before commit_seal succeeds.
    let mut scratch: HashMap<RunId, RunState> = HashMap::new();
    let mut run_dicts: HashMap<RunId, Arc<MetricDict>> = HashMap::new();
    let mut delta_entries: HashMap<(RunId, i32, i32), Vec<ReceiptEntry>> = HashMap::new();
    let mut run_points: HashMap<RunId, u64> = HashMap::new();
    let mut run_batches: HashMap<RunId, u64> = HashMap::new();
    let mut run_replies: HashMap<RunId, Vec<(oneshot::Sender<Result<Receipt>>, Receipt)>> = HashMap::new();
    let mut run_bumps: HashMap<RunId, Vec<(oneshot::Sender<Result<i64>>, i64)>> = HashMap::new();

    // Combined scalar & fixed-count buffers for the entire group commit.
    let mut sc_p = vec![];
    let mut sc_r = vec![];
    let mut sc_a = vec![];
    let mut sc_m = vec![];
    let mut sc_w = vec![];
    let mut sc_clk = vec![];
    let mut sc_stp = vec![];
    let mut sc_tim = vec![];
    let mut sc_src = vec![];
    let mut sc_seq = vec![];
    let mut sc_idx = vec![];
    let mut sc_rev = vec![];
    let mut sc_val = vec![];
    let mut sc_nan = vec![];

    let mut fc_p = vec![];
    let mut fc_r = vec![];
    let mut fc_a = vec![];
    let mut fc_m = vec![];
    let mut fc_w = vec![];
    let mut fc_stp = vec![];
    let mut fc_tim = vec![];
    let mut fc_seq = vec![];
    let mut fc_idx = vec![];
    let mut fc_rev = vec![];
    let mut fc_sch = vec![];
    let mut fc_plc = vec![];
    let mut fc_wid = vec![];
    let mut fc_list = ListBuilder::new(UInt64Builder::new());

    let mut dedup_hasher = blake3::Hasher::new();

    for job in group {
        match job {
            CommitJob::Bump(b) => {
                let st = match ensure_scratch(shared, &mut scratch, b.run).await {
                    Ok(st) => st,
                    Err(e) => {
                        let _ = b.reply.send(Err(e));
                        continue;
                    }
                };
                st.head += 1;
                let rev = st.head;
                run_bumps.entry(b.run).or_default().push((b.reply, rev));
            }
            CommitJob::Append(j) => {
                let run = j.run;
                let st = match ensure_scratch(shared, &mut scratch, run).await {
                    Ok(st) => st,
                    Err(e) => {
                        let _ = j.reply.send(Err(e));
                        continue;
                    }
                };
                // Re-check idempotency against scratch state (covers concurrent duplicate retries).
                match st.check_receipt(j.attempt.0, j.writer.0, j.seq) {
                    Ok(Some((snap, old_digest))) => {
                        if old_digest == j.digest {
                            let rcpt = Receipt { snapshot: snap, duplicate: true, watermarks: st.watermarks() };
                            let _ = j.reply.send(Ok(rcpt));
                        } else {
                            let _ = j.reply.send(Err(Error::Conflict(format!(
                                "seq {} was already sent with different data",
                                j.seq
                            ))));
                        }
                        continue;
                    }
                    Err(e) => {
                        let _ = j.reply.send(Err(e));
                        continue;
                    }
                    Ok(None) => {}
                }

                st.head += 1;
                let rev = st.head;
                let n_sc = j.scalars.len();
                let mut batch_points = n_sc as u64;
                let mut steps: Option<[i64; 2]> = None;
                let mut widen = |step: i64| {
                    let s = steps.get_or_insert([step, step]);
                    *s = [s[0].min(step), s[1].max(step)];
                };

                for i in 0..n_sc {
                    let mid = j.scalars.metric[i];
                    let clock = j.dict.by_id.get(&MetricId(mid)).map_or(Clock::Step, |d| d.spec.clock);
                    let step = (j.scalars.step[i] != NULL).then_some(j.scalars.step[i]);
                    let time_ms = (j.scalars.time_ms[i] != NULL).then_some(j.scalars.time_ms[i]);
                    let source_step = (j.scalars.source_step[i] != NULL).then_some(j.scalars.source_step[i]);
                    let v = j.scalars.value[i];
                    let is_nan = v.is_nan();
                    if clock == Clock::Step
                        && let Some(s) = step
                    {
                        widen(s);
                    }
                    let at = if clock == Clock::Step { step.unwrap_or(0) } else { time_ms.unwrap_or(0) };
                    let key = (j.attempt.0, at, -j.writer.0);
                    match st.latest.get_mut(&mid) {
                        Some(old) if (old.0, old.1, -old.2) >= key => {}
                        slot => {
                            let new = (j.attempt.0, at, j.writer.0, v);
                            match slot {
                                Some(old) => *old = new,
                                None => drop(st.latest.insert(mid, new)),
                            }
                        }
                    }
                    sc_p.push(j.project.0);
                    sc_r.push(run.0);
                    sc_a.push(j.attempt.0);
                    sc_m.push(mid);
                    sc_w.push(j.writer.0);
                    sc_clk.push(if clock == Clock::Step { 0u8 } else { 1u8 });
                    sc_stp.push(step);
                    sc_tim.push(time_ms);
                    sc_src.push(source_step);
                    sc_seq.push(j.seq);
                    sc_idx.push(i as u32);
                    sc_rev.push(rev);
                    sc_val.push(if is_nan { None } else { Some(if v == 0.0 { 0.0 } else { v }) });
                    sc_nan.push(u8::from(is_nan));
                }

                let mut fc_row_idx = 0u32;
                for s in &j.counts.series {
                    let width = s.width as usize;
                    batch_points += s.steps.len() as u64;
                    for (i, &step) in s.steps.iter().enumerate() {
                        widen(step);
                        let tm = s.times_ms.get(i).copied().filter(|&v| v != NULL);
                        fc_p.push(j.project.0);
                        fc_r.push(run.0);
                        fc_a.push(j.attempt.0);
                        fc_m.push(s.metric);
                        fc_w.push(j.writer.0);
                        fc_stp.push(step);
                        fc_tim.push(tm);
                        fc_seq.push(j.seq);
                        fc_idx.push(fc_row_idx);
                        fc_rev.push(rev);
                        fc_sch.push(s.schema_id);
                        fc_plc.push(s.placement_id);
                        fc_wid.push(s.width);
                        fc_row_idx = fc_row_idx.saturating_add(1);
                        match &s.counts {
                            Counts::U32(v) => {
                                for &c in &v[i * width..(i + 1) * width] {
                                    fc_list.values().append_value(u64::from(c));
                                }
                            }
                            Counts::U64(v) => {
                                for &c in &v[i * width..(i + 1) * width] {
                                    fc_list.values().append_value(c);
                                }
                            }
                        }
                        fc_list.append(true);
                    }
                }

                if let Some([lo, hi]) = steps {
                    let e = st.steps.entry(j.attempt.0).or_insert([lo, hi]);
                    *e = [e[0].min(lo), e[1].max(hi)];
                }
                let wr = st.receipts.entry((j.attempt.0, j.writer.0)).or_default();
                wr.by_seq.insert(j.seq, (rev, j.digest));
                while wr.by_seq.len() > RECEIPTS {
                    if let Some((old_seq, _)) = wr.by_seq.pop_first() {
                        wr.min_retained_seq = wr.min_retained_seq.max(old_seq + 1);
                    }
                }
                st.dirty = true;
                delta_entries.entry((run, j.attempt.0, j.writer.0)).or_default().push(ReceiptEntry {
                    seq: j.seq,
                    snapshot: rev,
                    digest: j.digest,
                });

                dedup_hasher.update(&run.0.to_le_bytes());
                dedup_hasher.update(&rev.to_le_bytes());
                dedup_hasher.update(&j.digest);

                run_dicts.insert(run, j.dict);
                *run_points.entry(run).or_default() += batch_points;
                *run_batches.entry(run).or_default() += 1;
                let rcpt = Receipt { snapshot: rev, duplicate: false, watermarks: st.watermarks() };
                run_replies.entry(run).or_default().push((j.reply, rcpt));
            }
        }
    }

    if scratch.is_empty() {
        return;
    }

    let tok_hex = dedup_hasher.finalize().to_hex();
    let tok_prefix = &tok_hex[..24];

    // 1. Write combined ArrowStream batches to ClickHouse (at most 1 HTTP call per table).
    let mut ch_err: Option<Error> = None;
    if !sc_r.is_empty() {
        match build_scalar_batch(
            sc_p, sc_r, sc_a, sc_m, sc_w, sc_clk, sc_stp, sc_tim, sc_src, sc_seq, sc_idx, sc_rev, sc_val, sc_nan,
        ) {
            Ok(batch) => {
                let tok = format!("gc-sc-{tok_prefix}");
                if let Err(e) = shared.client.insert_arrow("trk_scalars", &batch, Some(&tok)).await {
                    ch_err = Some(e);
                }
            }
            Err(e) => ch_err = Some(e),
        }
    }
    if ch_err.is_none() && !fc_r.is_empty() {
        match build_counts_batch(
            fc_p, fc_r, fc_a, fc_m, fc_w, fc_stp, fc_tim, fc_seq, fc_idx, fc_rev, fc_sch, fc_plc, fc_wid, fc_list,
        ) {
            Ok(batch) => {
                let tok = format!("gc-fc-{tok_prefix}");
                if let Err(e) = shared.client.insert_arrow("trk_fixed_counts", &batch, Some(&tok)).await {
                    ch_err = Some(e);
                }
            }
            Err(e) => ch_err = Some(e),
        }
    }

    if let Some(e) = ch_err {
        for (_, replies) in run_replies {
            for (tx, _) in replies {
                let _ = tx.send(Err(Error::Unavailable(e.to_string())));
            }
        }
        for (_, bumps) in run_bumps {
            for (tx, _) in bumps {
                let _ = tx.send(Err(Error::Unavailable(e.to_string())));
            }
        }
        return;
    }

    // 2. Build per-run incremental SealCommits and commit to catalog BEFORE touching shared.state!
    let mut commits: Vec<PlannedRunCommit> = Vec::with_capacity(scratch.len());
    for (run, st) in scratch {
        let replies = run_replies.remove(&run).unwrap_or_default();
        let bump_replies = run_bumps.remove(&run).unwrap_or_default();
        if replies.is_empty() && bump_replies.is_empty() {
            continue;
        }
        let mut receipts = vec![];
        for ((r, att, wri), entries) in delta_entries.iter().filter(|((r, _, _), _)| *r == run) {
            let min_retained = st.receipts.get(&(*att, *wri)).map_or(0, |wr| wr.min_retained_seq);
            receipts.push(ReceiptBlock {
                run: *r,
                attempt: GlobalAttemptId(*att),
                writer: WriterId(*wri),
                min_retained_seq: min_retained,
                entries: entries.clone(),
            });
        }
        let live = if let Some(dict) = run_dicts.get(&run) {
            st.live_summary(dict)
        } else {
            LiveSummary {
                last_step: st.steps.last_key_value().map(|(_, s)| s[1]),
                last_visible_ms: Some(now_ms()),
                ..LiveSummary::default()
            }
        };
        commits.push(PlannedRunCommit {
            run,
            project: st.project,
            new_head: st.head,
            delta_receipts: receipts,
            live,
            updated_state: st,
            total_points: run_points.remove(&run).unwrap_or(0),
            batch_count: run_batches.remove(&run).unwrap_or(0),
            replies,
            bump_replies,
        });
    }

    let mut any_committed = false;
    let now = now_ms();
    for mut c in commits {
        let seal =
            SealCommit { run: c.run, covered_rev: c.new_head, parts: vec![], receipts: c.delta_receipts, live: c.live };
        let res = shared.lost(c.run, shared.runs.commit_seal(&seal).await).map_err(|e| match e {
            Error::Conflict(m) if m == cluster::FENCED => {
                Error::Unavailable("another node took over this run; retry".into())
            }
            other => other,
        });
        match res {
            Ok(()) => {
                // ONLY NOW mutate shared.state!
                if let Ok(mv) = shared.runs.manifest_version(c.run).await {
                    c.updated_state.manifest_version = mv;
                }
                let wm = c.updated_state.watermarks();
                shared.state.write().insert(c.run, c.updated_state);
                shared.batches.fetch_add(c.batch_count, Relaxed);
                shared.points.fetch_add(c.total_points, Relaxed);
                any_committed = true;
                shared.events.emit(StoreEvent::RunMetrics {
                    project: c.project,
                    run: c.run,
                    snapshot: c.new_head,
                    watermarks: wm,
                    received_ms: now,
                });
                for (tx, rcpt) in c.replies {
                    let _ = tx.send(Ok(rcpt));
                }
                for (tx, rev) in c.bump_replies {
                    let _ = tx.send(Ok(rev));
                }
            }
            Err(e) => {
                for (tx, _) in c.replies {
                    let _ = tx.send(Err(clone_err(&e)));
                }
                for (tx, _) in c.bump_replies {
                    let _ = tx.send(Err(clone_err(&e)));
                }
            }
        }
    }
    if any_committed {
        shared.group_commits.fetch_add(1, Relaxed);
    }
}

async fn ensure_scratch<'a>(
    shared: &Arc<Shared>,
    scratch: &'a mut HashMap<RunId, RunState>,
    run: RunId,
) -> Result<&'a mut RunState> {
    if let std::collections::hash_map::Entry::Vacant(e) = scratch.entry(run) {
        let st = shared.ensure_loaded(run, false).await?;
        e.insert(st);
    }
    Ok(scratch.get_mut(&run).unwrap())
}

fn clone_err(e: &Error) -> Error {
    match e {
        Error::Invalid(m) => Error::Invalid(m.clone()),
        Error::NotFound(m) => Error::NotFound(m.clone()),
        Error::Conflict(m) => Error::Conflict(m.clone()),
        Error::Forbidden(m) => Error::Forbidden(m.clone()),
        Error::TooLarge(m) => Error::TooLarge(m.clone()),
        Error::Busy(m) => Error::Busy(m.clone()),
        Error::Unsupported(m) => Error::Unsupported(m.clone()),
        Error::Unavailable(m) => Error::Unavailable(m.clone()),
        Error::Corrupt(m) => Error::Corrupt(m.clone()),
        Error::SnapshotExpired { requested, floor } => Error::SnapshotExpired { requested: *requested, floor: *floor },
    }
}

#[allow(clippy::too_many_arguments)]
fn build_scalar_batch(
    p: Vec<i64>,
    r: Vec<i64>,
    a: Vec<i32>,
    m: Vec<i32>,
    w: Vec<i32>,
    clk: Vec<u8>,
    stp: Vec<Option<i64>>,
    tim: Vec<Option<i64>>,
    src: Vec<Option<i64>>,
    seq: Vec<i64>,
    idx: Vec<u32>,
    rev: Vec<i64>,
    val: Vec<Option<f64>>,
    nan: Vec<u8>,
) -> Result<RecordBatch> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("project_id", DataType::Int64, false),
        Field::new("run_id", DataType::Int64, false),
        Field::new("attempt_id", DataType::Int32, false),
        Field::new("metric_id", DataType::Int32, false),
        Field::new("writer_id", DataType::Int32, false),
        Field::new("clock", DataType::UInt8, false),
        Field::new("step", DataType::Int64, true),
        Field::new("time_ms", DataType::Int64, true),
        Field::new("source_step", DataType::Int64, true),
        Field::new("seq", DataType::Int64, false),
        Field::new("row_idx", DataType::UInt32, false),
        Field::new("revision", DataType::Int64, false),
        Field::new("value", DataType::Float64, true),
        Field::new("is_nan", DataType::UInt8, false),
    ]));
    Ok(RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(p)) as ArrayRef,
            Arc::new(Int64Array::from(r)),
            Arc::new(Int32Array::from(a)),
            Arc::new(Int32Array::from(m)),
            Arc::new(Int32Array::from(w)),
            Arc::new(UInt8Array::from(clk)),
            Arc::new(Int64Array::from(stp)),
            Arc::new(Int64Array::from(tim)),
            Arc::new(Int64Array::from(src)),
            Arc::new(Int64Array::from(seq)),
            Arc::new(UInt32Array::from(idx)),
            Arc::new(Int64Array::from(rev)),
            Arc::new(Float64Array::from(val)),
            Arc::new(UInt8Array::from(nan)),
        ],
    )?)
}

#[allow(clippy::too_many_arguments)]
fn build_counts_batch(
    p: Vec<i64>,
    r: Vec<i64>,
    a: Vec<i32>,
    m: Vec<i32>,
    w: Vec<i32>,
    stp: Vec<i64>,
    tim: Vec<Option<i64>>,
    seq: Vec<i64>,
    idx: Vec<u32>,
    rev: Vec<i64>,
    sch: Vec<u32>,
    plc: Vec<u32>,
    wid: Vec<u32>,
    mut list: ListBuilder<UInt64Builder>,
) -> Result<RecordBatch> {
    let arr = list.finish();
    let schema = Arc::new(Schema::new(vec![
        Field::new("project_id", DataType::Int64, false),
        Field::new("run_id", DataType::Int64, false),
        Field::new("attempt_id", DataType::Int32, false),
        Field::new("metric_id", DataType::Int32, false),
        Field::new("writer_id", DataType::Int32, false),
        Field::new("step", DataType::Int64, false),
        Field::new("time_ms", DataType::Int64, true),
        Field::new("seq", DataType::Int64, false),
        Field::new("row_idx", DataType::UInt32, false),
        Field::new("revision", DataType::Int64, false),
        Field::new("schema_id", DataType::UInt32, false),
        Field::new("placement_id", DataType::UInt32, false),
        Field::new("width", DataType::UInt32, false),
        Field::new("counts", arr.data_type().clone(), false),
    ]));
    Ok(RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(p)) as ArrayRef,
            Arc::new(Int64Array::from(r)),
            Arc::new(Int32Array::from(a)),
            Arc::new(Int32Array::from(m)),
            Arc::new(Int32Array::from(w)),
            Arc::new(Int64Array::from(stp)),
            Arc::new(Int64Array::from(tim)),
            Arc::new(Int64Array::from(seq)),
            Arc::new(UInt32Array::from(idx)),
            Arc::new(Int64Array::from(rev)),
            Arc::new(UInt32Array::from(sch)),
            Arc::new(UInt32Array::from(plc)),
            Arc::new(UInt32Array::from(wid)),
            Arc::new(arr),
        ],
    )?)
}

// ----------------------------------------------------------------------------- query planning

struct PieceCtx {
    piece: PieceV4,
    graph: Arc<RunGraph>,
    /// raw writer id -> canonical writer id
    raw_to_canon: FxHashMap<i32, i32>,
    /// Raw writer ids to include in SQL `WHERE writer_id IN (...)` when `scope.writers` is set.
    raw_filter: Option<Vec<i32>>,
    rollup_rev: i64,
}

struct QueryCtx {
    dict: Arc<MetricDict>,
    pieces: Vec<PieceCtx>,
    metric_ids: Option<Vec<i32>>,
}

fn intersect(a: Option<Range<i64>>, b: Option<&Range<i64>>) -> Range<i64> {
    let a = a.unwrap_or(0..WHOLE);
    b.map_or(a.clone(), |b| a.start.max(b.start)..a.end.min(b.end))
}

fn clip_of(piece: &PieceV4, scope: &QueryScope, clock: Clock) -> Range<i64> {
    match clock {
        Clock::Step => intersect(piece.step_range.clone(), scope.step_range.as_ref()),
        Clock::WallTime => intersect(piece.time_range_ms.clone(), scope.time_range_ms.as_ref()),
    }
}

fn sql_i32_list(ids: &[i32]) -> String {
    ids.iter().map(|i| i.to_string()).collect::<Vec<_>>().join(",")
}

/// Clock-aware position expression in ClickHouse SQL.
const POS_EXPR: &str = "if(clock = 0, ifNull(step, 0), ifNull(time_ms, 0))";

impl Shared {
    async fn resolve_ctx(&self, scope: &QueryScope, expected_kind: Option<MetricKind>) -> Result<QueryCtx> {
        let mut graphs: FxHashMap<RunId, Arc<RunGraph>> = FxHashMap::default();
        let mut slot_to_canon: FxHashMap<u64, i32> = FxHashMap::default();
        let mut next = Some(scope.run);
        while let Some(run) = next {
            let graph = self.runs.graph(run).await?;
            for w in &graph.writers {
                slot_to_canon.entry(w.logical_slot).or_insert(w.id.0);
            }
            next = graph.parent.map(|p| p.parent_run).filter(|p| !graphs.contains_key(p));
            graphs.insert(run, graph);
        }
        let mut maps: FxHashMap<RunId, FxHashMap<i32, i32>> = FxHashMap::default();
        for (run, graph) in &graphs {
            let map: FxHashMap<i32, i32> =
                graph.writers.iter().map(|w| (w.id.0, slot_to_canon[&w.logical_slot])).collect();
            maps.insert(*run, map);
        }
        let canon_filter: Option<FxHashSet<i32>> = match &scope.writers {
            None => None,
            Some(wanted) => {
                let mut ids = FxHashSet::default();
                for w in wanted {
                    let id = maps.values().find_map(|m| m.get(&w.0).copied());
                    ids.insert(id.ok_or_else(|| Error::NotFound(format!("writer {w} is not part of this run")))?);
                }
                Some(ids)
            }
        };

        let dict = self.runs.metrics(scope.project).await?;
        let metric_ids = match &scope.metrics {
            None => None,
            Some(ms) => {
                let mut ids = Vec::with_capacity(ms.len());
                for m in ms {
                    let def = dict.by_id.get(m).ok_or_else(|| Error::NotFound(format!("metric {m} not found")))?;
                    if let Some(want) = expected_kind
                        && def.spec.kind != want
                    {
                        let what = if want == MetricKind::Scalar { "scalars" } else { "counts" };
                        return Err(Error::Invalid(format!("metric '{}' does not hold {what}", def.spec.name)));
                    }
                    ids.push(m.0);
                }
                ids.sort_unstable();
                ids.dedup();
                Some(ids)
            }
        };

        let mut pieces = Vec::with_capacity(scope.pieces.len());
        for p in &scope.pieces {
            let missing = || Error::invalid("a piece names a run outside the lineage");
            let graph = graphs.get(&p.run).ok_or_else(missing)?.clone();
            let raw_to_canon = maps.get(&p.run).ok_or_else(missing)?.clone();
            let st = self.ensure_loaded(p.run, false).await?;
            let raw_filter = canon_filter.as_ref().map(|cf| {
                let mut r: Vec<i32> =
                    raw_to_canon.iter().filter(|(_, c)| cf.contains(c)).map(|(raw, _)| *raw).collect();
                r.sort_unstable();
                r
            });
            pieces.push(PieceCtx { piece: p.clone(), graph, raw_to_canon, raw_filter, rollup_rev: st.rollup_rev });
        }

        Ok(QueryCtx { dict, pieces, metric_ids })
    }

    fn piece_where(
        &self,
        p: &PieceCtx,
        scope: &QueryScope,
        metric_ids: Option<&[i32]>,
        clock: Option<Clock>,
    ) -> Option<String> {
        let mut conds = vec![
            format!("run_id = {}", p.piece.run.0),
            format!("attempt_id = {}", p.piece.attempt.0),
            format!("revision <= {}", p.piece.snapshot),
        ];
        if let Some(ms) = metric_ids {
            if ms.is_empty() {
                return None;
            }
            conds.push(format!("metric_id IN ({})", sql_i32_list(ms)));
        }
        if let Some(ws) = &p.raw_filter {
            if ws.is_empty() {
                return None;
            }
            conds.push(format!("writer_id IN ({})", sql_i32_list(ws)));
        }
        match clock {
            Some(Clock::Step) => {
                let c = clip_of(&p.piece, scope, Clock::Step);
                if c.start >= c.end {
                    return None;
                }
                conds.push("clock = 0".into());
                if c.start > 0 {
                    conds.push(format!("{POS_EXPR} >= {}", c.start));
                }
                if c.end < WHOLE {
                    conds.push(format!("{POS_EXPR} < {}", c.end));
                }
            }
            Some(Clock::WallTime) => {
                let c = clip_of(&p.piece, scope, Clock::WallTime);
                if c.start >= c.end {
                    return None;
                }
                conds.push("clock = 1".into());
                if c.start > 0 {
                    conds.push(format!("{POS_EXPR} >= {}", c.start));
                }
                if c.end < WHOLE {
                    conds.push(format!("{POS_EXPR} < {}", c.end));
                }
            }
            None => {
                let sc = clip_of(&p.piece, scope, Clock::Step);
                let wc = clip_of(&p.piece, scope, Clock::WallTime);
                let s_ok = sc.start < sc.end;
                let w_ok = wc.start < wc.end;
                if !s_ok && !w_ok {
                    return None;
                }
                let mut clk_parts = vec![];
                if s_ok {
                    let mut c = vec!["clock = 0".to_owned()];
                    if sc.start > 0 {
                        c.push(format!("{POS_EXPR} >= {}", sc.start));
                    }
                    if sc.end < WHOLE {
                        c.push(format!("{POS_EXPR} < {}", sc.end));
                    }
                    clk_parts.push(format!("({})", c.join(" AND ")));
                }
                if w_ok {
                    let mut c = vec!["clock = 1".to_owned()];
                    if wc.start > 0 {
                        c.push(format!("{POS_EXPR} >= {}", wc.start));
                    }
                    if wc.end < WHOLE {
                        c.push(format!("{POS_EXPR} < {}", wc.end));
                    }
                    clk_parts.push(format!("({})", c.join(" AND ")));
                }
                conds.push(format!("({})", clk_parts.join(" OR ")));
            }
        }
        Some(conds.join(" AND "))
    }

    /// Queries per-metric `(clock, lo, hi, changed_window)` via one ClickHouse aggregation pass.
    async fn metric_extents(
        &self,
        ctx: &QueryCtx,
        scope: &QueryScope,
        explicit_metrics: Option<&[i32]>,
    ) -> Result<BTreeMap<i32, (Clock, (i64, i64), Option<(i64, i64)>)>> {
        let mids = explicit_metrics.or(ctx.metric_ids.as_deref());
        let mut out: BTreeMap<i32, (Clock, (i64, i64), Option<(i64, i64)>)> = BTreeMap::new();
        let since = scope.since_snapshot;
        for p in &ctx.pieces {
            let Some(wh) = self.piece_where(p, scope, mids, None) else { continue };
            let sql = match since {
                None => format!(
                    "SELECT metric_id, any(clock) AS clk, min(pos) AS lo, max(pos) AS hi FROM ( \
                        SELECT metric_id, clock, {POS_EXPR} AS pos \
                        FROM trk_scalars WHERE {wh} \
                        GROUP BY metric_id, writer_id, clock, pos \
                     ) GROUP BY metric_id"
                ),
                Some(s) => format!(
                    "SELECT metric_id, any(clock) AS clk, min(pos) AS lo, max(pos) AS hi, \
                            minIf(pos, rev > {s}) AS clo, maxIf(pos, rev > {s}) AS chi, \
                            countIf(rev > {s}) AS cn \
                     FROM ( \
                        SELECT metric_id, clock, {POS_EXPR} AS pos, \
                               argMax(revision, tuple(seq, row_idx)) AS rev \
                        FROM trk_scalars WHERE {wh} \
                        GROUP BY metric_id, writer_id, clock, pos \
                     ) GROUP BY metric_id"
                ),
            };
            for b in self.client.query_arrow(&sql, &[]).await? {
                let m = b
                    .column_by_name("metric_id")
                    .and_then(|c| c.as_primitive_opt::<Int32Type>())
                    .ok_or_else(bad_col)?;
                let clk =
                    b.column_by_name("clk").and_then(|c| c.as_primitive_opt::<UInt8Type>()).ok_or_else(bad_col)?;
                let lo = b.column_by_name("lo").and_then(|c| c.as_primitive_opt::<Int64Type>()).ok_or_else(bad_col)?;
                let hi = b.column_by_name("hi").and_then(|c| c.as_primitive_opt::<Int64Type>()).ok_or_else(bad_col)?;
                let clo = since.and_then(|_| b.column_by_name("clo").and_then(|c| c.as_primitive_opt::<Int64Type>()));
                let chi = since.and_then(|_| b.column_by_name("chi").and_then(|c| c.as_primitive_opt::<Int64Type>()));
                let cn = since.and_then(|_| b.column_by_name("cn").and_then(|c| c.as_primitive_opt::<UInt64Type>()));
                for i in 0..b.num_rows() {
                    let mid = m.value(i);
                    let clock = if clk.value(i) == 0 { Clock::Step } else { Clock::WallTime };
                    let ext = (lo.value(i), hi.value(i) + 1);
                    let ch = match (clo, chi, cn) {
                        (Some(a), Some(z), Some(n)) if n.value(i) > 0 => Some((a.value(i), z.value(i) + 1)),
                        _ => None,
                    };
                    out.entry(mid)
                        .and_modify(|e| {
                            e.1 = (e.1.0.min(ext.0), e.1.1.max(ext.1));
                            if let Some(c) = ch {
                                e.2 = Some(e.2.map_or(c, |o| (o.0.min(c.0), o.1.max(c.1))));
                            }
                        })
                        .or_insert((clock, ext, ch));
                }
            }
        }
        Ok(out)
    }

    /// Queries bucketed per-writer `Cell`s directly from ClickHouse SQL (using `trk_rollups` for
    /// clean interior buckets of sealed runs, and SQL bucketed aggregation over `trk_scalars` for
    /// live/boundary/partial buckets).
    ///
    /// Keyed by `(piece_idx, metric_id, canonical_writer_id, bucket)`.
    #[allow(clippy::type_complexity)]
    async fn bucketed_cells(
        &self,
        ctx: &QueryCtx,
        scope: &QueryScope,
        clock: Clock,
        metrics: &[i32],
        width: i64,
        window_by_metric: Option<&HashMap<i32, Range<i64>>>,
    ) -> Result<BTreeMap<(usize, i32, i32, i64), Cell>> {
        if metrics.is_empty() {
            return Ok(BTreeMap::new());
        }
        let clk_num = if clock == Clock::Step { 0u8 } else { 1u8 };
        let m_list = sql_i32_list(metrics);
        // Pick coarsest rollup width that divides `width`.
        let rollup_w = ROLLUP_WIDTHS.iter().rev().copied().find(|&rw| width >= rw && width % rw == 0);
        let mut out: BTreeMap<(usize, i32, i32, i64), Cell> = BTreeMap::new();

        for (p_idx, p) in ctx.pieces.iter().enumerate() {
            let clip = clip_of(&p.piece, scope, clock);
            if clip.start >= clip.end {
                continue;
            }
            let writer_cond = match &p.raw_filter {
                Some(ws) if ws.is_empty() => continue,
                Some(ws) => format!(" AND writer_id IN ({})", sql_i32_list(ws)),
                None => String::new(),
            };

            // Optional global window tightening when since_snapshot is active.
            let (eff_lo, eff_hi) = match window_by_metric {
                None => (clip.start, clip.end),
                Some(wm) => {
                    let mut lo = i64::MAX;
                    let mut hi = i64::MIN;
                    for &mid in metrics {
                        if let Some(r) = wm.get(&mid)
                            && !r.is_empty()
                        {
                            let bl = floor_to(r.start, width);
                            let bh = floor_to(r.end.max(1) - 1, width).saturating_add(width);
                            lo = lo.min(bl);
                            hi = hi.max(bh);
                        }
                    }
                    if lo >= hi {
                        continue;
                    }
                    (clip.start.max(lo), clip.end.min(hi))
                }
            };
            if eff_lo >= eff_hi {
                continue;
            }

            // Can we read interior buckets from pre-materialized `trk_rollups`?
            let can_rollup = rollup_w.is_some()
                && p.rollup_rev > 0
                && p.rollup_rev == p.piece.snapshot
                && scope.since_snapshot.is_none();

            let mut raw_ranges: Vec<(i64, i64)> = vec![];
            if let Some(rw) = rollup_w.filter(|_| can_rollup) {
                let aligned_lo = if eff_lo <= 0 { 0 } else { floor_to(eff_lo + width - 1, width) };
                let aligned_hi = if eff_hi >= WHOLE { WHOLE } else { floor_to(eff_hi, width) };
                if aligned_lo < aligned_hi {
                    let mut r_cond = format!(
                        "run_id = {} AND attempt_id = {} AND clock = {clk_num} AND width = {rw} \
                         AND generation = {} AND metric_id IN ({m_list}){writer_cond}",
                        p.piece.run.0, p.piece.attempt.0, p.rollup_rev
                    );
                    if aligned_lo > 0 {
                        r_cond.push_str(&format!(" AND bucket >= {aligned_lo}"));
                    }
                    if aligned_hi < WHOLE {
                        r_cond.push_str(&format!(" AND bucket < {aligned_hi}"));
                    }
                    let sql = format!(
                        "SELECT metric_id, writer_id, \
                                intDiv(bucket, {width}) * {width} AS b, \
                                min(min_val) AS min_v, \
                                max(max_val) AS max_v, \
                                if(sum(count - nan_count) > 0, \
                                   argMinIf(trk_rollups.max_at, tuple(-ifNull(max_val, 0.0), trk_rollups.max_at), count > nan_count), \
                                   toInt64(-1)) AS max_at_v, \
                                argMax(tuple(last_val, if(last_val IS NULL, toUInt8(1), toUInt8(0))), \
                                       tuple(trk_rollups.last_at, trk_rollups.last_seq, last_row_idx)).1 AS last_v, \
                                max(trk_rollups.last_at) AS last_at_v, \
                                argMax(trk_rollups.last_seq, tuple(trk_rollups.last_at, trk_rollups.last_seq, last_row_idx)) AS last_seq_v, \
                                sum(count) AS cnt, \
                                sum(nan_count) AS nan_cnt \
                         FROM trk_rollups \
                         WHERE {r_cond} \
                         GROUP BY metric_id, writer_id, b"
                    );
                    let batches = self.client.query_arrow(&sql, &[]).await?;
                    ingest_cell_batches(&batches, p_idx, &p.raw_to_canon, width, window_by_metric, &mut out)?;
                    if eff_lo < aligned_lo {
                        raw_ranges.push((eff_lo, aligned_lo));
                    }
                    if aligned_hi < eff_hi {
                        raw_ranges.push((aligned_hi, eff_hi));
                    }
                } else {
                    raw_ranges.push((eff_lo, eff_hi));
                }
            } else {
                raw_ranges.push((eff_lo, eff_hi));
            }

            for (rlo, rhi) in raw_ranges {
                let mut cond = format!(
                    "run_id = {} AND attempt_id = {} AND revision <= {} AND clock = {clk_num} \
                     AND metric_id IN ({m_list}){writer_cond}",
                    p.piece.run.0, p.piece.attempt.0, p.piece.snapshot
                );
                if rlo > 0 {
                    cond.push_str(&format!(" AND {POS_EXPR} >= {rlo}"));
                }
                if rhi < WHOLE {
                    cond.push_str(&format!(" AND {POS_EXPR} < {rhi}"));
                }
                let bucket_expr =
                    if width >= WHOLE { "toInt64(0)".to_owned() } else { format!("intDiv(pos, {width}) * {width}") };
                let sql = format!(
                    "SELECT metric_id, writer_id, \
                            {bucket_expr} AS b, \
                            minIf(w.1, w.2 = 0) AS min_v, \
                            maxIf(w.1, w.2 = 0) AS max_v, \
                            if(countIf(w.2 = 0) > 0, \
                               argMinIf(pos, tuple(-ifNull(w.1, 0.0), pos), w.2 = 0), \
                               toInt64(-1)) AS max_at_v, \
                            argMax(tuple(w.1, w.2), tuple(pos, w.3, w.4)).1 AS last_v, \
                            max(pos) AS last_at_v, \
                            argMax(w.3, tuple(pos, w.3, w.4)) AS last_seq_v, \
                            count() AS cnt, \
                            countIf(w.2 != 0) AS nan_cnt \
                     FROM ( \
                        SELECT metric_id, writer_id, {POS_EXPR} AS pos, \
                               argMax(tuple(value, is_nan, seq, row_idx), tuple(seq, row_idx)) AS w \
                        FROM trk_scalars \
                        WHERE {cond} \
                        GROUP BY metric_id, writer_id, pos \
                     ) \
                     GROUP BY metric_id, writer_id, b"
                );
                let batches = self.client.query_arrow(&sql, &[]).await?;
                ingest_cell_batches(&batches, p_idx, &p.raw_to_canon, width, window_by_metric, &mut out)?;
            }
        }
        Ok(out)
    }

    /// Computes spike thresholds for `metric` using ClickHouse SQL bucketed cells (width 256).
    async fn spike_bars_for(
        &self,
        ctx: &QueryCtx,
        scope: &QueryScope,
        metric: i32,
        s: Spike,
    ) -> Result<Vec<(i64, f64)>> {
        if !(s.ratio.is_finite() && s.spread.is_finite()) {
            return Err(Error::invalid("spike ratio and spread must be finite"));
        }
        let clock = ctx.dict.by_id.get(&MetricId(metric)).map_or(Clock::Step, |d| d.spec.clock);
        if clock != Clock::Step {
            return Ok(vec![]);
        }
        // Baseline always considers full scope (ignoring since_snapshot).
        let whole_scope = QueryScope { since_snapshot: None, ..scope.clone() };
        let cells = self.bucketed_cells(ctx, &whole_scope, Clock::Step, &[metric], SPIKE_WIDTH, None).await?;
        let mut by_writer: BTreeMap<i32, BTreeMap<i64, Cell>> = BTreeMap::new();
        for ((_, _, writer, bucket), cell) in cells {
            by_writer.entry(writer).or_default().entry(bucket).and_modify(|c| c.merge(&cell)).or_insert(cell);
        }
        let bands = compute_bands_by_writer(&by_writer);
        let b: Vec<(i64, Cell, f64)> = bands
            .into_iter()
            .filter(|(_, c, _, _)| c.count > c.nan)
            .map(|(bucket, c, median, _)| (bucket, c, median))
            .collect();
        let mut out = vec![];
        for i in 1..b.len() {
            let sides = [b.get(i - 1), b.get(i + 1)];
            let near = || sides.iter().flatten();
            let baseline = near().map(|n| n.2).filter(|m| !m.is_nan()).fold(f64::NAN, f64::max);
            let range = near().map(|n| n.1.max - n.1.min).fold(0.0, f64::max);
            let threshold = (s.ratio * baseline.abs()).max(baseline + s.spread * range);
            if b[i].1.max > threshold {
                out.push((b[i].0, threshold));
            }
        }
        Ok(out)
    }
}

fn bad_col() -> Error {
    Error::Corrupt("ClickHouse query returned unexpected columns".into())
}

fn ingest_cell_batches(
    batches: &[RecordBatch],
    p_idx: usize,
    raw_to_canon: &FxHashMap<i32, i32>,
    width: i64,
    window_by_metric: Option<&HashMap<i32, Range<i64>>>,
    out: &mut BTreeMap<(usize, i32, i32, i64), Cell>,
) -> Result<()> {
    for b in batches {
        let m = b.column_by_name("metric_id").and_then(|c| c.as_primitive_opt::<Int32Type>()).ok_or_else(bad_col)?;
        let w = b.column_by_name("writer_id").and_then(|c| c.as_primitive_opt::<Int32Type>()).ok_or_else(bad_col)?;
        let bk = b.column_by_name("b").and_then(|c| c.as_primitive_opt::<Int64Type>()).ok_or_else(bad_col)?;
        let min_v = b.column_by_name("min_v").and_then(|c| c.as_primitive_opt::<Float64Type>()).ok_or_else(bad_col)?;
        let max_v = b.column_by_name("max_v").and_then(|c| c.as_primitive_opt::<Float64Type>()).ok_or_else(bad_col)?;
        let max_at =
            b.column_by_name("max_at_v").and_then(|c| c.as_primitive_opt::<Int64Type>()).ok_or_else(bad_col)?;
        let last_v =
            b.column_by_name("last_v").and_then(|c| c.as_primitive_opt::<Float64Type>()).ok_or_else(bad_col)?;
        let last_at =
            b.column_by_name("last_at_v").and_then(|c| c.as_primitive_opt::<Int64Type>()).ok_or_else(bad_col)?;
        let last_seq =
            b.column_by_name("last_seq_v").and_then(|c| c.as_primitive_opt::<Int64Type>()).ok_or_else(bad_col)?;
        let cnt = b.column_by_name("cnt").and_then(|c| c.as_primitive_opt::<UInt64Type>()).ok_or_else(bad_col)?;
        let nan_cnt =
            b.column_by_name("nan_cnt").and_then(|c| c.as_primitive_opt::<UInt64Type>()).ok_or_else(bad_col)?;
        for i in 0..b.num_rows() {
            let mid = m.value(i);
            let bucket = bk.value(i);
            if let Some(wm) = window_by_metric {
                let keep = wm.get(&mid).is_some_and(|r| {
                    !r.is_empty()
                        && bucket >= floor_to(r.start, width)
                        && bucket < floor_to(r.end.max(1) - 1, width).saturating_add(width)
                });
                if !keep {
                    continue;
                }
            }
            let raw_w = w.value(i);
            let canon_w = raw_to_canon.get(&raw_w).copied().unwrap_or(raw_w);
            let c_val = cnt.value(i) as i64;
            let n_val = nan_cnt.value(i) as i64;
            let cell = Cell {
                min: if c_val > n_val && min_v.is_valid(i) { min_v.value(i) } else { f64::NAN },
                max: if c_val > n_val && max_v.is_valid(i) { max_v.value(i) } else { f64::NAN },
                last: if last_v.is_valid(i) { last_v.value(i) } else { f64::NAN },
                max_at: if c_val > n_val { max_at.value(i) } else { -1 },
                last_at: last_at.value(i),
                last_seq: last_seq.value(i),
                count: c_val,
                nan: n_val,
            };
            out.entry((p_idx, mid, canon_w, bucket)).and_modify(|existing| existing.merge(&cell)).or_insert(cell);
        }
    }
    Ok(())
}

/// Sparse-safe exact equivalent of `engine::write::band`: merges per-writer cells in ascending
/// writer order so ties on maximum go to the earliest step, then the lowest canonical writer.
fn compute_bands<K: Ord>(
    by_writer: &BTreeMap<K, BTreeMap<i64, Cell>>,
    writer_id: impl Fn(&K) -> i32,
) -> Vec<(i64, Cell, f64, i32)> {
    let mut buckets: BTreeMap<i64, (Cell, i32, Vec<f64>)> = BTreeMap::new();
    for (k, cells) in by_writer {
        let wid = writer_id(k);
        for (&bucket, cell) in cells {
            let entry = buckets.entry(bucket).or_insert_with(|| (Cell::EMPTY, -1, Vec::new()));
            let before = (entry.0.max.to_bits(), entry.0.max_at);
            entry.0.merge(cell);
            if (entry.0.max.to_bits(), entry.0.max_at) != before {
                entry.1 = wid;
            }
            if !cell.last.is_nan() {
                entry.2.push(cell.last);
            }
        }
    }
    buckets
        .into_iter()
        .map(|(bucket, (cell, max_writer, mut lasts))| (bucket, cell, lower_median(&mut lasts), max_writer))
        .collect()
}

fn compute_bands_by_writer(by_writer: &BTreeMap<i32, BTreeMap<i64, Cell>>) -> Vec<(i64, Cell, f64, i32)> {
    compute_bands(by_writer, |w| *w)
}

fn compute_widths(
    scope: &QueryScope,
    extents: &BTreeMap<i32, (Clock, (i64, i64), Option<(i64, i64)>)>,
    max_buckets: u32,
) -> ([i64; 2], i64, Vec<(String, String)>) {
    let widths = [Clock::Step, Clock::WallTime].map(|clock| {
        let asked = match clock {
            Clock::Step => &scope.step_range,
            Clock::WallTime => &scope.time_range_ms,
        };
        if let Some(r) = asked {
            return width_for(r.start, r.end - 1, max_buckets);
        }
        let mut lo = i64::MAX;
        let mut hi = i64::MIN;
        for (clk, ext, _) in extents.values() {
            if *clk == clock {
                lo = lo.min(ext.0);
                hi = hi.max(ext.1);
            }
        }
        if lo < hi { width_for(lo, hi - 1, max_buckets) } else { 1 }
    });
    let all_wall = !extents.is_empty() && extents.values().all(|(c, _, _)| *c == Clock::WallTime);
    let reported = widths[usize::from(all_wall)];
    let any_wall = extents.values().any(|(c, _, _)| *c == Clock::WallTime);
    let metadata = any_wall.then(|| ("time_width".to_owned(), widths[1].to_string())).into_iter().collect();
    (widths, reported, metadata)
}

fn delete_target(client: &ClickHouseClient, logical: &str) -> String {
    if client.config().is_distributed() { format!("{logical}_local") } else { logical.to_owned() }
}

fn delete_cluster(client: &ClickHouseClient) -> String {
    client
        .config()
        .cluster
        .as_deref()
        .filter(|_| client.config().is_distributed())
        .map_or(String::new(), |c| format!(" ON CLUSTER {c}"))
}

fn check_scalars(dict: &MetricDict, c: &ScalarColumns) -> Result<()> {
    if c.len() > frame::MAX_POINTS {
        return Err(Error::TooLarge(format!("a batch holds at most {} points", frame::MAX_POINTS)));
    }
    for i in 0..c.len() {
        let metric = c.metric[i];
        let def = dict
            .by_id
            .get(&MetricId(metric))
            .ok_or_else(|| Error::Invalid(format!("metric id {metric} is not interned")))?;
        if def.spec.kind != MetricKind::Scalar {
            return Err(Error::Invalid(format!("metric '{}' does not hold scalars", def.spec.name)));
        }
        if c.step[i] != NULL {
            check_step(c.step[i])?;
        }
        if c.source_step[i] != NULL {
            check_step(c.source_step[i])?;
        }
        if c.time_ms[i] != NULL && !(0..1 << 53).contains(&c.time_ms[i]) {
            return Err(Error::Invalid(format!("time_ms {} is out of range", c.time_ms[i])));
        }
        let at = if def.spec.clock == Clock::Step { c.step[i] } else { c.time_ms[i] };
        if at == NULL {
            let need = if def.spec.clock == Clock::Step { "a step" } else { "time_ms" };
            return Err(Error::Invalid(format!("metric id {metric} needs {need} on every point")));
        }
    }
    Ok(())
}

fn check_counts(dict: &MetricDict, graph: &RunGraph, c: &FixedCountsBatch) -> Result<()> {
    for s in &c.series {
        let def = dict
            .by_id
            .get(&MetricId(s.metric))
            .ok_or_else(|| Error::Invalid(format!("metric id {} is not interned", s.metric)))?;
        if def.spec.kind != MetricKind::FixedCounts || def.spec.clock != Clock::Step {
            return Err(Error::Invalid(format!("metric '{}' does not hold counts per step", def.spec.name)));
        }
        let n = s.steps.len();
        if s.width == 0 || s.counts.len() != n.saturating_mul(s.width as usize) || s.times_ms.len() != n {
            return Err(Error::invalid("a count series needs steps × width values"));
        }
        s.steps.iter().try_for_each(|step| check_step(*step))?;
        let expected = match graph.schemas.get(&s.schema_id).map(|s| &**s) {
            Some(SchemaOrPlacementSpec::Histogram { edges }) => edges.len() - 1,
            Some(SchemaOrPlacementSpec::Routing { experts }) => *experts as usize,
            _ => return Err(Error::Invalid(format!("schema {} is not registered on this run", s.schema_id))),
        };
        if expected != s.width as usize {
            return Err(Error::Invalid(format!("schema {} has {expected} slots, not {}", s.schema_id, s.width)));
        }
        if s.placement_id != 0 {
            match graph.schemas.get(&s.placement_id).map(|s| &**s) {
                Some(SchemaOrPlacementSpec::Placement { logical }) if logical.len() == expected => {}
                _ => return Err(Error::Invalid(format!("placement {} does not fit this schema", s.placement_id))),
            }
        }
    }
    Ok(())
}

#[async_trait]
impl MetricStoreV4 for ClickHouseMetricStore {
    async fn append(&self, b: BatchV4) -> Result<Receipt> {
        let st = self.shared.own(b.run).await?;
        let graph = self.shared.runs.graph(b.run).await?;
        if graph.deleted || graph.project != b.project {
            return Err(Error::NotFound(format!("run {} not found", b.run)));
        }
        match graph.attempt(b.attempt) {
            None => return Err(Error::NotFound(format!("attempt {} is not part of this run", b.attempt))),
            Some(a) if a.deleted => return Err(Error::NotFound(format!("attempt {} was deleted", b.attempt))),
            Some(_) => {}
        }
        if graph.writer(b.writer).is_none() {
            return Err(Error::NotFound(format!("writer {} is not registered on this run", b.writer)));
        }
        if b.seq < 0 {
            return Err(Error::invalid("seq cannot be negative"));
        }
        let dict = self.shared.runs.metrics(b.project).await?;
        let scalars = match &b.scalars {
            Some(batch) => ScalarView::new(batch)?.to_columns(),
            None => ScalarColumns::default(),
        };
        check_scalars(&dict, &scalars)?;
        let counts = b.fixed_counts.unwrap_or_default();
        check_counts(&dict, &graph, &counts)?;
        if scalars.is_empty() && counts.series.is_empty() {
            return Err(Error::invalid("the batch is empty"));
        }
        let key = Key { attempt: b.attempt.0, writer: b.writer.0, seq: b.seq };
        let digest = if b.frame.is_some() { b.digest } else { frame::encode(key, &scalars, &counts).1 };

        // Fast-path idempotency check before queueing.
        if let Some((snap, old_digest)) = st.check_receipt(b.attempt.0, b.writer.0, b.seq)? {
            if old_digest == digest {
                return Ok(Receipt { snapshot: snap, duplicate: true, watermarks: st.watermarks() });
            }
            return Err(Error::Conflict(format!("seq {} was already sent with different data", b.seq)));
        }

        let approx_bytes = scalars.len() * 64 + counts.series.iter().map(|s| s.counts.len() * 8 + 64).sum::<usize>();
        let (tx, rx) = oneshot::channel();
        self.tx
            .send(CommitJob::Append(Box::new(WriteJob {
                project: b.project,
                run: b.run,
                attempt: b.attempt,
                writer: b.writer,
                seq: b.seq,
                digest,
                scalars,
                counts,
                dict,
                approx_bytes: approx_bytes.max(128),
                reply: tx,
            })))
            .await
            .map_err(|_| Error::Unavailable("ClickHouse commit worker stopped".into()))?;
        rx.await.map_err(|_| Error::Unavailable("ClickHouse commit worker stopped".into()))?
    }

    async fn seal(&self, run: RunId) -> Result<usize> {
        let st = self.shared.own(run).await?;
        let covered = st.head;
        if covered <= 0 || covered <= st.rollup_rev {
            return Ok(0);
        }
        for &w in &ROLLUP_WIDTHS {
            let sql = format!(
                "INSERT INTO trk_rollups \
                 SELECT \
                    run_id, metric_id, attempt_id, writer_id, clock, \
                    toInt64({w}) AS width, \
                    intDiv(pos, {w}) * {w} AS bucket, \
                    toInt64({covered}) AS generation, \
                    minIf(w.1, w.2 = 0) AS min_val, \
                    maxIf(w.1, w.2 = 0) AS max_val, \
                    if(countIf(w.2 = 0) > 0, \
                       argMinIf(pos, tuple(-ifNull(w.1, 0.0), pos), w.2 = 0), \
                       toInt64(-1)) AS max_at, \
                    argMax(tuple(w.1, w.2), tuple(pos, w.3, w.4)).1 AS last_val, \
                    max(pos) AS last_at, \
                    argMax(w.3, tuple(pos, w.3, w.4)) AS last_seq, \
                    argMax(w.4, tuple(pos, w.3, w.4)) AS last_row_idx, \
                    count() AS count, \
                    countIf(w.2 != 0) AS nan_count, \
                    max(w.5) AS max_rev \
                 FROM ( \
                    SELECT \
                        run_id, metric_id, attempt_id, writer_id, clock, \
                        {POS_EXPR} AS pos, \
                        argMax(tuple(value, is_nan, seq, row_idx, revision), tuple(seq, row_idx)) AS w \
                    FROM trk_scalars \
                    WHERE run_id = {} AND revision <= {covered} \
                    GROUP BY run_id, metric_id, attempt_id, writer_id, clock, pos \
                 ) \
                 GROUP BY run_id, metric_id, attempt_id, writer_id, clock, bucket",
                run.0
            );
            self.shared.client.exec(&sql, true).await?;
        }
        // Clean up older rollup generations asynchronously.
        let target = delete_target(&self.shared.client, "trk_rollups");
        let cluster = delete_cluster(&self.shared.client);
        let _ = self
            .shared
            .client
            .exec(
                &format!("ALTER TABLE {target}{cluster} DELETE WHERE run_id = {} AND generation < {covered}", run.0),
                true,
            )
            .await;

        if let Some(entry) = self.shared.state.write().get_mut(&run) {
            entry.rollup_rev = entry.rollup_rev.max(covered);
        }
        self.shared.seals.fetch_add(1, Relaxed);
        Ok(ROLLUP_WIDTHS.len())
    }

    async fn compact(&self, _run: RunId, _min_parts: usize) -> Result<usize> {
        // ClickHouse MergeTree merges parts continuously in the background.
        Ok(0)
    }

    fn scan_arrow(&self, req: ColumnarScanRequest) -> BoxStream<'_, Result<RecordBatch>> {
        let shared = self.shared.clone();
        let fut = async move {
            let deadline = Instant::now() + req.deadline;
            let ctx = shared.resolve_ctx(&req.scope, Some(MetricKind::Scalar)).await?;
            let extents = if req.scope.since_snapshot.is_some() {
                Some(shared.metric_extents(&ctx, &req.scope, None).await?)
            } else {
                None
            };
            let mut rows: Vec<(i32, i32, i64, i64, i64, i64, i32, i64, i64, f64, Clock)> = vec![];
            for p in &ctx.pieces {
                if Instant::now() > deadline {
                    return Err(Error::Busy("the scan ran past its deadline".into()));
                }
                let Some(wh) = shared.piece_where(p, &req.scope, ctx.metric_ids.as_deref(), None) else {
                    continue;
                };
                let sql = format!(
                    "SELECT metric_id, writer_id, clock, pos, \
                            w.1 AS val, w.2 AS is_nan, w.3 AS step, w.4 AS time_ms, \
                            w.5 AS source_step, w.6 AS seq, w.7 AS revision \
                     FROM ( \
                        SELECT metric_id, writer_id, clock, {POS_EXPR} AS pos, \
                               argMax(tuple(value, is_nan, step, time_ms, source_step, seq, revision), \
                                      tuple(seq, row_idx)) AS w \
                        FROM trk_scalars WHERE {wh} \
                        GROUP BY metric_id, writer_id, clock, pos \
                     ) ORDER BY writer_id, metric_id, pos"
                );
                let batches = shared.client.query_arrow(&sql, &[]).await?;
                for b in batches {
                    if Instant::now() > deadline {
                        return Err(Error::Busy("the scan ran past its deadline".into()));
                    }
                    let m = b
                        .column_by_name("metric_id")
                        .and_then(|c| c.as_primitive_opt::<Int32Type>())
                        .ok_or_else(bad_col)?;
                    let w = b
                        .column_by_name("writer_id")
                        .and_then(|c| c.as_primitive_opt::<Int32Type>())
                        .ok_or_else(bad_col)?;
                    let clk = b
                        .column_by_name("clock")
                        .and_then(|c| c.as_primitive_opt::<UInt8Type>())
                        .ok_or_else(bad_col)?;
                    let pos =
                        b.column_by_name("pos").and_then(|c| c.as_primitive_opt::<Int64Type>()).ok_or_else(bad_col)?;
                    let val = b
                        .column_by_name("val")
                        .and_then(|c| c.as_primitive_opt::<Float64Type>())
                        .ok_or_else(bad_col)?;
                    let nan = b
                        .column_by_name("is_nan")
                        .and_then(|c| c.as_primitive_opt::<UInt8Type>())
                        .ok_or_else(bad_col)?;
                    let stp =
                        b.column_by_name("step").and_then(|c| c.as_primitive_opt::<Int64Type>()).ok_or_else(bad_col)?;
                    let tim = b
                        .column_by_name("time_ms")
                        .and_then(|c| c.as_primitive_opt::<Int64Type>())
                        .ok_or_else(bad_col)?;
                    let src = b
                        .column_by_name("source_step")
                        .and_then(|c| c.as_primitive_opt::<Int64Type>())
                        .ok_or_else(bad_col)?;
                    let seq =
                        b.column_by_name("seq").and_then(|c| c.as_primitive_opt::<Int64Type>()).ok_or_else(bad_col)?;
                    let rev = b
                        .column_by_name("revision")
                        .and_then(|c| c.as_primitive_opt::<Int64Type>())
                        .ok_or_else(bad_col)?;

                    for i in 0..b.num_rows() {
                        let mid = m.value(i);
                        let at = pos.value(i);
                        if let Some(exts) = &extents {
                            let keep = exts.get(&mid).and_then(|e| e.2).is_some_and(|(clo, chi)| at >= clo && at < chi);
                            if !keep {
                                continue;
                            }
                        }
                        let raw_w = w.value(i);
                        let canon_w = p.raw_to_canon.get(&raw_w).copied().unwrap_or(raw_w);
                        let c = if clk.value(i) == 0 { Clock::Step } else { Clock::WallTime };
                        let v = if nan.value(i) != 0 || !val.is_valid(i) { f64::NAN } else { val.value(i) };
                        rows.push((
                            canon_w,
                            mid,
                            at,
                            if stp.is_valid(i) { stp.value(i) } else { NULL },
                            if tim.is_valid(i) { tim.value(i) } else { NULL },
                            if src.is_valid(i) { src.value(i) } else { NULL },
                            p.piece.attempt.0,
                            seq.value(i),
                            rev.value(i),
                            v,
                            c,
                        ));
                        if rows.len().saturating_mul(65) > req.memory_budget_bytes {
                            return Err(Error::TooLarge(format!(
                                "the scan covers {} rows; narrow the range or the metrics",
                                rows.len()
                            )));
                        }
                    }
                }
            }
            if req.ordered {
                rows.sort_by_key(|r| (r.0, r.1, r.2, r.6));
            }
            let mut scan = Scan::default();
            for (writer, metric, _, step, time_ms, source_step, attempt, seq, rev, value, _) in rows {
                scan.writer.push(writer);
                scan.metric.push(metric);
                scan.step.push(step);
                scan.time_ms.push(time_ms);
                scan.source_step.push(source_step);
                scan.attempt.push(attempt);
                scan.seq.push(seq);
                scan.revision.push(rev);
                scan.value.push(value);
            }
            let full = scan.into_batch()?;
            let names: Vec<&'static str> = req.projection.iter().map(|c| c.name()).collect();
            let indices: Vec<usize> = names.iter().filter_map(|n| full.schema().index_of(n).ok()).collect();
            Ok(full.project(&indices)?)
        };
        futures::stream::once(fut).boxed()
    }

    async fn scan_path(&self, _scope: &QueryScope) -> Result<ReadPath> {
        Ok(ReadPath::ClickHouse)
    }

    async fn bands(&self, scope: &QueryScope, max_buckets: u32) -> Result<Answer> {
        let ctx = self.shared.resolve_ctx(scope, Some(MetricKind::Scalar)).await?;
        let extents = self.shared.metric_extents(&ctx, scope, None).await?;
        let (widths, width, metadata) = compute_widths(scope, &extents, max_buckets);
        let split = scope.view == ViewMode::AllAttempts;

        let mut by_clock: [Vec<i32>; 2] = [vec![], vec![]];
        let mut windows: HashMap<i32, Range<i64>> = HashMap::new();
        for (&mid, &(clk, _, ch)) in &extents {
            by_clock[clk as usize].push(mid);
            if scope.since_snapshot.is_some() {
                if let Some((a, b)) = ch {
                    windows.insert(mid, a..b);
                } else {
                    windows.insert(mid, 0..0);
                }
            }
        }
        let win_ref = scope.since_snapshot.is_some().then_some(&windows);
        let mut all_cells = BTreeMap::new();
        for clk in [Clock::Step, Clock::WallTime] {
            let ms = &by_clock[clk as usize];
            if !ms.is_empty() {
                let c = self.shared.bucketed_cells(&ctx, scope, clk, ms, widths[clk as usize], win_ref).await?;
                all_cells.extend(c);
            }
        }

        let mut out = Bands { attempt: split.then(Vec::new), ..Bands::default() };
        if split {
            // Group by (metric, piece_idx) so each attempt stays separate.
            let mut grouped: BTreeMap<(i32, usize), BTreeMap<i32, BTreeMap<i64, Cell>>> = BTreeMap::new();
            for ((p_idx, mid, writer, bucket), cell) in all_cells {
                grouped
                    .entry((mid, p_idx))
                    .or_default()
                    .entry(writer)
                    .or_default()
                    .entry(bucket)
                    .and_modify(|c| c.merge(&cell))
                    .or_insert(cell);
            }
            for ((mid, p_idx), by_writer) in grouped {
                let attempt = ctx.pieces[p_idx].piece.attempt.0;
                for (bucket, c, median, max_writer) in compute_bands_by_writer(&by_writer) {
                    out.metric.push(mid);
                    out.bucket.push(bucket);
                    out.min.push(c.min);
                    out.max.push(c.max);
                    out.median.push(median);
                    out.count.push(c.count);
                    out.nan_count.push(c.nan);
                    out.max_step.push(c.max_at);
                    out.max_writer.push(max_writer);
                    if let Some(a) = &mut out.attempt {
                        a.push(attempt);
                    }
                }
            }
        } else {
            let mut grouped: BTreeMap<i32, BTreeMap<i32, BTreeMap<i64, Cell>>> = BTreeMap::new();
            for ((_, mid, writer, bucket), cell) in all_cells {
                grouped
                    .entry(mid)
                    .or_default()
                    .entry(writer)
                    .or_default()
                    .entry(bucket)
                    .and_modify(|c| c.merge(&cell))
                    .or_insert(cell);
            }
            for (mid, by_writer) in grouped {
                for (bucket, c, median, max_writer) in compute_bands_by_writer(&by_writer) {
                    out.metric.push(mid);
                    out.bucket.push(bucket);
                    out.min.push(c.min);
                    out.max.push(c.max);
                    out.median.push(median);
                    out.count.push(c.count);
                    out.nan_count.push(c.nan);
                    out.max_step.push(c.max_at);
                    out.max_writer.push(max_writer);
                }
            }
        }
        Ok(Answer { batch: out.into_batch(scope.precision)?, path: ReadPath::ClickHouse, width, metadata })
    }

    async fn chart(&self, scope: &QueryScope, max_buckets: u32) -> Result<Answer> {
        let ctx = self.shared.resolve_ctx(scope, Some(MetricKind::Scalar)).await?;
        let extents = self.shared.metric_extents(&ctx, scope, None).await?;
        let (widths, width, metadata) = compute_widths(scope, &extents, max_buckets);
        let split = scope.view == ViewMode::AllAttempts;

        let mut by_clock: [Vec<i32>; 2] = [vec![], vec![]];
        let mut windows: HashMap<i32, Range<i64>> = HashMap::new();
        for (&mid, &(clk, _, ch)) in &extents {
            by_clock[clk as usize].push(mid);
            if scope.since_snapshot.is_some() {
                if let Some((a, b)) = ch {
                    windows.insert(mid, a..b);
                } else {
                    windows.insert(mid, 0..0);
                }
            }
        }
        let win_ref = scope.since_snapshot.is_some().then_some(&windows);
        let mut all_cells = BTreeMap::new();
        for clk in [Clock::Step, Clock::WallTime] {
            let ms = &by_clock[clk as usize];
            if !ms.is_empty() {
                let c = self.shared.bucketed_cells(&ctx, scope, clk, ms, widths[clk as usize], win_ref).await?;
                all_cells.extend(c);
            }
        }

        let mut out = Chart { attempt: split.then(Vec::new), ..Chart::default() };
        if split {
            // Order: (writer, metric, piece_idx, bucket)
            let mut ordered: BTreeMap<(i32, i32, usize, i64), Cell> = BTreeMap::new();
            for ((p_idx, mid, writer, bucket), cell) in all_cells {
                ordered.entry((writer, mid, p_idx, bucket)).and_modify(|c| c.merge(&cell)).or_insert(cell);
            }
            for ((writer, mid, p_idx, bucket), cell) in ordered {
                out.metric.push(mid);
                out.bucket.push(bucket);
                out.min.push(cell.min);
                out.max.push(cell.max);
                out.last.push(cell.last);
                out.last_step.push(cell.last_at);
                out.count.push(cell.count);
                out.nan_count.push(cell.nan);
                out.writer.push(writer);
                if let Some(a) = &mut out.attempt {
                    a.push(ctx.pieces[p_idx].piece.attempt.0);
                }
            }
        } else {
            // Order: (writer, metric, bucket)
            let mut ordered: BTreeMap<(i32, i32, i64), Cell> = BTreeMap::new();
            for ((_, mid, writer, bucket), cell) in all_cells {
                ordered.entry((writer, mid, bucket)).and_modify(|c| c.merge(&cell)).or_insert(cell);
            }
            for ((writer, mid, bucket), cell) in ordered {
                out.metric.push(mid);
                out.bucket.push(bucket);
                out.min.push(cell.min);
                out.max.push(cell.max);
                out.last.push(cell.last);
                out.last_step.push(cell.last_at);
                out.count.push(cell.count);
                out.nan_count.push(cell.nan);
                out.writer.push(writer);
            }
        }
        Ok(Answer { batch: out.into_batch(scope.precision)?, path: ReadPath::ClickHouse, width, metadata })
    }

    async fn heatmap(&self, scope: &QueryScope, layers: &[Layer], max_buckets: u32) -> Result<Answer> {
        let mut layers = layers.to_vec();
        layers.sort_unstable_by_key(|l| (l.layer, l.metric));
        let ctx = self.shared.resolve_ctx(scope, Some(MetricKind::Scalar)).await?;
        let layer_mids: Vec<i32> = layers.iter().map(|l| l.metric.0).collect();
        let extents = self.shared.metric_extents(&ctx, scope, Some(&layer_mids)).await?;
        let (widths, width, _) = compute_widths(scope, &extents, max_buckets);
        let split = scope.view == ViewMode::AllAttempts;

        let mut by_clock: [Vec<i32>; 2] = [vec![], vec![]];
        let mut windows: HashMap<i32, Range<i64>> = HashMap::new();
        for (&mid, &(clk, _, ch)) in &extents {
            by_clock[clk as usize].push(mid);
            if scope.since_snapshot.is_some() {
                if let Some((a, b)) = ch {
                    windows.insert(mid, a..b);
                } else {
                    windows.insert(mid, 0..0);
                }
            }
        }
        let win_ref = scope.since_snapshot.is_some().then_some(&windows);
        let mut all_cells = BTreeMap::new();
        for clk in [Clock::Step, Clock::WallTime] {
            let ms = &by_clock[clk as usize];
            if !ms.is_empty() {
                let c = self.shared.bucketed_cells(&ctx, scope, clk, ms, widths[clk as usize], win_ref).await?;
                all_cells.extend(c);
            }
        }

        let mut h = Heatmap::default();
        let mut missing = vec![];
        for l in &layers {
            let mid = l.metric.0;
            let bands = if split {
                let mut by_contrib: BTreeMap<(i32, usize), BTreeMap<i64, Cell>> = BTreeMap::new();
                for (&(p_idx, m, writer, bucket), cell) in &all_cells {
                    if m == mid {
                        by_contrib
                            .entry((writer, p_idx))
                            .or_default()
                            .entry(bucket)
                            .and_modify(|c| c.merge(cell))
                            .or_insert(*cell);
                    }
                }
                compute_bands(&by_contrib, |(w, _)| *w)
            } else {
                let mut by_writer: BTreeMap<i32, BTreeMap<i64, Cell>> = BTreeMap::new();
                for (&(_, m, writer, bucket), cell) in &all_cells {
                    if m == mid {
                        by_writer
                            .entry(writer)
                            .or_default()
                            .entry(bucket)
                            .and_modify(|c| c.merge(cell))
                            .or_insert(*cell);
                    }
                }
                compute_bands_by_writer(&by_writer)
            };
            if bands.is_empty() {
                missing.push(l.layer);
                continue;
            }
            for (bucket, c, median, _) in bands {
                h.layer.push(l.layer);
                h.bucket.push(bucket);
                h.min.push(c.min);
                h.max.push(c.max);
                h.median.push(median);
                h.count.push(c.count);
                h.nan_count.push(c.nan);
            }
        }
        let metadata = vec![("missing_layers".to_owned(), serde_json::to_string(&missing).unwrap_or_default())];
        Ok(Answer { batch: h.into_batch()?, path: ReadPath::ClickHouse, width, metadata })
    }

    async fn summary(&self, scope: &QueryScope) -> Result<Answer> {
        let ctx = self.shared.resolve_ctx(scope, Some(MetricKind::Scalar)).await?;
        let extents = self.shared.metric_extents(&ctx, scope, None).await?;
        let mut by_clock: [Vec<i32>; 2] = [vec![], vec![]];
        for (&mid, &(clk, _, ch)) in &extents {
            if scope.since_snapshot.is_some() && ch.is_none() {
                continue;
            }
            by_clock[clk as usize].push(mid);
        }
        let mut merged: BTreeMap<(i32, i32), Cell> = BTreeMap::new();
        for clk in [Clock::Step, Clock::WallTime] {
            let ms = &by_clock[clk as usize];
            if !ms.is_empty() {
                let cells = self.shared.bucketed_cells(&ctx, scope, clk, ms, WHOLE, None).await?;
                for ((_, mid, writer, _), cell) in cells {
                    merged.entry((writer, mid)).and_modify(|c| c.merge(&cell)).or_insert(cell);
                }
            }
        }
        let mut out = SummaryRows::default();
        for ((writer, mid), c) in merged {
            out.writer.push(writer);
            out.metric.push(mid);
            out.minimum.push(c.min);
            out.maximum.push(c.max);
            out.last.push(c.last);
            out.samples.push(c.count);
            out.nan_count.push(c.nan);
        }
        Ok(Answer { batch: out.into_batch()?, path: ReadPath::ClickHouse, width: 1, metadata: vec![] })
    }

    async fn find(&self, scope: &QueryScope, test: Test, limit: usize) -> Result<Answer> {
        let ctx = self.shared.resolve_ctx(scope, Some(MetricKind::Scalar)).await?;
        let extents = self.shared.metric_extents(&ctx, scope, None).await?;
        let mut metrics: Vec<i32> = extents.keys().copied().collect();
        metrics.sort_unstable();

        // For spike/anomaly under AllAttempts, lineage baseline is separate (matching Engine::find).
        let need_lineage = matches!(test, Test::Spike(_) | Test::Anomaly(_))
            && scope.view == ViewMode::AllAttempts
            && !scope.lineage.is_empty();
        let lin_scope = need_lineage.then(|| QueryScope {
            view: ViewMode::Lineage,
            pieces: scope.lineage.clone(),
            since_snapshot: None,
            ..scope.clone()
        });
        let lin_ctx = match &lin_scope {
            Some(ls) => Some(self.shared.resolve_ctx(ls, Some(MetricKind::Scalar)).await?),
            None => None,
        };

        let mut out = Find::default();
        for mid in metrics {
            if out.metric.len() >= limit {
                break;
            }
            let remain = limit - out.metric.len();
            let window = match (scope.since_snapshot, extents.get(&mid).and_then(|e| e.2)) {
                (None, _) => Some((0, WHOLE)),
                (Some(_), Some((a, b))) => Some((a, b)),
                (Some(_), None) => None,
            };
            let Some((wlo, whi)) = window else { continue };
            let clock = ctx.dict.by_id.get(&MetricId(mid)).map_or(Clock::Step, |d| d.spec.clock);

            let mut hits: Vec<(i64, i32, i32, f64)> = vec![];
            match test {
                Test::Nan | Test::Above { .. } | Test::Below { .. } => {
                    let pred = match test {
                        Test::Nan => "w.2 != 0".to_owned(),
                        Test::Above { value } => format!("w.2 = 0 AND w.1 > {value:?}"),
                        Test::Below { value } => format!("w.2 = 0 AND w.1 < {value:?}"),
                        _ => unreachable!(),
                    };
                    for p in &ctx.pieces {
                        let Some(mut wh) = self.shared.piece_where(p, scope, Some(&[mid]), Some(clock)) else {
                            continue;
                        };
                        if wlo > 0 {
                            wh.push_str(&format!(" AND {POS_EXPR} >= {wlo}"));
                        }
                        if whi < WHOLE {
                            wh.push_str(&format!(" AND {POS_EXPR} < {whi}"));
                        }
                        let canon_w_expr = canonical_writer_sql(&p.raw_to_canon);
                        let sql = format!(
                            "SELECT writer_id, pos, w.1 AS val, w.2 AS is_nan FROM ( \
                                SELECT writer_id, {POS_EXPR} AS pos, \
                                       argMax(tuple(value, is_nan), tuple(seq, row_idx)) AS w \
                                FROM trk_scalars WHERE {wh} \
                                GROUP BY writer_id, pos \
                             ) WHERE {pred} \
                             ORDER BY pos ASC, {canon_w_expr} ASC LIMIT {remain}"
                        );
                        collect_find_hits(&self.shared.client, &sql, p, &mut hits).await?;
                    }
                }
                Test::Spike(s) | Test::Anomaly(s) => {
                    let include_nan = matches!(test, Test::Anomaly(_));
                    let over = match (&lin_ctx, &lin_scope) {
                        (Some(lc), Some(ls)) => self.shared.spike_bars_for(lc, ls, mid, s).await?,
                        _ => self.shared.spike_bars_for(&ctx, scope, mid, s).await?,
                    };
                    for p in &ctx.pieces {
                        let Some(mut wh) = self.shared.piece_where(p, scope, Some(&[mid]), Some(clock)) else {
                            continue;
                        };
                        if wlo > 0 {
                            wh.push_str(&format!(" AND {POS_EXPR} >= {wlo}"));
                        }
                        if whi < WHOLE {
                            wh.push_str(&format!(" AND {POS_EXPR} < {whi}"));
                        }
                        let (kept_range, aside) = if let Some(ls) = &lin_scope {
                            let kept = ls
                                .pieces
                                .iter()
                                .find(|k| k.attempt == p.piece.attempt)
                                .and_then(|k| k.step_range.clone())
                                .unwrap_or(0..0);
                            let piece_scope = QueryScope {
                                view: ViewMode::Execution(p.piece.attempt),
                                pieces: vec![p.piece.clone()],
                                since_snapshot: None,
                                ..scope.clone()
                            };
                            let piece_ctx = self.shared.resolve_ctx(&piece_scope, Some(MetricKind::Scalar)).await?;
                            let aside = self.shared.spike_bars_for(&piece_ctx, &piece_scope, mid, s).await?;
                            (kept, aside)
                        } else {
                            (0..WHOLE, vec![])
                        };

                        let mut or_parts: Vec<String> = vec![];
                        if include_nan {
                            or_parts.push("w.2 != 0".into());
                        }
                        for &(b, thr) in &over {
                            let lo = b.max(kept_range.start);
                            let hi = (b + SPIKE_WIDTH).min(kept_range.end);
                            if lo < hi {
                                or_parts.push(format!("(w.2 = 0 AND pos >= {lo} AND pos < {hi} AND w.1 > {thr:?})"));
                            }
                        }
                        for &(b, thr) in &aside {
                            // Outside kept_range.
                            let parts = [
                                (b, (b + SPIKE_WIDTH).min(kept_range.start)),
                                (b.max(kept_range.end), b + SPIKE_WIDTH),
                            ];
                            for (lo, hi) in parts {
                                if lo < hi {
                                    or_parts
                                        .push(format!("(w.2 = 0 AND pos >= {lo} AND pos < {hi} AND w.1 > {thr:?})"));
                                }
                            }
                        }
                        if or_parts.is_empty() {
                            continue;
                        }
                        let pred = or_parts.join(" OR ");
                        let canon_w_expr = canonical_writer_sql(&p.raw_to_canon);
                        let sql = format!(
                            "SELECT writer_id, pos, w.1 AS val, w.2 AS is_nan FROM ( \
                                SELECT writer_id, {POS_EXPR} AS pos, \
                                       argMax(tuple(value, is_nan), tuple(seq, row_idx)) AS w \
                                FROM trk_scalars WHERE {wh} \
                                GROUP BY writer_id, pos \
                             ) WHERE {pred} \
                             ORDER BY pos ASC, {canon_w_expr} ASC LIMIT {remain}"
                        );
                        collect_find_hits(&self.shared.client, &sql, p, &mut hits).await?;
                    }
                }
            }
            hits.sort_unstable_by_key(|h| (h.0, h.1, h.2));
            for (step, writer, attempt, value) in hits.into_iter().take(remain) {
                out.metric.push(mid);
                out.step.push(step);
                out.writer.push(writer);
                out.attempt.push(attempt);
                out.value.push(value);
            }
        }
        Ok(Answer { batch: out.into_batch()?, path: ReadPath::ClickHouse, width: 1, metadata: vec![] })
    }

    async fn routing_sum(&self, scope: &QueryScope, layers: &[Layer]) -> Result<Answer> {
        let mut layers = layers.to_vec();
        layers.sort_unstable_by_key(|l| (l.layer, l.metric));
        let ctx = self.shared.resolve_ctx(scope, Some(MetricKind::FixedCounts)).await?;
        let layer_mids: Vec<i32> = layers.iter().map(|l| l.metric.0).collect();

        // Push deduplication + sumForEach(counts) + min(step) into ClickHouse SQL!
        // Key: (metric_id, piece_idx, placement_id) -> (physical_sum, first_step)
        let mut sums: HashMap<(i32, usize, u32), (Vec<u64>, i64)> = HashMap::new();
        // Distinct observed steps per metric across all pieces & writers.
        let mut step_clauses: Vec<String> = vec![];

        if !layer_mids.is_empty() {
            let m_list = sql_i32_list(&layer_mids);
            for (p_idx, p) in ctx.pieces.iter().enumerate() {
                let clip = clip_of(&p.piece, scope, Clock::Step);
                if clip.start >= clip.end {
                    continue;
                }
                let writer_cond = match &p.raw_filter {
                    Some(ws) if ws.is_empty() => continue,
                    Some(ws) => format!(" AND writer_id IN ({})", sql_i32_list(ws)),
                    None => String::new(),
                };
                let mut cond = format!(
                    "run_id = {} AND attempt_id = {} AND revision <= {} AND metric_id IN ({m_list}){writer_cond}",
                    p.piece.run.0, p.piece.attempt.0, p.piece.snapshot
                );
                if clip.start > 0 {
                    cond.push_str(&format!(" AND step >= {}", clip.start));
                }
                if clip.end < WHOLE {
                    cond.push_str(&format!(" AND step < {}", clip.end));
                }
                step_clauses.push(format!("({cond})"));
                let sql = format!(
                    "SELECT metric_id, w.1 AS placement_id, min(step) AS first_step, sumForEach(w.2) AS total \
                     FROM ( \
                        SELECT metric_id, writer_id, step, \
                               argMax(tuple(placement_id, counts), tuple(seq, row_idx)) AS w \
                        FROM trk_fixed_counts WHERE {cond} \
                        GROUP BY metric_id, writer_id, step \
                     ) GROUP BY metric_id, placement_id"
                );
                for b in self.shared.client.query_arrow(&sql, &[]).await? {
                    let m = b
                        .column_by_name("metric_id")
                        .and_then(|c| c.as_primitive_opt::<Int32Type>())
                        .ok_or_else(bad_col)?;
                    let plc = b
                        .column_by_name("placement_id")
                        .and_then(|c| c.as_primitive_opt::<UInt32Type>())
                        .ok_or_else(bad_col)?;
                    let fs = b
                        .column_by_name("first_step")
                        .and_then(|c| c.as_primitive_opt::<Int64Type>())
                        .ok_or_else(bad_col)?;
                    let tot = b.column_by_name("total").and_then(|c| c.as_list_opt::<i32>()).ok_or_else(bad_col)?;
                    for i in 0..b.num_rows() {
                        let vals: Vec<u64> =
                            tot.value(i).as_primitive_opt::<UInt64Type>().ok_or_else(bad_col)?.values().to_vec();
                        sums.insert((m.value(i), p_idx, plc.value(i)), (vals, fs.value(i)));
                    }
                }
            }
        }

        // Exact distinct observed steps per metric across all pieces in one lightweight query.
        let mut observed_by_metric: HashMap<i32, i64> = HashMap::new();
        if !step_clauses.is_empty() {
            let obs_sql = format!(
                "SELECT metric_id, uniqExact(step) AS n FROM trk_fixed_counts WHERE {} GROUP BY metric_id",
                step_clauses.join(" OR ")
            );
            for b in self.shared.client.query_arrow(&obs_sql, &[]).await? {
                let m = b
                    .column_by_name("metric_id")
                    .and_then(|c| c.as_primitive_opt::<Int32Type>())
                    .ok_or_else(bad_col)?;
                let n = b.column_by_name("n").and_then(|c| c.as_primitive_opt::<UInt64Type>()).ok_or_else(bad_col)?;
                for i in 0..b.num_rows() {
                    observed_by_metric.insert(m.value(i), n.value(i) as i64);
                }
            }
        }

        let mut out = RoutingSum::default();
        let mut missing = vec![];
        let mut epochs: Vec<(i64, u32)> = vec![];
        let mut spans: Vec<(i64, i64, u32)> = vec![];
        for l in &layers {
            let steps = observed_by_metric.get(&l.metric.0).copied().unwrap_or(0);
            if steps == 0 {
                missing.push(l.layer);
                continue;
            }
            let mut total: Vec<u64> = vec![];
            for (&(mid, p_idx, placement), (physical, first_step)) in &sums {
                if mid != l.metric.0 {
                    continue;
                }
                let graph = &ctx.pieces[p_idx].graph;
                epochs.push((graph.run.0, placement));
                spans.push((*first_step, graph.run.0, placement));
                total.resize(total.len().max(physical.len()), 0);
                if placement == 0 {
                    total.iter_mut().zip(physical).for_each(|(t, v)| *t = t.wrapping_add(*v));
                    continue;
                }
                let Some(SchemaOrPlacementSpec::Placement { logical }) = graph.schemas.get(&placement).map(|s| &**s)
                else {
                    return Err(Error::Corrupt(format!("placement {placement} is missing from the catalog")));
                };
                if logical.len() != physical.len() {
                    return Err(Error::Corrupt(format!("placement {placement} has the wrong size")));
                }
                for (slot, v) in logical.iter().zip(physical) {
                    let t = &mut total[*slot as usize];
                    *t = t.wrapping_add(*v);
                }
            }
            for (expert, count) in total.into_iter().enumerate() {
                out.layer.push(l.layer);
                out.expert.push(expert as i32);
                out.count.push(count);
                out.observed_steps.push(steps);
            }
        }
        epochs.sort_unstable();
        epochs.dedup();
        spans.sort_unstable();
        spans.dedup_by_key(|s| (s.1, s.2));
        let text = |v: serde_json::Value| v.to_string();
        let metadata = vec![
            ("missing_layers".to_owned(), text(serde_json::json!(missing))),
            ("placement_epochs".to_owned(), text(serde_json::json!(epochs))),
            ("placement_spans".to_owned(), text(serde_json::json!(spans))),
        ];
        Ok(Answer { batch: out.into_batch()?, path: ReadPath::ClickHouse, width: 1, metadata })
    }

    async fn contents(&self, scope: &QueryScope) -> Result<Vec<MetricInfo>> {
        let ctx = self.shared.resolve_ctx(scope, None).await?;
        #[derive(Default)]
        struct Acc {
            writers: FxHashSet<i32>,
            samples: i64,
            nan: i64,
            first: Option<i64>,
            last: Option<i64>,
        }
        let mut by_metric: FxHashMap<i32, Acc> = FxHashMap::default();
        for p in &ctx.pieces {
            // Note: contents() matches Engine::contents(): whole attempt rows up to snapshot.
            let cond = format!(
                "run_id = {} AND attempt_id = {} AND revision <= {}",
                p.piece.run.0, p.piece.attempt.0, p.piece.snapshot
            );
            let sc_sql = format!(
                "SELECT metric_id, writer_id, count() AS cnt, countIf(is_nan != 0) AS nan_cnt, \
                        min(pos) AS lo, max(pos) AS hi \
                 FROM ( \
                    SELECT metric_id, writer_id, {POS_EXPR} AS pos, \
                           argMax(is_nan, tuple(seq, row_idx)) AS is_nan \
                    FROM trk_scalars WHERE {cond} \
                    GROUP BY metric_id, writer_id, clock, pos \
                 ) GROUP BY metric_id, writer_id"
            );
            let fc_sql = format!(
                "SELECT metric_id, writer_id, count() AS cnt, min(step) AS lo, max(step) AS hi \
                 FROM ( \
                    SELECT metric_id, writer_id, step \
                    FROM trk_fixed_counts WHERE {cond} \
                    GROUP BY metric_id, writer_id, step \
                 ) GROUP BY metric_id, writer_id"
            );
            let (sc_b, fc_b) = tokio::try_join!(
                self.shared.client.query_arrow(&sc_sql, &[]),
                self.shared.client.query_arrow(&fc_sql, &[])
            )?;
            for b in sc_b {
                let m = b
                    .column_by_name("metric_id")
                    .and_then(|c| c.as_primitive_opt::<Int32Type>())
                    .ok_or_else(bad_col)?;
                let w = b
                    .column_by_name("writer_id")
                    .and_then(|c| c.as_primitive_opt::<Int32Type>())
                    .ok_or_else(bad_col)?;
                let cnt =
                    b.column_by_name("cnt").and_then(|c| c.as_primitive_opt::<UInt64Type>()).ok_or_else(bad_col)?;
                let nan =
                    b.column_by_name("nan_cnt").and_then(|c| c.as_primitive_opt::<UInt64Type>()).ok_or_else(bad_col)?;
                let lo = b.column_by_name("lo").and_then(|c| c.as_primitive_opt::<Int64Type>()).ok_or_else(bad_col)?;
                let hi = b.column_by_name("hi").and_then(|c| c.as_primitive_opt::<Int64Type>()).ok_or_else(bad_col)?;
                for i in 0..b.num_rows() {
                    let a = by_metric.entry(m.value(i)).or_default();
                    let canon = p.raw_to_canon.get(&w.value(i)).copied().unwrap_or(w.value(i));
                    a.writers.insert(canon);
                    a.samples += cnt.value(i) as i64;
                    a.nan += nan.value(i) as i64;
                    a.first = Some(a.first.map_or(lo.value(i), |f| f.min(lo.value(i))));
                    a.last = Some(a.last.map_or(hi.value(i), |l| l.max(hi.value(i))));
                }
            }
            for b in fc_b {
                let m = b
                    .column_by_name("metric_id")
                    .and_then(|c| c.as_primitive_opt::<Int32Type>())
                    .ok_or_else(bad_col)?;
                let w = b
                    .column_by_name("writer_id")
                    .and_then(|c| c.as_primitive_opt::<Int32Type>())
                    .ok_or_else(bad_col)?;
                let cnt =
                    b.column_by_name("cnt").and_then(|c| c.as_primitive_opt::<UInt64Type>()).ok_or_else(bad_col)?;
                let lo = b.column_by_name("lo").and_then(|c| c.as_primitive_opt::<Int64Type>()).ok_or_else(bad_col)?;
                let hi = b.column_by_name("hi").and_then(|c| c.as_primitive_opt::<Int64Type>()).ok_or_else(bad_col)?;
                for i in 0..b.num_rows() {
                    let a = by_metric.entry(m.value(i)).or_default();
                    let canon = p.raw_to_canon.get(&w.value(i)).copied().unwrap_or(w.value(i));
                    a.writers.insert(canon);
                    a.samples += cnt.value(i) as i64;
                    a.first = Some(a.first.map_or(lo.value(i), |f| f.min(lo.value(i))));
                    a.last = Some(a.last.map_or(hi.value(i), |l| l.max(hi.value(i))));
                }
            }
        }
        let mut out: Vec<MetricInfo> = by_metric
            .into_iter()
            .filter_map(|(id, a)| {
                let def = ctx.dict.by_id.get(&MetricId(id))?;
                Some(MetricInfo {
                    id: def.id,
                    name: def.spec.name.clone(),
                    kind: def.spec.kind,
                    clock: def.spec.clock,
                    unit: def.spec.unit.clone(),
                    writers: a.writers.len() as u32,
                    samples: a.samples,
                    nan_count: a.nan,
                    first: a.first.unwrap_or(0),
                    last: a.last.unwrap_or(0),
                })
            })
            .collect();
        out.sort_unstable_by(|a, b| a.name.cmp(&b.name));
        Ok(out)
    }

    async fn scan_fixed_counts(&self, scope: &QueryScope) -> Result<Vec<(WriterId, FixedCountsSeries)>> {
        let ctx = self.shared.resolve_ctx(scope, None).await?;
        let fc_mids: Option<Vec<i32>> = ctx.metric_ids.as_ref().map(|ms| {
            ms.iter()
                .copied()
                .filter(|m| ctx.dict.by_id.get(&MetricId(*m)).is_some_and(|d| d.spec.kind == MetricKind::FixedCounts))
                .collect()
        });
        let mut out = vec![];
        for p in &ctx.pieces {
            let clip = clip_of(&p.piece, scope, Clock::Step);
            if clip.start >= clip.end {
                continue;
            }
            let mut conds = vec![
                format!("run_id = {}", p.piece.run.0),
                format!("attempt_id = {}", p.piece.attempt.0),
                format!("revision <= {}", p.piece.snapshot),
            ];
            if let Some(ms) = &fc_mids {
                if ms.is_empty() {
                    continue;
                }
                conds.push(format!("metric_id IN ({})", sql_i32_list(ms)));
            }
            if let Some(ws) = &p.raw_filter {
                if ws.is_empty() {
                    continue;
                }
                conds.push(format!("writer_id IN ({})", sql_i32_list(ws)));
            }
            if clip.start > 0 {
                conds.push(format!("step >= {}", clip.start));
            }
            if clip.end < WHOLE {
                conds.push(format!("step < {}", clip.end));
            }
            let sql = format!(
                "SELECT metric_id, writer_id, step, \
                        w.1 AS time_ms, w.2 AS schema_id, w.3 AS placement_id, w.4 AS width, w.5 AS counts \
                 FROM ( \
                    SELECT metric_id, writer_id, step, \
                           argMax(tuple(time_ms, schema_id, placement_id, width, counts), tuple(seq, row_idx)) AS w \
                    FROM trk_fixed_counts WHERE {} \
                    GROUP BY metric_id, writer_id, step \
                 ) ORDER BY writer_id, metric_id, schema_id, placement_id, width, step",
                conds.join(" AND ")
            );
            type GroupKey = (i32, i32, u32, u32, u32);
            let mut grouped: BTreeMap<GroupKey, (Vec<i64>, Vec<i64>, Vec<u64>)> = BTreeMap::new();
            for b in self.shared.client.query_arrow(&sql, &[]).await? {
                let m = b
                    .column_by_name("metric_id")
                    .and_then(|c| c.as_primitive_opt::<Int32Type>())
                    .ok_or_else(bad_col)?;
                let w = b
                    .column_by_name("writer_id")
                    .and_then(|c| c.as_primitive_opt::<Int32Type>())
                    .ok_or_else(bad_col)?;
                let stp =
                    b.column_by_name("step").and_then(|c| c.as_primitive_opt::<Int64Type>()).ok_or_else(bad_col)?;
                let tim =
                    b.column_by_name("time_ms").and_then(|c| c.as_primitive_opt::<Int64Type>()).ok_or_else(bad_col)?;
                let sch = b
                    .column_by_name("schema_id")
                    .and_then(|c| c.as_primitive_opt::<UInt32Type>())
                    .ok_or_else(bad_col)?;
                let plc = b
                    .column_by_name("placement_id")
                    .and_then(|c| c.as_primitive_opt::<UInt32Type>())
                    .ok_or_else(bad_col)?;
                let wid =
                    b.column_by_name("width").and_then(|c| c.as_primitive_opt::<UInt32Type>()).ok_or_else(bad_col)?;
                let cnts = b.column_by_name("counts").and_then(|c| c.as_list_opt::<i32>()).ok_or_else(bad_col)?;
                for i in 0..b.num_rows() {
                    let canon_w = p.raw_to_canon.get(&w.value(i)).copied().unwrap_or(w.value(i));
                    let entry =
                        grouped.entry((canon_w, m.value(i), sch.value(i), plc.value(i), wid.value(i))).or_default();
                    entry.0.push(stp.value(i));
                    entry.1.push(if tim.is_valid(i) { tim.value(i) } else { NULL });
                    let arr = cnts.value(i);
                    let vals = arr.as_primitive_opt::<UInt64Type>().ok_or_else(bad_col)?;
                    entry.2.extend_from_slice(vals.values());
                }
            }
            for ((writer, metric, schema_id, placement_id, width), (steps, times_ms, flat)) in grouped {
                out.push((
                    WriterId(writer),
                    FixedCountsSeries {
                        metric,
                        schema_id,
                        placement_id,
                        width,
                        steps,
                        times_ms,
                        counts: Counts::U64(flat),
                    },
                ));
            }
        }
        Ok(out)
    }

    async fn attempt_steps(&self, run: RunId, attempt: GlobalAttemptId) -> Result<Option<[i64; 2]>> {
        let st = self.shared.ensure_loaded(run, false).await?;
        Ok(st.steps.get(&attempt.0).copied())
    }

    async fn head(&self, run: RunId) -> Result<i64> {
        Ok(self.shared.ensure_loaded(run, false).await?.head)
    }

    async fn head_at_least(&self, run: RunId, min_snapshot: Option<i64>) -> Result<i64> {
        let st = self.shared.ensure_loaded(run, false).await?;
        if min_snapshot.is_some_and(|want| st.head < want) {
            return Ok(self.shared.ensure_loaded(run, true).await?.head);
        }
        Ok(st.head)
    }

    async fn watermarks(&self, run: RunId) -> Result<Watermarks> {
        Ok(self.shared.ensure_loaded(run, false).await?.watermarks())
    }

    async fn seqs(&self, run: RunId, writer: WriterId) -> Result<Vec<(GlobalAttemptId, [i64; 2])>> {
        let st = self.shared.ensure_loaded(run, false).await?;
        let mut out: Vec<(GlobalAttemptId, [i64; 2])> = st
            .receipts
            .iter()
            .filter(|((_, w), _)| *w == writer.0)
            .filter_map(|((att, _), r)| {
                let newest = r.by_seq.last_key_value().map(|(s, _)| *s)?;
                let oldest = r.min_retained_seq.max(r.by_seq.first_key_value().map_or(0, |(s, _)| *s));
                Some((GlobalAttemptId(*att), [oldest, newest]))
            })
            .collect();
        out.sort_unstable_by_key(|(a, _)| a.0);
        Ok(out)
    }

    async fn bump_revision(&self, run: RunId) -> Result<i64> {
        self.shared.own(run).await?;
        let (tx, rx) = oneshot::channel();
        self.tx
            .send(CommitJob::Bump(BumpJob { run, reply: tx }))
            .await
            .map_err(|_| Error::Unavailable("ClickHouse commit worker stopped".into()))?;
        rx.await.map_err(|_| Error::Unavailable("ClickHouse commit worker stopped".into()))?
    }

    async fn delete_attempt(&self, run: RunId, attempt: GlobalAttemptId) -> Result<()> {
        self.shared.own(run).await?;
        self.shared.runs.delete_attempt(run, attempt).await?;
        for tbl in ["trk_scalars", "trk_fixed_counts", "trk_rollups"] {
            let target = delete_target(&self.shared.client, tbl);
            let cluster = delete_cluster(&self.shared.client);
            let sql = format!(
                "ALTER TABLE {target}{cluster} DELETE WHERE run_id = {} AND attempt_id = {} \
                 SETTINGS mutations_sync = 1",
                run.0, attempt.0
            );
            self.shared.client.exec(&sql, true).await?;
        }
        if let Some(st) = self.shared.state.write().get_mut(&run) {
            st.steps.remove(&attempt.0);
            st.receipts.retain(|(a, _), _| *a != attempt.0);
            st.latest.retain(|_, (a, _, _, _)| *a != attempt.0);
        }
        Ok(())
    }

    async fn import_segments(&self, seal: SealCommit) -> Result<()> {
        self.shared.runs.commit_seal(&seal).await?;
        self.shared.evict(seal.run);
        Ok(())
    }

    fn stats(&self) -> EngineStats {
        EngineStats {
            hot_runs: self.shared.state.read().len(),
            batches: self.shared.batches.load(Relaxed),
            points: self.shared.points.load(Relaxed),
            group_commits: self.shared.group_commits.load(Relaxed),
            seals: self.shared.seals.load(Relaxed),
            ..EngineStats::default()
        }
    }

    async fn refresh_live(&self) -> Result<()> {
        let dirty_runs: Vec<(RunId, RunState)> = {
            let mut map = self.shared.state.write();
            map.iter_mut()
                .filter_map(|(r, st)| {
                    if st.dirty {
                        st.dirty = false;
                        Some((*r, st.clone()))
                    } else {
                        None
                    }
                })
                .collect()
        };
        let mut told = vec![];
        for (run, st) in dirty_runs {
            if let Ok(dict) = self.shared.runs.metrics(st.project).await {
                let live = st.live_summary(&dict);
                self.shared.runs.update_live(run, &live).await?;
                told.push((run, live));
            }
        }
        if let Some(node) = &self.shared.node {
            told.retain(|(run, _)| node.holds(*run));
            for (run, live) in node.exchange(told).await? {
                let _ = self.shared.runs.update_live(run, &live).await;
            }
        }
        Ok(())
    }

    fn evict_run(&self, run: RunId) {
        self.shared.evict(run);
    }

    async fn renew_leases(&self) -> Result<()> {
        let Some(node) = &self.shared.node else { return Ok(()) };
        for run in node.renew().await? {
            tracing::warn!("another node took over run {run}");
            self.shared.evict(run);
        }
        for run in node.idle() {
            node.release(run).await?;
        }
        Ok(())
    }

    async fn leave(&self) -> Result<()> {
        let Some(node) = &self.shared.node else { return Ok(()) };
        for run in node.held() {
            node.release(run).await?;
        }
        Ok(())
    }

    async fn forget(&self, runs: &[RunId], _files: Vec<String>) -> Result<()> {
        if runs.is_empty() {
            return Ok(());
        }
        for &r in runs {
            self.shared.evict(r);
        }
        let list = runs.iter().map(|r| r.0.to_string()).collect::<Vec<_>>().join(",");
        for tbl in ["trk_scalars", "trk_fixed_counts", "trk_rollups"] {
            let target = delete_target(&self.shared.client, tbl);
            let cluster = delete_cluster(&self.shared.client);
            let sql =
                format!("ALTER TABLE {target}{cluster} DELETE WHERE run_id IN ({list}) SETTINGS mutations_sync = 1");
            self.shared.client.exec(&sql, true).await?;
        }
        Ok(())
    }

    fn events(&self) -> Option<Arc<EventBus>> {
        Some(self.shared.events.clone())
    }
}

fn canonical_writer_sql(raw_to_canon: &FxHashMap<i32, i32>) -> String {
    if raw_to_canon.is_empty() || raw_to_canon.iter().all(|(r, c)| r == c) {
        return "writer_id".to_owned();
    }
    let mut pairs: Vec<(i32, i32)> = raw_to_canon.iter().map(|(&r, &c)| (r, c)).collect();
    pairs.sort_unstable_by_key(|(r, _)| *r);
    let raws = pairs.iter().map(|(r, _)| r.to_string()).collect::<Vec<_>>().join(",");
    let canons = pairs.iter().map(|(_, c)| c.to_string()).collect::<Vec<_>>().join(",");
    format!("transform(writer_id, [{raws}], [{canons}], writer_id)")
}

async fn collect_find_hits(
    client: &ClickHouseClient,
    sql: &str,
    p: &PieceCtx,
    hits: &mut Vec<(i64, i32, i32, f64)>,
) -> Result<()> {
    for b in client.query_arrow(sql, &[]).await? {
        let w = b.column_by_name("writer_id").and_then(|c| c.as_primitive_opt::<Int32Type>()).ok_or_else(bad_col)?;
        let pos = b.column_by_name("pos").and_then(|c| c.as_primitive_opt::<Int64Type>()).ok_or_else(bad_col)?;
        let val = b.column_by_name("val").and_then(|c| c.as_primitive_opt::<Float64Type>()).ok_or_else(bad_col)?;
        let nan = b.column_by_name("is_nan").and_then(|c| c.as_primitive_opt::<UInt8Type>()).ok_or_else(bad_col)?;
        for i in 0..b.num_rows() {
            let raw_w = w.value(i);
            let canon_w = p.raw_to_canon.get(&raw_w).copied().unwrap_or(raw_w);
            let v = if nan.value(i) != 0 || !val.is_valid(i) { f64::NAN } else { val.value(i) };
            hits.push((pos.value(i), canon_w, p.piece.attempt.0, v));
        }
    }
    Ok(())
}
