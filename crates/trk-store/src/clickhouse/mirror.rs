//! Asynchronous ClickHouse analytical mirror wrapping any authoritative [`MetricStoreV4`].
//!
//! - Delegates ALL hot writes and interactive chart/band/routing queries to the authoritative
//!   primary store (e.g. `NativeParquet`) with zero added latency.
//! - Persists `mirrored_rev` per run in the catalog (`RunStoreV4::set_mirrored_rev`) so restarts
//!   resume strictly from `mirrored_rev + 1` and never duplicate rows.
//! - Mirrors sealed scalar observations (`trk_scalars`) AND fixed-width MoE counts
//!   (`trk_fixed_counts`) asynchronously in a background worker with exponential backoff retries.
//! - Propagates `delete_attempt()` and `forget()` deletions to ClickHouse.

use super::client::ClickHouseClient;
use crate::traits::*;
use arrow_array::{
    Array, ArrayRef, BooleanArray, Float64Array, Int32Array, Int64Array, RecordBatch, UInt8Array, UInt32Array,
    builder::{ListBuilder, UInt64Builder},
    cast::AsArray,
    types::{Float32Type, Float64Type, Int32Type, Int64Type},
};
use arrow_schema::{DataType, Field, Schema};
use async_trait::async_trait;
use futures::{TryStreamExt, stream::BoxStream};
use parking_lot::RwLock;
use std::{
    collections::{BTreeMap, HashMap},
    path::PathBuf,
    sync::Arc,
    time::Duration,
};
use tokio::sync::{mpsc, oneshot};
use trk_core::{
    BatchV4, Clock, Counts, FixedCountsSeries, GlobalAttemptId, MetricId, PieceV4, Receipt, Result, RunId, ViewMode,
    Watermarks, WriterId,
    api::{MetricInfo, Test},
    schema::PrecisionMode,
};

enum MirrorJob {
    Sync { run: RunId, ack: Option<oneshot::Sender<Result<()>>> },
    DeleteAttempt { run: RunId, attempt: GlobalAttemptId },
    ForgetRuns { runs: Vec<RunId> },
}

/// Decorator implementing [`MetricStoreV4`] that asynchronously mirrors sealed revisions (scalars
/// + fixed counts + deletions) into OSS ClickHouse while persisting `mirrored_rev` in the catalog.
pub struct MirroredMetricStore {
    primary: Arc<dyn MetricStoreV4>,
    client: ClickHouseClient,
    mirrored: Arc<RwLock<HashMap<RunId, i64>>>,
    tx: mpsc::UnboundedSender<MirrorJob>,
    worker: parking_lot::Mutex<Option<tokio::task::JoinHandle<()>>>,
}

impl MirroredMetricStore {
    pub async fn open(
        primary: Arc<dyn MetricStoreV4>,
        runs: Arc<dyn RunStoreV4>,
        client: ClickHouseClient,
    ) -> Result<Self> {
        let mut initial = HashMap::new();
        for (run, head) in runs.all_heads().await? {
            if head.mirrored_rev > 0 {
                initial.insert(run, head.mirrored_rev);
            }
        }
        let mirrored = Arc::new(RwLock::new(initial));
        let (tx, rx) = mpsc::unbounded_channel();
        let handle = tokio::spawn(mirror_worker(primary.clone(), runs, client.clone(), mirrored.clone(), rx));
        Ok(Self { primary, client, mirrored, tx, worker: parking_lot::Mutex::new(Some(handle)) })
    }

    pub fn client(&self) -> &ClickHouseClient {
        &self.client
    }
}

impl Drop for MirroredMetricStore {
    fn drop(&mut self) {
        if let Some(h) = self.worker.lock().take() {
            h.abort();
        }
    }
}

async fn mirror_worker(
    primary: Arc<dyn MetricStoreV4>,
    runs: Arc<dyn RunStoreV4>,
    client: ClickHouseClient,
    mirrored: Arc<RwLock<HashMap<RunId, i64>>>,
    mut rx: mpsc::UnboundedReceiver<MirrorJob>,
) {
    while let Some(job) = rx.recv().await {
        match job {
            MirrorJob::Sync { run, ack } => {
                let mut attempt = 0u32;
                let last_err = loop {
                    match sync_run_once(&primary, &runs, &client, &mirrored, run).await {
                        Ok(()) => break Ok(()),
                        Err(e) => {
                            attempt += 1;
                            tracing::warn!("ClickHouse mirror sync for run {run} failed (attempt {attempt}): {e}");
                            if attempt >= 4 {
                                break Err(e);
                            }
                            tokio::time::sleep(Duration::from_millis(200 * (1u64 << (attempt - 1)))).await;
                        }
                    }
                };
                if let Some(tx) = ack {
                    let _ = tx.send(last_err);
                }
            }
            MirrorJob::DeleteAttempt { run, attempt } => {
                for tbl in ["trk_scalars", "trk_fixed_counts", "trk_rollups"] {
                    let target = delete_target(&client, tbl);
                    let cluster = delete_cluster(&client);
                    let sql = format!(
                        "ALTER TABLE {target}{cluster} DELETE WHERE run_id = {} AND attempt_id = {} \
                         SETTINGS mutations_sync = 1",
                        run.0, attempt.0
                    );
                    if let Err(e) = client.exec(&sql, true).await {
                        tracing::warn!("ClickHouse mirror delete_attempt ({tbl}) failed: {e}");
                    }
                }
            }
            MirrorJob::ForgetRuns { runs: gone } => {
                if gone.is_empty() {
                    continue;
                }
                let list = gone.iter().map(|r| r.0.to_string()).collect::<Vec<_>>().join(",");
                for tbl in ["trk_scalars", "trk_fixed_counts", "trk_rollups"] {
                    let target = delete_target(&client, tbl);
                    let cluster = delete_cluster(&client);
                    let sql = format!(
                        "ALTER TABLE {target}{cluster} DELETE WHERE run_id IN ({list}) SETTINGS mutations_sync = 1"
                    );
                    if let Err(e) = client.exec(&sql, true).await {
                        tracing::warn!("ClickHouse mirror forget ({tbl}) failed: {e}");
                    }
                }
                let mut map = mirrored.write();
                for r in gone {
                    map.remove(&r);
                }
            }
        }
    }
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

async fn sync_run_once(
    primary: &Arc<dyn MetricStoreV4>,
    runs: &Arc<dyn RunStoreV4>,
    client: &ClickHouseClient,
    mirrored: &Arc<RwLock<HashMap<RunId, i64>>>,
    run: RunId,
) -> Result<()> {
    let head = runs.run_head(run).await?;
    let covered = head.covered_rev;
    let prev = mirrored.read().get(&run).copied().unwrap_or(0).max(head.mirrored_rev);
    if covered <= prev {
        mirrored.write().insert(run, prev);
        return Ok(());
    }
    let graph = runs.graph(run).await?;
    let dict = runs.metrics(graph.project).await?;
    let pieces: Vec<PieceV4> = graph
        .attempts
        .iter()
        .filter(|a| !a.deleted)
        .map(|a| PieceV4 { run, attempt: a.id, step_range: None, time_range_ms: None, snapshot: covered })
        .collect();
    if pieces.is_empty() {
        runs.set_mirrored_rev(run, covered).await?;
        mirrored.write().insert(run, covered);
        return Ok(());
    }

    let scope = QueryScope {
        project: graph.project,
        run,
        snapshot: covered,
        view: ViewMode::AllAttempts,
        pieces: pieces.clone(),
        lineage: pieces,
        metrics: None,
        writers: None,
        step_range: None,
        time_range_ms: None,
        since_snapshot: (prev > 0).then_some(prev),
        precision: PrecisionMode::Exact,
    };

    // 1. Mirror newly sealed scalar rows.
    let req = ColumnarScanRequest {
        scope: scope.clone(),
        projection: ColumnId::ALL.to_vec(),
        ordered: false,
        memory_budget_bytes: 256 << 20,
        deadline: Duration::from_secs(60),
    };
    let batches = primary.scan_arrow(req).try_collect::<Vec<_>>().await?;
    for (idx, b) in batches.into_iter().enumerate() {
        if b.num_rows() == 0 {
            continue;
        }
        let ch_batch = to_clickhouse_scalar_batch(graph.project.0, run.0, &dict, &b, prev)?;
        if ch_batch.num_rows() > 0 {
            let tok = format!("mirror-sc-{}-{prev}-{covered}-{idx}", run.0);
            client.insert_arrow("trk_scalars", &ch_batch, Some(&tok)).await?;
        }
    }

    // 2. Mirror FixedCounts (MoE routing) per attempt for this run.
    for a in graph.attempts.iter().filter(|a| !a.deleted) {
        let a_piece = PieceV4 { run, attempt: a.id, step_range: None, time_range_ms: None, snapshot: covered };
        let a_scope = QueryScope {
            view: ViewMode::Execution(a.id),
            pieces: vec![a_piece.clone()],
            lineage: vec![a_piece],
            since_snapshot: None,
            ..scope.clone()
        };
        let fc = primary.scan_fixed_counts(&a_scope).await?;
        if !fc.is_empty() {
            let fc_batch = to_clickhouse_counts_batch(graph.project.0, run.0, a.id.0, covered, &fc)?;
            if fc_batch.num_rows() > 0 {
                let tok = format!("mirror-fc-{}-{}-{covered}", run.0, a.id.0);
                client.insert_arrow("trk_fixed_counts", &fc_batch, Some(&tok)).await?;
            }
        }
    }

    runs.set_mirrored_rev(run, covered).await?;
    mirrored.write().insert(run, covered);
    Ok(())
}

fn to_clickhouse_scalar_batch(
    project_id: i64,
    run_id: i64,
    dict: &MetricDict,
    b: &RecordBatch,
    after_rev: i64,
) -> Result<RecordBatch> {
    let att = b.column_by_name("attempt").and_then(|c| c.as_primitive_opt::<Int32Type>());
    let met = b.column_by_name("metric").and_then(|c| c.as_primitive_opt::<Int32Type>());
    let wri = b.column_by_name("writer").and_then(|c| c.as_primitive_opt::<Int32Type>());
    let stp = b.column_by_name("step").and_then(|c| c.as_primitive_opt::<Int64Type>());
    let tim = b.column_by_name("time_ms").and_then(|c| c.as_primitive_opt::<Int64Type>());
    let src = b.column_by_name("source_step").and_then(|c| c.as_primitive_opt::<Int64Type>());
    let seq = b.column_by_name("seq").and_then(|c| c.as_primitive_opt::<Int64Type>());
    let rev = b.column_by_name("revision").and_then(|c| c.as_primitive_opt::<Int64Type>());
    let val = b.column_by_name("value");
    let nan = b.column_by_name("is_nan").and_then(|c| c.as_any().downcast_ref::<BooleanArray>());

    let (Some(att), Some(met), Some(wri), Some(stp), Some(tim), Some(seq), Some(rev), Some(val)) =
        (att, met, wri, stp, tim, seq, rev, val)
    else {
        return Ok(RecordBatch::new_empty(scalar_schema()));
    };

    let n = b.num_rows();
    let (mut p_col, mut r_col, mut a_col, mut m_col, mut w_col, mut clk_col) = (
        Vec::with_capacity(n),
        Vec::with_capacity(n),
        Vec::with_capacity(n),
        Vec::with_capacity(n),
        Vec::with_capacity(n),
        Vec::with_capacity(n),
    );
    let (mut s_col, mut t_col, mut src_col, mut seq_col, mut idx_col, mut rev_col) = (
        Vec::with_capacity(n),
        Vec::with_capacity(n),
        Vec::with_capacity(n),
        Vec::with_capacity(n),
        Vec::with_capacity(n),
        Vec::with_capacity(n),
    );
    let (mut v_col, mut n_col) = (Vec::with_capacity(n), Vec::with_capacity(n));

    for i in 0..n {
        let rv = rev.value(i);
        if rv <= after_rev {
            continue;
        }
        let mid = met.value(i);
        let clock = dict.by_id.get(&MetricId(mid)).map_or(0u8, |d| match d.spec.clock {
            Clock::Step => 0,
            Clock::WallTime => 1,
        });
        let is_nan = nan.is_some_and(|a| a.value(i));
        let f = if is_nan {
            None
        } else if let Some(v) = val.as_primitive_opt::<Float64Type>() {
            v.is_valid(i).then(|| v.value(i)).filter(|x| !x.is_nan())
        } else if let Some(v) = val.as_primitive_opt::<Float32Type>() {
            v.is_valid(i).then(|| f64::from(v.value(i))).filter(|x| !x.is_nan())
        } else {
            None
        };
        let eff_nan = u8::from(is_nan || f.is_none());
        p_col.push(project_id);
        r_col.push(run_id);
        a_col.push(att.value(i));
        m_col.push(mid);
        w_col.push(wri.value(i));
        clk_col.push(clock);
        s_col.push(stp.is_valid(i).then(|| stp.value(i)));
        t_col.push(tim.is_valid(i).then(|| tim.value(i)));
        src_col.push(src.filter(|c| c.is_valid(i)).map(|c| c.value(i)));
        seq_col.push(seq.value(i));
        idx_col.push(i as u32);
        rev_col.push(rv);
        v_col.push(if eff_nan != 0 { None } else { f.map(|x| if x == 0.0 { 0.0 } else { x }) });
        n_col.push(eff_nan);
    }

    Ok(RecordBatch::try_new(
        scalar_schema(),
        vec![
            Arc::new(Int64Array::from(p_col)) as ArrayRef,
            Arc::new(Int64Array::from(r_col)),
            Arc::new(Int32Array::from(a_col)),
            Arc::new(Int32Array::from(m_col)),
            Arc::new(Int32Array::from(w_col)),
            Arc::new(UInt8Array::from(clk_col)),
            Arc::new(Int64Array::from(s_col)),
            Arc::new(Int64Array::from(t_col)),
            Arc::new(Int64Array::from(src_col)),
            Arc::new(Int64Array::from(seq_col)),
            Arc::new(UInt32Array::from(idx_col)),
            Arc::new(Int64Array::from(rev_col)),
            Arc::new(Float64Array::from(v_col)),
            Arc::new(UInt8Array::from(n_col)),
        ],
    )?)
}

fn to_clickhouse_counts_batch(
    project_id: i64,
    run_id: i64,
    attempt_id: i32,
    revision: i64,
    items: &[(WriterId, FixedCountsSeries)],
) -> Result<RecordBatch> {
    let (mut p_col, mut r_col, mut a_col, mut m_col, mut w_col) = (vec![], vec![], vec![], vec![], vec![]);
    let (mut stp_col, mut tim_col, mut seq_col, mut idx_col, mut rev_col) = (vec![], vec![], vec![], vec![], vec![]);
    let (mut sch_col, mut plc_col, mut wid_col) = (vec![], vec![], vec![]);
    let mut list = ListBuilder::new(UInt64Builder::new());
    let mut row_idx = 0u32;

    for (writer, s) in items {
        let width = s.width as usize;
        for (i, &step) in s.steps.iter().enumerate() {
            let tm = s.times_ms.get(i).copied().filter(|&v| v != trk_core::NULL);
            p_col.push(project_id);
            r_col.push(run_id);
            a_col.push(attempt_id);
            m_col.push(s.metric);
            w_col.push(writer.0);
            stp_col.push(step);
            tim_col.push(tm);
            seq_col.push(revision);
            idx_col.push(row_idx);
            rev_col.push(revision);
            sch_col.push(s.schema_id);
            plc_col.push(s.placement_id);
            wid_col.push(s.width);
            row_idx = row_idx.saturating_add(1);
            match &s.counts {
                Counts::U32(v) => {
                    for &c in &v[i * width..(i + 1) * width] {
                        list.values().append_value(u64::from(c));
                    }
                }
                Counts::U64(v) => {
                    for &c in &v[i * width..(i + 1) * width] {
                        list.values().append_value(c);
                    }
                }
            }
            list.append(true);
        }
    }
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
            Arc::new(Int64Array::from(p_col)) as ArrayRef,
            Arc::new(Int64Array::from(r_col)),
            Arc::new(Int32Array::from(a_col)),
            Arc::new(Int32Array::from(m_col)),
            Arc::new(Int32Array::from(w_col)),
            Arc::new(Int64Array::from(stp_col)),
            Arc::new(Int64Array::from(tim_col)),
            Arc::new(Int64Array::from(seq_col)),
            Arc::new(UInt32Array::from(idx_col)),
            Arc::new(Int64Array::from(rev_col)),
            Arc::new(UInt32Array::from(sch_col)),
            Arc::new(UInt32Array::from(plc_col)),
            Arc::new(UInt32Array::from(wid_col)),
            Arc::new(arr),
        ],
    )?)
}

fn scalar_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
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
    ]))
}

#[async_trait]
impl MetricStoreV4 for MirroredMetricStore {
    async fn append(&self, batch: BatchV4) -> Result<Receipt> {
        self.primary.append(batch).await
    }

    async fn seal(&self, run: RunId) -> Result<usize> {
        let n = self.primary.seal(run).await?;
        // Queue asynchronous ClickHouse mirroring without blocking the seal path.
        let _ = self.tx.send(MirrorJob::Sync { run, ack: None });
        Ok(n)
    }

    async fn compact(&self, run: RunId, min_parts: usize) -> Result<usize> {
        self.primary.compact(run, min_parts).await
    }

    fn scan_arrow(&self, req: ColumnarScanRequest) -> BoxStream<'_, Result<RecordBatch>> {
        self.primary.scan_arrow(req)
    }

    async fn scan_path(&self, scope: &QueryScope) -> Result<ReadPath> {
        self.primary.scan_path(scope).await
    }

    async fn bands(&self, scope: &QueryScope, max_buckets: u32) -> Result<Answer> {
        self.primary.bands(scope, max_buckets).await
    }

    async fn chart(&self, scope: &QueryScope, max_buckets: u32) -> Result<Answer> {
        self.primary.chart(scope, max_buckets).await
    }

    async fn heatmap(&self, scope: &QueryScope, layers: &[Layer], max_buckets: u32) -> Result<Answer> {
        self.primary.heatmap(scope, layers, max_buckets).await
    }

    async fn summary(&self, scope: &QueryScope) -> Result<Answer> {
        self.primary.summary(scope).await
    }

    async fn find(&self, scope: &QueryScope, test: Test, limit: usize) -> Result<Answer> {
        self.primary.find(scope, test, limit).await
    }

    async fn routing_sum(&self, scope: &QueryScope, layers: &[Layer]) -> Result<Answer> {
        self.primary.routing_sum(scope, layers).await
    }

    async fn contents(&self, scope: &QueryScope) -> Result<Vec<MetricInfo>> {
        self.primary.contents(scope).await
    }

    async fn attempt_steps(&self, run: RunId, attempt: GlobalAttemptId) -> Result<Option<[i64; 2]>> {
        self.primary.attempt_steps(run, attempt).await
    }

    async fn head(&self, run: RunId) -> Result<i64> {
        self.primary.head(run).await
    }

    async fn head_at_least(&self, run: RunId, min_snapshot: Option<i64>) -> Result<i64> {
        self.primary.head_at_least(run, min_snapshot).await
    }

    async fn watermarks(&self, run: RunId) -> Result<Watermarks> {
        self.primary.watermarks(run).await
    }

    async fn seqs(&self, run: RunId, writer: WriterId) -> Result<Vec<(GlobalAttemptId, [i64; 2])>> {
        self.primary.seqs(run, writer).await
    }

    async fn bump_revision(&self, run: RunId) -> Result<i64> {
        self.primary.bump_revision(run).await
    }

    async fn delete_attempt(&self, run: RunId, attempt: GlobalAttemptId) -> Result<()> {
        self.primary.delete_attempt(run, attempt).await?;
        let _ = self.tx.send(MirrorJob::DeleteAttempt { run, attempt });
        Ok(())
    }

    async fn import_segments(&self, seal: SealCommit) -> Result<()> {
        let run = seal.run;
        self.primary.import_segments(seal).await?;
        let _ = self.tx.send(MirrorJob::Sync { run, ack: None });
        Ok(())
    }

    fn stats(&self) -> EngineStats {
        self.primary.stats()
    }

    async fn scan_fixed_counts(&self, scope: &QueryScope) -> Result<Vec<(WriterId, FixedCountsSeries)>> {
        self.primary.scan_fixed_counts(scope).await
    }

    fn unsealed(&self) -> Vec<RunId> {
        self.primary.unsealed()
    }

    fn due(&self) -> Vec<RunId> {
        self.primary.due()
    }

    fn needs_compaction(&self, min_parts: usize) -> Vec<RunId> {
        self.primary.needs_compaction(min_parts)
    }

    async fn refresh_live(&self) -> Result<()> {
        self.primary.refresh_live().await
    }

    async fn refresh_live_throttled(&self, min_interval_ms: i64) -> Result<()> {
        self.primary.refresh_live_throttled(min_interval_ms).await
    }

    fn evict_run(&self, run: RunId) {
        self.primary.evict_run(run)
    }

    async fn renew_leases(&self) -> Result<()> {
        self.primary.renew_leases().await
    }

    fn pressure(&self) -> Option<Arc<tokio::sync::Notify>> {
        self.primary.pressure()
    }

    async fn leave(&self) -> Result<()> {
        self.primary.leave().await
    }

    async fn forget(&self, runs: &[RunId], files: Vec<String>) -> Result<()> {
        self.primary.forget(runs, files).await?;
        let _ = self.tx.send(MirrorJob::ForgetRuns { runs: runs.to_vec() });
        Ok(())
    }

    async fn verify_integrity(&self) -> Result<crate::check::Integrity> {
        self.primary.verify_integrity().await
    }

    fn events(&self) -> Option<Arc<crate::events::EventBus>> {
        self.primary.events()
    }

    async fn notify_remote(&self, runs: &[RunId]) {
        self.primary.notify_remote(runs).await
    }

    fn initial_wal_offsets(&self) -> BTreeMap<u64, u64> {
        self.primary.initial_wal_offsets()
    }

    async fn tail_wal(
        &self,
        wal_dir: PathBuf,
        offsets: &mut BTreeMap<u64, u64>,
        evicted: &rustc_hash::FxHashSet<RunId>,
        evict_all: bool,
    ) -> Result<Vec<crate::events::StoreEvent>> {
        self.primary.tail_wal(wal_dir, offsets, evicted, evict_all).await
    }

    fn mirrored_revision(&self, run: RunId) -> Option<i64> {
        self.mirrored.read().get(&run).copied()
    }

    async fn flush_mirror(&self, run: RunId) -> Result<()> {
        let (tx, rx) = oneshot::channel();
        let _ = self.tx.send(MirrorJob::Sync { run, ack: Some(tx) });
        rx.await.unwrap_or(Ok(()))
    }
}
