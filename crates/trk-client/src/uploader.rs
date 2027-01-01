//! HTTP transport, TRKB batch upload, exponential backoff + `Retry-After`, and background uploader.

use crate::{
    SyncOptions, SyncStats,
    error::{ClientError, Result},
    spool::{
        SpoolCursor, SpoolMeta, WalRecord, load_cursor, load_meta, read_wal_batch, save_cursor, save_meta, scan_wal,
        wal_path,
    },
};
use reqwest::{Method, StatusCode, header};
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    sync::mpsc,
    time::{Duration, Instant},
};
use tokio::sync::mpsc as async_mpsc;
use trk_core::{
    AttemptSpec, FixedCountsBatch, MetricSpec, Receipt, RunState, ScalarColumns, WriterSpec,
    api::{AttemptCreated, CreateRun, CreatedRun, InternRequest, InternResponse, PatchRun, WriterCreated},
    frame::{self, Key},
};

/// Maximum approximate WAL bytes packed into one TRKB HTTP request (well under 16 MiB server cap).
const MAX_BATCH_APPROX_BYTES: usize = 8 << 20;
const INITIAL_BACKOFF: Duration = Duration::from_millis(100);
const MAX_BACKOFF: Duration = Duration::from_secs(10);
const MAX_RETRY_AFTER: Duration = Duration::from_secs(60);

/// Messages sent from [`crate::RunHandle`] to its background uploader thread.
pub enum WorkerCommand {
    Wake,
    Flush { target_seq: u64, deadline: Instant, reply: mpsc::SyncSender<SyncStats> },
    Finish { target_seq: u64, deadline: Instant, mark_finished: bool, reply: mpsc::SyncSender<SyncStats> },
    Stop,
}

/// Handle to the background uploader thread owned by [`crate::RunHandle`].
pub struct WorkerHandle {
    pub tx: async_mpsc::UnboundedSender<WorkerCommand>,
    pub join: std::thread::JoinHandle<()>,
}

/// HTTP client talking to a `trk-server` `/v1` API.
pub struct TrkHttp {
    http: reqwest::Client,
    base: String,
    token: Option<String>,
}

impl TrkHttp {
    pub fn new(server: &str, token: Option<String>) -> Result<Self> {
        let http = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(5))
            .timeout(Duration::from_secs(30))
            .build()?;
        Ok(Self { http, base: normalize_server(server), token: token.filter(|t| !t.is_empty()) })
    }

    fn request(&self, method: Method, path: &str) -> reqwest::RequestBuilder {
        let url = format!("{}{path}", self.base);
        let req = self.http.request(method, url);
        match &self.token {
            Some(tok) => req.header(header::AUTHORIZATION, format!("Bearer {tok}")),
            None => req,
        }
    }

    async fn parse_error(resp: reqwest::Response) -> ClientError {
        let status = resp.status();
        let header_retry = parse_retry_after(resp.headers());
        let text = resp.text().await.unwrap_or_default();
        if let Ok(v) = serde_json::from_str::<serde_json::Value>(&text) {
            let code = v["error"].as_str().unwrap_or(status.canonical_reason().unwrap_or("Error")).to_owned();
            let message = v["message"].as_str().unwrap_or(&text).to_owned();
            let body_retry = v["retry_after_ms"].as_u64().map(Duration::from_millis);
            return ClientError::Server {
                status: status.as_u16(),
                code,
                message,
                retry_after: header_retry.or(body_retry).map(|d| d.min(MAX_RETRY_AFTER)),
            };
        }
        ClientError::Server {
            status: status.as_u16(),
            code: status.canonical_reason().unwrap_or("Error").to_owned(),
            message: text,
            retry_after: header_retry.map(|d| d.min(MAX_RETRY_AFTER)),
        }
    }

    async fn send_json<Req: serde::Serialize, Resp: serde::de::DeserializeOwned>(
        &self,
        method: Method,
        path: &str,
        body: &Req,
    ) -> Result<Resp> {
        let resp =
            self.request(method, path).header(header::CONTENT_TYPE, "application/json").json(body).send().await?;
        if !resp.status().is_success() {
            return Err(Self::parse_error(resp).await);
        }
        Ok(resp.json::<Resp>().await?)
    }

    /// Runs the idempotent run -> attempt -> writer handshake if not already persisted in `meta`.
    pub async fn ensure_handshake(&self, spool_dir: &Path, meta: &mut SpoolMeta) -> Result<()> {
        if meta.run_id.is_some() && meta.attempt_id.is_some() && meta.writer_id.is_some() {
            return Ok(());
        }
        let create_run = CreateRun {
            name: meta.run_name.clone(),
            group: meta.group.clone(),
            tags: meta.tags.clone(),
            config: meta.config.clone(),
            ..CreateRun::default()
        };
        let run_path = format!("/v1/projects/{}/runs", meta.project);
        let created: CreatedRun = self.send_json(Method::POST, &run_path, &create_run).await?;
        meta.run_id = Some(created.run_id);

        let attempt_spec =
            AttemptSpec { client_attempt_token: Some(meta.client_attempt_token.clone()), ..AttemptSpec::default() };
        let attempts_path = format!("/v1/projects/{}/runs/{}/attempts", meta.project, meta.run_name);
        let attempt: AttemptCreated = self.send_json(Method::POST, &attempts_path, &attempt_spec).await?;
        meta.attempt_id = Some(attempt.attempt_id);

        let writer_spec = WriterSpec { label: meta.writer_label.clone(), ..WriterSpec::default() };
        let writers_path =
            format!("/v1/projects/{}/runs/{}/attempts/{}/writers", meta.project, meta.run_name, attempt.attempt_id);
        let writer: WriterCreated = self.send_json(Method::POST, &writers_path, &writer_spec).await?;
        meta.writer_id = Some(writer.writer_id);

        save_meta(spool_dir, meta)?;
        Ok(())
    }

    /// Interns any metric names present in `records` that are not yet cached in `meta.metric_ids`.
    pub async fn intern_missing(&self, spool_dir: &Path, meta: &mut SpoolMeta, records: &[WalRecord]) -> Result<()> {
        let mut missing: BTreeMap<&str, bool> = BTreeMap::new();
        for rec in records {
            let is_wall = rec.step.is_none() && rec.time_ms.is_some();
            for (name, _) in &rec.points {
                if !meta.metric_ids.contains_key(name.as_str()) {
                    missing.entry(name.as_str()).or_insert(is_wall);
                }
            }
        }
        if missing.is_empty() {
            return Ok(());
        }
        let names: Vec<String> = missing.keys().map(|s| (*s).to_owned()).collect();
        let metrics: Vec<MetricSpec> = missing
            .into_iter()
            .map(|(name, is_wall)| if is_wall { MetricSpec::wall_time(name) } else { MetricSpec::scalar(name) })
            .collect();
        let path = format!("/v1/projects/{}/metrics:intern", meta.project);
        let resp: InternResponse = self.send_json(Method::POST, &path, &InternRequest { metrics }).await?;
        if resp.ids.len() != names.len() {
            return Err(ClientError::Uploader(format!(
                "metrics:intern returned {} ids for {} names",
                resp.ids.len(),
                names.len()
            )));
        }
        for (name, id) in names.into_iter().zip(resp.ids) {
            meta.metric_ids.insert(name, id);
        }
        save_meta(spool_dir, meta)?;
        Ok(())
    }

    /// Uploads one encoded TRKB binary batch frame.
    pub async fn upload_frame(&self, meta: &SpoolMeta, body: Vec<u8>) -> Result<Receipt> {
        let path = format!("/v1/projects/{}/runs/{}/batches", meta.project, meta.run_name);
        let resp = self
            .request(Method::POST, &path)
            .header(header::CONTENT_TYPE, frame::CONTENT_TYPE)
            .body(body)
            .send()
            .await?;
        if !resp.status().is_success() {
            return Err(Self::parse_error(resp).await);
        }
        Ok(resp.json::<Receipt>().await?)
    }

    /// Marks the run as `finished` on the server.
    pub async fn mark_finished(&self, meta: &SpoolMeta) -> Result<()> {
        let path = format!("/v1/projects/{}/runs/{}", meta.project, meta.run_name);
        let patch = PatchRun { state: Some(RunState::Finished), ..PatchRun::default() };
        let resp = self
            .request(Method::PATCH, &path)
            .header(header::CONTENT_TYPE, "application/json")
            .json(&patch)
            .send()
            .await?;
        if !resp.status().is_success() {
            return Err(Self::parse_error(resp).await);
        }
        Ok(())
    }
}

pub fn normalize_server(server: &str) -> String {
    server.trim().trim_end_matches('/').to_owned()
}

fn parse_retry_after(headers: &header::HeaderMap) -> Option<Duration> {
    let raw = headers.get(header::RETRY_AFTER)?.to_str().ok()?.trim();
    raw.parse::<u64>().ok().map(Duration::from_secs)
}

/// An encoded TRKB batch kept across retries so the exact `(attempt, writer, seq)` and BLAKE3
/// digest are preserved even if new WAL records are appended while retrying.
struct PreparedBatch {
    last_seq: u64,
    end_offset: u64,
    record_count: u64,
    point_count: u64,
    frame_bytes: Vec<u8>,
}

/// Stateful uploader engine shared by the background worker and one-shot `sync_spool`.
struct UploadEngine {
    spool_dir: PathBuf,
    http: TrkHttp,
    meta: SpoolMeta,
    cursor: SpoolCursor,
    in_flight: Option<PreparedBatch>,
    uploaded_records: u64,
    uploaded_points: u64,
    duplicates: u64,
    last_snapshot: Option<i64>,
    last_error: Option<String>,
    run_finished: bool,
}

impl UploadEngine {
    fn open(spool_dir: PathBuf, server_override: Option<&str>, token: Option<String>) -> Result<Self> {
        let mut meta = load_meta(&spool_dir)?;
        let target_server = server_override.map(normalize_server).unwrap_or_else(|| normalize_server(&meta.server));
        if target_server.is_empty() {
            return Err(ClientError::Invalid("server URL cannot be empty".into()));
        }
        if normalize_server(&meta.server) != target_server {
            meta.server = target_server.clone();
            meta.clear_server_state();
            save_meta(&spool_dir, &meta)?;
        }
        let cursor = load_cursor(&spool_dir)?;
        let http = TrkHttp::new(&target_server, token)?;
        Ok(Self {
            spool_dir,
            http,
            meta,
            cursor,
            in_flight: None,
            uploaded_records: 0,
            uploaded_points: 0,
            duplicates: 0,
            last_snapshot: None,
            last_error: None,
            run_finished: false,
        })
    }

    fn snapshot_stats(&self, latest_seq_hint: u64) -> SyncStats {
        let wal = wal_path(&self.spool_dir);
        let scan = scan_wal(&wal, self.cursor.acked_offset).unwrap_or_default();
        let latest_seq = latest_seq_hint.max(scan.last_seq).max(self.cursor.acked_seq);
        let pending_bytes = scan.valid_end_offset.saturating_sub(self.cursor.acked_offset);
        SyncStats {
            acked_seq: self.cursor.acked_seq,
            latest_seq,
            uploaded_records: self.uploaded_records,
            uploaded_points: self.uploaded_points,
            duplicates: self.duplicates,
            pending_bytes,
            run_finished: self.run_finished,
            last_snapshot: self.last_snapshot,
            last_error: self.last_error.clone(),
        }
    }

    /// Attempts to upload one batch (reusing `in_flight` if a previous attempt failed).
    /// Returns `Ok(true)` if a batch was uploaded and acknowledged, `Ok(false)` if no complete
    /// records remain after `cursor.acked_offset`.
    async fn upload_next_batch(&mut self) -> Result<bool> {
        if self.in_flight.is_none() {
            let max_points = self.meta.max_batch_points.clamp(1, frame::MAX_POINTS);
            let wal = wal_path(&self.spool_dir);
            let batch = read_wal_batch(&wal, self.cursor.acked_offset, max_points, MAX_BATCH_APPROX_BYTES)?;
            if batch.records.is_empty() {
                if batch.truncated_tail_bytes > 0 {
                    tracing::debug!(
                        truncated_tail_bytes = batch.truncated_tail_bytes,
                        offset = self.cursor.acked_offset,
                        "ignoring trailing incomplete bytes in spool.wal"
                    );
                }
                return Ok(false);
            }

            self.http.ensure_handshake(&self.spool_dir, &mut self.meta).await?;
            self.http.intern_missing(&self.spool_dir, &mut self.meta, &batch.records).await?;

            let attempt = self.meta.attempt_id.expect("attempt_id set by handshake");
            let writer = self.meta.writer_id.expect("writer_id set by handshake");
            let last_seq = batch.records.last().expect("non-empty batch").seq;
            let mut columns = ScalarColumns::with_capacity(batch.total_points);
            for rec in &batch.records {
                for (name, value) in &rec.points {
                    let metric_id = self.meta.metric_ids[name];
                    columns.push(metric_id, rec.step, rec.time_ms, None, *value);
                }
            }
            let key = Key { attempt, writer, seq: last_seq as i64 };
            let (frame_bytes, _digest) = frame::encode(key, &columns, &FixedCountsBatch::default());
            self.in_flight = Some(PreparedBatch {
                last_seq,
                end_offset: batch.next_offset,
                record_count: batch.records.len() as u64,
                point_count: batch.total_points as u64,
                frame_bytes,
            });
        }

        let frame_bytes = self.in_flight.as_ref().unwrap().frame_bytes.clone();
        match self.http.upload_frame(&self.meta, frame_bytes).await {
            Ok(receipt) => {
                let done = self.in_flight.take().unwrap();
                self.cursor.acked_seq = done.last_seq;
                self.cursor.acked_offset = done.end_offset;
                self.cursor.acked_points += done.point_count;
                save_cursor(&self.spool_dir, &self.cursor)?;
                self.uploaded_records += done.record_count;
                self.uploaded_points += done.point_count;
                if receipt.duplicate {
                    self.duplicates += 1;
                }
                self.last_snapshot = Some(receipt.snapshot);
                self.last_error = None;
                Ok(true)
            }
            Err(ClientError::Server { status, .. }) if status == StatusCode::NOT_FOUND.as_u16() => {
                // Cached run/attempt/writer may be stale (e.g. server store was reset); clear once.
                self.in_flight = None;
                self.meta.clear_server_state();
                save_meta(&self.spool_dir, &self.meta)?;
                Err(ClientError::Server {
                    status,
                    code: "NotFound".into(),
                    message: "cached run metadata not found on server; cleared for re-handshake".into(),
                    retry_after: Some(Duration::from_millis(50)),
                })
            }
            Err(e) => Err(e),
        }
    }

    async fn finish_run(&mut self) -> Result<()> {
        self.http.ensure_handshake(&self.spool_dir, &mut self.meta).await?;
        self.http.mark_finished(&self.meta).await?;
        self.run_finished = true;
        self.last_error = None;
        Ok(())
    }
}

/// Spawns the dedicated OS thread (with its own current-thread Tokio runtime) that uploads
/// records from `spool_dir` in the background.
pub fn spawn_worker(spool_dir: PathBuf, token: Option<String>, flush_interval: Duration) -> Result<WorkerHandle> {
    let (tx, rx) = async_mpsc::unbounded_channel();
    let join = std::thread::Builder::new()
        .name("trk-uploader".into())
        .spawn(move || {
            let rt = match tokio::runtime::Builder::new_current_thread().enable_all().build() {
                Ok(rt) => rt,
                Err(e) => {
                    tracing::error!(error = %e, "trk-client failed to build uploader runtime");
                    return;
                }
            };
            rt.block_on(worker_loop(spool_dir, token, flush_interval, rx));
        })
        .map_err(|e| ClientError::Uploader(format!("failed to spawn uploader thread: {e}")))?;
    Ok(WorkerHandle { tx, join })
}

struct PendingFlush {
    target_seq: u64,
    deadline: Instant,
    mark_finished: bool,
    exit_after: bool,
    reply: mpsc::SyncSender<SyncStats>,
}

async fn worker_loop(
    spool_dir: PathBuf,
    token: Option<String>,
    flush_interval: Duration,
    mut rx: async_mpsc::UnboundedReceiver<WorkerCommand>,
) {
    let mut engine = match UploadEngine::open(spool_dir, None, token) {
        Ok(e) => e,
        Err(e) => {
            tracing::error!(error = %e, "trk-client uploader failed to open spool");
            return;
        }
    };

    let mut backoff = INITIAL_BACKOFF;
    let mut retry_at: Option<Instant> = None;
    let mut pending: Option<PendingFlush> = None;
    let mut stop_requested = false;

    loop {
        // Drain any immediately queued commands first.
        while let Ok(cmd) = rx.try_recv() {
            handle_command(cmd, &mut pending, &mut retry_at, &mut backoff, &mut stop_requested);
        }
        if stop_requested {
            break;
        }

        // Check if a pending flush/finish has already reached its deadline.
        if let Some(p) = pending.as_ref()
            && Instant::now() >= p.deadline
        {
            let p = pending.take().unwrap();
            let stats = engine.snapshot_stats(p.target_seq);
            let _ = p.reply.send(stats);
            if p.exit_after {
                break;
            }
        }

        // Attempt upload if we are not currently in a backoff window.
        let now = Instant::now();
        let can_try = retry_at.is_none_or(|at| now >= at);
        if can_try {
            let upload_fut = engine.upload_next_batch();
            let outcome =
                run_cancellable(upload_fut, &mut rx, &mut pending, &mut retry_at, &mut backoff, &mut stop_requested)
                    .await;

            if stop_requested {
                break;
            }
            match outcome {
                Cancellable::Done(Ok(true)) => {
                    backoff = INITIAL_BACKOFF;
                    retry_at = None;
                    // Immediately loop to upload the next batch without waiting.
                    continue;
                }
                Cancellable::Done(Ok(false)) => {
                    backoff = INITIAL_BACKOFF;
                    retry_at = None;
                    // Caught up with WAL! Check if a flush or finish request is now satisfied.
                    if let Some(p) = pending.as_ref()
                        && engine.cursor.acked_seq >= p.target_seq
                    {
                        if p.mark_finished && !engine.run_finished {
                            let finish_res = run_cancellable(
                                engine.finish_run(),
                                &mut rx,
                                &mut pending,
                                &mut retry_at,
                                &mut backoff,
                                &mut stop_requested,
                            )
                            .await;
                            if stop_requested {
                                break;
                            }
                            match finish_res {
                                Cancellable::Done(Ok(())) => {}
                                Cancellable::Done(Err(e)) => {
                                    engine.last_error = Some(e.to_string());
                                    if e.is_retryable() && pending.as_ref().is_some_and(|p| Instant::now() < p.deadline)
                                    {
                                        let delay = e.retry_after().unwrap_or(backoff);
                                        retry_at = Some(Instant::now() + delay);
                                        backoff = (backoff * 2).min(MAX_BACKOFF);
                                        continue;
                                    }
                                }
                                Cancellable::Interrupted => continue,
                            }
                        }
                        if let Some(p) = pending.take() {
                            let stats = engine.snapshot_stats(p.target_seq);
                            let _ = p.reply.send(stats);
                            if p.exit_after {
                                break;
                            }
                        }
                    }
                }
                Cancellable::Done(Err(e)) => {
                    tracing::warn!(error = %e, "trk-client upload failed");
                    engine.last_error = Some(e.to_string());
                    let delay = e.retry_after().unwrap_or(backoff);
                    retry_at = Some(Instant::now() + delay);
                    backoff = (backoff * 2).min(MAX_BACKOFF);
                }
                Cancellable::Interrupted => continue,
            }
        }

        // Wait until next wake command, backoff expiry, flush deadline, or periodic flush interval.
        let mut sleep_until = Instant::now() + flush_interval;
        if let Some(at) = retry_at {
            sleep_until = sleep_until.min(at);
        }
        if let Some(p) = pending.as_ref() {
            sleep_until = sleep_until.min(p.deadline);
        }
        let wait = sleep_until.saturating_duration_since(Instant::now());

        tokio::select! {
            cmd = rx.recv() => {
                match cmd {
                    Some(cmd) => handle_command(cmd, &mut pending, &mut retry_at, &mut backoff, &mut stop_requested),
                    None => break,
                }
            }
            _ = tokio::time::sleep(wait) => {}
        }
    }
}

fn handle_command(
    cmd: WorkerCommand,
    pending: &mut Option<PendingFlush>,
    retry_at: &mut Option<Instant>,
    backoff: &mut Duration,
    stop_requested: &mut bool,
) {
    match cmd {
        WorkerCommand::Wake => {}
        WorkerCommand::Flush { target_seq, deadline, reply } => {
            *retry_at = None;
            *backoff = INITIAL_BACKOFF;
            *pending = Some(PendingFlush { target_seq, deadline, mark_finished: false, exit_after: false, reply });
        }
        WorkerCommand::Finish { target_seq, deadline, mark_finished, reply } => {
            *retry_at = None;
            *backoff = INITIAL_BACKOFF;
            *pending = Some(PendingFlush { target_seq, deadline, mark_finished, exit_after: true, reply });
        }
        WorkerCommand::Stop => {
            *stop_requested = true;
        }
    }
}

enum Cancellable<T> {
    Done(T),
    Interrupted,
}

async fn run_cancellable<F, T>(
    fut: F,
    rx: &mut async_mpsc::UnboundedReceiver<WorkerCommand>,
    pending: &mut Option<PendingFlush>,
    retry_at: &mut Option<Instant>,
    backoff: &mut Duration,
    stop_requested: &mut bool,
) -> Cancellable<T>
where
    F: std::future::Future<Output = T>,
{
    tokio::pin!(fut);
    loop {
        let deadline = pending.as_ref().map(|p| p.deadline);
        let sleep = async {
            match deadline {
                Some(dl) => tokio::time::sleep(dl.saturating_duration_since(Instant::now())).await,
                None => std::future::pending::<()>().await,
            }
        };
        tokio::select! {
            res = &mut fut => return Cancellable::Done(res),
            _ = sleep => return Cancellable::Interrupted,
            cmd = rx.recv() => {
                match cmd {
                    Some(WorkerCommand::Wake) => {
                        // Continue awaiting in-flight upload; we'll check WAL again right after.
                    }
                    Some(WorkerCommand::Stop) | None => {
                        *stop_requested = true;
                        return Cancellable::Interrupted;
                    }
                    Some(other) => {
                        handle_command(other, pending, retry_at, backoff, stop_requested);
                        // Keep running the in-flight upload unless deadline is already passed.
                        if pending.as_ref().is_some_and(|p| Instant::now() >= p.deadline) {
                            return Cancellable::Interrupted;
                        }
                    }
                }
            }
        }
    }
}

/// Async implementation of standalone crash-recovery / offline spool sync.
pub async fn sync_spool_async_inner(
    spool_dir: &Path,
    server: Option<&str>,
    token: Option<String>,
    opts: SyncOptions,
) -> Result<SyncStats> {
    let mut engine = UploadEngine::open(spool_dir.to_path_buf(), server, token)?;
    let mut backoff = INITIAL_BACKOFF;
    let mut retries = 0usize;

    loop {
        match engine.upload_next_batch().await {
            Ok(true) => {
                backoff = INITIAL_BACKOFF;
                retries = 0;
            }
            Ok(false) => break,
            Err(e) => {
                engine.last_error = Some(e.to_string());
                let is_stale_404 = matches!(&e, ClientError::Server { status: 404, retry_after: Some(_), .. });
                if (e.is_retryable() || is_stale_404) && retries < opts.max_retries {
                    retries += 1;
                    let delay = e.retry_after().unwrap_or(backoff);
                    tokio::time::sleep(delay).await;
                    backoff = (backoff * 2).min(MAX_BACKOFF);
                } else {
                    return Err(e);
                }
            }
        }
    }

    if opts.mark_finished {
        let mut finish_retries = 0usize;
        let mut finish_backoff = INITIAL_BACKOFF;
        loop {
            match engine.finish_run().await {
                Ok(()) => break,
                Err(e) if e.is_retryable() && finish_retries < opts.max_retries => {
                    finish_retries += 1;
                    let delay = e.retry_after().unwrap_or(finish_backoff);
                    tokio::time::sleep(delay).await;
                    finish_backoff = (finish_backoff * 2).min(MAX_BACKOFF);
                }
                Err(e) => return Err(e),
            }
        }
    }

    Ok(engine.snapshot_stats(0))
}
