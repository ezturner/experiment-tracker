//! HTTP transport, TRKB batch upload, per-store cursor & store-identity guard, deterministic
//! batch planning, per-metric quarantine, exponential backoff + `Retry-After`, and background uploader.

use crate::{
    SyncOptions, SyncStats,
    error::{ClientError, Result},
    spool::{
        MetricClock, PlannedBatch, SpoolCursor, SpoolMeta, StoreProgress, WalBatch, WalExtra, WalRecord,
        append_batch_plan, encode_wal_frame_v3, is_child_spool_already_drained, list_fork_spools, load_batch_plan,
        load_cursor_checked, load_meta, meta_path, quarantine_path, quarantine_wal_slice, read_wal_batch,
        read_wal_exact_range, save_cursor, save_meta, scan_wal, schema_cache_key, sync_wal_file, wal_path,
    },
};
use reqwest::{Method, StatusCode, header};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    error::Error as StdError,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering},
        mpsc,
    },
    time::{Duration, Instant},
};
use tokio::sync::mpsc as async_mpsc;
use trk_core::{
    AttemptSpec, Counts, FixedCountsBatch, FixedCountsSeries, MetricKind, MetricSpec, Receipt, RunState, ScalarColumns,
    SchemaOrPlacementSpec, WriterRole, WriterSpec,
    api::{
        AttemptCreated, CreateRun, CreatedRun, Heartbeat, HeartbeatResponse, InternRequest, InternResponse, PatchRun,
        SchemaCreated, WriterCreated, headers,
    },
    console::ConsoleChunkInfo,
    frame::{self, Key},
    trace::TraceInfo,
};

/// Maximum approximate WAL bytes packed into one TRKB HTTP request (well under 16 MiB server cap).
const MAX_BATCH_APPROX_BYTES: usize = 8 << 20;
/// Maximum metrics sent in one `POST /metrics:intern` JSON request (stays well under 16 MiB).
const MAX_INTERN_CHUNK: usize = 2_000;
const INITIAL_BACKOFF: Duration = Duration::from_millis(100);
const MAX_BACKOFF: Duration = Duration::from_secs(10);
const MAX_RETRY_AFTER: Duration = Duration::from_secs(60);
const MAX_HW_QUEUE: usize = 64;
const NO_SNAPSHOT: i64 = i64::MIN;

fn format_error_chain(err: &(dyn StdError + 'static)) -> String {
    let mut out = err.to_string();
    let mut cur = err.source();
    while let Some(src) = cur {
        let s = src.to_string();
        if !out.contains(&s) {
            out.push_str(": ");
            out.push_str(&s);
        }
        cur = src.source();
    }
    out
}

/// Maximum error body bytes read from server responses on trace upload.
const MAX_UPLOAD_ERROR_BYTES: usize = 64 << 10;

/// Uploads a [`trk_core::trace::TraceUpload`] to `POST /v1/projects/{project}/runs/{run}/traces`
/// using the client's `rustls + ring` HTTPS-capable HTTP stack with bounded timeouts.
pub async fn upload_trace_async_inner(
    server: &str,
    token: Option<String>,
    project: &str,
    run: &str,
    upload: &trk_core::trace::TraceUpload,
) -> Result<trk_core::trace::TraceInfo> {
    trk_core::check_slug("project", project).map_err(|e| ClientError::Invalid(e.to_string()))?;
    trk_core::check_slug("run", run).map_err(|e| ClientError::Invalid(e.to_string()))?;
    let client = TrkHttp::new(server, token)?;
    let mut url =
        url::Url::parse(&client.base).map_err(|e| ClientError::Invalid(format!("invalid server URL: {e}")))?;
    {
        let mut segs =
            url.path_segments_mut().map_err(|()| ClientError::Invalid("server URL cannot be a base URL".into()))?;
        segs.extend(["v1", "projects", project, "runs", run, "traces"]);
    }
    let body = serde_json::to_vec(upload)?;
    let mut req = client
        .http
        .post(url)
        .timeout(Duration::from_secs(120))
        .header(header::CONTENT_TYPE, "application/json")
        .body(body);
    if let Some(tok) = &client.token {
        req = req.bearer_auth(tok);
    }
    let mut resp = req.send().await.map_err(|e| ClientError::Uploader(format_error_chain(&e)))?;
    let status = resp.status();
    let mut buf = Vec::new();
    let cap = if status.is_success() { 4 << 20 } else { MAX_UPLOAD_ERROR_BYTES };
    while let Some(chunk) = resp.chunk().await.map_err(|e| ClientError::Uploader(format_error_chain(&e)))? {
        let take = cap.saturating_sub(buf.len());
        buf.extend_from_slice(&chunk[..chunk.len().min(take)]);
        if buf.len() >= cap {
            break;
        }
    }
    if !status.is_success() {
        let raw = String::from_utf8_lossy(&buf);
        let (code, message) = serde_json::from_slice::<serde_json::Value>(&buf)
            .ok()
            .and_then(|v| {
                let code = v.get("error").and_then(|e| e.as_str()).map(str::to_owned);
                let msg = v.get("message").and_then(|m| m.as_str()).map(str::to_owned);
                Some((code.unwrap_or_else(|| status.canonical_reason().unwrap_or("error").to_owned()), msg?))
            })
            .unwrap_or_else(|| {
                let c = status.canonical_reason().unwrap_or("error").to_owned();
                let m = if raw.trim().is_empty() { format!("HTTP {status}") } else { raw.into_owned() };
                (c, m)
            });
        return Err(ClientError::Server { status: status.as_u16(), code, message, retry_after: None });
    }
    serde_json::from_slice(&buf).map_err(ClientError::Json)
}
/// Lock-free O(1) progress counters shared between [`crate::RunHandle`] and its background worker.
/// Allows `stats()`, `flush()`, and `finish()` to report live progress without rescanning `spool.wal`.
pub struct SharedProgress {
    pub latest_seq: AtomicU64,
    pub wal_len: AtomicU64,
    pub logged_points: AtomicU64,
    pub acked_seq: AtomicU64,
    pub acked_offset: AtomicU64,
    pub acked_points: AtomicU64,
    pub uploaded_records: AtomicU64,
    pub uploaded_points: AtomicU64,
    pub duplicates: AtomicU64,
    pub truncated_tail_bytes: AtomicU64,
    pub quarantined_records: AtomicU64,
    pub dropped_points: AtomicU64,
    pub run_finished: AtomicBool,
    pub stop_requested: AtomicBool,
    pub last_snapshot: AtomicI64,
    last_error: Mutex<Option<String>>,
    fatal_error: Mutex<Option<String>>,
}

impl SharedProgress {
    pub fn new(latest_seq: u64, wal_len: u64, logged_points: u64, cursor: &SpoolCursor) -> Self {
        Self {
            latest_seq: AtomicU64::new(latest_seq.max(cursor.acked_seq)),
            wal_len: AtomicU64::new(wal_len),
            logged_points: AtomicU64::new(logged_points.max(cursor.acked_points)),
            acked_seq: AtomicU64::new(cursor.acked_seq),
            acked_offset: AtomicU64::new(cursor.acked_offset),
            acked_points: AtomicU64::new(cursor.acked_points),
            uploaded_records: AtomicU64::new(0),
            uploaded_points: AtomicU64::new(0),
            duplicates: AtomicU64::new(0),
            truncated_tail_bytes: AtomicU64::new(0),
            quarantined_records: AtomicU64::new(cursor.quarantined_records),
            dropped_points: AtomicU64::new(cursor.dropped_points),
            run_finished: AtomicBool::new(false),
            stop_requested: AtomicBool::new(false),
            last_snapshot: AtomicI64::new(NO_SNAPSHOT),
            last_error: Mutex::new(None),
            fatal_error: Mutex::new(None),
        }
    }

    pub fn record_append(&self, seq: u64, wal_len: u64, logged_points: u64) {
        self.latest_seq.fetch_max(seq, Ordering::Release);
        self.wal_len.fetch_max(wal_len, Ordering::Release);
        self.logged_points.fetch_max(logged_points, Ordering::Release);
    }

    pub fn set_last_error(&self, err: Option<String>) {
        *self.last_error.lock().unwrap_or_else(|e| e.into_inner()) = err;
    }

    pub fn set_fatal_error(&self, err: String) {
        self.set_last_error(Some(err.clone()));
        *self.fatal_error.lock().unwrap_or_else(|e| e.into_inner()) = Some(err);
    }

    pub fn fatal_error(&self) -> Option<String> {
        self.fatal_error.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    pub fn unacked_points(&self) -> u64 {
        self.logged_points.load(Ordering::Acquire).saturating_sub(self.acked_points.load(Ordering::Acquire))
    }

    pub fn has_unacked(&self) -> bool {
        let wal_len = self.wal_len.load(Ordering::Acquire);
        let acked_offset = self.acked_offset.load(Ordering::Acquire);
        wal_len > acked_offset
    }

    pub fn snapshot(&self, latest_seq_hint: u64, error_override: Option<String>) -> SyncStats {
        let acked_seq = self.acked_seq.load(Ordering::Acquire);
        let acked_offset = self.acked_offset.load(Ordering::Acquire);
        let latest_seq = latest_seq_hint.max(self.latest_seq.load(Ordering::Acquire)).max(acked_seq);
        let wal_len = self.wal_len.load(Ordering::Acquire);
        let pending_bytes = wal_len.saturating_sub(acked_offset);
        let snap = self.last_snapshot.load(Ordering::Acquire);
        let last_error = error_override.or_else(|| self.last_error.lock().unwrap_or_else(|e| e.into_inner()).clone());
        SyncStats {
            acked_seq,
            latest_seq,
            uploaded_records: self.uploaded_records.load(Ordering::Acquire),
            uploaded_points: self.uploaded_points.load(Ordering::Acquire),
            duplicates: self.duplicates.load(Ordering::Acquire),
            pending_bytes,
            truncated_tail_bytes: self.truncated_tail_bytes.load(Ordering::Acquire),
            quarantined_records: self.quarantined_records.load(Ordering::Acquire),
            dropped_points: self.dropped_points.load(Ordering::Acquire),
            run_finished: self.run_finished.load(Ordering::Acquire),
            last_snapshot: (snap != NO_SNAPSHOT).then_some(snap),
            last_error,
        }
    }
}

/// Messages sent from [`crate::RunHandle`] (or its off-thread hardware sampler) to its background uploader thread.
pub enum WorkerCommand {
    Wake,
    Flush {
        target_seq: u64,
        deadline: Instant,
        reply: mpsc::SyncSender<SyncStats>,
    },
    Finish {
        target_seq: u64,
        deadline: Instant,
        mark_finished: bool,
        reply: mpsc::SyncSender<SyncStats>,
    },
    #[cfg_attr(not(feature = "hardware"), allow(dead_code))]
    HardwareSamples {
        time_ms: i64,
        points: Vec<(String, f64)>,
    },
    PollStop {
        reply: mpsc::SyncSender<bool>,
    },
    Stop,
}

/// Handle to the background uploader thread owned by [`crate::RunHandle`].
pub struct WorkerHandle {
    pub tx: async_mpsc::UnboundedSender<WorkerCommand>,
    pub done_rx: mpsc::Receiver<()>,
    pub join: Option<std::thread::JoinHandle<()>>,
}

impl WorkerHandle {
    /// Signals the worker to stop and waits briefly for exit without blocking indefinitely.
    /// Returns `true` if the worker thread was confirmed to exit and join.
    pub fn stop_and_wait(&mut self, grace: Duration) -> bool {
        let _ = self.tx.send(WorkerCommand::Stop);
        let exited = self.done_rx.recv_timeout(grace).is_ok() || self.join.is_none();
        if exited && let Some(join) = self.join.take() {
            let _ = join.join();
        }
        exited
    }
}

/// HTTP client talking to a `trk-server` `/v1` API.
pub struct TrkHttp {
    http: reqwest::Client,
    base: String,
    token: Option<String>,
}

struct ParsedServerError {
    err: ClientError,
    store_id: Option<String>,
    /// True only when the response body parsed as `trk-server`'s JSON error format
    /// `{"error": "...", ...}` (not an HTML page from a proxy or load balancer).
    is_trk_json: bool,
}

struct RemoteRunDetail {
    run_id: i64,
    attempt_tokens: Vec<(i32, String)>,
}

enum ChildDrainOutcome {
    AllOk,
    Retryable(ClientError),
    Permanent,
}

impl ParsedServerError {
    /// Converts a non-`trk-server` proxy 404 (e.g. HTML 404 during a rolling deploy) into a
    /// retryable 503 so stray proxy 404s on `/v1/stats`, `/runs`, `/attempts`, or `metrics:intern`
    /// do not abort `finish()` immediately.
    fn into_client_error(self) -> ClientError {
        if !self.is_trk_json && matches!(&self.err, ClientError::Server { status: 404, .. }) {
            return ClientError::Server {
                status: StatusCode::SERVICE_UNAVAILABLE.as_u16(),
                code: "ProxyNotFound".into(),
                message: format!("non-API 404 response (likely transient proxy error): {}", self.err),
                retry_after: None,
            };
        }
        self.err
    }
}

impl TrkHttp {
    pub fn new(server: &str, token: Option<String>) -> Result<Self> {
        let base = validate_server_url(server)?;
        let http = trk_core::http::build_client(&base, Duration::from_secs(5), Some(Duration::from_secs(30)))
            .map_err(ClientError::Uploader)?;
        Ok(Self { http, base, token: token.filter(|t| !t.is_empty()) })
    }

    fn request(&self, method: Method, path: &str, expected_store_id: Option<&str>) -> reqwest::RequestBuilder {
        let url = format!("{}{path}", self.base);
        let mut req = self.http.request(method, url);
        if let Some(tok) = &self.token {
            req = req.header(header::AUTHORIZATION, format!("Bearer {tok}"));
        }
        if let Some(sid) = expected_store_id {
            req = req.header(headers::STORE_ID, sid);
        }
        req
    }

    fn header_store_id(resp: &reqwest::Response) -> Option<String> {
        resp.headers().get(headers::STORE_ID).and_then(|v| v.to_str().ok()).filter(|s| !s.is_empty()).map(str::to_owned)
    }

    async fn parse_error(resp: reqwest::Response) -> ParsedServerError {
        let status = resp.status();
        let header_retry = parse_retry_after(resp.headers());
        let header_sid = Self::header_store_id(&resp);
        let text = resp.text().await.unwrap_or_default();
        if let Ok(v) = serde_json::from_str::<serde_json::Value>(&text)
            && let Some(code_str) = v.get("error").and_then(|e| e.as_str())
        {
            let code = code_str.to_owned();
            let message = v["message"].as_str().unwrap_or(&text).to_owned();
            let body_retry = v["retry_after_ms"].as_u64().map(Duration::from_millis);
            let body_sid = v["store_id"].as_str().filter(|s| !s.is_empty()).map(str::to_owned);
            return ParsedServerError {
                err: ClientError::Server {
                    status: status.as_u16(),
                    code,
                    message,
                    retry_after: header_retry.or(body_retry).map(|d| d.min(MAX_RETRY_AFTER)),
                },
                store_id: header_sid.or(body_sid),
                is_trk_json: true,
            };
        }
        ParsedServerError {
            err: ClientError::Server {
                status: status.as_u16(),
                code: status.canonical_reason().unwrap_or("Error").to_owned(),
                message: text,
                retry_after: header_retry.map(|d| d.min(MAX_RETRY_AFTER)),
            },
            store_id: header_sid,
            is_trk_json: false,
        }
    }

    async fn send_json<Req: serde::Serialize, Resp: serde::de::DeserializeOwned>(
        &self,
        method: Method,
        path: &str,
        expected_store_id: Option<&str>,
        body: &Req,
    ) -> std::result::Result<(Resp, Option<String>), ParsedServerError> {
        let resp = self
            .request(method, path, expected_store_id)
            .header(header::CONTENT_TYPE, "application/json")
            .json(body)
            .send()
            .await
            .map_err(|e| ParsedServerError { err: e.into(), store_id: None, is_trk_json: false })?;
        let sid = Self::header_store_id(&resp);
        if !resp.status().is_success() {
            return Err(Self::parse_error(resp).await);
        }
        let parsed = resp.json::<Resp>().await.map_err(|e| ParsedServerError {
            err: e.into(),
            store_id: sid.clone(),
            is_trk_json: false,
        })?;
        Ok((parsed, sid))
    }

    /// Queries `/v1/stats` to discover the server's stable `store_id`.
    pub async fn fetch_store_id(&self) -> Result<Option<String>> {
        let resp = self.request(Method::GET, "/v1/stats", None).send().await?;
        let header_sid = Self::header_store_id(&resp);
        if !resp.status().is_success() {
            return Err(Self::parse_error(resp).await.into_client_error());
        }
        let body: serde_json::Value = resp.json().await?;
        let body_sid = body["store_id"].as_str().filter(|s| !s.is_empty()).map(str::to_owned);
        Ok(header_sid.or(body_sid))
    }

    /// Probes `GET /v1/projects/{p}/runs/{r}` and returns `Ok(Some(RemoteRunDetail))` when the
    /// run exists, `Ok(None)` when `trk-server` returns 404, or `Err` on transport/proxy failure.
    async fn fetch_remote_run_detail(
        &self,
        meta: &SpoolMeta,
        expected_store_id: Option<&str>,
    ) -> Result<Option<RemoteRunDetail>> {
        let path = format!("/v1/projects/{}/runs/{}", meta.project, meta.run_name);
        let resp = self.request(Method::GET, &path, expected_store_id).send().await?;
        if resp.status().is_success() {
            let body: serde_json::Value = resp.json().await?;
            let Some(run_id) = body["run"]["id"].as_i64() else {
                return Ok(None);
            };
            let attempt_tokens = body["attempts"]
                .as_array()
                .map(|arr| {
                    arr.iter()
                        .filter_map(|a| {
                            let id = a["id"].as_i64()? as i32;
                            let tok = a["client_token"].as_str()?.to_owned();
                            Some((id, tok))
                        })
                        .collect()
                })
                .unwrap_or_default();
            return Ok(Some(RemoteRunDetail { run_id, attempt_tokens }));
        }
        let pe = Self::parse_error(resp).await;
        if pe.is_trk_json && matches!(&pe.err, ClientError::Server { status: 404, .. }) {
            return Ok(None);
        }
        Err(pe.into_client_error())
    }

    /// Runs the idempotent run -> attempt -> writer handshake if not already persisted in `meta`.
    async fn ensure_handshake(
        &self,
        spool_dir: &Path,
        meta: &mut SpoolMeta,
        started_at: Option<i64>,
    ) -> std::result::Result<(), ParsedServerError> {
        if meta.run_id.is_some() && meta.attempt_id.is_some() && meta.writer_id.is_some() {
            return Ok(());
        }
        let expected_sid = meta.store_id.clone();

        if meta.run_id.is_none() {
            let create_run = CreateRun {
                name: meta.run_name.clone(),
                display_name: meta.display_name.clone(),
                notes: meta.notes.clone(),
                group: meta.group.clone(),
                tags: meta.tags.clone(),
                config: meta.config.clone(),
                git_sha: meta.git_sha.clone(),
                git_dirty: meta.git_dirty,
                command: meta.command.clone(),
                host_meta: meta.host_meta.clone(),
                history_parent: meta.fork_from.clone(),
                checkpoint_inputs: meta.checkpoint_inputs.clone(),
                ..CreateRun::default()
            };
            let run_path = format!("/v1/projects/{}/runs", meta.project);
            let (created, sid): (CreatedRun, Option<String>) =
                self.send_json(Method::POST, &run_path, expected_sid.as_deref(), &create_run).await?;
            meta.run_id = Some(created.run_id);
            if let Some(sid) = sid {
                meta.store_id = Some(sid);
            }
        }

        if meta.attempt_id.is_none() {
            let attempt_spec = AttemptSpec {
                client_attempt_token: Some(meta.client_attempt_token.clone()),
                started_at,
                ..AttemptSpec::default()
            };
            let attempts_path = format!("/v1/projects/{}/runs/{}/attempts", meta.project, meta.run_name);
            let (attempt, sid): (AttemptCreated, Option<String>) =
                self.send_json(Method::POST, &attempts_path, meta.store_id.as_deref(), &attempt_spec).await?;
            meta.attempt_id = Some(attempt.attempt_id);
            meta.run_finished = false;
            if let Some(sid) = sid {
                meta.store_id = Some(sid);
            }
        }

        if meta.writer_id.is_none() {
            let attempt_id = meta.attempt_id.expect("attempt_id set above");
            let writer_spec = WriterSpec { label: meta.writer_label.clone(), ..WriterSpec::default() };
            let writers_path =
                format!("/v1/projects/{}/runs/{}/attempts/{attempt_id}/writers", meta.project, meta.run_name);
            let (writer, sid): (WriterCreated, Option<String>) =
                self.send_json(Method::POST, &writers_path, meta.store_id.as_deref(), &writer_spec).await?;
            meta.writer_id = Some(writer.writer_id);
            if let Some(sid) = sid {
                meta.store_id = Some(sid);
            }
        }

        save_meta(spool_dir, meta).map_err(|e| ParsedServerError { err: e, store_id: None, is_trk_json: false })?;
        Ok(())
    }

    /// Registers one [`SchemaOrPlacementSpec`] on the run and caches its server-assigned ID.
    async fn register_schema(
        &self,
        meta: &mut SpoolMeta,
        spec: &SchemaOrPlacementSpec,
    ) -> std::result::Result<u32, ParsedServerError> {
        let key = schema_cache_key(spec);
        if let Some(&id) = meta.schema_ids.get(&key) {
            return Ok(id);
        }
        let path = format!("/v1/projects/{}/runs/{}/schemas", meta.project, meta.run_name);
        let (created, sid): (SchemaCreated, Option<String>) =
            self.send_json(Method::POST, &path, meta.store_id.as_deref(), spec).await?;
        let id = match spec {
            SchemaOrPlacementSpec::Placement { .. } => created.placement_id,
            _ => created.schema_id,
        }
        .ok_or_else(|| ParsedServerError {
            err: ClientError::Uploader(format!("server returned no schema/placement id for {spec:?}")),
            store_id: sid.clone(),
            is_trk_json: false,
        })?;
        if let Some(sid) = sid {
            meta.store_id = Some(sid);
        }
        meta.schema_ids.insert(key, id);
        Ok(id)
    }

    /// Ensures every schema and placement referenced by `records` is registered on the server.
    async fn ensure_schemas(
        &self,
        spool_dir: &Path,
        meta: &mut SpoolMeta,
        records: &[WalRecord],
    ) -> std::result::Result<(), ParsedServerError> {
        let mut pending: Vec<SchemaOrPlacementSpec> = Vec::new();
        let mut seen: BTreeSet<String> = BTreeSet::new();
        for rec in records {
            for fc in &rec.fixed_counts {
                let k = schema_cache_key(&fc.spec);
                if !meta.schema_ids.contains_key(&k) && seen.insert(k) {
                    pending.push(fc.spec.clone());
                }
                if let Some(logical) = &fc.placement {
                    let pspec = SchemaOrPlacementSpec::Placement { logical: logical.clone() };
                    let pk = schema_cache_key(&pspec);
                    if !meta.schema_ids.contains_key(&pk) && seen.insert(pk) {
                        pending.push(pspec);
                    }
                }
            }
        }
        if pending.is_empty() {
            return Ok(());
        }
        for spec in &pending {
            self.register_schema(meta, spec).await?;
        }
        save_meta(spool_dir, meta).map_err(|e| ParsedServerError { err: e, store_id: None, is_trk_json: false })?;
        Ok(())
    }

    /// Interns one slice of `(name, kind, is_wall)` metrics, bisecting on 413 (payload too large) and
    /// isolating individual permanently rejected metrics (only on genuine `trk-server` JSON
    /// `400`/`422 Invalid`, NEVER on HTML proxy errors) into `meta.rejected_metrics`.
    async fn intern_slice(
        &self,
        meta: &mut SpoolMeta,
        items: &[(String, MetricKind, bool)],
        rejected_reasons: &mut Vec<String>,
    ) -> std::result::Result<(), ParsedServerError> {
        if items.is_empty() {
            return Ok(());
        }
        let path = format!("/v1/projects/{}/metrics:intern", meta.project);
        let mut stack: Vec<(usize, usize)> = Vec::new();
        for start in (0..items.len()).step_by(MAX_INTERN_CHUNK) {
            stack.push((start, (start + MAX_INTERN_CHUNK).min(items.len())));
        }
        stack.reverse();

        while let Some((start, end)) = stack.pop() {
            let slice = &items[start..end];
            let metrics: Vec<MetricSpec> = slice
                .iter()
                .map(|(name, kind, is_wall)| match kind {
                    MetricKind::FixedCounts => MetricSpec::fixed_counts(name),
                    _ if *is_wall => MetricSpec::wall_time(name),
                    _ => MetricSpec::scalar(name),
                })
                .collect();
            match self
                .send_json::<InternRequest, InternResponse>(
                    Method::POST,
                    &path,
                    meta.store_id.as_deref(),
                    &InternRequest { metrics },
                )
                .await
            {
                Ok((resp, sid)) => {
                    if resp.ids.len() != slice.len() {
                        return Err(ParsedServerError {
                            err: ClientError::Uploader(format!(
                                "metrics:intern returned {} ids for {} names",
                                resp.ids.len(),
                                slice.len()
                            )),
                            store_id: sid,
                            is_trk_json: false,
                        });
                    }
                    if let Some(sid) = sid {
                        meta.store_id = Some(sid);
                    }
                    for ((name, _kind, is_wall), id) in slice.iter().zip(resp.ids) {
                        meta.metric_ids.insert(name.clone(), id);
                        let clock = if *is_wall { MetricClock::WallTime } else { MetricClock::Step };
                        meta.metric_clocks.entry(name.clone()).or_insert(clock);
                    }
                }
                Err(pe) if matches!(&pe.err, ClientError::Server { status: 413, .. }) && slice.len() > 1 => {
                    let mid = start + slice.len() / 2;
                    stack.push((mid, end));
                    stack.push((start, mid));
                }
                Err(pe) if is_trk_server_invalid(&pe) => {
                    if slice.len() > 1 {
                        let mid = start + slice.len() / 2;
                        stack.push((mid, end));
                        stack.push((start, mid));
                    } else {
                        let name = &slice[0].0;
                        meta.rejected_metrics.insert(name.clone());
                        rejected_reasons.push(format!("metric '{name}' rejected: {}", pe.err));
                    }
                }
                Err(pe) => return Err(pe),
            }
        }
        Ok(())
    }

    /// Interns any metric names present in `records` not yet cached in `meta.metric_ids` or
    /// `meta.rejected_metrics`. Returns any newly recorded per-metric rejection messages.
    async fn intern_missing(
        &self,
        spool_dir: &Path,
        meta: &mut SpoolMeta,
        records: &[WalRecord],
    ) -> std::result::Result<Vec<String>, ParsedServerError> {
        let mut missing: BTreeMap<String, (MetricKind, bool)> = BTreeMap::new();
        for rec in records {
            let is_wall = rec.step.is_none() && rec.time_ms.is_some();
            for (name, _) in &rec.points {
                if !meta.metric_ids.contains_key(name.as_str()) && !meta.rejected_metrics.contains(name.as_str()) {
                    missing.entry(name.clone()).or_insert((MetricKind::Scalar, is_wall));
                }
            }
            for fc in &rec.fixed_counts {
                if !meta.metric_ids.contains_key(fc.metric.as_str())
                    && !meta.rejected_metrics.contains(fc.metric.as_str())
                {
                    missing.entry(fc.metric.clone()).or_insert((MetricKind::FixedCounts, false));
                }
            }
        }
        if missing.is_empty() {
            return Ok(Vec::new());
        }
        let items: Vec<(String, MetricKind, bool)> = missing.into_iter().map(|(k, (mk, w))| (k, mk, w)).collect();
        let mut rejected_reasons = Vec::new();
        self.intern_slice(meta, &items, &mut rejected_reasons).await?;
        save_meta(spool_dir, meta).map_err(|e| ParsedServerError { err: e, store_id: None, is_trk_json: false })?;
        Ok(rejected_reasons)
    }

    /// Uploads one encoded TRKB binary batch frame.
    async fn upload_frame(
        &self,
        meta: &SpoolMeta,
        body: Vec<u8>,
    ) -> std::result::Result<(Receipt, Option<String>), ParsedServerError> {
        let path = format!("/v1/projects/{}/runs/{}/batches", meta.project, meta.run_name);
        let resp = self
            .request(Method::POST, &path, meta.store_id.as_deref())
            .header(header::CONTENT_TYPE, frame::CONTENT_TYPE)
            .body(body)
            .send()
            .await
            .map_err(|e| ParsedServerError { err: e.into(), store_id: None, is_trk_json: false })?;
        let sid = Self::header_store_id(&resp);
        if !resp.status().is_success() {
            return Err(Self::parse_error(resp).await);
        }
        let receipt = resp.json::<Receipt>().await.map_err(|e| ParsedServerError {
            err: e.into(),
            store_id: sid.clone(),
            is_trk_json: false,
        })?;
        Ok((receipt, sid))
    }

    /// Patches the run's state (`Running` or `Finished`) on the server.
    async fn patch_run_state(
        &self,
        meta: &SpoolMeta,
        state: RunState,
    ) -> std::result::Result<Option<String>, ParsedServerError> {
        let path = format!("/v1/projects/{}/runs/{}", meta.project, meta.run_name);
        let patch = PatchRun { state: Some(state), ..PatchRun::default() };
        let resp = self
            .request(Method::PATCH, &path, meta.store_id.as_deref())
            .header(header::CONTENT_TYPE, "application/json")
            .json(&patch)
            .send()
            .await
            .map_err(|e| ParsedServerError { err: e.into(), store_id: None, is_trk_json: false })?;
        let sid = Self::header_store_id(&resp);
        if !resp.status().is_success() {
            return Err(Self::parse_error(resp).await);
        }
        Ok(sid)
    }

    /// Registers a dedicated `WriterRole::Hardware` writer for off-thread system/GPU telemetry.
    async fn ensure_hw_writer(
        &self,
        spool_dir: &Path,
        meta: &mut SpoolMeta,
    ) -> std::result::Result<i32, ParsedServerError> {
        if let Some(id) = meta.hw_writer_id {
            return Ok(id);
        }
        let attempt_id = meta.attempt_id.expect("attempt_id set by handshake");
        let writer_spec = WriterSpec {
            label: format!("{}/hw", meta.writer_label),
            role: WriterRole::Hardware,
            ..WriterSpec::default()
        };
        let path = format!("/v1/projects/{}/runs/{}/attempts/{attempt_id}/writers", meta.project, meta.run_name);
        let (created, sid): (WriterCreated, Option<String>) =
            self.send_json(Method::POST, &path, meta.store_id.as_deref(), &writer_spec).await?;
        meta.hw_writer_id = Some(created.writer_id);
        if let Some(sid) = sid {
            meta.store_id = Some(sid);
        }
        save_meta(spool_dir, meta).map_err(|e| ParsedServerError { err: e, store_id: None, is_trk_json: false })?;
        Ok(created.writer_id)
    }

    /// Registers a histogram/routing/placement schema on the run and caches its server ID in `meta`.
    async fn ensure_schema(
        &self,
        spool_dir: &Path,
        meta: &mut SpoolMeta,
        spec: &SchemaOrPlacementSpec,
    ) -> std::result::Result<u32, ParsedServerError> {
        let key = schema_cache_key(spec);
        if let Some(&id) = meta.schema_ids.get(&key) {
            return Ok(id);
        }
        let id = self.register_schema(meta, spec).await?;
        save_meta(spool_dir, meta).map_err(|e| ParsedServerError { err: e, store_id: None, is_trk_json: false })?;
        Ok(id)
    }

    /// Interns an explicit [`MetricSpec`] (used by `define_metric` and `FixedCounts` metrics).
    async fn intern_metric_spec(
        &self,
        spool_dir: &Path,
        meta: &mut SpoolMeta,
        spec: MetricSpec,
    ) -> std::result::Result<i32, ParsedServerError> {
        let name = spec.name.clone();
        let path = format!("/v1/projects/{}/metrics:intern", meta.project);
        let (resp, sid): (InternResponse, Option<String>) = self
            .send_json(Method::POST, &path, meta.store_id.as_deref(), &InternRequest { metrics: vec![spec] })
            .await?;
        let id = *resp.ids.first().ok_or_else(|| ParsedServerError {
            err: ClientError::Invalid("metrics:intern returned empty id list".into()),
            store_id: sid.clone(),
            is_trk_json: false,
        })?;
        meta.metric_ids.insert(name, id);
        if let Some(sid) = sid {
            meta.store_id = Some(sid);
        }
        save_meta(spool_dir, meta).map_err(|e| ParsedServerError { err: e, store_id: None, is_trk_json: false })?;
        Ok(id)
    }

    /// Sends `POST .../heartbeat` and returns `(HeartbeatResponse, store_id)`.
    async fn send_heartbeat(
        &self,
        meta: &SpoolMeta,
        step_finalized: Option<i64>,
    ) -> std::result::Result<(HeartbeatResponse, Option<String>), ParsedServerError> {
        let writer = meta.writer_id.ok_or_else(|| ParsedServerError {
            err: ClientError::Invalid("cannot send heartbeat before writer handshake".into()),
            store_id: None,
            is_trk_json: false,
        })?;
        let path = format!("/v1/projects/{}/runs/{}/heartbeat", meta.project, meta.run_name);
        self.send_json(Method::POST, &path, meta.store_id.as_deref(), &Heartbeat { writer, step_finalized }).await
    }
}

pub fn normalize_server(server: &str) -> String {
    server.trim().trim_end_matches('/').to_owned()
}

pub fn validate_server_url(server: &str) -> Result<String> {
    let normalized = normalize_server(server);
    if normalized.is_empty() {
        return Err(ClientError::Invalid("server URL cannot be empty".into()));
    }
    let parsed = url::Url::parse(&normalized)
        .map_err(|e| ClientError::Invalid(format!("invalid server URL '{normalized}': {e}")))?;
    if !matches!(parsed.scheme(), "http" | "https") {
        return Err(ClientError::Invalid(format!(
            "server URL must use http:// or https:// (got '{}')",
            parsed.scheme()
        )));
    }
    if parsed.host_str().is_none() {
        return Err(ClientError::Invalid(format!("server URL '{normalized}' is missing a host")));
    }
    Ok(normalized)
}

fn parse_retry_after(headers: &header::HeaderMap) -> Option<Duration> {
    let raw = headers.get(header::RETRY_AFTER)?.to_str().ok()?.trim();
    raw.parse::<u64>().ok().map(Duration::from_secs)
}

/// An encoded TRKB batch kept across retries so the exact `(attempt, writer, seq)` and BLAKE3
/// digest are preserved even if new WAL records are appended while retrying.
struct PreparedBatch {
    start_offset: u64,
    end_offset: u64,
    last_seq: u64,
    record_count: u64,
    uploaded_records: u64,
    quarantined_records: u64,
    uploaded_points: u64,
    dropped_points: u64,
    total_points: u64,
    frame_bytes: Vec<u8>,
}

/// Stateful uploader engine shared by the background worker and one-shot `sync_spool`.
struct UploadEngine {
    spool_dir: PathBuf,
    target_server: String,
    token: Option<String>,
    http: TrkHttp,
    meta: SpoolMeta,
    cursor: SpoolCursor,
    batch_plan: BTreeMap<u64, PlannedBatch>,
    store_batch_plan: BTreeMap<u64, PlannedBatch>,
    in_flight: Option<PreparedBatch>,
    batch_record_cap: Option<usize>,
    store_checked: bool,
    plan_loaded: bool,
    /// True when this open changed servers (or had a store mismatch) and has not yet checked the
    /// target store; used to gate early `flush()` completion without blocking empty/unchanged spools.
    needs_move_check: bool,
    /// True when driven by a live `RunHandle` background thread (as opposed to one-shot `sync_spool`).
    is_live_writer: bool,
    /// Attempt tokens already confirmed to exist on the current server store.
    confirmed_store_tokens: BTreeSet<String>,
    /// Cached promotions from an unconfirmed older token to a newer token on the current store,
    /// avoiding repeated `GET /runs/{r}` lookups on every batch of a merged backlog.
    merged_tokens: BTreeMap<String, String>,
    /// Parent's ordered attempt tokens when draining a `fork-*` child spool, so an offline child
    /// follows the same promotion order as its parent even across multiple restarts.
    parent_tokens: Vec<String>,
    shared: Option<Arc<SharedProgress>>,
    uploaded_records: u64,
    uploaded_points: u64,
    session_quarantined_records: u64,
    session_dropped_points: u64,
    duplicates: u64,
    truncated_tail_bytes: u64,
    last_snapshot: Option<i64>,
    last_error: Option<String>,
    /// Persistent summary of any rejected metrics / quarantined records so `finish()` and
    /// `sync_spool()` never report a clean `last_error: None` after dropping data.
    rejected_error: Option<String>,
    /// Persistent error from draining `fork-*` child spools (never cleared by `finish_run`).
    child_error: Option<String>,
    run_finished: bool,
    hw_seq: i64,
}

impl UploadEngine {
    fn open(
        spool_dir: PathBuf,
        server_override: Option<&str>,
        token: Option<String>,
        needs_store_check: bool,
        retry_rejected_metrics: bool,
        is_live_writer: bool,
        shared: Option<Arc<SharedProgress>>,
    ) -> Result<Self> {
        let mut meta = load_meta(&spool_dir)?;
        if retry_rejected_metrics && !meta.rejected_metrics.is_empty() {
            meta.rejected_metrics.clear();
            save_meta(&spool_dir, &meta)?;
        }
        let raw_target = server_override.unwrap_or(&meta.server);
        let target_server = validate_server_url(raw_target)?;
        let cursor = load_cursor_checked(&spool_dir)?;
        let batch_plan = load_batch_plan(&spool_dir, None)?;
        let http = TrkHttp::new(&target_server, token.clone())?;

        let server_differs = normalize_server(&meta.server) != target_server;
        let cursor_store_mismatch = cursor.acked_offset > 0 && cursor.store_id != meta.store_id;
        let needs_move_check = needs_store_check || server_differs || cursor_store_mismatch;
        let store_checked = !(needs_move_check || meta.run_id.is_none() || meta.store_id.is_none());
        let parent_tokens = root_spool_tokens(&spool_dir);

        let rejected_error = if !meta.rejected_metrics.is_empty() {
            let names: Vec<&str> = meta.rejected_metrics.iter().map(String::as_str).collect();
            Some(format!("rejected metric(s): {}", names.join(", ")))
        } else {
            None
        };

        Ok(Self {
            spool_dir,
            target_server,
            token,
            http,
            meta,
            cursor,
            batch_plan,
            store_batch_plan: BTreeMap::new(),
            in_flight: None,
            batch_record_cap: None,
            store_checked,
            plan_loaded: false,
            needs_move_check,
            is_live_writer,
            confirmed_store_tokens: BTreeSet::new(),
            merged_tokens: BTreeMap::new(),
            parent_tokens,
            shared,
            uploaded_records: 0,
            uploaded_points: 0,
            session_quarantined_records: 0,
            session_dropped_points: 0,
            duplicates: 0,
            truncated_tail_bytes: 0,
            last_snapshot: None,
            last_error: rejected_error.clone(),
            rejected_error,
            child_error: None,
            run_finished: false,
            hw_seq: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(1_000_000, |d| d.as_micros().min(i64::MAX as u128) as i64),
        })
    }

    /// Batch boundaries this store has already seen win over boundaries cut for other stores.
    fn plan_key(&self) -> String {
        self.meta.store_id.clone().unwrap_or_else(|| self.target_server.clone())
    }

    fn reload_batch_plan(&mut self) -> Result<()> {
        let key = self.plan_key();
        self.batch_plan = load_batch_plan(&self.spool_dir, None)?;
        self.batch_plan.extend(load_batch_plan(&self.spool_dir, Some(&self.target_server))?);
        self.store_batch_plan = load_batch_plan(&self.spool_dir, Some(&key))?;
        self.batch_plan.extend(self.store_batch_plan.iter().map(|(&k, &v)| (k, v)));
        self.plan_loaded = true;
        Ok(())
    }

    fn effective_last_error(&self) -> Option<String> {
        self.child_error.clone().or_else(|| self.last_error.clone()).or_else(|| self.rejected_error.clone())
    }

    fn record_rejection(&mut self, msg: String) {
        self.rejected_error = Some(msg.clone());
        self.last_error = Some(msg);
    }

    fn sync_shared(&self) {
        if let Some(sh) = &self.shared {
            sh.acked_seq.store(self.cursor.acked_seq, Ordering::Release);
            sh.acked_offset.store(self.cursor.acked_offset, Ordering::Release);
            sh.acked_points.store(self.cursor.acked_points, Ordering::Release);
            sh.uploaded_records.store(self.uploaded_records, Ordering::Release);
            sh.uploaded_points.store(self.uploaded_points, Ordering::Release);
            sh.duplicates.store(self.duplicates, Ordering::Release);
            sh.truncated_tail_bytes.store(self.truncated_tail_bytes, Ordering::Release);
            sh.quarantined_records.store(self.cursor.quarantined_records, Ordering::Release);
            sh.dropped_points.store(self.cursor.dropped_points, Ordering::Release);
            sh.run_finished.store(self.run_finished, Ordering::Release);
            sh.last_snapshot.store(self.last_snapshot.unwrap_or(NO_SNAPSHOT), Ordering::Release);
            sh.set_last_error(self.effective_last_error());
        }
    }

    fn snapshot_current_store_progress(&mut self) {
        if let Some(sid) = self.cursor.store_id.clone() {
            let prev = self.cursor.per_store.get(&sid).cloned();
            let same_meta = self.meta.store_id.as_deref() == Some(sid.as_str());
            let entry = StoreProgress {
                acked_seq: self.cursor.acked_seq,
                acked_offset: self.cursor.acked_offset,
                acked_points: self.cursor.acked_points,
                quarantined_records: self.cursor.quarantined_records,
                dropped_points: self.cursor.dropped_points,
                run_id: if same_meta { self.meta.run_id } else { prev.as_ref().and_then(|p| p.run_id) },
                attempt_id: if same_meta { self.meta.attempt_id } else { prev.as_ref().and_then(|p| p.attempt_id) },
                attempt_token: if same_meta && self.meta.attempt_id.is_some() {
                    Some(self.meta.client_attempt_token.clone())
                } else {
                    prev.as_ref().and_then(|p| p.attempt_token.clone())
                },
                writer_id: if same_meta { self.meta.writer_id } else { prev.as_ref().and_then(|p| p.writer_id) },
                metric_ids: if same_meta {
                    self.meta.metric_ids.clone()
                } else {
                    prev.as_ref().map(|p| p.metric_ids.clone()).unwrap_or_default()
                },
                schema_ids: if same_meta {
                    self.meta.schema_ids.clone()
                } else {
                    prev.as_ref().map(|p| p.schema_ids.clone()).unwrap_or_default()
                },
                rejected_metrics: if same_meta {
                    self.meta.rejected_metrics.clone()
                } else {
                    prev.as_ref().map(|p| p.rejected_metrics.clone()).unwrap_or_default()
                },
                run_finished: if same_meta {
                    self.meta.run_finished || self.meta.reopen_running
                } else {
                    prev.as_ref().is_some_and(|p| p.run_finished)
                },
            };
            self.cursor.per_store.insert(sid, entry);
        }
    }

    /// Crash-safe store switch or reset: preserves `batches.log` (so returning to a prior store
    /// cuts byte-identical frames), saves the outgoing store's cursor into `cursor.per_store`,
    /// restores the incoming store's saved cursor if previously seen (verifying `attempt_token`
    /// matches before reusing `attempt_id`), writes `cursor.json` FIRST, and then updates `meta.json`.
    fn switch_to_store(&mut self, new_store_id: Option<String>) -> Result<()> {
        self.in_flight = None;
        self.batch_record_cap = None;
        self.confirmed_store_tokens.clear();
        self.merged_tokens.clear();
        self.snapshot_current_store_progress();

        let restored = new_store_id.as_deref().and_then(|sid| self.cursor.per_store.get(sid).cloned());
        if let Some(prev) = restored {
            self.cursor.acked_seq = prev.acked_seq;
            self.cursor.acked_offset = prev.acked_offset;
            self.cursor.acked_points = prev.acked_points;
            self.cursor.quarantined_records = prev.quarantined_records;
            self.cursor.dropped_points = prev.dropped_points;
            self.cursor.store_id = new_store_id.clone();
            save_cursor(&self.spool_dir, &self.cursor)?;

            self.meta.server = self.target_server.clone();
            self.meta.store_id = new_store_id;
            self.meta.run_id = prev.run_id;
            let same_token = prev.attempt_token.as_deref() == Some(self.meta.client_attempt_token.as_str());
            if same_token {
                self.meta.attempt_id = prev.attempt_id;
                if self.is_live_writer && prev.run_finished {
                    // Returning to a store where this run was previously `finished` (e.g. after a
                    // detour `trk sync` to B): mark `reopen_running = true` so the run returns to
                    // `running` while logging on this store!
                    self.meta.run_finished = false;
                    self.meta.reopen_running = true;
                } else {
                    self.meta.run_finished = prev.run_finished && !self.meta.reopen_running;
                }
            } else {
                self.meta.attempt_id = None;
                self.meta.run_finished = false;
                if self.is_live_writer && prev.run_finished {
                    self.meta.reopen_running = true;
                }
            }
            self.meta.writer_id = prev.writer_id;
            self.meta.hw_writer_id = None;
            self.meta.schema_ids.clear();
            self.meta.metric_ids = prev.metric_ids;
            self.meta.schema_ids = prev.schema_ids;
            self.meta.rejected_metrics = prev.rejected_metrics;
            save_meta(&self.spool_dir, &self.meta)?;
            self.run_finished = false;
        } else {
            self.cursor.acked_seq = 0;
            self.cursor.acked_offset = 0;
            self.cursor.acked_points = 0;
            self.cursor.quarantined_records = 0;
            self.cursor.dropped_points = 0;
            self.cursor.store_id = new_store_id.clone();
            save_cursor(&self.spool_dir, &self.cursor)?;

            self.meta.server = self.target_server.clone();
            self.meta.clear_server_state();
            self.meta.store_id = new_store_id;
            save_meta(&self.spool_dir, &self.meta)?;
            self.run_finished = false;
        }
        self.rejected_error = if !self.meta.rejected_metrics.is_empty() {
            let names: Vec<&str> = self.meta.rejected_metrics.iter().map(String::as_str).collect();
            Some(format!("rejected metric(s): {}", names.join(", ")))
        } else {
            None
        };
        self.reload_batch_plan()?;
        self.sync_shared();
        Ok(())
    }

    /// Confirms whether `target_server` serves the same store identity as our cached metadata and
    /// cursor. Whenever the URL changed and either local or remote `store_id` is absent, verifies
    /// `run_id`, attempt token, AND `(writer_id, writer_label)` before keeping the cursor.
    async fn ensure_store_identity(&mut self) -> Result<()> {
        if self.store_checked {
            if !self.plan_loaded {
                self.reload_batch_plan()?;
            }
            return Ok(());
        }
        let remote_sid = self.http.fetch_store_id().await?;
        let url_changed = normalize_server(&self.meta.server) != self.target_server;

        let cursor_known_different = match (&self.cursor.store_id, &remote_sid) {
            (Some(old), Some(new)) => old != new,
            _ => false,
        };
        let meta_known_different = match (&self.meta.store_id, &remote_sid) {
            (Some(old), Some(new)) => old != new,
            _ => false,
        };
        let unknown_after_switch = self.cursor.store_id.is_none()
            && self.meta.store_id.is_none()
            && self.cursor.acked_offset > 0
            && self.meta.run_id.is_none();

        let unverified_server_move = url_changed
            && (self.cursor.acked_offset > 0 || self.meta.run_id.is_some())
            && (self.cursor.store_id.is_none() || self.meta.store_id.is_none() || remote_sid.is_none());

        if cursor_known_different || meta_known_different || unknown_after_switch || unverified_server_move {
            tracing::info!(
                old_meta_store = ?self.meta.store_id,
                old_cursor_store = ?self.cursor.store_id,
                new_store = ?remote_sid,
                "switching spool state to target server store_id"
            );
            self.switch_to_store(remote_sid)?;
        } else {
            let mut meta_changed = false;
            if let Some(ref sid) = remote_sid
                && self.meta.store_id.as_deref() != Some(sid.as_str())
            {
                self.meta.store_id = Some(sid.clone());
                meta_changed = true;
            }
            if url_changed {
                self.meta.server = self.target_server.clone();
                meta_changed = true;
            }
            if meta_changed {
                save_meta(&self.spool_dir, &self.meta)?;
            }
            if let Some(sid) = remote_sid
                && self.cursor.store_id.as_deref() != Some(sid.as_str())
            {
                self.cursor.store_id = Some(sid);
                self.snapshot_current_store_progress();
                save_cursor(&self.spool_dir, &self.cursor)?;
            }
        }
        self.reload_batch_plan()?;
        self.store_checked = true;
        self.needs_move_check = false;
        Ok(())
    }

    fn snapshot_stats(&self, latest_seq_hint: u64) -> SyncStats {
        if let Some(sh) = &self.shared {
            return sh.snapshot(latest_seq_hint, None);
        }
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
            truncated_tail_bytes: self.truncated_tail_bytes,
            quarantined_records: self.cursor.quarantined_records,
            dropped_points: self.cursor.dropped_points,
            run_finished: self.run_finished,
            last_snapshot: self.last_snapshot,
            last_error: self.effective_last_error(),
        }
    }

    /// Resolves `(max_seq_for_batch, started_at_ms)` for `first_seq` on THIS server store from
    /// the immutable `(from_seq, token, started_at_ms)` history, enforcing the registration-order
    /// guard: never register an old token after a newer one already exists (or when the server
    /// knows neither), so late offline backlogs can never become the newest attempt and hide new data.
    async fn resolve_attempt_for_seq(&mut self, first_seq: u64) -> Result<(Option<u64>, Option<i64>)> {
        let mut history = self.meta.attempt_history();
        // A fork child follows its parent's token order so its backlog lands in the same attempt
        // the parent's backlog did, even if the child's own history skips intermediate tokens.
        if !self.parent_tokens.is_empty() {
            let own = history.iter().rposition(|t| t.from_seq <= first_seq).unwrap_or(0);
            let pos = |tok: &str| self.parent_tokens.iter().rposition(|t| t == tok);
            let at = pos(&history[own].token);
            let mut merged: Vec<crate::spool::TokenTransition> = history[..=own].to_vec();
            let rest = &history[own + 1..];
            let from = at.map_or(self.parent_tokens.len() - 1, |i| i + 1);
            for (i, tok) in self.parent_tokens.iter().enumerate().skip(from) {
                // First own record that belongs to this token or a later one.
                let first = rest.iter().find(|t| pos(&t.token).is_some_and(|p| p >= i));
                merged.push(crate::spool::TokenTransition {
                    from_seq: first.map_or(u64::MAX, |t| t.from_seq),
                    token: tok.clone(),
                    started_at_ms: first.and_then(|t| t.started_at_ms),
                });
            }
            history = merged;
        }
        let idx = history.iter().rposition(|t| t.from_seq <= first_seq).unwrap_or(0);

        let (chosen, max_seq) = if idx + 1 >= history.len() {
            (idx, None)
        } else {
            let cand_tok = &history[idx].token;
            let already_confirmed = self.confirmed_store_tokens.contains(cand_tok)
                || (self.meta.attempt_id.is_some() && self.meta.client_attempt_token == *cand_tok);
            if already_confirmed {
                (idx, Some(history[idx + 1].from_seq - 1))
            } else if let Some(j) =
                self.merged_tokens.get(cand_tok).and_then(|t| history.iter().rposition(|h| h.token == *t))
            {
                let cap = (j + 1 < history.len()).then(|| history[j + 1].from_seq - 1);
                (j, cap)
            } else {
                let known: BTreeSet<String> =
                    match self.http.fetch_remote_run_detail(&self.meta, self.meta.store_id.as_deref()).await? {
                        Some(remote) => remote.attempt_tokens.into_iter().map(|(_, t)| t).collect(),
                        None => BTreeSet::new(),
                    };
                for t in &known {
                    self.confirmed_store_tokens.insert(t.clone());
                }
                if known.contains(cand_tok) {
                    (idx, Some(history[idx + 1].from_seq - 1))
                } else {
                    let chosen = ((idx + 1)..history.len())
                        .find(|&j| known.contains(&history[j].token))
                        .unwrap_or(history.len() - 1);
                    let cap = (chosen + 1 < history.len()).then(|| history[chosen + 1].from_seq - 1);
                    self.merged_tokens.insert(cand_tok.clone(), history[chosen].token.clone());
                    (chosen, cap)
                }
            }
        };

        let effective_token = history[chosen].token.clone();
        let started_at_ms = history[idx].started_at_ms;
        if self.meta.client_attempt_token != effective_token {
            self.meta.client_attempt_token = effective_token;
            self.meta.attempt_id = None;
            self.meta.hw_writer_id = None;
            save_meta(&self.spool_dir, &self.meta)?;
        }
        Ok((max_seq, started_at_ms))
    }

    fn read_next_wal_batch(&self, max_seq: Option<u64>) -> Result<WalBatch> {
        let wal = wal_path(&self.spool_dir);
        let offset = self.cursor.acked_offset;
        if self.batch_record_cap.is_none()
            && let Some(&planned) = self.batch_plan.get(&offset)
            && max_seq.is_none_or(|cap| planned.last_seq <= cap)
            && let Some(batch) = read_wal_exact_range(&wal, planned.start_offset, planned.end_offset)?
            && batch.records.last().is_some_and(|r| r.seq == planned.last_seq)
        {
            return Ok(batch);
        }
        let max_points = self.meta.max_batch_points.clamp(1, frame::MAX_POINTS);
        read_wal_batch(&wal, offset, max_points, MAX_BATCH_APPROX_BYTES, self.batch_record_cap, max_seq)
    }

    /// Quarantines WAL slice `[start_offset..end_offset)` to `quarantine.wal` and advances cursor
    /// (counting points in `acked_points` so cadence math stays accurate).
    fn quarantine_wal_range(
        &mut self,
        start_offset: u64,
        end_offset: u64,
        last_seq: u64,
        rec_count: u64,
        point_count: u64,
        reason: &str,
    ) -> Result<()> {
        tracing::error!(
            last_seq,
            start_offset,
            end_offset,
            rec_count,
            error = reason,
            "quarantining permanently rejected WAL record(s) to quarantine.wal"
        );
        quarantine_wal_slice(&self.spool_dir, start_offset, end_offset)?;
        self.in_flight = None;
        self.batch_record_cap = None;
        self.cursor.acked_seq = self.cursor.acked_seq.max(last_seq);
        self.cursor.acked_offset = end_offset;
        self.cursor.acked_points += point_count;
        self.cursor.quarantined_records += rec_count;
        self.cursor.dropped_points += point_count;
        self.session_quarantined_records += rec_count;
        self.session_dropped_points += point_count;
        if self.cursor.store_id.is_none() {
            self.cursor.store_id = self.meta.store_id.clone();
        }
        self.snapshot_current_store_progress();
        save_cursor(&self.spool_dir, &self.cursor)?;
        self.record_rejection(format!("quarantined {rec_count} record(s) up to seq {last_seq}: {reason}"));
        self.sync_shared();
        Ok(())
    }

    /// Attempts to upload one batch (reusing `in_flight` if a previous attempt failed).
    /// Returns `Ok(true)` if forward progress was made, `Ok(false)` if caught up with the WAL.
    async fn upload_next_batch(&mut self) -> Result<bool> {
        let mut store_reset_once = false;
        let mut reintern_once = false;
        loop {
            self.ensure_store_identity().await?;

            if self.in_flight.is_none() {
                let wal = wal_path(&self.spool_dir);
                let peek = read_wal_batch(&wal, self.cursor.acked_offset, 1, MAX_BATCH_APPROX_BYTES, Some(1), None)?;
                if peek.truncated_tail_bytes > 0 {
                    self.truncated_tail_bytes = peek.truncated_tail_bytes;
                    self.sync_shared();
                }
                if peek.records.is_empty() {
                    if let Some(c) = peek.corruption {
                        return Err(ClientError::Corrupt(format!(
                            "corrupt WAL frame at byte offset {} (next intact frame at byte {}); refusing to finish",
                            c.offset, c.next_valid_offset
                        )));
                    }
                    return Ok(false);
                }
                let first_seq = peek.records[0].seq;
                let (max_seq, attempt_started_at) = match self.resolve_attempt_for_seq(first_seq).await {
                    Ok(res) => res,
                    Err(ClientError::Server { status: 412, code, .. })
                        if code == "StoreMismatch" && !store_reset_once =>
                    {
                        store_reset_once = true;
                        self.store_checked = false;
                        continue;
                    }
                    Err(e) => return Err(e),
                };

                let batch = self.read_next_wal_batch(max_seq)?;
                if batch.truncated_tail_bytes > 0 {
                    self.truncated_tail_bytes = batch.truncated_tail_bytes;
                    self.sync_shared();
                }
                if batch.records.is_empty() {
                    if let Some(c) = batch.corruption {
                        return Err(ClientError::Corrupt(format!(
                            "corrupt WAL frame at byte offset {} (next intact frame at byte {}); refusing to finish",
                            c.offset, c.next_valid_offset
                        )));
                    }
                    return Ok(false);
                }

                let start_offset = batch.start_offset;
                let end_offset = batch.next_offset;
                let rec_count = batch.records.len();
                let last_seq = batch.records.last().expect("non-empty batch").seq;
                let started_at = attempt_started_at.or(batch.records[0].time_ms);

                if let Err(pe) = self.http.ensure_handshake(&self.spool_dir, &mut self.meta, started_at).await {
                    if let Some(new_sid) = confirmed_store_mismatch(&pe, self.meta.store_id.as_deref())
                        && !store_reset_once
                    {
                        store_reset_once = true;
                        self.switch_to_store(Some(new_sid))?;
                        continue;
                    }
                    return Err(pe.into_client_error());
                }
                self.confirmed_store_tokens.insert(self.meta.client_attempt_token.clone());

                // If this spool reopened a finished run with the SAME explicit token, transition
                // the server state back to `running` without creating a separate attempt.
                if self.meta.reopen_running {
                    match self.http.patch_run_state(&self.meta, RunState::Running).await {
                        Ok(_) => {
                            self.meta.reopen_running = false;
                            self.meta.run_finished = false;
                            save_meta(&self.spool_dir, &self.meta)?;
                        }
                        Err(pe) => {
                            if let Some(new_sid) = confirmed_store_mismatch(&pe, self.meta.store_id.as_deref())
                                && !store_reset_once
                            {
                                store_reset_once = true;
                                self.switch_to_store(Some(new_sid))?;
                                continue;
                            }
                            return Err(pe.into_client_error());
                        }
                    }
                }

                // Dispatch `TRKW` WAL v2 extended records directly to their target endpoints.
                if batch.records.len() == 1
                    && let Some(extra) = batch.records[0].extra.clone()
                {
                    let rec_seq = batch.records[0].seq;
                    // Sync WAL and persist batch boundary BEFORE transmitting so power loss after
                    // server ACK cannot discard `spool.wal` and cause `rec_seq` reuse -> 409.
                    sync_wal_file(&self.spool_dir)?;
                    let planned = PlannedBatch { start_offset, end_offset, last_seq };
                    let plan_key = self.plan_key();
                    if self.store_batch_plan.get(&start_offset).copied() != Some(planned) {
                        append_batch_plan(&self.spool_dir, Some(&plan_key), planned)?;
                        self.store_batch_plan.insert(start_offset, planned);
                    }
                    if self.batch_plan.get(&start_offset).copied() != Some(planned) {
                        append_batch_plan(&self.spool_dir, None, planned)?;
                        self.batch_plan.insert(start_offset, planned);
                    }
                    match self.upload_extra_record(rec_seq, *extra).await {
                        Ok(snap) => {
                            if let Some(s) = snap {
                                self.last_snapshot = Some(s);
                            }
                            self.cursor.acked_seq = self.cursor.acked_seq.max(last_seq);
                            self.cursor.acked_offset = end_offset;
                            if self.cursor.store_id.is_none() {
                                self.cursor.store_id = self.meta.store_id.clone();
                            }
                            self.uploaded_records += 1;
                            self.last_error = self.effective_last_error_without_transient();
                            self.snapshot_current_store_progress();
                            save_cursor(&self.spool_dir, &self.cursor)?;
                            self.sync_shared();
                            return Ok(true);
                        }
                        Err(pe) => {
                            if let Some(new_sid) = confirmed_store_mismatch(&pe, self.meta.store_id.as_deref())
                                && !store_reset_once
                            {
                                store_reset_once = true;
                                self.switch_to_store(Some(new_sid))?;
                                continue;
                            }
                            if matches!(&pe.err, ClientError::Server { status: 404, .. }) && !store_reset_once {
                                match self.http.fetch_store_id().await {
                                    Ok(Some(remote_sid))
                                        if self.meta.store_id.as_deref() != Some(remote_sid.as_str()) =>
                                    {
                                        store_reset_once = true;
                                        self.switch_to_store(Some(remote_sid))?;
                                        continue;
                                    }
                                    Ok(Some(_)) => {
                                        match self
                                            .http
                                            .fetch_remote_run_detail(&self.meta, self.meta.store_id.as_deref())
                                            .await
                                        {
                                            Ok(Some(remote))
                                                if self.meta.run_id.is_some_and(|old| old != remote.run_id) =>
                                            {
                                                store_reset_once = true;
                                                self.confirmed_store_tokens.clear();
                                                self.merged_tokens.clear();
                                                self.meta.run_id = Some(remote.run_id);
                                                self.meta.attempt_id = None;
                                                self.meta.writer_id = None;
                                                self.meta.hw_writer_id = None;
                                                self.meta.schema_ids.clear();
                                                save_meta(&self.spool_dir, &self.meta)?;
                                                continue;
                                            }
                                            Ok(None) => {
                                                return Err(ClientError::Server {
                                                    status: StatusCode::NOT_FOUND.as_u16(),
                                                    code: "RunDeleted".into(),
                                                    message: format!(
                                                        "run '{}/{}' no longer exists on server",
                                                        self.meta.project, self.meta.run_name
                                                    ),
                                                    retry_after: None,
                                                });
                                            }
                                            Ok(Some(_)) => {
                                                return Err(ClientError::Server {
                                                    status: StatusCode::SERVICE_UNAVAILABLE.as_u16(),
                                                    code: "TransientNotFound".into(),
                                                    message: "transient 404 while run exists on server".into(),
                                                    retry_after: None,
                                                });
                                            }
                                            Err(e) => return Err(e),
                                        }
                                    }
                                    _ => return Err(pe.into_client_error()),
                                }
                            }
                            if is_uninterned_metric_error(&pe) && !reintern_once {
                                reintern_once = true;
                                self.meta.metric_ids.clear();
                                self.meta.schema_ids.clear();
                                save_meta(&self.spool_dir, &self.meta)?;
                                continue;
                            }
                            if is_trk_server_invalid(&pe) {
                                self.quarantine_wal_range(
                                    start_offset,
                                    end_offset,
                                    last_seq,
                                    1,
                                    0,
                                    &pe.err.to_string(),
                                )?;
                                return Ok(true);
                            }
                            return Err(pe.into_client_error());
                        }
                    }
                }

                if let Err(pe) = self.http.ensure_schemas(&self.spool_dir, &mut self.meta, &batch.records).await {
                    if let Some(new_sid) = confirmed_store_mismatch(&pe, self.meta.store_id.as_deref())
                        && !store_reset_once
                    {
                        store_reset_once = true;
                        self.switch_to_store(Some(new_sid))?;
                        continue;
                    }
                    return Err(pe.into_client_error());
                }

                match self.http.intern_missing(&self.spool_dir, &mut self.meta, &batch.records).await {
                    Ok(reasons) => {
                        if let Some(first) = reasons.first() {
                            self.record_rejection(first.clone());
                            self.sync_shared();
                        }
                    }
                    Err(pe) => {
                        if let Some(new_sid) = confirmed_store_mismatch(&pe, self.meta.store_id.as_deref())
                            && !store_reset_once
                        {
                            store_reset_once = true;
                            self.switch_to_store(Some(new_sid))?;
                            continue;
                        }
                        return Err(pe.into_client_error());
                    }
                }

                let attempt = self.meta.attempt_id.expect("attempt_id set by handshake");
                let writer = self.meta.writer_id.expect("writer_id set by handshake");
                let mut columns = ScalarColumns::with_capacity(batch.total_points);
                // Coalesce fixed_counts samples sharing `(metric_id, schema_id, placement_id, width)`
                // in deterministic first-seen order.
                type CountsKey = (i32, u32, u32, u32);
                struct AccSeries {
                    key: CountsKey,
                    steps: Vec<i64>,
                    times_ms: Vec<i64>,
                    counts: Vec<u64>,
                }
                let mut fc_index: BTreeMap<CountsKey, usize> = BTreeMap::new();
                let mut fc_acc: Vec<AccSeries> = Vec::new();
                let mut fc_sample_count = 0usize;
                let mut dropped_points = 0u64;
                let mut uploaded_records = 0u64;
                let mut quarantined_records = 0u64;
                let mut dropped_wal_bytes = Vec::new();
                let mut enc_buf = Vec::new();
                for rec in &batch.records {
                    let before_scalars = columns.len();
                    let before_fc = fc_sample_count;
                    for (name, value) in &rec.points {
                        if let Some(&metric_id) = self.meta.metric_ids.get(name) {
                            columns.push(metric_id, rec.step, rec.time_ms, None, *value);
                        } else {
                            dropped_points += 1;
                        }
                    }
                    for fc in &rec.fixed_counts {
                        let metric_id = self.meta.metric_ids.get(&fc.metric).copied();
                        let schema_id = self.meta.schema_ids.get(&schema_cache_key(&fc.spec)).copied();
                        let placement_id = match &fc.placement {
                            None => Some(0u32),
                            Some(logical) => self
                                .meta
                                .schema_ids
                                .get(&schema_cache_key(&SchemaOrPlacementSpec::Placement { logical: logical.clone() }))
                                .copied(),
                        };
                        if let (Some(metric_id), Some(schema_id), Some(placement_id), Some(step)) =
                            (metric_id, schema_id, placement_id, rec.step)
                        {
                            let key = (metric_id, schema_id, placement_id, fc.counts.len() as u32);
                            let slot = *fc_index.entry(key).or_insert_with(|| {
                                let idx = fc_acc.len();
                                fc_acc.push(AccSeries {
                                    key,
                                    steps: Vec::new(),
                                    times_ms: Vec::new(),
                                    counts: Vec::new(),
                                });
                                idx
                            });
                            let acc = &mut fc_acc[slot];
                            acc.steps.push(step);
                            acc.times_ms.push(rec.time_ms.unwrap_or(trk_core::NULL));
                            acc.counts.extend_from_slice(&fc.counts);
                            fc_sample_count += 1;
                        } else {
                            dropped_points += 1;
                        }
                    }
                    if columns.len() > before_scalars || fc_sample_count > before_fc {
                        uploaded_records += 1;
                    } else {
                        quarantined_records += 1;
                        let pts: Vec<(&str, f64)> = rec.points.iter().map(|(n, v)| (n.as_str(), *v)).collect();
                        if encode_wal_frame_v3(rec.seq, rec.step, rec.time_ms, &pts, &rec.fixed_counts, &mut enc_buf)
                            .is_ok()
                        {
                            dropped_wal_bytes.extend_from_slice(&enc_buf);
                        }
                    }
                }

                let fixed_counts = FixedCountsBatch {
                    series: fc_acc
                        .into_iter()
                        .map(|acc| {
                            let (metric, schema_id, placement_id, width) = acc.key;
                            let narrow: Option<Vec<u32>> = acc.counts.iter().map(|v| u32::try_from(*v).ok()).collect();
                            FixedCountsSeries {
                                metric,
                                schema_id,
                                placement_id,
                                width,
                                steps: acc.steps,
                                times_ms: acc.times_ms,
                                counts: narrow.map_or(Counts::U64(acc.counts), Counts::U32),
                            }
                        })
                        .collect(),
                };

                if columns.is_empty() && fixed_counts.series.is_empty() {
                    let reason = self
                        .rejected_error
                        .clone()
                        .unwrap_or_else(|| "all metrics in batch were rejected by server".into());
                    self.quarantine_wal_range(
                        start_offset,
                        end_offset,
                        last_seq,
                        rec_count as u64,
                        batch.total_points as u64,
                        &reason,
                    )?;
                    return Ok(true);
                }

                if !dropped_wal_bytes.is_empty() {
                    use std::io::Write;
                    let mut dst =
                        std::fs::OpenOptions::new().create(true).append(true).open(quarantine_path(&self.spool_dir))?;
                    dst.write_all(&dropped_wal_bytes)?;
                    dst.flush()?;
                }

                let uploaded_points = (columns.len() + fc_sample_count) as u64;
                let key = Key { attempt, writer, seq: last_seq as i64 };
                let (frame_bytes, _digest) = frame::encode(key, &columns, &fixed_counts);

                sync_wal_file(&self.spool_dir)?;
                let planned = PlannedBatch { start_offset, end_offset, last_seq };
                let key = self.plan_key();
                if self.store_batch_plan.get(&start_offset).copied() != Some(planned) {
                    append_batch_plan(&self.spool_dir, Some(&key), planned)?;
                    self.store_batch_plan.insert(start_offset, planned);
                }
                if self.batch_plan.get(&start_offset).copied() != Some(planned) {
                    append_batch_plan(&self.spool_dir, None, planned)?;
                    self.batch_plan.insert(start_offset, planned);
                }

                self.in_flight = Some(PreparedBatch {
                    start_offset,
                    end_offset,
                    last_seq,
                    record_count: rec_count as u64,
                    uploaded_records,
                    quarantined_records,
                    uploaded_points,
                    dropped_points,
                    total_points: batch.total_points as u64,
                    frame_bytes,
                });
            }

            let (start_offset, end_offset, last_seq, rec_count, total_points, frame_bytes) = {
                let p = self.in_flight.as_ref().unwrap();
                (
                    p.start_offset,
                    p.end_offset,
                    p.last_seq,
                    p.record_count as usize,
                    p.total_points,
                    p.frame_bytes.clone(),
                )
            };

            match self.http.upload_frame(&self.meta, frame_bytes).await {
                Ok((receipt, sid)) => {
                    let done = self.in_flight.take().unwrap();
                    self.batch_record_cap = None;
                    if let Some(sid) = sid {
                        if self.meta.store_id.as_deref() != Some(sid.as_str()) {
                            self.meta.store_id = Some(sid.clone());
                            save_meta(&self.spool_dir, &self.meta)?;
                        }
                        self.cursor.store_id = Some(sid);
                    } else if self.cursor.store_id.is_none() {
                        self.cursor.store_id = self.meta.store_id.clone();
                    }
                    self.cursor.acked_seq = done.last_seq;
                    self.cursor.acked_offset = done.end_offset;
                    self.cursor.acked_points += done.total_points;
                    self.cursor.quarantined_records += done.quarantined_records;
                    self.cursor.dropped_points += done.dropped_points;
                    self.session_quarantined_records += done.quarantined_records;
                    self.session_dropped_points += done.dropped_points;
                    self.snapshot_current_store_progress();
                    save_cursor(&self.spool_dir, &self.cursor)?;
                    self.uploaded_records += done.uploaded_records;
                    self.uploaded_points += done.uploaded_points;
                    if receipt.duplicate {
                        self.duplicates += 1;
                    }
                    self.last_snapshot = Some(receipt.snapshot);
                    self.last_error = self.effective_last_error_without_transient();
                    self.sync_shared();
                    return Ok(true);
                }
                Err(pe)
                    if confirmed_store_mismatch(&pe, self.meta.store_id.as_deref()).is_some() && !store_reset_once =>
                {
                    let new_sid = confirmed_store_mismatch(&pe, self.meta.store_id.as_deref()).unwrap();
                    tracing::warn!(
                        old_store = ?self.meta.store_id,
                        new_store = %new_sid,
                        "server store identity changed (412 StoreMismatch); switching cursor"
                    );
                    store_reset_once = true;
                    self.switch_to_store(Some(new_sid))?;
                }
                Err(pe) if matches!(&pe.err, ClientError::Server { status: 404, .. }) && !store_reset_once => {
                    // Distinguish (a) genuine store reset, (b) deleted run, (c) deleted & recreated
                    // run with a different run_id, and (d) transient proxy 404 on `/batches`.
                    match self.http.fetch_store_id().await {
                        Ok(Some(remote_sid)) if self.meta.store_id.as_deref() != Some(remote_sid.as_str()) => {
                            tracing::warn!(
                                old_store = ?self.meta.store_id,
                                new_store = %remote_sid,
                                "404 confirmed server store reset; switching cursor"
                            );
                            store_reset_once = true;
                            self.switch_to_store(Some(remote_sid))?;
                        }
                        Ok(Some(_)) => {
                            match self.http.fetch_remote_run_detail(&self.meta, self.meta.store_id.as_deref()).await {
                                Ok(None) => {
                                    return Err(ClientError::Server {
                                        status: StatusCode::NOT_FOUND.as_u16(),
                                        code: "RunDeleted".into(),
                                        message: format!(
                                            "run '{}/{}' no longer exists on server",
                                            self.meta.project, self.meta.run_name
                                        ),
                                        retry_after: None,
                                    });
                                }
                                Ok(Some(remote)) if self.meta.run_id.is_some_and(|old| old != remote.run_id) => {
                                    tracing::warn!(
                                        old_run_id = ?self.meta.run_id,
                                        new_run_id = remote.run_id,
                                        "run was recreated on server with a new run_id; re-registering"
                                    );
                                    store_reset_once = true;
                                    self.in_flight = None;
                                    self.confirmed_store_tokens.clear();
                                    self.merged_tokens.clear();
                                    self.meta.run_id = Some(remote.run_id);
                                    self.meta.attempt_id = None;
                                    self.meta.writer_id = None;
                                    self.meta.hw_writer_id = None;
                                    self.meta.schema_ids.clear();
                                    save_meta(&self.spool_dir, &self.meta)?;
                                }
                                Ok(Some(_)) => {
                                    return Err(ClientError::Server {
                                        status: StatusCode::SERVICE_UNAVAILABLE.as_u16(),
                                        code: "TransientNotFound".into(),
                                        message: "transient 404 on /batches while run exists on server".into(),
                                        retry_after: None,
                                    });
                                }
                                Err(e) => return Err(e),
                            }
                        }
                        _ => return Err(pe.into_client_error()),
                    }
                }
                Err(pe) if matches!(&pe.err, ClientError::Server { status: 413, .. }) && rec_count > 1 => {
                    self.in_flight = None;
                    self.batch_record_cap = Some((rec_count / 2).max(1));
                }
                Err(pe) if is_uninterned_metric_error(&pe) && !reintern_once => {
                    tracing::warn!(error = %pe.err, "cached metric/schema id missing on server; re-registering");
                    reintern_once = true;
                    self.in_flight = None;
                    self.meta.metric_ids.clear();
                    self.meta.schema_ids.clear();
                    save_meta(&self.spool_dir, &self.meta)?;
                }
                Err(pe) if is_trk_server_invalid(&pe) => {
                    if rec_count > 1 {
                        self.in_flight = None;
                        self.batch_record_cap = Some((rec_count / 2).max(1));
                    } else {
                        self.quarantine_wal_range(
                            start_offset,
                            end_offset,
                            last_seq,
                            1,
                            total_points,
                            &pe.err.to_string(),
                        )?;
                        return Ok(true);
                    }
                }
                Err(pe) => return Err(pe.into_client_error()),
            }
        }
    }

    fn effective_last_error_without_transient(&self) -> Option<String> {
        self.child_error.clone().or_else(|| self.rejected_error.clone())
    }

    async fn update_store_id(&mut self, sid: Option<String>) -> std::result::Result<(), ParsedServerError> {
        if let Some(sid) = sid
            && self.meta.store_id.as_deref() != Some(sid.as_str())
        {
            self.meta.store_id = Some(sid);
            save_meta(&self.spool_dir, &self.meta).map_err(|e| ParsedServerError {
                err: e,
                store_id: None,
                is_trk_json: false,
            })?;
        }
        Ok(())
    }

    async fn upload_extra_record(
        &mut self,
        rec_seq: u64,
        extra: WalExtra,
    ) -> std::result::Result<Option<i64>, ParsedServerError> {
        match extra {
            WalExtra::FixedCounts { metric, schema, placement, step, time_ms, counts } => {
                let schema_id = self.http.ensure_schema(&self.spool_dir, &mut self.meta, &schema).await?;
                let placement_id = if let Some(logical) = placement {
                    self.http
                        .ensure_schema(&self.spool_dir, &mut self.meta, &SchemaOrPlacementSpec::Placement { logical })
                        .await?
                } else {
                    0
                };
                let metric_id = if let Some(&id) = self.meta.metric_ids.get(&metric) {
                    id
                } else {
                    self.http
                        .intern_metric_spec(&self.spool_dir, &mut self.meta, MetricSpec::fixed_counts(&metric))
                        .await?
                };
                let attempt = self.meta.attempt_id.expect("attempt_id set by handshake");
                let writer = self.meta.writer_id.expect("writer_id set by handshake");
                let fc = FixedCountsBatch {
                    series: vec![FixedCountsSeries {
                        metric: metric_id,
                        schema_id,
                        placement_id,
                        width: counts.len() as u32,
                        steps: vec![step],
                        times_ms: vec![time_ms.unwrap_or(trk_core::NULL)],
                        counts: Counts::U64(counts),
                    }],
                };
                let key = Key { attempt, writer, seq: rec_seq as i64 };
                let (frame_bytes, _digest) = frame::encode(key, &ScalarColumns::default(), &fc);
                let (receipt, sid) = self.http.upload_frame(&self.meta, frame_bytes).await?;
                self.update_store_id(sid).await?;
                if receipt.duplicate {
                    self.duplicates += 1;
                }
                Ok(Some(receipt.snapshot))
            }
            WalExtra::Trace(upload) => {
                let path = format!("/v1/projects/{}/runs/{}/traces", self.meta.project, self.meta.run_name);
                let (_info, sid): (TraceInfo, Option<String>) =
                    self.http.send_json(Method::POST, &path, self.meta.store_id.as_deref(), upload.as_ref()).await?;
                self.update_store_id(sid).await?;
                Ok(None)
            }
            WalExtra::Rollouts(upload) => {
                let path = format!("/v1/projects/{}/runs/{}/rollouts", self.meta.project, self.meta.run_name);
                let (_resp, sid): (serde_json::Value, Option<String>) =
                    self.http.send_json(Method::POST, &path, self.meta.store_id.as_deref(), upload.as_ref()).await?;
                self.update_store_id(sid).await?;
                Ok(None)
            }
            WalExtra::ConsoleLog(mut chunk) => {
                if chunk.attempt.is_none() {
                    chunk.attempt = self.meta.attempt_id;
                }
                if chunk.writer.is_none() {
                    chunk.writer = self.meta.writer_id;
                }
                if chunk.writer_label.is_none() {
                    chunk.writer_label = Some(self.meta.writer_label.clone());
                }
                let path = format!("/v1/projects/{}/runs/{}/logs", self.meta.project, self.meta.run_name);
                let (info, sid): (ConsoleChunkInfo, Option<String>) =
                    self.http.send_json(Method::POST, &path, self.meta.store_id.as_deref(), &chunk).await?;
                self.update_store_id(sid).await?;
                if info.duplicate {
                    self.duplicates += 1;
                }
                Ok(None)
            }
            WalExtra::HardwareScalars { time_ms, points } => {
                self.upload_hw_samples_inner(Some(rec_seq as i64), time_ms, points).await
            }
            WalExtra::MetricDef(spec) => {
                let _ = self.http.intern_metric_spec(&self.spool_dir, &mut self.meta, spec).await?;
                Ok(None)
            }
        }
    }

    async fn upload_hw_samples_inner(
        &mut self,
        explicit_seq: Option<i64>,
        time_ms: i64,
        points: Vec<(String, f64)>,
    ) -> std::result::Result<Option<i64>, ParsedServerError> {
        if points.is_empty() {
            return Ok(None);
        }
        let hw_writer = self.http.ensure_hw_writer(&self.spool_dir, &mut self.meta).await?;
        let missing: Vec<(String, MetricKind, bool)> = points
            .iter()
            .map(|(n, _)| n)
            .filter(|n| {
                !self.meta.metric_ids.contains_key(n.as_str()) && !self.meta.rejected_metrics.contains(n.as_str())
            })
            .collect::<BTreeSet<_>>()
            .into_iter()
            .map(|n| (n.clone(), MetricKind::Scalar, true))
            .collect();
        if !missing.is_empty() {
            let mut rejected = Vec::new();
            self.http.intern_slice(&mut self.meta, &missing, &mut rejected).await?;
            save_meta(&self.spool_dir, &self.meta).map_err(|e| ParsedServerError {
                err: e,
                store_id: None,
                is_trk_json: false,
            })?;
        }
        let mut columns = ScalarColumns::with_capacity(points.len());
        for (name, value) in &points {
            if let Some(&id) = self.meta.metric_ids.get(name.as_str()) {
                columns.push(id, None, Some(time_ms), None, *value);
            }
        }
        if columns.is_empty() {
            return Ok(None);
        }
        let seq = match explicit_seq {
            Some(s) => s,
            None => {
                self.hw_seq = self.hw_seq.saturating_add(1);
                self.hw_seq
            }
        };
        let attempt = self.meta.attempt_id.expect("attempt_id set by handshake");
        let (frame_bytes, _digest) =
            frame::encode(Key { attempt, writer: hw_writer, seq }, &columns, &FixedCountsBatch::default());
        let (receipt, sid) = self.http.upload_frame(&self.meta, frame_bytes).await?;
        self.update_store_id(sid).await?;
        self.last_snapshot = Some(receipt.snapshot);
        self.sync_shared();
        Ok(Some(receipt.snapshot))
    }

    async fn upload_live_hw_samples(&mut self, time_ms: i64, points: Vec<(String, f64)>) -> Result<()> {
        if points.is_empty() {
            return Ok(());
        }
        self.ensure_store_identity().await?;
        let started_at = self.meta.attempt_history().last().and_then(|t| t.started_at_ms).or(Some(time_ms));
        if let Err(pe) = self.http.ensure_handshake(&self.spool_dir, &mut self.meta, started_at).await {
            if let Some(new_sid) = confirmed_store_mismatch(&pe, self.meta.store_id.as_deref()) {
                self.switch_to_store(Some(new_sid))?;
                return Ok(());
            }
            return Err(pe.into_client_error());
        }
        if let Err(pe) = self.upload_hw_samples_inner(None, time_ms, points).await {
            if let Some(new_sid) = confirmed_store_mismatch(&pe, self.meta.store_id.as_deref()) {
                self.switch_to_store(Some(new_sid))?;
                return Ok(());
            }
            if is_uninterned_metric_error(&pe) || matches!(&pe.err, ClientError::Server { status: 404, .. }) {
                self.meta.metric_ids.clear();
                self.meta.hw_writer_id = None;
                let _ = save_meta(&self.spool_dir, &self.meta);
                return Ok(());
            }
            return Err(pe.into_client_error());
        }
        Ok(())
    }

    async fn poll_heartbeat(&mut self, force_handshake: bool) -> Result<bool> {
        if !force_handshake && self.meta.writer_id.is_none() {
            return Ok(self.shared.as_ref().is_some_and(|s| s.stop_requested.load(Ordering::Acquire)));
        }
        self.ensure_store_identity().await?;
        if self.meta.writer_id.is_none() {
            let started_at = self.meta.attempt_history().last().and_then(|t| t.started_at_ms);
            if let Err(pe) = self.http.ensure_handshake(&self.spool_dir, &mut self.meta, started_at).await {
                if let Some(new_sid) = confirmed_store_mismatch(&pe, self.meta.store_id.as_deref()) {
                    self.switch_to_store(Some(new_sid))?;
                    return Ok(false);
                }
                return Err(pe.into_client_error());
            }
        }
        match self.http.send_heartbeat(&self.meta, None).await {
            Ok((resp, sid)) => {
                let _ = self.update_store_id(sid).await;
                if let Some(sh) = &self.shared {
                    sh.stop_requested.store(resp.stop_requested, Ordering::Release);
                }
                Ok(resp.stop_requested)
            }
            Err(pe) => {
                if let Some(new_sid) = confirmed_store_mismatch(&pe, self.meta.store_id.as_deref()) {
                    self.switch_to_store(Some(new_sid))?;
                    return Ok(false);
                }
                Err(pe.into_client_error())
            }
        }
    }

    /// Marks the run `finished` on the server. Returns `Ok(true)` if marked finished, or
    /// `Ok(false)` if the server store changed/reset during the call (so the caller must replay
    /// any now-unacked WAL records and fork children before marking finished).
    async fn finish_run(&mut self) -> Result<bool> {
        let acked_before = self.cursor.acked_seq;
        let offset_before = self.cursor.acked_offset;
        self.ensure_store_identity().await?;
        if self.cursor.acked_seq < acked_before || self.cursor.acked_offset < offset_before {
            return Ok(false);
        }
        let started_at = self.meta.attempt_history().last().and_then(|t| t.started_at_ms);
        if let Err(pe) = self.http.ensure_handshake(&self.spool_dir, &mut self.meta, started_at).await {
            if let Some(new_sid) = confirmed_store_mismatch(&pe, self.meta.store_id.as_deref()) {
                self.switch_to_store(Some(new_sid))?;
                return Ok(false);
            }
            return Err(pe.into_client_error());
        }
        match self.http.patch_run_state(&self.meta, RunState::Finished).await {
            Ok(_) => {
                self.meta.run_finished = true;
                self.meta.reopen_running = false;
                save_meta(&self.spool_dir, &self.meta)?;
                self.snapshot_current_store_progress();
                save_cursor(&self.spool_dir, &self.cursor)?;
                self.run_finished = true;
                self.last_error = self.effective_last_error_without_transient();
                self.sync_shared();
                Ok(true)
            }
            Err(pe) => {
                if let Some(new_sid) = confirmed_store_mismatch(&pe, self.meta.store_id.as_deref()) {
                    self.switch_to_store(Some(new_sid))?;
                    return Ok(false);
                }
                Err(pe.into_client_error())
            }
        }
    }

    /// Drains any pending unlocked `fork-*` child spool directories inside `self.spool_dir`.
    /// Historical child directories that are already drained for our `store_id` are skipped in
    /// O(1) with 0 HTTP requests. Retryable transport/5xx errors return `ChildDrainOutcome::Retryable`
    /// so `worker_loop` keeps retrying until the `finish()` deadline instead of giving up early.
    async fn drain_fork_children(&mut self) -> ChildDrainOutcome {
        let children = list_fork_spools(&self.spool_dir);
        if children.is_empty() {
            return ChildDrainOutcome::AllOk;
        }
        let child_opts = SyncOptions { max_retries: 0, mark_finished: false, retry_rejected_metrics: false };
        let current_sid = self.meta.store_id.clone();
        let parent_tokens: Vec<String> = self.meta.attempt_history().into_iter().map(|t| t.token).collect();
        let mut permanent_errors: Vec<String> = Vec::new();
        let mut first_retryable: Option<(PathBuf, ClientError)> = None;

        for child_dir in children {
            if is_child_spool_already_drained(&child_dir, current_sid.as_deref()) {
                continue;
            }
            match sync_single_spool_async(
                &child_dir,
                Some(&self.target_server),
                self.token.clone(),
                child_opts,
                &parent_tokens,
            )
            .await
            {
                Ok((child_stats, new_quarantined, new_dropped)) => {
                    self.uploaded_records += child_stats.uploaded_records;
                    self.uploaded_points += child_stats.uploaded_points;
                    self.duplicates += child_stats.duplicates;
                    self.cursor.quarantined_records += new_quarantined;
                    self.cursor.dropped_points += new_dropped;
                    if let Some(err) = child_stats.last_error {
                        self.record_rejection(format!("fork spool {}: {err}", child_dir.display()));
                    }
                }
                Err(ClientError::Locked(_)) => {
                    permanent_errors.push(format!(
                        "fork spool {} is still locked by a running child process with unsent records",
                        child_dir.display()
                    ));
                }
                Err(e) if e.is_retryable() => {
                    if first_retryable.is_none() {
                        first_retryable = Some((child_dir, e));
                    }
                }
                Err(e) => {
                    permanent_errors.push(format!("fork spool {}: {e}", child_dir.display()));
                }
            }
        }
        if let Some((dir, err)) = first_retryable {
            self.last_error = Some(format!("fork spool {}: {err}", dir.display()));
            self.sync_shared();
            return ChildDrainOutcome::Retryable(err);
        }
        if !permanent_errors.is_empty() {
            let msg = permanent_errors.join("; ");
            self.child_error = Some(msg.clone());
            self.last_error = Some(msg.clone());
            self.sync_shared();
            return ChildDrainOutcome::Permanent;
        }
        self.child_error = None;
        self.sync_shared();
        ChildDrainOutcome::AllOk
    }
}

/// Attempt-token order of the top-level spool that owns this `fork-*` directory (empty for a
/// top-level spool). Ensures live forked workers (e.g. a reused `fork-<pid>` directory after a
/// container restart) follow the parent's full token order without waiting for parent `finish()`.
fn root_spool_tokens(spool_dir: &Path) -> Vec<String> {
    let mut root = spool_dir;
    while root.file_name().and_then(|n| n.to_str()).is_some_and(|n| n.starts_with("fork-"))
        && let Some(parent) = root.parent()
        && meta_path(parent).is_file()
    {
        root = parent;
    }
    if root == spool_dir {
        return Vec::new();
    }
    load_meta(root).map(|m| m.attempt_history().into_iter().map(|t| t.token).collect()).unwrap_or_default()
}

/// Only treats a `412` as a store mismatch when `trk-server` explicitly returned
/// `error: "StoreMismatch"` together with a `store_id` different from our cached `store_id`.
/// A foreign 412 from a proxy or middleware never resets the cursor.
fn confirmed_store_mismatch(pe: &ParsedServerError, current_store_id: Option<&str>) -> Option<String> {
    if !pe.is_trk_json {
        return None;
    }
    if !matches!(&pe.err, ClientError::Server { status: 412, code, .. } if code == "StoreMismatch") {
        return None;
    }
    let sid = pe.store_id.as_ref()?;
    if current_store_id == Some(sid.as_str()) {
        return None;
    }
    Some(sid.clone())
}

fn is_uninterned_metric_error(pe: &ParsedServerError) -> bool {
    pe.is_trk_json
        && matches!(
            &pe.err,
            ClientError::Server { status: 400, message, .. }
                if message.contains("not interned")
                    || message.contains("is not registered")
                    || message.contains("does not fit this schema")
        )
}

/// True ONLY for genuine `trk-server` JSON `400`/`422 Invalid` errors (never HTML proxy errors).
fn is_trk_server_invalid(pe: &ParsedServerError) -> bool {
    pe.is_trk_json && matches!(&pe.err, ClientError::Server { status: 400 | 422, code, .. } if code == "Invalid")
}

/// Spawns the dedicated OS thread (with its own current-thread Tokio runtime) that uploads
/// records from `spool_dir` in the background.
pub fn spawn_worker(
    spool_dir: PathBuf,
    server_override: Option<String>,
    token: Option<String>,
    flush_interval: Duration,
    needs_store_check: bool,
    shared: Arc<SharedProgress>,
) -> Result<WorkerHandle> {
    let (tx, rx) = async_mpsc::unbounded_channel();
    let (done_tx, done_rx) = mpsc::sync_channel(1);
    let join = std::thread::Builder::new()
        .name("trk-uploader".into())
        .spawn(move || {
            let rt = match tokio::runtime::Builder::new_current_thread().enable_all().build() {
                Ok(rt) => rt,
                Err(e) => {
                    shared.set_fatal_error(format!("failed to build uploader runtime: {e}"));
                    tracing::error!(error = %e, "trk-client failed to build uploader runtime");
                    let _ = done_tx.send(());
                    return;
                }
            };
            rt.block_on(worker_loop(spool_dir, server_override, token, flush_interval, needs_store_check, shared, rx));
            // Do NOT block waiting for stalled blocking tasks (e.g. slow DNS `getaddrinfo`) when
            // shutting down; `finish()` and `Drop` must honor their timeout bounds.
            rt.shutdown_background();
            let _ = done_tx.send(());
        })
        .map_err(|e| ClientError::Uploader(format!("failed to spawn uploader thread: {e}")))?;
    Ok(WorkerHandle { tx, done_rx, join: Some(join) })
}

struct PendingFlush {
    target_seq: u64,
    deadline: Instant,
    mark_finished: bool,
    exit_after: bool,
    reply: mpsc::SyncSender<SyncStats>,
}

struct BackoffState {
    backoff: Duration,
    retry_at: Option<Instant>,
    server_mandated: bool,
    probed_on_flush: bool,
}

impl BackoffState {
    fn new() -> Self {
        Self { backoff: INITIAL_BACKOFF, retry_at: None, server_mandated: false, probed_on_flush: false }
    }

    fn reset(&mut self) {
        self.backoff = INITIAL_BACKOFF;
        self.retry_at = None;
        self.server_mandated = false;
        self.probed_on_flush = false;
    }

    fn on_error(&mut self, err: &ClientError) {
        if let Some(ra) = err.retry_after() {
            self.retry_at = Some(Instant::now() + ra);
            self.server_mandated = true;
        } else {
            self.retry_at = Some(Instant::now() + self.backoff);
            self.server_mandated = false;
        }
        self.probed_on_flush = false;
        self.backoff = (self.backoff * 2).min(MAX_BACKOFF);
    }

    fn can_try(&self, now: Instant) -> bool {
        self.retry_at.is_none_or(|at| now >= at)
    }
}

struct WorkerState {
    pending: Vec<PendingFlush>,
    bo: BackoffState,
    first_pending_since: Option<Instant>,
    hw_queue: VecDeque<(i64, Vec<(String, f64)>)>,
    poll_stop_waiters: Vec<mpsc::SyncSender<bool>>,
    stop_requested: bool,
}

async fn worker_loop(
    spool_dir: PathBuf,
    server_override: Option<String>,
    token: Option<String>,
    flush_interval: Duration,
    needs_store_check: bool,
    shared: Arc<SharedProgress>,
    mut rx: async_mpsc::UnboundedReceiver<WorkerCommand>,
) {
    let mut engine = match UploadEngine::open(
        spool_dir,
        server_override.as_deref(),
        token,
        needs_store_check,
        false,
        true,
        Some(Arc::clone(&shared)),
    ) {
        Ok(e) => e,
        Err(e) => {
            shared.set_fatal_error(format!("uploader initialization failed: {e}"));
            tracing::error!(error = %e, "trk-client uploader failed to open spool");
            return;
        }
    };

    let heartbeat_interval = (flush_interval * 4).clamp(Duration::from_millis(250), Duration::from_secs(5));
    let mut next_heartbeat_at = Instant::now() + heartbeat_interval;
    let mut state = WorkerState {
        pending: Vec::new(),
        bo: BackoffState::new(),
        first_pending_since: if shared.has_unacked() { Some(Instant::now()) } else { None },
        hw_queue: VecDeque::new(),
        poll_stop_waiters: Vec::new(),
        stop_requested: false,
    };
    let mut cadence_target_seq: Option<u64> = None;

    loop {
        while let Ok(cmd) = rx.try_recv() {
            handle_command(cmd, &mut state);
        }
        if state.stop_requested {
            break;
        }

        if complete_expired(&shared, &mut state.pending) {
            break;
        }
        let has_any_records = shared.latest_seq.load(Ordering::Acquire) > 0;
        if engine.store_checked || !has_any_records || !engine.needs_move_check {
            complete_satisfied_flushes(&shared, &mut state.pending);
        }

        let now = Instant::now();
        let has_unacked = shared.has_unacked() || engine.in_flight.is_some();
        if has_unacked && state.first_pending_since.is_none() {
            state.first_pending_since = Some(now);
        }
        if !has_unacked {
            state.first_pending_since = None;
            cadence_target_seq = None;
        }
        if cadence_target_seq.is_some_and(|t| engine.cursor.acked_seq >= t) {
            cadence_target_seq = None;
            state.first_pending_since = if has_unacked { Some(now) } else { None };
        }

        let max_batch_points = engine.meta.max_batch_points.clamp(1, frame::MAX_POINTS) as u64;
        let cadence_due = state.first_pending_since.is_some_and(|t| now.saturating_duration_since(t) >= flush_interval);
        let full_batch_ready = shared.unacked_points() >= max_batch_points;
        if cadence_target_seq.is_none() && (cadence_due || full_batch_ready) {
            cadence_target_seq = Some(shared.latest_seq.load(Ordering::Acquire));
        }

        // 1) Serve explicit `PollStop` waiters or periodic heartbeat for cooperative stop checks.
        let explicit_poll = !state.poll_stop_waiters.is_empty();
        let periodic_hb = engine.meta.writer_id.is_some() && now >= next_heartbeat_at && state.bo.can_try(now);
        if explicit_poll || periodic_hb {
            let hb_res = run_cancellable(engine.poll_heartbeat(explicit_poll), &shared, &mut rx, &mut state).await;
            if state.stop_requested {
                break;
            }
            next_heartbeat_at = Instant::now() + heartbeat_interval;
            let current_stop = match hb_res {
                Cancellable::Done(Ok(stop)) => stop,
                Cancellable::Done(Err(e)) => {
                    tracing::debug!(error = %e, "trk-client heartbeat poll failed");
                    shared.stop_requested.load(Ordering::Acquire)
                }
                Cancellable::Interrupted => continue,
            };
            for waiter in state.poll_stop_waiters.drain(..) {
                let _ = waiter.send(current_stop);
            }
            if explicit_poll {
                continue;
            }
        }

        // 2) Drain queued off-thread hardware telemetry samples (best-effort, WriterRole::Hardware)
        // without starving pending WAL flushes or cadence-due batches.
        if (!has_unacked || (state.pending.is_empty() && cadence_target_seq.is_none()))
            && state.bo.can_try(now)
            && let Some((time_ms, points)) = state.hw_queue.pop_front()
        {
            let hw_res =
                run_cancellable(engine.upload_live_hw_samples(time_ms, points), &shared, &mut rx, &mut state).await;
            if state.stop_requested {
                break;
            }
            match hw_res {
                Cancellable::Done(Ok(())) => {
                    state.bo.reset();
                    continue;
                }
                Cancellable::Done(Err(e)) => {
                    tracing::debug!(error = %e, "trk-client hardware telemetry upload failed");
                    if state.pending.is_empty() {
                        state.bo.on_error(&e);
                    }
                }
                Cancellable::Interrupted => continue,
            }
        }

        let should_upload = !state.pending.is_empty() || cadence_target_seq.is_some();

        if should_upload && state.bo.can_try(now) {
            let upload_fut = engine.upload_next_batch();
            let outcome = run_cancellable(upload_fut, &shared, &mut rx, &mut state).await;

            if state.stop_requested {
                break;
            }
            match outcome {
                Cancellable::Done(Ok(true)) => {
                    state.bo.reset();
                    complete_satisfied_flushes(&shared, &mut state.pending);
                    if cadence_target_seq.is_some_and(|t| engine.cursor.acked_seq >= t) {
                        cadence_target_seq = None;
                        state.first_pending_since = if shared.has_unacked() { Some(Instant::now()) } else { None };
                    }
                    continue;
                }
                Cancellable::Done(Ok(false)) => {
                    state.first_pending_since = None;
                    cadence_target_seq = None;
                    let wal_caught_up = !shared.has_unacked();
                    complete_satisfied_flushes(&shared, &mut state.pending);

                    let has_exit_waiter = state
                        .pending
                        .iter()
                        .any(|p| p.exit_after && (wal_caught_up || engine.cursor.acked_seq >= p.target_seq));
                    let mut children_ok = true;
                    if has_exit_waiter {
                        let drain_res =
                            run_cancellable(engine.drain_fork_children(), &shared, &mut rx, &mut state).await;
                        if state.stop_requested {
                            break;
                        }
                        match drain_res {
                            Cancellable::Done(ChildDrainOutcome::AllOk) => {}
                            Cancellable::Done(ChildDrainOutcome::Retryable(err)) => {
                                let any_time_left =
                                    state.pending.iter().any(|p| p.exit_after && Instant::now() < p.deadline);
                                if any_time_left {
                                    state.bo.on_error(&err);
                                    continue;
                                }
                                children_ok = false;
                            }
                            Cancellable::Done(ChildDrainOutcome::Permanent) => {
                                state.bo.reset();
                                children_ok = false;
                            }
                            Cancellable::Interrupted => continue,
                        }
                    } else {
                        state.bo.reset();
                    }

                    // Only mark the run `finished` if ALL forked child spools also drained cleanly.
                    let needs_finish = children_ok
                        && state.pending.iter().any(|p| {
                            p.mark_finished
                                && (wal_caught_up || engine.cursor.acked_seq >= p.target_seq)
                                && !engine.run_finished
                        });
                    if needs_finish {
                        let finish_res = run_cancellable(engine.finish_run(), &shared, &mut rx, &mut state).await;
                        if state.stop_requested {
                            break;
                        }
                        match finish_res {
                            Cancellable::Done(Ok(true)) => state.bo.reset(),
                            Cancellable::Done(Ok(false)) => {
                                state.bo.reset();
                                continue;
                            }
                            Cancellable::Done(Err(e)) => {
                                engine.last_error = Some(e.to_string());
                                engine.sync_shared();
                                let any_time_left =
                                    state.pending.iter().any(|p| p.mark_finished && Instant::now() < p.deadline);
                                if e.is_retryable() && any_time_left {
                                    state.bo.on_error(&e);
                                    continue;
                                }
                            }
                            Cancellable::Interrupted => continue,
                        }
                    }
                    if complete_satisfied_finishes(&shared, wal_caught_up, &mut state.pending) {
                        break;
                    }
                }
                Cancellable::Done(Err(e)) => {
                    tracing::warn!(error = %e, "trk-client upload failed");
                    engine.last_error = Some(e.to_string());
                    engine.sync_shared();
                    cadence_target_seq = None;
                    let retryable = e.is_retryable();
                    state.bo.on_error(&e);
                    if !retryable && complete_all_pending(&shared, &mut state.pending) {
                        break;
                    }
                }
                Cancellable::Interrupted => continue,
            }
        }

        // Compute next wakeup without busy-spinning on an already-elapsed `retry_at` or cadence.
        let wake_now = Instant::now();
        let mut sleep_until: Option<Instant> = None;
        if let Some(at) = state.bo.retry_at.filter(|&at| at > wake_now) {
            sleep_until = Some(at);
        } else if let Some(since) = state.first_pending_since {
            sleep_until = Some(since + flush_interval);
        }
        if engine.meta.writer_id.is_some() && next_heartbeat_at > wake_now {
            sleep_until = Some(sleep_until.map_or(next_heartbeat_at, |s| s.min(next_heartbeat_at)));
        }
        if let Some(dl) = earliest_deadline(&state.pending) {
            sleep_until = Some(sleep_until.map_or(dl, |s| s.min(dl)));
        }

        let sleep = async {
            match sleep_until {
                Some(at) => tokio::time::sleep(at.saturating_duration_since(Instant::now())).await,
                None => std::future::pending::<()>().await,
            }
        };

        tokio::select! {
            cmd = rx.recv() => {
                match cmd {
                    Some(cmd) => handle_command(cmd, &mut state),
                    None => break,
                }
            }
            _ = sleep => {}
        }
    }
    let current_stop = shared.stop_requested.load(Ordering::Acquire);
    for waiter in state.poll_stop_waiters.drain(..) {
        let _ = waiter.send(current_stop);
    }
}

fn earliest_deadline(pending: &[PendingFlush]) -> Option<Instant> {
    pending.iter().map(|p| p.deadline).min()
}

fn complete_expired(shared: &SharedProgress, pending: &mut Vec<PendingFlush>) -> bool {
    let now = Instant::now();
    let mut exit = false;
    let mut i = 0;
    while i < pending.len() {
        if now >= pending[i].deadline {
            let p = pending.swap_remove(i);
            let stats = shared.snapshot(p.target_seq, None);
            let _ = p.reply.send(stats);
            exit |= p.exit_after;
        } else {
            i += 1;
        }
    }
    exit
}

fn complete_expired_during_inflight(shared: &SharedProgress, pending: &mut Vec<PendingFlush>) -> bool {
    let now = Instant::now();
    let mut exit_expired = false;
    let mut i = 0;
    while i < pending.len() {
        if now >= pending[i].deadline {
            let p = pending.swap_remove(i);
            let stats = shared.snapshot(p.target_seq, None);
            let _ = p.reply.send(stats);
            if p.exit_after {
                exit_expired = true;
            }
        } else {
            i += 1;
        }
    }
    exit_expired
}

fn complete_satisfied_flushes(shared: &SharedProgress, pending: &mut Vec<PendingFlush>) {
    let acked = shared.acked_seq.load(Ordering::Acquire);
    let mut i = 0;
    while i < pending.len() {
        if !pending[i].mark_finished && !pending[i].exit_after && acked >= pending[i].target_seq {
            let p = pending.swap_remove(i);
            let stats = shared.snapshot(p.target_seq, None);
            let _ = p.reply.send(stats);
        } else {
            i += 1;
        }
    }
}

fn complete_satisfied_finishes(shared: &SharedProgress, wal_caught_up: bool, pending: &mut Vec<PendingFlush>) -> bool {
    let acked = shared.acked_seq.load(Ordering::Acquire);
    let mut exit = false;
    let mut i = 0;
    while i < pending.len() {
        if wal_caught_up || acked >= pending[i].target_seq {
            let p = pending.swap_remove(i);
            let stats = shared.snapshot(p.target_seq, None);
            let _ = p.reply.send(stats);
            exit |= p.exit_after;
        } else {
            i += 1;
        }
    }
    exit
}

fn complete_all_pending(shared: &SharedProgress, pending: &mut Vec<PendingFlush>) -> bool {
    let mut exit = false;
    for p in pending.drain(..) {
        let stats = shared.snapshot(p.target_seq, None);
        let _ = p.reply.send(stats);
        exit |= p.exit_after;
    }
    exit
}

fn handle_command(cmd: WorkerCommand, state: &mut WorkerState) {
    match cmd {
        WorkerCommand::Wake => {
            if state.first_pending_since.is_none() {
                state.first_pending_since = Some(Instant::now());
            }
        }
        WorkerCommand::Flush { target_seq, deadline, reply } => {
            if !state.bo.server_mandated && !state.bo.probed_on_flush {
                state.bo.retry_at = None;
                state.bo.probed_on_flush = true;
            }
            state.pending.push(PendingFlush { target_seq, deadline, mark_finished: false, exit_after: false, reply });
        }
        WorkerCommand::Finish { target_seq, deadline, mark_finished, reply } => {
            if !state.bo.server_mandated {
                state.bo.reset();
            }
            state.pending.push(PendingFlush { target_seq, deadline, mark_finished, exit_after: true, reply });
        }
        WorkerCommand::HardwareSamples { time_ms, points } => {
            if !points.is_empty() {
                if state.hw_queue.len() >= MAX_HW_QUEUE {
                    state.hw_queue.pop_front();
                }
                state.hw_queue.push_back((time_ms, points));
            }
        }
        WorkerCommand::PollStop { reply } => {
            state.poll_stop_waiters.push(reply);
        }
        WorkerCommand::Stop => {
            state.stop_requested = true;
        }
    }
}

enum Cancellable<T> {
    Done(T),
    Interrupted,
}

async fn run_cancellable<F, T>(
    fut: F,
    shared: &SharedProgress,
    rx: &mut async_mpsc::UnboundedReceiver<WorkerCommand>,
    state: &mut WorkerState,
) -> Cancellable<T>
where
    F: std::future::Future<Output = T>,
{
    tokio::pin!(fut);
    loop {
        let deadline = earliest_deadline(&state.pending);
        let sleep = async {
            match deadline {
                Some(dl) => tokio::time::sleep(dl.saturating_duration_since(Instant::now())).await,
                None => std::future::pending::<()>().await,
            }
        };
        tokio::select! {
            res = &mut fut => return Cancellable::Done(res),
            _ = sleep => {
                if complete_expired_during_inflight(shared, &mut state.pending) {
                    state.stop_requested = true;
                    return Cancellable::Interrupted;
                }
            }
            cmd = rx.recv() => {
                match cmd {
                    Some(WorkerCommand::Wake) => {
                        if state.first_pending_since.is_none() {
                            state.first_pending_since = Some(Instant::now());
                        }
                    }
                    Some(WorkerCommand::Stop) | None => {
                        state.stop_requested = true;
                        return Cancellable::Interrupted;
                    }
                    Some(other) => {
                        handle_command(other, state);
                        if complete_expired_during_inflight(shared, &mut state.pending) {
                            state.stop_requested = true;
                            return Cancellable::Interrupted;
                        }
                    }
                }
            }
        }
    }
}

/// Syncs a single spool directory (without recursing into `fork-*` children).
/// Returns `(stats, new_quarantined_records, new_dropped_points)` for this session.
async fn sync_single_spool_async(
    spool_dir: &Path,
    server: Option<&str>,
    token: Option<String>,
    opts: SyncOptions,
    parent_tokens: &[String],
) -> Result<(SyncStats, u64, u64)> {
    if !meta_path(spool_dir).exists() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::NotFound,
            format!("no spool metadata at {}", meta_path(spool_dir).display()),
        )
        .into());
    }
    let _lock = crate::spool::SpoolLock::acquire(spool_dir)?;
    let mut engine =
        UploadEngine::open(spool_dir.to_path_buf(), server, token, true, opts.retry_rejected_metrics, false, None)?;
    if !parent_tokens.is_empty() {
        engine.parent_tokens = parent_tokens.to_vec();
    }
    let mut store_replays = 0usize;
    'sync_cycle: loop {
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
                    if e.is_retryable() && retries < opts.max_retries {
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
                    Ok(true) => break 'sync_cycle,
                    Ok(false) if store_replays < 2 => {
                        store_replays += 1;
                        continue 'sync_cycle;
                    }
                    Ok(false) => break 'sync_cycle,
                    Err(e) if e.is_retryable() && finish_retries < opts.max_retries => {
                        finish_retries += 1;
                        let delay = e.retry_after().unwrap_or(finish_backoff);
                        tokio::time::sleep(delay).await;
                        finish_backoff = (finish_backoff * 2).min(MAX_BACKOFF);
                    }
                    Err(e) => return Err(e),
                }
            }
        } else {
            break 'sync_cycle;
        }
    }

    Ok((engine.snapshot_stats(0), engine.session_quarantined_records, engine.session_dropped_points))
}

/// Async implementation of standalone crash-recovery / offline spool sync.
/// Also syncs any pending `fork-*` child spool directories inside `spool_dir` before marking finished.
pub async fn sync_spool_async_inner(
    spool_dir: &Path,
    server: Option<&str>,
    token: Option<String>,
    opts: SyncOptions,
) -> Result<SyncStats> {
    if !meta_path(spool_dir).exists() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::NotFound,
            format!("no spool metadata at {}", meta_path(spool_dir).display()),
        )
        .into());
    }
    let _lock = crate::spool::SpoolLock::acquire(spool_dir)?;
    let mut engine = UploadEngine::open(
        spool_dir.to_path_buf(),
        server,
        token.clone(),
        true,
        opts.retry_rejected_metrics,
        false,
        None,
    )?;
    let mut store_replays = 0usize;
    'outer_sync: loop {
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
                    if e.is_retryable() && retries < opts.max_retries {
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

        // Drain any pending `fork-*` child spool directories before marking the run finished.
        let child_opts = SyncOptions {
            max_retries: opts.max_retries,
            mark_finished: false,
            retry_rejected_metrics: opts.retry_rejected_metrics,
        };
        let target_server = engine.target_server.clone();
        let current_sid = engine.meta.store_id.clone();
        let parent_tokens: Vec<String> = engine.meta.attempt_history().into_iter().map(|t| t.token).collect();
        for child_dir in list_fork_spools(spool_dir) {
            if !opts.retry_rejected_metrics && is_child_spool_already_drained(&child_dir, current_sid.as_deref()) {
                continue;
            }
            let (child_stats, new_q, new_d) =
                sync_single_spool_async(&child_dir, Some(&target_server), token.clone(), child_opts, &parent_tokens)
                    .await?;
            engine.uploaded_records += child_stats.uploaded_records;
            engine.uploaded_points += child_stats.uploaded_points;
            engine.duplicates += child_stats.duplicates;
            engine.truncated_tail_bytes += child_stats.truncated_tail_bytes;
            engine.cursor.quarantined_records += new_q;
            engine.cursor.dropped_points += new_d;
            if let Some(err) = child_stats.last_error {
                engine.record_rejection(format!("fork spool {}: {err}", child_dir.display()));
            }
        }

        if opts.mark_finished {
            let mut finish_retries = 0usize;
            let mut finish_backoff = INITIAL_BACKOFF;
            loop {
                match engine.finish_run().await {
                    Ok(true) => break 'outer_sync,
                    Ok(false) if store_replays < 2 => {
                        store_replays += 1;
                        continue 'outer_sync;
                    }
                    Ok(false) => break 'outer_sync,
                    Err(e) if e.is_retryable() && finish_retries < opts.max_retries => {
                        finish_retries += 1;
                        let delay = e.retry_after().unwrap_or(finish_backoff);
                        tokio::time::sleep(delay).await;
                        finish_backoff = (finish_backoff * 2).min(MAX_BACKOFF);
                    }
                    Err(e) => return Err(e),
                }
            }
        } else {
            break 'outer_sync;
        }
    }

    Ok(engine.snapshot_stats(0))
}
