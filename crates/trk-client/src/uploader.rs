//! HTTP transport, TRKB batch upload, per-store cursor & store-identity guard, deterministic
//! batch planning, per-metric quarantine, exponential backoff + `Retry-After`, and background uploader.

use crate::{
    SyncOptions, SyncStats,
    error::{ClientError, Result},
    spool::{
        MetricClock, PlannedBatch, SpoolCursor, SpoolMeta, StoreProgress, WalBatch, WalRecord, append_batch_plan,
        encode_wal_frame, list_fork_spools, load_batch_plan, load_cursor_checked, load_meta, meta_path,
        quarantine_path, quarantine_wal_slice, read_wal_batch, read_wal_exact_range, save_cursor, save_meta, scan_wal,
        sync_wal_file, wal_path,
    },
};
use reqwest::{Method, StatusCode, header};
use std::{
    collections::BTreeMap,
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
    AttemptSpec, FixedCountsBatch, MetricSpec, Receipt, RunState, ScalarColumns, WriterSpec,
    api::{AttemptCreated, CreateRun, CreatedRun, InternRequest, InternResponse, PatchRun, WriterCreated, headers},
    frame::{self, Key},
};

/// Maximum approximate WAL bytes packed into one TRKB HTTP request (well under 16 MiB server cap).
const MAX_BATCH_APPROX_BYTES: usize = 8 << 20;
/// Maximum metrics sent in one `POST /metrics:intern` JSON request (stays well under 16 MiB).
const MAX_INTERN_CHUNK: usize = 2_000;
const INITIAL_BACKOFF: Duration = Duration::from_millis(100);
const MAX_BACKOFF: Duration = Duration::from_secs(10);
const MAX_RETRY_AFTER: Duration = Duration::from_secs(60);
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
        wal_len > acked_offset || self.latest_seq.load(Ordering::Acquire) > self.acked_seq.load(Ordering::Acquire)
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
    pub done_rx: mpsc::Receiver<()>,
    pub join: Option<std::thread::JoinHandle<()>>,
}

impl WorkerHandle {
    /// Signals the worker to stop and waits briefly for exit without blocking indefinitely.
    pub fn stop_and_wait(&mut self, grace: Duration) {
        let _ = self.tx.send(WorkerCommand::Stop);
        let exited = self.done_rx.recv_timeout(grace).is_ok();
        if exited && let Some(join) = self.join.take() {
            let _ = join.join();
        }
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
}

impl TrkHttp {
    pub fn new(server: &str, token: Option<String>) -> Result<Self> {
        // `ring` for TLS, matching `trk-store`. Someone else may have chosen already.
        #[allow(deprecated)]
        let _ = rustls::crypto::ring::default_provider().install_default();
        let base = validate_server_url(server)?;

        // Try the standard platform-verifier client first so both `https://` endpoints and
        // `http:// -> https://` redirects work on hosts with system CA bundles.
        let default_res =
            reqwest::Client::builder().connect_timeout(Duration::from_secs(5)).timeout(Duration::from_secs(30)).build();
        let http = match default_res {
            Ok(client) => client,
            Err(default_err) if base.starts_with("http://") => {
                // On bare containers with no CA bundle, plain `http://` must still succeed.
                #[allow(deprecated)]
                let provider = Arc::new(rustls::crypto::ring::default_provider());
                let tls = rustls::ClientConfig::builder_with_provider(provider)
                    .with_safe_default_protocol_versions()
                    .map_err(|e| ClientError::Uploader(format!("failed to initialize TLS config: {e}")))?
                    .with_root_certificates(rustls::RootCertStore::empty())
                    .with_no_client_auth();
                reqwest::Client::builder()
                    .connect_timeout(Duration::from_secs(5))
                    .timeout(Duration::from_secs(30))
                    .tls_backend_preconfigured(tls)
                    .build()
                    .map_err(|_| {
                        ClientError::Uploader(format!(
                            "failed to build HTTP client: {}",
                            format_error_chain(&default_err)
                        ))
                    })?
            }
            Err(default_err) => {
                return Err(ClientError::Uploader(format!(
                    "failed to build HTTPS client (check system CA certificates / SSL_CERT_FILE): {}",
                    format_error_chain(&default_err)
                )));
            }
        };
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
        if let Ok(v) = serde_json::from_str::<serde_json::Value>(&text) {
            let code = v["error"].as_str().unwrap_or(status.canonical_reason().unwrap_or("Error")).to_owned();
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
            .map_err(|e| ParsedServerError { err: e.into(), store_id: None })?;
        let sid = Self::header_store_id(&resp);
        if !resp.status().is_success() {
            return Err(Self::parse_error(resp).await);
        }
        let parsed =
            resp.json::<Resp>().await.map_err(|e| ParsedServerError { err: e.into(), store_id: sid.clone() })?;
        Ok((parsed, sid))
    }

    /// Queries `/v1/stats` to discover the server's stable `store_id`.
    pub async fn fetch_store_id(&self) -> Result<Option<String>> {
        let resp = self.request(Method::GET, "/v1/stats", None).send().await?;
        let header_sid = Self::header_store_id(&resp);
        if !resp.status().is_success() {
            return Err(Self::parse_error(resp).await.err);
        }
        let body: serde_json::Value = resp.json().await?;
        let body_sid = body["store_id"].as_str().filter(|s| !s.is_empty()).map(str::to_owned);
        Ok(header_sid.or(body_sid))
    }

    /// Probes whether the run still exists on the server (`GET /v1/projects/{p}/runs/{r}`).
    /// Returns `Ok(true)` if 2xx, `Ok(false)` if 404, or `Err` on transport/other error.
    async fn check_run_exists(&self, meta: &SpoolMeta) -> Result<bool> {
        let path = format!("/v1/projects/{}/runs/{}", meta.project, meta.run_name);
        let resp = self.request(Method::GET, &path, meta.store_id.as_deref()).send().await?;
        if resp.status().is_success() {
            return Ok(true);
        }
        if resp.status() == StatusCode::NOT_FOUND {
            return Ok(false);
        }
        Err(Self::parse_error(resp).await.err)
    }

    /// Runs the idempotent run -> attempt -> writer handshake if not already persisted in `meta`.
    async fn ensure_handshake(
        &self,
        spool_dir: &Path,
        meta: &mut SpoolMeta,
    ) -> std::result::Result<(), ParsedServerError> {
        if meta.run_id.is_some() && meta.attempt_id.is_some() && meta.writer_id.is_some() {
            return Ok(());
        }
        let expected_sid = meta.store_id.clone();

        if meta.run_id.is_none() {
            let create_run = CreateRun {
                name: meta.run_name.clone(),
                group: meta.group.clone(),
                tags: meta.tags.clone(),
                config: meta.config.clone(),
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
            let attempt_spec =
                AttemptSpec { client_attempt_token: Some(meta.client_attempt_token.clone()), ..AttemptSpec::default() };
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

        save_meta(spool_dir, meta).map_err(|e| ParsedServerError { err: e, store_id: None })?;
        Ok(())
    }

    /// Interns one slice of `(name, is_wall)` metrics, bisecting on 413 (payload too large) and
    /// isolating individual permanently rejected metrics (400/422) into `meta.rejected_metrics`
    /// without blocking valid sibling metrics.
    async fn intern_slice(
        &self,
        meta: &mut SpoolMeta,
        items: &[(String, bool)],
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
                .map(|(name, is_wall)| if *is_wall { MetricSpec::wall_time(name) } else { MetricSpec::scalar(name) })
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
                        });
                    }
                    if let Some(sid) = sid {
                        meta.store_id = Some(sid);
                    }
                    for ((name, is_wall), id) in slice.iter().zip(resp.ids) {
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
                Err(pe) if is_permanent_bad_record(&pe.err) => {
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
        let mut missing: BTreeMap<String, bool> = BTreeMap::new();
        for rec in records {
            let is_wall = rec.step.is_none() && rec.time_ms.is_some();
            for (name, _) in &rec.points {
                if !meta.metric_ids.contains_key(name.as_str()) && !meta.rejected_metrics.contains(name.as_str()) {
                    missing.entry(name.clone()).or_insert(is_wall);
                }
            }
        }
        if missing.is_empty() {
            return Ok(Vec::new());
        }
        let items: Vec<(String, bool)> = missing.into_iter().collect();
        let mut rejected_reasons = Vec::new();
        self.intern_slice(meta, &items, &mut rejected_reasons).await?;
        save_meta(spool_dir, meta).map_err(|e| ParsedServerError { err: e, store_id: None })?;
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
            .map_err(|e| ParsedServerError { err: e.into(), store_id: None })?;
        let sid = Self::header_store_id(&resp);
        if !resp.status().is_success() {
            return Err(Self::parse_error(resp).await);
        }
        let receipt =
            resp.json::<Receipt>().await.map_err(|e| ParsedServerError { err: e.into(), store_id: sid.clone() })?;
        Ok((receipt, sid))
    }

    /// Marks the run as `finished` on the server.
    async fn mark_finished(&self, meta: &SpoolMeta) -> std::result::Result<Option<String>, ParsedServerError> {
        let path = format!("/v1/projects/{}/runs/{}", meta.project, meta.run_name);
        let patch = PatchRun { state: Some(RunState::Finished), ..PatchRun::default() };
        let resp = self
            .request(Method::PATCH, &path, meta.store_id.as_deref())
            .header(header::CONTENT_TYPE, "application/json")
            .json(&patch)
            .send()
            .await
            .map_err(|e| ParsedServerError { err: e.into(), store_id: None })?;
        let sid = Self::header_store_id(&resp);
        if !resp.status().is_success() {
            return Err(Self::parse_error(resp).await);
        }
        Ok(sid)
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
    in_flight: Option<PreparedBatch>,
    batch_record_cap: Option<usize>,
    store_checked: bool,
    shared: Option<Arc<SharedProgress>>,
    uploaded_records: u64,
    uploaded_points: u64,
    duplicates: u64,
    truncated_tail_bytes: u64,
    last_snapshot: Option<i64>,
    last_error: Option<String>,
    /// Persistent summary of any rejected metrics / quarantined records so `finish()` and
    /// `sync_spool()` never report a clean `last_error: None` after dropping data.
    rejected_error: Option<String>,
    run_finished: bool,
}

impl UploadEngine {
    fn open(
        spool_dir: PathBuf,
        server_override: Option<&str>,
        token: Option<String>,
        needs_store_check: bool,
        shared: Option<Arc<SharedProgress>>,
    ) -> Result<Self> {
        let meta = load_meta(&spool_dir)?;
        let raw_target = server_override.unwrap_or(&meta.server);
        let target_server = validate_server_url(raw_target)?;
        let cursor = load_cursor_checked(&spool_dir)?;
        let batch_plan = load_batch_plan(&spool_dir)?;
        let http = TrkHttp::new(&target_server, token.clone())?;

        let server_differs = normalize_server(&meta.server) != target_server;
        let cursor_store_mismatch = cursor.acked_offset > 0 && cursor.store_id != meta.store_id;
        let store_checked = !(needs_store_check
            || server_differs
            || cursor_store_mismatch
            || meta.run_id.is_none()
            || meta.store_id.is_none());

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
            in_flight: None,
            batch_record_cap: None,
            store_checked,
            shared,
            uploaded_records: 0,
            uploaded_points: 0,
            duplicates: 0,
            truncated_tail_bytes: 0,
            last_snapshot: None,
            last_error: rejected_error.clone(),
            rejected_error,
            run_finished: false,
        })
    }

    fn effective_last_error(&self) -> Option<String> {
        self.last_error.clone().or_else(|| self.rejected_error.clone())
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
            // Only overwrite saved server IDs if `meta.store_id` matches `sid`; after a crash
            // mid-switch, `meta` may already have cleared IDs while `cursor.store_id` still
            // holds the previous store.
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
                writer_id: if same_meta { self.meta.writer_id } else { prev.as_ref().and_then(|p| p.writer_id) },
                metric_ids: if same_meta {
                    self.meta.metric_ids.clone()
                } else {
                    prev.as_ref().map(|p| p.metric_ids.clone()).unwrap_or_default()
                },
                rejected_metrics: if same_meta {
                    self.meta.rejected_metrics.clone()
                } else {
                    prev.as_ref().map(|p| p.rejected_metrics.clone()).unwrap_or_default()
                },
                run_finished: if same_meta {
                    self.meta.run_finished
                } else {
                    prev.as_ref().is_some_and(|p| p.run_finished)
                },
            };
            self.cursor.per_store.insert(sid, entry);
        }
    }

    /// Crash-safe store switch or reset: preserves `batches.log` (so returning to a prior store
    /// cuts byte-identical frames), saves the outgoing store's cursor into `cursor.per_store`,
    /// restores the incoming store's saved cursor if previously seen (or resets to 0 if brand new),
    /// writes `cursor.json` FIRST, and then updates `meta.json`.
    fn switch_to_store(&mut self, new_store_id: String) -> Result<()> {
        self.in_flight = None;
        self.batch_record_cap = None;
        self.snapshot_current_store_progress();

        let restored = self.cursor.per_store.get(&new_store_id).cloned();
        if let Some(prev) = restored {
            self.cursor.acked_seq = prev.acked_seq;
            self.cursor.acked_offset = prev.acked_offset;
            self.cursor.acked_points = prev.acked_points;
            self.cursor.quarantined_records = prev.quarantined_records;
            self.cursor.dropped_points = prev.dropped_points;
            self.cursor.store_id = Some(new_store_id.clone());
            save_cursor(&self.spool_dir, &self.cursor)?;

            self.meta.server = self.target_server.clone();
            self.meta.store_id = Some(new_store_id);
            self.meta.run_id = prev.run_id;
            self.meta.attempt_id = prev.attempt_id;
            self.meta.writer_id = prev.writer_id;
            self.meta.metric_ids = prev.metric_ids;
            self.meta.rejected_metrics = prev.rejected_metrics;
            self.meta.run_finished = prev.run_finished;
            save_meta(&self.spool_dir, &self.meta)?;
            self.run_finished = false;
        } else {
            self.cursor.acked_seq = 0;
            self.cursor.acked_offset = 0;
            self.cursor.acked_points = 0;
            self.cursor.quarantined_records = 0;
            self.cursor.dropped_points = 0;
            self.cursor.store_id = Some(new_store_id.clone());
            save_cursor(&self.spool_dir, &self.cursor)?;

            self.meta.server = self.target_server.clone();
            self.meta.clear_server_state();
            self.meta.store_id = Some(new_store_id);
            save_meta(&self.spool_dir, &self.meta)?;
            self.run_finished = false;
        }
        self.rejected_error = if !self.meta.rejected_metrics.is_empty() {
            let names: Vec<&str> = self.meta.rejected_metrics.iter().map(String::as_str).collect();
            Some(format!("rejected metric(s): {}", names.join(", ")))
        } else {
            None
        };
        self.sync_shared();
        Ok(())
    }

    /// Confirms whether `target_server` serves the same store identity as our cached metadata and
    /// cursor. Treats an absent `store_id` (pre-upgrade server) as unknown rather than different;
    /// restores per-store cursor when returning to a previously synced store (`A -> B -> A`).
    async fn ensure_store_identity(&mut self) -> Result<()> {
        if self.store_checked {
            return Ok(());
        }
        let remote_sid = self.http.fetch_store_id().await?;
        let Some(remote_sid) = remote_sid else {
            self.store_checked = true;
            return Ok(());
        };

        let cursor_known_different = self.cursor.store_id.as_deref().is_some_and(|sid| sid != remote_sid.as_str());
        let meta_known_different = self.meta.store_id.as_deref().is_some_and(|sid| sid != remote_sid.as_str());
        // If `cursor.store_id` is None (pre-upgrade spool) AND `meta.run_id` is None while the
        // target URL changed, we cannot assume the new URL is the same store.
        let unknown_after_switch = self.cursor.store_id.is_none()
            && self.meta.store_id.is_none()
            && self.cursor.acked_offset > 0
            && self.meta.run_id.is_none();

        if cursor_known_different || meta_known_different || unknown_after_switch {
            tracing::info!(
                old_meta_store = ?self.meta.store_id,
                old_cursor_store = ?self.cursor.store_id,
                new_store = %remote_sid,
                "switching spool state to target server store_id"
            );
            self.switch_to_store(remote_sid)?;
        } else {
            let mut meta_changed = false;
            if self.meta.store_id.as_deref() != Some(remote_sid.as_str()) {
                self.meta.store_id = Some(remote_sid.clone());
                meta_changed = true;
            }
            if normalize_server(&self.meta.server) != self.target_server {
                self.meta.server = self.target_server.clone();
                meta_changed = true;
            }
            if meta_changed {
                save_meta(&self.spool_dir, &self.meta)?;
            }
            if self.cursor.store_id.as_deref() != Some(remote_sid.as_str()) {
                self.cursor.store_id = Some(remote_sid);
                self.snapshot_current_store_progress();
                save_cursor(&self.spool_dir, &self.cursor)?;
            }
        }
        self.store_checked = true;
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

    fn read_next_wal_batch(&self) -> Result<WalBatch> {
        let wal = wal_path(&self.spool_dir);
        let offset = self.cursor.acked_offset;
        // When not actively bisecting due to 400/413, honor any previously persisted batch
        // boundary from `batches.log` so replays after lost ACKs or deleted `cursor.json` cut
        // byte-identical `(attempt, writer, seq)` frames.
        if self.batch_record_cap.is_none()
            && let Some(&planned) = self.batch_plan.get(&offset)
            && let Some(batch) = read_wal_exact_range(&wal, planned.start_offset, planned.end_offset)?
            && batch.records.last().is_some_and(|r| r.seq == planned.last_seq)
        {
            return Ok(batch);
        }
        let max_points = self.meta.max_batch_points.clamp(1, frame::MAX_POINTS);
        read_wal_batch(&wal, offset, max_points, MAX_BATCH_APPROX_BYTES, self.batch_record_cap)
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
                let batch = self.read_next_wal_batch()?;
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

                if let Err(pe) = self.http.ensure_handshake(&self.spool_dir, &mut self.meta).await {
                    if let Some(new_sid) = confirmed_store_mismatch(&pe, self.meta.store_id.as_deref())
                        && !store_reset_once
                    {
                        store_reset_once = true;
                        self.switch_to_store(new_sid)?;
                        continue;
                    }
                    return Err(pe.err);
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
                            self.switch_to_store(new_sid)?;
                            continue;
                        }
                        return Err(pe.err);
                    }
                }

                let attempt = self.meta.attempt_id.expect("attempt_id set by handshake");
                let writer = self.meta.writer_id.expect("writer_id set by handshake");
                let mut columns = ScalarColumns::with_capacity(batch.total_points);
                let mut dropped_points = 0u64;
                let mut uploaded_records = 0u64;
                let mut quarantined_records = 0u64;
                let mut dropped_wal_bytes = Vec::new();
                let mut enc_buf = Vec::new();
                for rec in &batch.records {
                    let before = columns.len();
                    for (name, value) in &rec.points {
                        if let Some(&metric_id) = self.meta.metric_ids.get(name) {
                            columns.push(metric_id, rec.step, rec.time_ms, None, *value);
                        } else {
                            dropped_points += 1;
                        }
                    }
                    if columns.len() > before {
                        uploaded_records += 1;
                    } else {
                        quarantined_records += 1;
                        let pts: Vec<(&str, f64)> = rec.points.iter().map(|(n, v)| (n.as_str(), *v)).collect();
                        if encode_wal_frame(rec.seq, rec.step, rec.time_ms, &pts, &mut enc_buf).is_ok() {
                            dropped_wal_bytes.extend_from_slice(&enc_buf);
                        }
                    }
                }

                if columns.is_empty() {
                    // Every point in this batch belonged to rejected metric(s): quarantine slice
                    // cleanly and advance without making any wasted `/batches` call.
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

                let uploaded_points = columns.len() as u64;
                let key = Key { attempt, writer, seq: last_seq as i64 };
                let (frame_bytes, _digest) = frame::encode(key, &columns, &FixedCountsBatch::default());

                // Sync `spool.wal` and persist+sync `batches.log` BEFORE sending `POST /batches`
                // so a power loss after server commit cannot drop transmitted WAL records or
                // batch boundaries and cause sequence-number reuse on restart.
                sync_wal_file(&self.spool_dir)?;
                let planned = PlannedBatch { start_offset, end_offset, last_seq };
                if self.batch_plan.get(&start_offset).copied() != Some(planned) {
                    append_batch_plan(&self.spool_dir, planned)?;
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
                    self.snapshot_current_store_progress();
                    save_cursor(&self.spool_dir, &self.cursor)?;
                    self.uploaded_records += done.uploaded_records;
                    self.uploaded_points += done.uploaded_points;
                    if receipt.duplicate {
                        self.duplicates += 1;
                    }
                    self.last_snapshot = Some(receipt.snapshot);
                    self.last_error = self.rejected_error.clone();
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
                    self.switch_to_store(new_sid)?;
                }
                Err(pe) if matches!(&pe.err, ClientError::Server { status: 404, .. }) && !store_reset_once => {
                    // Distinguish (a) genuine store reset, (b) deleted run on the same store, and
                    // (c) transient proxy 404 on `/batches`.
                    match self.http.fetch_store_id().await {
                        Ok(Some(remote_sid)) if self.meta.store_id.as_deref() != Some(remote_sid.as_str()) => {
                            tracing::warn!(
                                old_store = ?self.meta.store_id,
                                new_store = %remote_sid,
                                "404 confirmed server store reset; switching cursor"
                            );
                            store_reset_once = true;
                            self.switch_to_store(remote_sid)?;
                        }
                        Ok(Some(_)) => match self.http.check_run_exists(&self.meta).await {
                            Ok(false) => {
                                // Confirmed deleted run on the same store: fail promptly instead of
                                // spinning forever.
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
                            Ok(true) => {
                                // Run still exists on the same store -> transient proxy 404 on
                                // `/batches`. Retry with normal growing exponential backoff
                                // (`retry_after: None`), keeping `in_flight` and `cursor` intact.
                                return Err(ClientError::Server {
                                    status: StatusCode::SERVICE_UNAVAILABLE.as_u16(),
                                    code: "TransientNotFound".into(),
                                    message: "transient 404 on /batches while run exists on server".into(),
                                    retry_after: None,
                                });
                            }
                            Err(_) => return Err(pe.err),
                        },
                        _ => return Err(pe.err),
                    }
                }
                Err(pe) if matches!(&pe.err, ClientError::Server { status: 413, .. }) && rec_count > 1 => {
                    self.in_flight = None;
                    self.batch_record_cap = Some((rec_count / 2).max(1));
                }
                Err(pe) if is_uninterned_metric_error(&pe.err) && !reintern_once => {
                    // Store was restored from an older backup with the same `store_id` but missing
                    // newer metric IDs: clear cached metric IDs and re-intern instead of quarantining.
                    tracing::warn!(error = %pe.err, "cached metric id missing on server; re-interning metrics");
                    reintern_once = true;
                    self.in_flight = None;
                    self.meta.metric_ids.clear();
                    save_meta(&self.spool_dir, &self.meta)?;
                }
                Err(pe) if is_permanent_bad_record(&pe.err) => {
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
                Err(pe) => return Err(pe.err),
            }
        }
    }

    async fn finish_run(&mut self) -> Result<()> {
        let mut store_reset_once = false;
        loop {
            self.ensure_store_identity().await?;
            if let Err(pe) = self.http.ensure_handshake(&self.spool_dir, &mut self.meta).await {
                if let Some(new_sid) = confirmed_store_mismatch(&pe, self.meta.store_id.as_deref())
                    && !store_reset_once
                {
                    store_reset_once = true;
                    self.switch_to_store(new_sid)?;
                    continue;
                }
                return Err(pe.err);
            }
            match self.http.mark_finished(&self.meta).await {
                Ok(_) => {
                    self.meta.run_finished = true;
                    save_meta(&self.spool_dir, &self.meta)?;
                    self.snapshot_current_store_progress();
                    save_cursor(&self.spool_dir, &self.cursor)?;
                    self.run_finished = true;
                    self.last_error = self.rejected_error.clone();
                    self.sync_shared();
                    return Ok(());
                }
                Err(pe)
                    if confirmed_store_mismatch(&pe, self.meta.store_id.as_deref()).is_some() && !store_reset_once =>
                {
                    let new_sid = confirmed_store_mismatch(&pe, self.meta.store_id.as_deref()).unwrap();
                    store_reset_once = true;
                    self.switch_to_store(new_sid)?;
                }
                Err(pe) => return Err(pe.err),
            }
        }
    }

    /// Drains any unlocked `fork-*` child spool directories inside `self.spool_dir` so records
    /// written by forked children that exited without flushing are not stranded.
    async fn drain_fork_children(&mut self) {
        let children = list_fork_spools(&self.spool_dir);
        if children.is_empty() {
            return;
        }
        let child_opts = SyncOptions { max_retries: 2, mark_finished: false };
        for child_dir in children {
            match sync_single_spool_async(&child_dir, Some(&self.target_server), self.token.clone(), child_opts).await {
                Ok(child_stats) => {
                    self.uploaded_records += child_stats.uploaded_records;
                    self.uploaded_points += child_stats.uploaded_points;
                    self.duplicates += child_stats.duplicates;
                    self.cursor.quarantined_records += child_stats.quarantined_records;
                    self.cursor.dropped_points += child_stats.dropped_points;
                    if let Some(err) = child_stats.last_error {
                        self.record_rejection(format!("fork spool {}: {err}", child_dir.display()));
                    }
                    self.sync_shared();
                }
                Err(ClientError::Locked(_)) => {
                    tracing::warn!(
                        child = %child_dir.display(),
                        "forked child spool is still locked by an active child process"
                    );
                }
                Err(e) => {
                    tracing::warn!(child = %child_dir.display(), error = %e, "failed to sync forked child spool");
                    self.last_error = Some(format!("fork spool {}: {e}", child_dir.display()));
                    self.sync_shared();
                }
            }
        }
    }
}

/// Only treats a `412` as a store mismatch when `trk-server` explicitly returned
/// `error: "StoreMismatch"` together with a `store_id` different from our cached `store_id`.
/// A foreign 412 from a proxy or middleware never resets the cursor.
fn confirmed_store_mismatch(pe: &ParsedServerError, current_store_id: Option<&str>) -> Option<String> {
    if !matches!(&pe.err, ClientError::Server { status: 412, code, .. } if code == "StoreMismatch") {
        return None;
    }
    let sid = pe.store_id.as_ref()?;
    if current_store_id == Some(sid.as_str()) {
        return None;
    }
    Some(sid.clone())
}

fn is_uninterned_metric_error(err: &ClientError) -> bool {
    matches!(
        err,
        ClientError::Server { status: 400, message, .. }
            if message.contains("not interned") || message.contains("is not registered")
    )
}

fn is_permanent_bad_record(err: &ClientError) -> bool {
    matches!(err, ClientError::Server { status: 400 | 422, .. })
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
        Some(Arc::clone(&shared)),
    ) {
        Ok(e) => e,
        Err(e) => {
            shared.set_fatal_error(format!("uploader initialization failed: {e}"));
            tracing::error!(error = %e, "trk-client uploader failed to open spool");
            return;
        }
    };

    let mut bo = BackoffState::new();
    let mut pending: Vec<PendingFlush> = Vec::new();
    let mut stop_requested = false;
    let mut first_pending_since: Option<Instant> = if shared.has_unacked() { Some(Instant::now()) } else { None };
    // Upper sequence bound for the current cadence drain so steady logging does not turn one
    // cadence tick into an unbounded stream of micro-batches.
    let mut cadence_target_seq: Option<u64> = None;

    loop {
        while let Ok(cmd) = rx.try_recv() {
            handle_command(cmd, &mut pending, &mut bo, &mut first_pending_since, &mut stop_requested);
        }
        if stop_requested {
            break;
        }

        if complete_expired(&shared, &mut pending) {
            break;
        }
        complete_satisfied_flushes(&shared, &mut pending);

        let now = Instant::now();
        let has_unacked = shared.has_unacked() || engine.in_flight.is_some();
        if has_unacked && first_pending_since.is_none() {
            first_pending_since = Some(now);
        }
        if !has_unacked {
            first_pending_since = None;
            cadence_target_seq = None;
        }
        if cadence_target_seq.is_some_and(|t| engine.cursor.acked_seq >= t) {
            cadence_target_seq = None;
            first_pending_since = if has_unacked { Some(now) } else { None };
        }

        let max_batch_points = engine.meta.max_batch_points.clamp(1, frame::MAX_POINTS) as u64;
        let cadence_due = first_pending_since.is_some_and(|t| now.saturating_duration_since(t) >= flush_interval);
        let full_batch_ready = shared.unacked_points() >= max_batch_points;
        if cadence_target_seq.is_none() && (cadence_due || full_batch_ready) {
            cadence_target_seq = Some(shared.latest_seq.load(Ordering::Acquire));
        }

        let should_upload = !pending.is_empty() || cadence_target_seq.is_some();

        if should_upload && bo.can_try(now) {
            let upload_fut = engine.upload_next_batch();
            let outcome = run_cancellable(
                upload_fut,
                &shared,
                &mut rx,
                &mut pending,
                &mut bo,
                &mut first_pending_since,
                &mut stop_requested,
            )
            .await;

            if stop_requested {
                break;
            }
            match outcome {
                Cancellable::Done(Ok(true)) => {
                    bo.reset();
                    complete_satisfied_flushes(&shared, &mut pending);
                    // If this cadence drain reached its target sequence number, reset the cadence
                    // window instead of chasing newly arriving records with micro-batches.
                    if cadence_target_seq.is_some_and(|t| engine.cursor.acked_seq >= t) {
                        cadence_target_seq = None;
                        first_pending_since = if shared.has_unacked() { Some(Instant::now()) } else { None };
                    }
                    continue;
                }
                Cancellable::Done(Ok(false)) => {
                    bo.reset();
                    first_pending_since = None;
                    cadence_target_seq = None;
                    complete_satisfied_flushes(&shared, &mut pending);

                    let has_exit_waiter =
                        pending.iter().any(|p| p.exit_after && engine.cursor.acked_seq >= p.target_seq);
                    if has_exit_waiter {
                        // Drain any unlocked `fork-*` child spools before closing/finishing.
                        let drain_res = run_cancellable(
                            engine.drain_fork_children(),
                            &shared,
                            &mut rx,
                            &mut pending,
                            &mut bo,
                            &mut first_pending_since,
                            &mut stop_requested,
                        )
                        .await;
                        if stop_requested {
                            break;
                        }
                        if matches!(drain_res, Cancellable::Interrupted) {
                            continue;
                        }
                    }

                    let needs_finish = pending
                        .iter()
                        .any(|p| p.mark_finished && engine.cursor.acked_seq >= p.target_seq && !engine.run_finished);
                    if needs_finish {
                        let finish_res = run_cancellable(
                            engine.finish_run(),
                            &shared,
                            &mut rx,
                            &mut pending,
                            &mut bo,
                            &mut first_pending_since,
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
                                engine.sync_shared();
                                let any_time_left =
                                    pending.iter().any(|p| p.mark_finished && Instant::now() < p.deadline);
                                if e.is_retryable() && any_time_left {
                                    bo.on_error(&e);
                                    continue;
                                }
                            }
                            Cancellable::Interrupted => continue,
                        }
                    }
                    if complete_satisfied_finishes(&shared, &mut pending) {
                        break;
                    }
                }
                Cancellable::Done(Err(e)) => {
                    tracing::warn!(error = %e, "trk-client upload failed");
                    engine.last_error = Some(e.to_string());
                    engine.sync_shared();
                    cadence_target_seq = None;
                    let retryable = e.is_retryable();
                    bo.on_error(&e);
                    if !retryable && complete_all_pending(&shared, &mut pending) {
                        break;
                    }
                }
                Cancellable::Interrupted => continue,
            }
        }

        let mut sleep_until: Option<Instant> = None;
        if let Some(at) = bo.retry_at {
            sleep_until = Some(sleep_until.map_or(at, |s| s.min(at)));
        }
        if let Some(since) = first_pending_since {
            let at = since + flush_interval;
            sleep_until = Some(sleep_until.map_or(at, |s| s.min(at)));
        }
        if let Some(dl) = earliest_deadline(&pending) {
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
                    Some(cmd) => handle_command(cmd, &mut pending, &mut bo, &mut first_pending_since, &mut stop_requested),
                    None => break,
                }
            }
            _ = sleep => {}
        }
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

/// Completes ONLY expired non-exiting `Flush` waiters (without cancelling an in-flight upload!).
/// Returns `true` if an `exit_after` (`Finish`/`Close`) waiter has expired and requires aborting.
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

fn complete_satisfied_finishes(shared: &SharedProgress, pending: &mut Vec<PendingFlush>) -> bool {
    let acked = shared.acked_seq.load(Ordering::Acquire);
    let mut exit = false;
    let mut i = 0;
    while i < pending.len() {
        if acked >= pending[i].target_seq {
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

fn handle_command(
    cmd: WorkerCommand,
    pending: &mut Vec<PendingFlush>,
    bo: &mut BackoffState,
    first_pending_since: &mut Option<Instant>,
    stop_requested: &mut bool,
) {
    match cmd {
        WorkerCommand::Wake => {
            if first_pending_since.is_none() {
                *first_pending_since = Some(Instant::now());
            }
        }
        WorkerCommand::Flush { target_seq, deadline, reply } => {
            // Respect server-mandated `Retry-After` unconditionally; during local backoff after
            // a network outage, allow one immediate probe so `flush()` notices server recovery.
            if !bo.server_mandated && !bo.probed_on_flush {
                bo.retry_at = None;
                bo.probed_on_flush = true;
            }
            pending.push(PendingFlush { target_seq, deadline, mark_finished: false, exit_after: false, reply });
        }
        WorkerCommand::Finish { target_seq, deadline, mark_finished, reply } => {
            if !bo.server_mandated {
                bo.reset();
            }
            pending.push(PendingFlush { target_seq, deadline, mark_finished, exit_after: true, reply });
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
    shared: &SharedProgress,
    rx: &mut async_mpsc::UnboundedReceiver<WorkerCommand>,
    pending: &mut Vec<PendingFlush>,
    bo: &mut BackoffState,
    first_pending_since: &mut Option<Instant>,
    stop_requested: &mut bool,
) -> Cancellable<T>
where
    F: std::future::Future<Output = T>,
{
    tokio::pin!(fut);
    loop {
        let deadline = earliest_deadline(pending);
        let sleep = async {
            match deadline {
                Some(dl) => tokio::time::sleep(dl.saturating_duration_since(Instant::now())).await,
                None => std::future::pending::<()>().await,
            }
        };
        tokio::select! {
            res = &mut fut => return Cancellable::Done(res),
            _ = sleep => {
                if complete_expired_during_inflight(shared, pending) {
                    *stop_requested = true;
                    return Cancellable::Interrupted;
                }
            }
            cmd = rx.recv() => {
                match cmd {
                    Some(WorkerCommand::Wake) => {
                        if first_pending_since.is_none() {
                            *first_pending_since = Some(Instant::now());
                        }
                    }
                    Some(WorkerCommand::Stop) | None => {
                        *stop_requested = true;
                        return Cancellable::Interrupted;
                    }
                    Some(other) => {
                        handle_command(other, pending, bo, first_pending_since, stop_requested);
                        if complete_expired_during_inflight(shared, pending) {
                            *stop_requested = true;
                            return Cancellable::Interrupted;
                        }
                    }
                }
            }
        }
    }
}

/// Syncs a single spool directory (without recursing into `fork-*` children).
async fn sync_single_spool_async(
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
    let mut engine = UploadEngine::open(spool_dir.to_path_buf(), server, token, server.is_some(), None)?;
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

/// Async implementation of standalone crash-recovery / offline spool sync.
/// Also syncs any `fork-*` child spool directories inside `spool_dir` before marking finished.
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
    let mut engine = UploadEngine::open(spool_dir.to_path_buf(), server, token.clone(), server.is_some(), None)?;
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

    // Drain any `fork-*` child spool directories before marking the run finished so unflushed
    // records from forked child processes are never stranded.
    let child_opts = SyncOptions { max_retries: opts.max_retries, mark_finished: false };
    let target_server = engine.target_server.clone();
    for child_dir in list_fork_spools(spool_dir) {
        let child_stats = sync_single_spool_async(&child_dir, Some(&target_server), token.clone(), child_opts).await?;
        engine.uploaded_records += child_stats.uploaded_records;
        engine.uploaded_points += child_stats.uploaded_points;
        engine.duplicates += child_stats.duplicates;
        engine.truncated_tail_bytes += child_stats.truncated_tail_bytes;
        engine.cursor.quarantined_records += child_stats.quarantined_records;
        engine.cursor.dropped_points += child_stats.dropped_points;
        if let Some(err) = child_stats.last_error {
            engine.record_rejection(format!("fork spool {}: {err}", child_dir.display()));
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
