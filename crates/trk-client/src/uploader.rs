//! HTTP transport, TRKB batch upload, store-identity guard, deterministic batch planning,
//! quarantine, exponential backoff + `Retry-After`, and background uploader.

use crate::{
    SyncOptions, SyncStats,
    error::{ClientError, Result},
    spool::{
        PlannedBatch, SpoolCursor, SpoolMeta, WalBatch, WalRecord, append_batch_plan, clear_batch_plan,
        load_batch_plan, load_cursor_checked, load_meta, quarantine_wal_slice, read_wal_batch, read_wal_exact_range,
        save_cursor, save_meta, scan_wal, wal_path,
    },
};
use reqwest::{Method, StatusCode, header};
use std::{
    collections::BTreeMap,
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
const INITIAL_BACKOFF: Duration = Duration::from_millis(100);
const MAX_BACKOFF: Duration = Duration::from_secs(10);
const MAX_RETRY_AFTER: Duration = Duration::from_secs(60);
const NO_SNAPSHOT: i64 = i64::MIN;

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
        let mut builder =
            reqwest::Client::builder().connect_timeout(Duration::from_secs(5)).timeout(Duration::from_secs(30));
        // For plain `http://` endpoints, avoid probing the host's CA bundle so bare containers
        // without system certificates still upload over HTTP (while still refusing any unexpected
        // HTTPS redirect via an empty root store).
        if base.starts_with("http://") {
            #[allow(deprecated)]
            let provider = Arc::new(rustls::crypto::ring::default_provider());
            let tls = rustls::ClientConfig::builder_with_provider(provider)
                .with_safe_default_protocol_versions()
                .map_err(|e| ClientError::Uploader(format!("failed to initialize TLS config: {e}")))?
                .with_root_certificates(rustls::RootCertStore::empty())
                .with_no_client_auth();
            builder = builder.tls_backend_preconfigured(tls);
        }
        let http = builder.build()?;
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

    /// Interns any metric names present in `records` that are not yet cached in `meta.metric_ids`.
    async fn intern_missing(
        &self,
        spool_dir: &Path,
        meta: &mut SpoolMeta,
        records: &[WalRecord],
    ) -> std::result::Result<(), ParsedServerError> {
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
        let (resp, sid): (InternResponse, Option<String>) =
            self.send_json(Method::POST, &path, meta.store_id.as_deref(), &InternRequest { metrics }).await?;
        if resp.ids.len() != names.len() {
            return Err(ParsedServerError {
                err: ClientError::Uploader(format!(
                    "metrics:intern returned {} ids for {} names",
                    resp.ids.len(),
                    names.len()
                )),
                store_id: sid,
            });
        }
        if let Some(sid) = sid {
            meta.store_id = Some(sid);
        }
        for (name, id) in names.into_iter().zip(resp.ids) {
            meta.metric_ids.insert(name, id);
        }
        save_meta(spool_dir, meta).map_err(|e| ParsedServerError { err: e, store_id: None })?;
        Ok(())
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
    point_count: u64,
    frame_bytes: Vec<u8>,
}

/// Stateful uploader engine shared by the background worker and one-shot `sync_spool`.
struct UploadEngine {
    spool_dir: PathBuf,
    target_server: String,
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
        let http = TrkHttp::new(&target_server, token)?;

        let server_differs = normalize_server(&meta.server) != target_server;
        let cursor_store_mismatch = cursor.acked_offset > 0 && cursor.store_id != meta.store_id;
        let store_checked = !(needs_store_check
            || server_differs
            || cursor_store_mismatch
            || meta.run_id.is_none()
            || meta.store_id.is_none());

        Ok(Self {
            spool_dir,
            target_server,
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
            last_error: None,
            run_finished: false,
        })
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
            sh.run_finished.store(self.run_finished, Ordering::Release);
            sh.last_snapshot.store(self.last_snapshot.unwrap_or(NO_SNAPSHOT), Ordering::Release);
            sh.set_last_error(self.last_error.clone());
        }
    }

    /// Crash-safe store reset: resets `cursor.json` and `batches.log` FIRST, then clears and
    /// persists `meta.json`. Even a crash between writes can never skip records on the new store.
    fn reset_for_new_store(&mut self, new_store_id: Option<String>) -> Result<()> {
        self.in_flight = None;
        self.batch_record_cap = None;
        self.cursor = SpoolCursor { store_id: new_store_id.clone(), ..SpoolCursor::default() };
        save_cursor(&self.spool_dir, &self.cursor)?;
        clear_batch_plan(&self.spool_dir)?;
        self.batch_plan.clear();

        self.meta.server = self.target_server.clone();
        self.meta.clear_server_state();
        self.meta.store_id = new_store_id;
        save_meta(&self.spool_dir, &self.meta)?;
        self.run_finished = false;
        self.sync_shared();
        Ok(())
    }

    /// Confirms whether `target_server` serves the same store identity as our cached metadata and
    /// cursor. If it is the same store (e.g. `localhost` vs `127.0.0.1`), preserves cursor and
    /// batch plan; if it is a different store (or after a crash mid-switch), resets cleanly.
    async fn ensure_store_identity(&mut self) -> Result<()> {
        if self.store_checked {
            return Ok(());
        }
        let remote_sid = self.http.fetch_store_id().await?;
        let Some(remote_sid) = remote_sid else {
            // Server did not advertise a store_id; keep conservative state unless meta had no IDs.
            self.store_checked = true;
            return Ok(());
        };
        let cursor_stale = self.cursor.acked_offset > 0 && self.cursor.store_id.as_deref() != Some(remote_sid.as_str());
        let meta_stale = self.meta.store_id.as_deref().is_some_and(|sid| sid != remote_sid.as_str());

        if cursor_stale || meta_stale {
            tracing::info!(
                old_meta_store = ?self.meta.store_id,
                old_cursor_store = ?self.cursor.store_id,
                new_store = %remote_sid,
                "target server serves a different store; resetting cursor for full WAL replay"
            );
            self.reset_for_new_store(Some(remote_sid))?;
        } else {
            let mut changed = false;
            if self.meta.store_id.as_deref() != Some(remote_sid.as_str()) {
                self.meta.store_id = Some(remote_sid.clone());
                changed = true;
            }
            if normalize_server(&self.meta.server) != self.target_server {
                self.meta.server = self.target_server.clone();
                changed = true;
            }
            if changed {
                save_meta(&self.spool_dir, &self.meta)?;
            }
            if self.cursor.store_id.as_deref() != Some(remote_sid.as_str()) {
                self.cursor.store_id = Some(remote_sid);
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
            run_finished: self.run_finished,
            last_snapshot: self.last_snapshot,
            last_error: self.last_error.clone(),
        }
    }

    fn read_next_wal_batch(&self) -> Result<WalBatch> {
        let wal = wal_path(&self.spool_dir);
        let offset = self.cursor.acked_offset;
        // If we are not splitting a batch due to 400/413, honor any previously persisted batch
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

    /// Quarantines a single permanently rejected WAL record (`400`/`422`) so subsequent valid
    /// records are not blocked forever.
    fn quarantine_single_record(&mut self, start_offset: u64, end_offset: u64, seq: u64, reason: &str) -> Result<()> {
        tracing::error!(
            seq,
            start_offset,
            end_offset,
            error = reason,
            "quarantining permanently rejected WAL record to quarantine.wal"
        );
        quarantine_wal_slice(&self.spool_dir, start_offset, end_offset)?;
        self.in_flight = None;
        self.batch_record_cap = None;
        self.cursor.acked_seq = self.cursor.acked_seq.max(seq);
        self.cursor.acked_offset = end_offset;
        self.cursor.quarantined_records += 1;
        if self.cursor.store_id.is_none() {
            self.cursor.store_id = self.meta.store_id.clone();
        }
        save_cursor(&self.spool_dir, &self.cursor)?;
        self.last_error = Some(format!("quarantined seq {seq}: {reason}"));
        self.sync_shared();
        Ok(())
    }

    /// Attempts to upload one batch (reusing `in_flight` if a previous attempt failed).
    /// Returns `Ok(true)` if forward progress was made, `Ok(false)` if caught up with the WAL.
    async fn upload_next_batch(&mut self) -> Result<bool> {
        let mut store_reset_once = false;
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
                    if is_store_mismatch(&pe.err) && !store_reset_once {
                        store_reset_once = true;
                        self.reset_for_new_store(pe.store_id)?;
                        continue;
                    }
                    return Err(pe.err);
                }

                if let Err(pe) = self.http.intern_missing(&self.spool_dir, &mut self.meta, &batch.records).await {
                    if is_store_mismatch(&pe.err) && !store_reset_once {
                        store_reset_once = true;
                        self.reset_for_new_store(pe.store_id)?;
                        continue;
                    }
                    if is_permanent_bad_record(&pe.err) {
                        if rec_count > 1 {
                            self.batch_record_cap = Some((rec_count / 2).max(1));
                            continue;
                        }
                        self.quarantine_single_record(start_offset, end_offset, last_seq, &pe.err.to_string())?;
                        return Ok(true);
                    }
                    return Err(pe.err);
                }

                let attempt = self.meta.attempt_id.expect("attempt_id set by handshake");
                let writer = self.meta.writer_id.expect("writer_id set by handshake");
                let mut columns = ScalarColumns::with_capacity(batch.total_points);
                for rec in &batch.records {
                    for (name, value) in &rec.points {
                        let metric_id = self.meta.metric_ids[name];
                        columns.push(metric_id, rec.step, rec.time_ms, None, *value);
                    }
                }
                let key = Key { attempt, writer, seq: last_seq as i64 };
                let (frame_bytes, _digest) = frame::encode(key, &columns, &FixedCountsBatch::default());

                // Persist batch boundary BEFORE sending so a lost ACK or missing `cursor.json`
                // replays the exact same `(attempt, writer, seq)` frame.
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
                    point_count: batch.total_points as u64,
                    frame_bytes,
                });
            }

            let (start_offset, end_offset, last_seq, rec_count, frame_bytes) = {
                let p = self.in_flight.as_ref().unwrap();
                (p.start_offset, p.end_offset, p.last_seq, p.record_count as usize, p.frame_bytes.clone())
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
                    self.cursor.acked_points += done.point_count;
                    save_cursor(&self.spool_dir, &self.cursor)?;
                    self.uploaded_records += done.record_count;
                    self.uploaded_points += done.point_count;
                    if receipt.duplicate {
                        self.duplicates += 1;
                    }
                    self.last_snapshot = Some(receipt.snapshot);
                    self.last_error = None;
                    self.sync_shared();
                    return Ok(true);
                }
                Err(pe) if is_store_mismatch(&pe.err) && !store_reset_once => {
                    tracing::warn!(
                        old_store = ?self.meta.store_id,
                        new_store = ?pe.store_id,
                        "server store identity changed (412 StoreMismatch); resetting cursor for full replay"
                    );
                    store_reset_once = true;
                    self.reset_for_new_store(pe.store_id)?;
                }
                Err(pe) if matches!(&pe.err, ClientError::Server { status: 404, .. }) && !store_reset_once => {
                    // Distinguish a genuine store reset from a transient proxy 404 by probing
                    // `/v1/stats` for `store_id`. Never wipe cursor on a transient 404!
                    match self.http.fetch_store_id().await {
                        Ok(Some(remote_sid)) if self.meta.store_id.as_deref() != Some(remote_sid.as_str()) => {
                            tracing::warn!(
                                old_store = ?self.meta.store_id,
                                new_store = %remote_sid,
                                "404 confirmed server store reset; resetting cursor for full replay"
                            );
                            store_reset_once = true;
                            self.reset_for_new_store(Some(remote_sid))?;
                        }
                        Ok(Some(_)) => {
                            // Same store_id: transient proxy 404 (e.g. rolling deploy). Keep
                            // `in_flight` and `cursor` intact and retry with short backoff.
                            return Err(ClientError::Server {
                                status: StatusCode::SERVICE_UNAVAILABLE.as_u16(),
                                code: "TransientNotFound".into(),
                                message: "transient 404 on /batches while server store identity is unchanged".into(),
                                retry_after: Some(Duration::from_millis(50)),
                            });
                        }
                        _ => return Err(pe.err),
                    }
                }
                Err(pe) if matches!(&pe.err, ClientError::Server { status: 413, .. }) && rec_count > 1 => {
                    self.in_flight = None;
                    self.batch_record_cap = Some((rec_count / 2).max(1));
                }
                Err(pe) if is_permanent_bad_record(&pe.err) => {
                    if rec_count > 1 {
                        self.in_flight = None;
                        self.batch_record_cap = Some((rec_count / 2).max(1));
                    } else {
                        self.quarantine_single_record(start_offset, end_offset, last_seq, &pe.err.to_string())?;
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
                if is_store_mismatch(&pe.err) && !store_reset_once {
                    store_reset_once = true;
                    self.reset_for_new_store(pe.store_id)?;
                    continue;
                }
                return Err(pe.err);
            }
            match self.http.mark_finished(&self.meta).await {
                Ok(_) => {
                    self.meta.run_finished = true;
                    save_meta(&self.spool_dir, &self.meta)?;
                    self.run_finished = true;
                    self.last_error = None;
                    self.sync_shared();
                    return Ok(());
                }
                Err(pe) if is_store_mismatch(&pe.err) && !store_reset_once => {
                    store_reset_once = true;
                    self.reset_for_new_store(pe.store_id)?;
                }
                Err(pe) => return Err(pe.err),
            }
        }
    }
}

fn is_store_mismatch(err: &ClientError) -> bool {
    matches!(err, ClientError::Server { status: 412, code, .. } if code == "StoreMismatch")
        || matches!(err, ClientError::Server { status: 412, .. })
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
}

impl BackoffState {
    fn new() -> Self {
        Self { backoff: INITIAL_BACKOFF, retry_at: None, server_mandated: false }
    }

    fn reset(&mut self) {
        self.backoff = INITIAL_BACKOFF;
        self.retry_at = None;
        self.server_mandated = false;
    }

    fn on_error(&mut self, err: &ClientError) {
        if let Some(ra) = err.retry_after() {
            self.retry_at = Some(Instant::now() + ra);
            self.server_mandated = true;
        } else {
            self.retry_at = Some(Instant::now() + self.backoff);
            self.server_mandated = false;
        }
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
    let mut draining_cadence = false;

    loop {
        // Drain any immediately queued commands first.
        while let Ok(cmd) = rx.try_recv() {
            handle_command(cmd, &mut pending, &mut bo, &mut first_pending_since, &mut stop_requested);
        }
        if stop_requested {
            break;
        }

        // Complete any pending flush/finish waiters whose deadline has already passed.
        if complete_expired(&shared, &mut pending) {
            break;
        }
        // Satisfy any non-finishing flush waiters that are already acknowledged.
        complete_satisfied_flushes(&shared, &mut pending);

        let now = Instant::now();
        let has_unacked = shared.has_unacked() || engine.in_flight.is_some();
        if has_unacked && first_pending_since.is_none() {
            first_pending_since = Some(now);
        }
        if !has_unacked {
            first_pending_since = None;
            draining_cadence = false;
        }

        let max_batch_points = engine.meta.max_batch_points.clamp(1, frame::MAX_POINTS) as u64;
        let cadence_due = first_pending_since.is_some_and(|t| now.saturating_duration_since(t) >= flush_interval);
        let full_batch_ready = shared.unacked_points() >= max_batch_points;
        let should_upload = !pending.is_empty() || draining_cadence || full_batch_ready || cadence_due;

        if should_upload && bo.can_try(now) {
            draining_cadence = true;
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
                    // Continue draining the current cadence / flush immediately.
                    continue;
                }
                Cancellable::Done(Ok(false)) => {
                    bo.reset();
                    first_pending_since = None;
                    draining_cadence = false;
                    complete_satisfied_flushes(&shared, &mut pending);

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
                    draining_cadence = false;
                    let retryable = e.is_retryable();
                    bo.on_error(&e);
                    // Non-retryable errors (e.g. 401 Unauthorized, malformed token header,
                    // 409 Conflict, mid-WAL corruption) must complete pending Flush/Finish calls
                    // promptly instead of stalling until their deadline.
                    if !retryable && complete_all_pending(&shared, &mut pending) {
                        break;
                    }
                }
                Cancellable::Interrupted => continue,
            }
        }

        // Compute next wakeup: cadence expiry, backoff expiry, or earliest flush/finish deadline.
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
            // Never clear an active backoff or server-mandated `Retry-After` on `flush()`.
            pending.push(PendingFlush { target_seq, deadline, mark_finished: false, exit_after: false, reply });
        }
        WorkerCommand::Finish { target_seq, deadline, mark_finished, reply } => {
            // On `finish()`/`close()`, allow one immediate probe if we were only in local client
            // backoff (never override a server-mandated `Retry-After`).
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

/// Awaits an in-flight upload future while serving `Flush` deadlines non-destructively (so short
/// `flush()` timeouts NEVER cancel an in-flight HTTP request and starve uploads!). Only `Stop` or
/// an expired `Finish`/`Close` deadline cancels the future.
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
                // Reply to expired Flush waiters immediately, keeping `fut` alive!
                // Only abort `fut` if a `Finish`/`Close` (`exit_after`) deadline expired.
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

/// Async implementation of standalone crash-recovery / offline spool sync.
pub async fn sync_spool_async_inner(
    spool_dir: &Path,
    server: Option<&str>,
    token: Option<String>,
    opts: SyncOptions,
) -> Result<SyncStats> {
    if !crate::spool::meta_path(spool_dir).exists() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::NotFound,
            format!("no spool metadata at {}", crate::spool::meta_path(spool_dir).display()),
        )
        .into());
    }
    // Hold the exclusive spool directory lock so `trk sync` cannot race a live `RunHandle` or
    // another concurrent `trk sync`.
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
