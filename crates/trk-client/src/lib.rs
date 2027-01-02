//! Disk-backed, non-blocking, crash-safe Rust logging client for `trk` (`spec/clients.md`).
//!
//! `log()` appends a sequenced, BLAKE3-checksummed frame to a local WAL file (`spool.wal`) and
//! returns immediately without touching the network. A dedicated background thread uploads
//! unacknowledged records in binary `TRKB` batches on the configured `flush_interval` cadence
//! using idempotent `(attempt, writer, seq)` sequence numbers, persists batch boundaries in
//! `batches.log`, and advances `cursor.json` atomically only after server acknowledgement.

mod error;
mod fork_slot;
#[cfg(feature = "hardware")]
pub mod hardware;
pub mod repro;
mod spool;
mod uploader;

pub use error::{ClientError, Result};
pub use spool::WalFixedCounts;
pub use trk_core::{SchemaOrPlacementSpec, api::ForkSpec};

use fork_slot::ForkSlot;
use serde_json::json;
use spool::{
    SpoolLock, SpoolMeta, SpoolWriter, TokenTransition, WalExtra, load_cursor_checked, load_meta, meta_path,
    save_cursor, save_meta,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
        mpsc,
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use trk_core::{
    CheckpointInput, MetricSpec,
    console::{ConsoleChunkUpload, ConsoleStream},
    redact,
    rollout::RolloutUpload,
    trace::TraceUpload,
};
use uploader::{
    SharedProgress, WorkerCommand, WorkerHandle, normalize_server, spawn_worker, sync_spool_async_inner,
    upload_trace_async_inner, validate_server_url,
};

/// Default background flush cadence.
pub const DEFAULT_FLUSH_INTERVAL: Duration = Duration::from_secs(1);
/// Default time budget for [`RunHandle::finish`].
pub const DEFAULT_FINISH_TIMEOUT: Duration = Duration::from_secs(10);
/// Default maximum scalar points packed into a single HTTP `TRKB` batch.
pub const DEFAULT_MAX_BATCH_POINTS: usize = 8_192;
/// Exclusive upper bound for valid millisecond timestamps (matches `trk-store`).
pub const MAX_TIME_MS: i64 = 1 << 53;

const AUTO_TOKEN_PREFIX: &str = "trk-auto-";
static ATTEMPT_NONCE: AtomicU64 = AtomicU64::new(0);

/// Configuration for opening a disk-backed [`RunHandle`].
#[derive(Clone)]
pub struct ClientConfig {
    pub server: String,
    pub token: Option<String>,
    pub project: String,
    pub run_name: String,
    pub spool_dir: PathBuf,
    pub flush_interval: Duration,
    pub finish_timeout: Duration,
    pub max_batch_points: usize,
    pub config: serde_json::Value,
    pub display_name: Option<String>,
    pub notes: Option<String>,
    pub group: Option<String>,
    pub tags: Vec<String>,
    pub writer_label: String,
    pub client_attempt_token: String,
    /// When `true`, records are appended to the local WAL spool only without spawning a
    /// background network uploader. The spool can still be uploaded later via `trk sync`.
    pub offline: bool,
    /// Optional lineage fork parent (`history_parent` on `POST /runs`).
    pub fork_from: Option<ForkSpec>,
    /// Optional checkpoint inputs (weights/optimizer/dataloader provenance) on `POST /runs`.
    pub checkpoint_inputs: Vec<CheckpointInput>,
    /// Automatically capture git SHA/dirty/redacted diff, CLI args, hostname, and SLURM/K8s env on open.
    pub capture_repro: bool,
    /// Explicit git commit SHA override (takes precedence over auto-captured git SHA).
    pub git_sha: Option<String>,
    /// Explicit git dirty override.
    pub git_dirty: Option<bool>,
    /// Explicit CLI command line override (secret-redacted before persisting).
    pub command: Option<String>,
    /// Additional host/environment metadata merged into auto-captured `host_meta` (secret-redacted).
    pub host_meta: Option<serde_json::Value>,
    /// Enables off-thread hardware & GPU telemetry sampling at this cadence (default `None`).
    #[cfg(feature = "hardware")]
    pub hardware_interval: Option<Duration>,
    /// Local GPU index used to attach thermal/clock/throttle metadata onto `log_trace` calls.
    #[cfg(feature = "hardware")]
    pub local_gpu_idx: u32,
    /// Additional pluggable hardware probes (e.g. TPU/ROCm/Trainium or test mocks).
    #[cfg(feature = "hardware")]
    pub custom_probes: Vec<Arc<Mutex<dyn hardware::HardwareProbe>>>,
}

impl fmt::Debug for ClientConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut ds = f.debug_struct("ClientConfig");
        ds.field("server", &self.server)
            .field("token", &self.token.as_ref().map(|_| "<redacted>"))
            .field("project", &self.project)
            .field("run_name", &self.run_name)
            .field("spool_dir", &self.spool_dir)
            .field("flush_interval", &self.flush_interval)
            .field("finish_timeout", &self.finish_timeout)
            .field("max_batch_points", &self.max_batch_points)
            .field("display_name", &self.display_name)
            .field("notes", &self.notes)
            .field("group", &self.group)
            .field("tags", &self.tags)
            .field("writer_label", &self.writer_label)
            .field("client_attempt_token", &self.client_attempt_token)
            .field("offline", &self.offline)
            .field("fork_from", &self.fork_from)
            .field("checkpoint_inputs", &self.checkpoint_inputs)
            .field("capture_repro", &self.capture_repro);
        #[cfg(feature = "hardware")]
        {
            ds.field("hardware_interval", &self.hardware_interval)
                .field("local_gpu_idx", &self.local_gpu_idx)
                .field("custom_probes_len", &self.custom_probes.len());
        }
        ds.finish()
    }
}

impl ClientConfig {
    /// Creates a config with sensible defaults (`flush_interval = 1s`, `finish_timeout = 10s`,
    /// `max_batch_points = 8192`, `writer_label = "rank-0"`, `capture_repro = true`, and a unique attempt token).
    pub fn new(
        server: impl Into<String>,
        project: impl Into<String>,
        run_name: impl Into<String>,
        spool_dir: impl Into<PathBuf>,
    ) -> Self {
        Self {
            server: server.into(),
            token: None,
            project: project.into(),
            run_name: run_name.into(),
            spool_dir: spool_dir.into(),
            flush_interval: DEFAULT_FLUSH_INTERVAL,
            finish_timeout: DEFAULT_FINISH_TIMEOUT,
            max_batch_points: DEFAULT_MAX_BATCH_POINTS,
            config: json!({}),
            display_name: None,
            notes: None,
            group: None,
            tags: Vec::new(),
            writer_label: "rank-0".into(),
            client_attempt_token: fresh_attempt_token(),
            offline: false,
            fork_from: None,
            checkpoint_inputs: Vec::new(),
            capture_repro: true,
            git_sha: None,
            git_dirty: None,
            command: None,
            host_meta: None,
            #[cfg(feature = "hardware")]
            hardware_interval: None,
            #[cfg(feature = "hardware")]
            local_gpu_idx: 0,
            #[cfg(feature = "hardware")]
            custom_probes: Vec::new(),
        }
    }

    /// Configures this run as a lineage fork of `parent_run` at `fork_step` (inclusive).
    pub fn with_fork_from(mut self, parent_run: impl Into<String>, fork_step: i64) -> Self {
        self.fork_from =
            Some(ForkSpec { parent_run: parent_run.into(), fork_step_inclusive: fork_step, pinned_snapshot: None });
        self
    }

    /// Appends a checkpoint provenance input to send on run creation.
    pub fn with_checkpoint_input(mut self, input: CheckpointInput) -> Self {
        self.checkpoint_inputs.push(input);
        self
    }

    /// Enables off-thread host + GPU hardware telemetry at `interval`.
    #[cfg(feature = "hardware")]
    pub fn with_hardware_telemetry(mut self, interval: Duration) -> Self {
        self.hardware_interval = Some(interval);
        self
    }

    /// Registers an additional pluggable [`hardware::HardwareProbe`].
    #[cfg(feature = "hardware")]
    pub fn with_probe<P: hardware::HardwareProbe + 'static>(mut self, probe: P) -> Self {
        self.custom_probes.push(Arc::new(Mutex::new(probe)));
        self
    }
}

/// Options for standalone [`sync_spool_with_options`] / [`sync_spool_async_with_options`].
#[derive(Clone, Copy, Debug)]
pub struct SyncOptions {
    /// Number of retries for transient network / 503 / 429 failures.
    pub max_retries: usize,
    /// When `true`, marks the run `finished` once all pending records are acknowledged.
    pub mark_finished: bool,
    /// When `true`, clears any previously rejected metric names in `meta.json` and retries them.
    pub retry_rejected_metrics: bool,
}

impl Default for SyncOptions {
    fn default() -> Self {
        Self { max_retries: 3, mark_finished: false, retry_rejected_metrics: false }
    }
}

/// Summary returned by [`RunHandle::flush`], [`RunHandle::finish`], [`RunHandle::close`],
/// [`RunHandle::stats`], and [`sync_spool`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SyncStats {
    pub acked_seq: u64,
    pub latest_seq: u64,
    pub uploaded_records: u64,
    pub uploaded_points: u64,
    pub duplicates: u64,
    pub pending_bytes: u64,
    pub truncated_tail_bytes: u64,
    pub quarantined_records: u64,
    pub dropped_points: u64,
    pub run_finished: bool,
    pub last_snapshot: Option<i64>,
    pub last_error: Option<String>,
}

impl SyncStats {
    /// True when every logged record up to `latest_seq` has been acknowledged by the server.
    pub fn is_drained(&self) -> bool {
        self.acked_seq >= self.latest_seq && self.pending_bytes == 0
    }
}

/// Process-local runtime state for a [`RunHandle`]. Replaced atomically in a forked child
/// without ever touching the pre-fork parent's mutexes or threads.
struct HandleInner {
    config: ClientConfig,
    active_attempt_token: String,
    writer: Mutex<SpoolWriter>,
    worker: Mutex<Option<WorkerHandle>>,
    #[cfg(feature = "hardware")]
    hw_sampler: Mutex<Option<hardware::HardwareSampler>>,
    progress: Arc<SharedProgress>,
    closed: AtomicBool,
    /// Serializes concurrent `finish_in_place` / `close_in_place` calls and caches
    /// `(marked_finished, final_stats)` once shutdown completes.
    shutdown_state: Mutex<Option<(bool, SyncStats)>>,
    /// Advisory `spool.lock` guard. Released explicitly on shutdown (`finish_in_place` /
    /// `close_in_place`) and safely taken/closed via non-blocking `try_lock()` (child reinit) or
    /// `get_mut()` (child `Drop`) without unlocking the parent's `flock`.
    lock: Mutex<Option<SpoolLock>>,
}

impl HandleInner {
    /// Closes this process's inherited duplicate `spool.lock` FD without touching parent state.
    fn release_inherited_lock(&self) {
        if let Ok(mut guard) = self.lock.try_lock() {
            drop(guard.take());
        }
    }

    /// Drops only the inherited `SpoolLock` (closing this child's duplicate FD without unlocking
    /// the parent) and forgets the remaining pre-fork mutex/thread fields.
    fn release_lock_and_forget(mut self) {
        let lock = self.lock.get_mut().unwrap_or_else(|e| e.into_inner()).take();
        std::mem::forget(self);
        drop(lock);
    }
}

impl Drop for HandleInner {
    fn drop(&mut self) {
        #[cfg(feature = "hardware")]
        if let Some(mut sampler) = self.hw_sampler.get_mut().unwrap_or_else(|e| e.into_inner()).take() {
            sampler.stop();
        }
        if let Some(mut worker) = self.worker.get_mut().unwrap_or_else(|e| e.into_inner()).take() {
            worker.stop_and_wait(Duration::from_millis(200));
        }
    }
}

impl HandleInner {
    fn open(cfg: ClientConfig, force_attempt_token: bool) -> Result<Self> {
        validate_config(&cfg)?;
        let lock = SpoolLock::acquire(&cfg.spool_dir)?;
        let normalized_server = if cfg.offline && cfg.server.trim().is_empty() {
            "http://127.0.0.1:8080".to_owned()
        } else {
            validate_server_url(&cfg.server)?
        };
        let cursor = load_cursor_checked(&cfg.spool_dir)?;
        let mut needs_store_check = false;

        let (writer, active_attempt_token) = if meta_path(&cfg.spool_dir).exists() {
            let mut existing = load_meta(&cfg.spool_dir)?;
            if existing.project != cfg.project || existing.run_name != cfg.run_name {
                return Err(ClientError::Invalid(format!(
                    "spool directory {} already belongs to {}/{} (cannot open for {}/{})",
                    cfg.spool_dir.display(),
                    existing.project,
                    existing.run_name,
                    cfg.project,
                    cfg.run_name,
                )));
            }
            let writer = SpoolWriter::open(&cfg.spool_dir, &cursor, existing.metric_clocks.clone())?;
            let has_unsent_backlog = writer.last_seq() > cursor.acked_seq;
            let mut meta_dirty = false;

            if normalize_server(&existing.server) != normalized_server {
                needs_store_check = true;
            }

            let caller_is_auto = cfg.client_attempt_token.starts_with(AUTO_TOKEN_PREFIX);
            let current_active = existing.active_attempt_token().to_owned();

            // Decide whether a new attempt token should take effect for new records:
            // - `force_attempt_token` (forked child inheriting parent's active token): ALWAYS adopt.
            // - Explicit caller token (`!caller_is_auto`): NEVER silently replace with a private
            //   auto token! If it differs from `current_active`, adopt it; if identical after
            //   `finish()`, stay in the SAME attempt and transition run state back to `running`.
            // - Auto caller token (`caller_is_auto`): rotate to a fresh attempt only when reopening
            //   a previously `finished` run.
            let desired_new_token = if force_attempt_token || !caller_is_auto {
                if cfg.client_attempt_token != current_active {
                    Some(cfg.client_attempt_token.clone())
                } else {
                    if existing.run_finished {
                        existing.run_finished = false;
                        existing.reopen_running = true;
                        meta_dirty = true;
                    }
                    None
                }
            } else if existing.run_finished {
                Some(if cfg.client_attempt_token != current_active {
                    cfg.client_attempt_token.clone()
                } else {
                    fresh_attempt_token()
                })
            } else {
                None
            };

            if let Some(new_tok) = desired_new_token {
                // Always record `(from_seq, token)` in the non-destructive attempt history so
                // every store (including after detours between servers) knows the exact token
                // boundary for every sequence number in `spool.wal`.
                existing.record_attempt_token(writer.next_seq(), new_tok.clone(), now_ms());
                if !has_unsent_backlog {
                    existing.client_attempt_token = new_tok;
                    existing.attempt_id = None;
                    existing.reopen_running = false;
                }
                existing.run_finished = false;
                meta_dirty = true;
            }

            if meta_dirty {
                save_meta(&cfg.spool_dir, &existing)?;
            }
            let active = existing.active_attempt_token().to_owned();
            (writer, active)
        } else {
            let captured = if cfg.capture_repro { Some(repro::capture_repro()) } else { None };
            let git_sha = cfg.git_sha.clone().or_else(|| captured.as_ref().and_then(|c| c.git_sha.clone()));
            let git_dirty = cfg.git_dirty.unwrap_or_else(|| captured.as_ref().is_some_and(|c| c.git_dirty));
            let command =
                cfg.command.as_deref().map(redact::text).or_else(|| captured.as_ref().and_then(|c| c.command.clone()));
            let mut host_meta = captured.map(|c| c.host_meta).unwrap_or_else(|| json!({}));
            if let Some(extra_meta) = &cfg.host_meta {
                match (&mut host_meta, extra_meta) {
                    (serde_json::Value::Object(dst), serde_json::Value::Object(src)) => {
                        for (k, v) in src {
                            dst.insert(k.clone(), v.clone());
                        }
                    }
                    (_, other) => host_meta = other.clone(),
                }
            }
            redact::json(&mut host_meta);

            let meta = SpoolMeta {
                version: 1,
                server: normalized_server.clone(),
                store_id: None,
                project: cfg.project.clone(),
                run_name: cfg.run_name.clone(),
                config: cfg.config.clone(),
                display_name: cfg.display_name.clone(),
                notes: cfg.notes.clone(),
                group: cfg.group.clone(),
                tags: cfg.tags.clone(),
                writer_label: cfg.writer_label.clone(),
                client_attempt_token: cfg.client_attempt_token.clone(),
                token_transitions: vec![TokenTransition {
                    from_seq: 1,
                    token: cfg.client_attempt_token.clone(),
                    started_at_ms: Some(now_ms()),
                }],
                max_batch_points: cfg.max_batch_points.clamp(1, trk_core::frame::MAX_POINTS),
                run_id: None,
                attempt_id: None,
                writer_id: None,
                metric_ids: BTreeMap::new(),
                metric_clocks: BTreeMap::new(),
                rejected_metrics: BTreeSet::new(),
                run_finished: false,
                reopen_running: false,
                git_sha,
                git_dirty,
                command,
                host_meta,
                fork_from: cfg.fork_from.clone(),
                checkpoint_inputs: cfg.checkpoint_inputs.clone(),
                hw_writer_id: None,
                schema_ids: BTreeMap::new(),
            };
            save_meta(&cfg.spool_dir, &meta)?;
            save_cursor(&cfg.spool_dir, &cursor)?;
            let writer = SpoolWriter::open(&cfg.spool_dir, &cursor, BTreeMap::new())?;
            (writer, cfg.client_attempt_token.clone())
        };

        let progress =
            Arc::new(SharedProgress::new(writer.last_seq(), writer.wal_len(), writer.logged_points(), &cursor));
        let worker = if cfg.offline {
            None
        } else {
            let server_override = if needs_store_check { Some(normalized_server) } else { None };
            let worker = spawn_worker(
                cfg.spool_dir.clone(),
                server_override,
                cfg.token.clone(),
                cfg.flush_interval,
                needs_store_check,
                Arc::clone(&progress),
            )?;
            if writer.last_seq() > cursor.acked_seq {
                let _ = worker.tx.send(WorkerCommand::Wake);
            }
            Some(worker)
        };

        #[cfg(feature = "hardware")]
        let hw_sampler = if let (Some(interval), Some(w)) = (cfg.hardware_interval, worker.as_ref()) {
            let tx = w.tx.clone();
            let custom = cfg.custom_probes.clone();
            match hardware::HardwareSampler::spawn(
                interval,
                cfg.local_gpu_idx,
                custom,
                Box::new(move |time_ms, points| {
                    let _ = tx.send(WorkerCommand::HardwareSamples { time_ms, points });
                }),
            ) {
                Ok(s) => Some(s),
                Err(e) => {
                    tracing::warn!(error = %e, "trk-client failed to spawn hardware sampler thread");
                    None
                }
            }
        } else {
            None
        };

        Ok(Self {
            config: cfg,
            active_attempt_token,
            writer: Mutex::new(writer),
            worker: Mutex::new(worker),
            #[cfg(feature = "hardware")]
            hw_sampler: Mutex::new(hw_sampler),
            progress,
            closed: AtomicBool::new(false),
            shutdown_state: Mutex::new(None),
            lock: Mutex::new(Some(lock)),
        })
    }
}

/// Non-blocking, disk-backed, fork-safe handle to a single `trk` run writer.
///
/// Holds an exclusive lock (`spool.lock`) on `spool_dir`. If the process calls Unix `fork()`,
/// any call in the child process detects the PID change atomically without touching parent locks
/// or global logging locks, isolates the child into `<spool_dir>/fork-<child_pid>` with a distinct
/// writer label sharing the parent's active attempt token, and spawns a fresh background uploader.
pub struct RunHandle {
    base_config: ClientConfig,
    /// Active attempt token resolved from `meta.json` (immutable after open; safe to read in a
    /// forked child without locks so forked children stay on the parent's attempt).
    active_attempt_token: String,
    inner: ForkSlot<HandleInner>,
    /// Mirrors closed state across `fork()` so a handle closed before `fork()` stays closed in
    /// forked children without spawning a fresh child spool.
    closed: AtomicBool,
}

impl RunHandle {
    /// Initializes or reopens `cfg.spool_dir`, acquires an exclusive directory lock, repairs any
    /// true torn trailing WAL frame from an earlier crash, and spawns the background uploader.
    pub fn open(cfg: ClientConfig) -> Result<Self> {
        let base_config = cfg.clone();
        let inner = HandleInner::open(cfg, false)?;
        let active_attempt_token = inner.active_attempt_token.clone();
        let pid = current_pid();
        Ok(Self { base_config, active_attempt_token, inner: ForkSlot::new(inner, pid), closed: AtomicBool::new(false) })
    }

    fn current_inner(&self) -> Result<&HandleInner> {
        let now_pid = current_pid();
        self.inner.get_or_reinit(now_pid, |prev| {
            // Deliberately do NOT emit `tracing::*` events here: a subscriber using a mutex-protected
            // log writer could have been held by another parent thread at `fork()` time.
            let mut child_cfg = self.base_config.clone();
            child_cfg.spool_dir = self.base_config.spool_dir.join(format!("fork-{now_pid}"));
            child_cfg.writer_label = format!("{}-pid-{now_pid}", self.base_config.writer_label);
            child_cfg.client_attempt_token = self.active_attempt_token.clone();
            child_cfg.capture_repro = false;
            #[cfg(feature = "hardware")]
            {
                child_cfg.hardware_interval = None;
                child_cfg.custom_probes.clear();
            }

            // Always force adoption of the parent's active attempt token even when a container restart
            // reuses an existing `fork-<pid>` directory from an earlier run.
            let child_inner = HandleInner::open(child_cfg, true)?;
            prev.release_inherited_lock();
            Ok(child_inner)
        })
    }

    /// Appends a sequenced record at `step` to `spool.wal` and wakes the background uploader.
    ///
    /// Never blocks on the network. Returns the 1-based sequence number assigned to this record.
    pub fn log(&self, step: i64, metrics: &[(&str, f64)]) -> Result<u64> {
        trk_core::check_step(step)?;
        validate_metrics(metrics)?;
        self.append_record(Some(step), Some(now_ms()), metrics)
    }

    /// Appends a sequenced record at `step` with an explicit `time_ms` timestamp to `spool.wal`.
    ///
    /// Never blocks on the network. Returns the 1-based sequence number assigned to this record.
    pub fn log_with_time(&self, step: i64, time_ms: i64, metrics: &[(&str, f64)]) -> Result<u64> {
        trk_core::check_step(step)?;
        validate_time_ms(time_ms)?;
        validate_metrics(metrics)?;
        self.append_record(Some(step), Some(time_ms), metrics)
    }

    /// Convenience wrapper around [`Self::log`] for a single scalar metric.
    pub fn log_point(&self, step: i64, metric: &str, value: f64) -> Result<u64> {
        self.log(step, &[(metric, value)])
    }

    /// Appends wall-time-only metrics (no step) to `spool.wal` and wakes the background uploader.
    ///
    /// `time_ms` must be in `[0, 2^53)` (milliseconds since epoch, not nanoseconds).
    pub fn log_wall_time(&self, time_ms: i64, metrics: &[(&str, f64)]) -> Result<u64> {
        validate_time_ms(time_ms)?;
        validate_metrics(metrics)?;
        self.append_record(None, Some(time_ms), metrics)
    }

    /// Appends a single histogram count sample at `step` to `spool.wal` and wakes the uploader.
    pub fn log_histogram(&self, step: i64, metric: &str, edges: &[f64], counts: &[u64]) -> Result<u64> {
        self.log_histogram_with_time(step, now_ms(), metric, edges, counts)
    }

    /// Appends a single histogram count sample at `step` with an explicit `time_ms` timestamp.
    pub fn log_histogram_with_time(
        &self,
        step: i64,
        time_ms: i64,
        metric: &str,
        edges: &[f64],
        counts: &[u64],
    ) -> Result<u64> {
        let entry = WalFixedCounts {
            metric: metric.to_owned(),
            spec: SchemaOrPlacementSpec::Histogram { edges: edges.to_vec() },
            placement: None,
            counts: counts.to_vec(),
        };
        self.log_fixed_counts(step, Some(time_ms), &[entry])
    }

    /// Appends MoE expert routing counts at `step` (with optional physical-to-logical `placement`)
    /// to `spool.wal` and wakes the background uploader.
    pub fn log_routing(&self, step: i64, metric: &str, counts: &[u64], placement: Option<&[u32]>) -> Result<u64> {
        self.log_routing_with_time(step, now_ms(), metric, counts, placement)
    }

    /// Appends MoE expert routing counts at `step` with an explicit `time_ms` timestamp.
    pub fn log_routing_with_time(
        &self,
        step: i64,
        time_ms: i64,
        metric: &str,
        counts: &[u64],
        placement: Option<&[u32]>,
    ) -> Result<u64> {
        let experts = u32::try_from(counts.len())
            .map_err(|_| ClientError::Invalid("routing counts length exceeds u32::MAX".into()))?;
        let entry = WalFixedCounts {
            metric: metric.to_owned(),
            spec: SchemaOrPlacementSpec::Routing { experts },
            placement: placement.map(|p| p.to_vec()),
            counts: counts.to_vec(),
        };
        self.log_fixed_counts(step, Some(time_ms), &[entry])
    }

    /// Appends a batch of [`WalFixedCounts`] entries (e.g. all 48 MoE layers at one step) as a
    /// single BLAKE3-checksummed frame in `spool.wal` and wakes the background uploader.
    pub fn log_fixed_counts(&self, step: i64, time_ms: Option<i64>, entries: &[WalFixedCounts]) -> Result<u64> {
        trk_core::check_step(step)?;
        let ts = time_ms.unwrap_or_else(now_ms);
        validate_time_ms(ts)?;
        validate_fixed_counts(entries)?;
        if self.closed.load(Ordering::Acquire) {
            return Err(ClientError::Invalid("run handle is already finished or closed".into()));
        }
        let inner = self.current_inner()?;
        let (seq, wal_len, logged_points) = {
            let mut w = inner.writer.lock().unwrap_or_else(|e| e.into_inner());
            if inner.closed.load(Ordering::Acquire) {
                return Err(ClientError::Invalid("run handle is already finished or closed".into()));
            }
            let seq = w.append_fixed_counts(step, Some(ts), entries)?;
            (seq, w.wal_len(), w.logged_points())
        };
        inner.progress.record_append(seq, wal_len, logged_points);
        let guard = inner.worker.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(worker) = guard.as_ref() {
            let _ = worker.tx.send(WorkerCommand::Wake);
        }
        Ok(seq)
    }

    fn append_record(&self, step: Option<i64>, time_ms: Option<i64>, metrics: &[(&str, f64)]) -> Result<u64> {
        if self.closed.load(Ordering::Acquire) {
            return Err(ClientError::Invalid("run handle is already finished or closed".into()));
        }
        let inner = self.current_inner()?;
        let (seq, wal_len, logged_points) = {
            let mut w = inner.writer.lock().unwrap_or_else(|e| e.into_inner());
            if inner.closed.load(Ordering::Acquire) {
                return Err(ClientError::Invalid("run handle is already finished or closed".into()));
            }
            let seq = w.append(step, time_ms, metrics)?;
            (seq, w.wal_len(), w.logged_points())
        };
        inner.progress.record_append(seq, wal_len, logged_points);
        let guard = inner.worker.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(worker) = guard.as_ref() {
            let _ = worker.tx.send(WorkerCommand::Wake);
        }
        Ok(seq)
    }

    fn append_extra(&self, extra: WalExtra) -> Result<u64> {
        if self.closed.load(Ordering::Acquire) {
            return Err(ClientError::Invalid("run handle is already finished or closed".into()));
        }
        let inner = self.current_inner()?;
        let (seq, wal_len, logged_points) = {
            let mut w = inner.writer.lock().unwrap_or_else(|e| e.into_inner());
            if inner.closed.load(Ordering::Acquire) {
                return Err(ClientError::Invalid("run handle is already finished or closed".into()));
            }
            let seq = w.append_extra(&extra)?;
            (seq, w.wal_len(), w.logged_points())
        };
        inner.progress.record_append(seq, wal_len, logged_points);
        let guard = inner.worker.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(worker) = guard.as_ref() {
            let _ = worker.tx.send(WorkerCommand::Wake);
        }
        Ok(seq)
    }

    /// Logs fixed-width histogram or MoE routing counts at `step` via WAL v2.
    pub fn log_counts(&self, step: i64, metric: &str, schema: SchemaOrPlacementSpec, counts: &[u64]) -> Result<u64> {
        self.log_counts_inner(step, metric, schema, None, counts)
    }

    /// Logs fixed-width MoE routing counts with an explicit physical-to-logical expert `placement`.
    pub fn log_counts_with_placement(
        &self,
        step: i64,
        metric: &str,
        schema: SchemaOrPlacementSpec,
        placement: Vec<u32>,
        counts: &[u64],
    ) -> Result<u64> {
        SchemaOrPlacementSpec::Placement { logical: placement.clone() }.check()?;
        self.log_counts_inner(step, metric, schema, Some(placement), counts)
    }

    fn log_counts_inner(
        &self,
        step: i64,
        metric: &str,
        schema: SchemaOrPlacementSpec,
        placement: Option<Vec<u32>>,
        counts: &[u64],
    ) -> Result<u64> {
        trk_core::check_step(step)?;
        if metric.is_empty() {
            return Err(ClientError::Invalid("metric name cannot be empty".into()));
        }
        trk_core::check_text("metric", metric, 512)?;
        schema.check()?;
        if counts.is_empty() {
            return Err(ClientError::Invalid("counts cannot be empty".into()));
        }
        let expected_width = match &schema {
            SchemaOrPlacementSpec::Histogram { edges } => edges.len() - 1,
            SchemaOrPlacementSpec::Routing { experts } => *experts as usize,
            SchemaOrPlacementSpec::Placement { .. } => {
                return Err(ClientError::Invalid("schema must be histogram or routing, not placement".into()));
            }
        };
        if counts.len() != expected_width {
            return Err(ClientError::Invalid(format!(
                "counts length {} does not match schema width {expected_width}",
                counts.len()
            )));
        }
        let ts = now_ms();
        self.append_extra(WalExtra::FixedCounts {
            metric: metric.to_owned(),
            schema,
            placement,
            step,
            time_ms: Some(ts),
            counts: counts.to_vec(),
        })
    }

    /// Spools a profiler [`TraceUpload`] to WAL v2 for background upload, auto-attaching the
    /// latest local device thermal/clock/throttle state onto ranks missing those fields.
    pub fn log_trace(
        &self,
        #[cfg_attr(not(feature = "hardware"), allow(unused_mut))] mut upload: TraceUpload,
    ) -> Result<u64> {
        if self.closed.load(Ordering::Acquire) {
            return Err(ClientError::Invalid("run handle is already finished or closed".into()));
        }
        trk_core::check_step(upload.step)?;
        #[cfg(feature = "hardware")]
        {
            let inner = self.current_inner()?;
            let thermals = inner
                .hw_sampler
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .as_ref()
                .and_then(hardware::HardwareSampler::latest_thermals);
            if let Some(t) = thermals {
                for r in &mut upload.ranks {
                    if r.temp_c.is_none() {
                        r.temp_c = t.temp_c;
                    }
                    if r.clock_mhz.is_none() {
                        r.clock_mhz = t.clock_mhz;
                    }
                    if !r.throttled && t.throttled {
                        r.throttled = true;
                    }
                }
            }
        }
        self.append_extra(WalExtra::Trace(Box::new(upload)))
    }

    /// Spools an RL / agent [`RolloutUpload`] batch to WAL v2 for background upload.
    pub fn log_rollouts(&self, upload: RolloutUpload) -> Result<u64> {
        trk_core::check_step(upload.step)?;
        self.append_extra(WalExtra::Rollouts(Box::new(upload)))
    }

    /// Spools secret-redacted console log lines (`stdout`, `stderr`, or `combined`) to WAL v2.
    pub fn log_console(&self, stream: ConsoleStream, lines: &[&str]) -> Result<u64> {
        if self.closed.load(Ordering::Acquire) {
            return Err(ClientError::Invalid("run handle is already finished or closed".into()));
        }
        let inner = self.current_inner()?;
        let ts = now_ms();
        let mut chunk = ConsoleChunkUpload {
            attempt: None,
            writer: None,
            writer_label: Some(inner.config.writer_label.clone()),
            chunk_seq: 0,
            stream,
            time_ms: Some(ts),
            lines: lines.iter().map(|s| (*s).to_owned()).collect(),
        };
        chunk.validate_and_redact()?;
        let (seq, wal_len, logged_points) = {
            let mut w = inner.writer.lock().unwrap_or_else(|e| e.into_inner());
            if inner.closed.load(Ordering::Acquire) {
                return Err(ClientError::Invalid("run handle is already finished or closed".into()));
            }
            chunk.chunk_seq = w.next_seq() as i64;
            let seq = w.append_extra(&WalExtra::ConsoleLog(chunk))?;
            (seq, w.wal_len(), w.logged_points())
        };
        inner.progress.record_append(seq, wal_len, logged_points);
        let guard = inner.worker.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(worker) = guard.as_ref() {
            let _ = worker.tx.send(WorkerCommand::Wake);
        }
        Ok(seq)
    }

    /// Registers an explicit [`MetricSpec`] (unit, summary rules, clock, kind) via WAL v2.
    pub fn define_metric(&self, spec: MetricSpec) -> Result<u64> {
        if spec.name.is_empty() {
            return Err(ClientError::Invalid("metric name cannot be empty".into()));
        }
        trk_core::check_text("metric", &spec.name, 512)?;
        self.append_extra(WalExtra::MetricDef(spec))
    }

    /// Lock-free O(1) cooperative stop check, updated automatically on every background heartbeat.
    /// Safe to call in a forked child without triggering post-fork spool initialization.
    pub fn should_stop(&self) -> bool {
        self.inner
            .get_if_owned(current_pid())
            .is_some_and(|inner| inner.progress.stop_requested.load(Ordering::Acquire))
    }

    /// Actively polls the server heartbeat (up to `timeout`) and returns whether stop has been requested.
    /// Side-effect-free in uninitialized forked children or closed handles (never creates a child spool).
    pub fn check_stop(&self, timeout: Duration) -> Result<bool> {
        let Some(inner) = self.inner.get_if_owned(current_pid()) else {
            return Ok(false);
        };
        if inner.progress.stop_requested.load(Ordering::Acquire) {
            return Ok(true);
        }
        if self.closed.load(Ordering::Acquire) || inner.closed.load(Ordering::Acquire) {
            return Ok(false);
        }
        let (reply_tx, reply_rx) = mpsc::sync_channel(1);
        {
            let guard = inner.worker.lock().unwrap_or_else(|e| e.into_inner());
            let Some(worker) = guard.as_ref() else {
                return Ok(inner.progress.stop_requested.load(Ordering::Acquire));
            };
            let _ = worker.tx.send(WorkerCommand::PollStop { reply: reply_tx });
        }
        Ok(reply_rx.recv_timeout(timeout).unwrap_or_else(|_| inner.progress.stop_requested.load(Ordering::Acquire)))
    }

    /// Waits up to `timeout` for all currently logged records to be acknowledged by the server.
    pub fn flush(&self, timeout: Duration) -> Result<SyncStats> {
        let now_pid = current_pid();
        if self.closed.load(Ordering::Acquire) {
            return Ok(match self.inner.get_if_owned(now_pid) {
                Some(inner) => {
                    let target_seq = inner.progress.latest_seq.load(Ordering::Acquire);
                    inner.progress.snapshot(target_seq, None)
                }
                None => SyncStats::default(),
            });
        }
        // A forked child that has not logged anything yet has no child spool to flush.
        let Some(inner) = self.inner.get_if_owned(now_pid) else {
            return Ok(SyncStats::default());
        };
        let target_seq = inner.progress.latest_seq.load(Ordering::Acquire);
        if inner.config.offline || inner.closed.load(Ordering::Acquire) {
            return Ok(inner.progress.snapshot(target_seq, None));
        }
        let deadline = Instant::now() + timeout;
        let (reply_tx, reply_rx) = mpsc::sync_channel(1);

        {
            let guard = inner.worker.lock().unwrap_or_else(|e| e.into_inner());
            let Some(worker) = guard.as_ref() else {
                let reason = inner.progress.fatal_error().unwrap_or_else(|| "uploader thread is not running".into());
                return Err(ClientError::Uploader(reason));
            };
            if worker.tx.send(WorkerCommand::Flush { target_seq, deadline, reply: reply_tx }).is_err() {
                let reason =
                    inner.progress.fatal_error().unwrap_or_else(|| "uploader thread exited unexpectedly".into());
                return Err(ClientError::Uploader(reason));
            }
        }

        match reply_rx.recv_timeout(timeout + Duration::from_millis(250)) {
            Ok(stats) => Ok(stats),
            Err(_) => {
                let err = inner.progress.fatal_error().or_else(|| Some("flush timed out".into()));
                Ok(inner.progress.snapshot(target_seq, err))
            }
        }
    }

    /// Drains pending records (including any pending `fork-*` child spools) up to `timeout`,
    /// marks the run `finished` if fully drained and all child spools succeeded, and shuts down.
    pub fn finish(self, timeout: Duration) -> Result<SyncStats> {
        self.shutdown_ref(timeout, true)
    }

    /// Drains pending records up to `timeout` and shuts down the background uploader WITHOUT
    /// marking the run `finished` (useful for non-leader ranks in a multi-rank job).
    pub fn close(self, timeout: Duration) -> Result<SyncStats> {
        self.shutdown_ref(timeout, false)
    }

    /// Like [`Self::finish`], taking `&self` so foreign-language bindings (e.g. PyO3) can hold
    /// `RunHandle` directly without wrapping it in an outer mutex that would impair fork-safety.
    /// Calling this method more than once is idempotent and returns the latest [`SyncStats`].
    pub fn finish_in_place(&self, timeout: Duration) -> Result<SyncStats> {
        self.shutdown_ref(timeout, true)
    }

    /// Like [`Self::close`], taking `&self` for lock-free foreign-language bindings.
    pub fn close_in_place(&self, timeout: Duration) -> Result<SyncStats> {
        self.shutdown_ref(timeout, false)
    }

    /// True if [`Self::finish_in_place`] or [`Self::close_in_place`] has already been called.
    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    fn shutdown_ref(&self, timeout: Duration, mark_finished: bool) -> Result<SyncStats> {
        let now_pid = current_pid();
        // Never spawn a `fork-<pid>` spool directory or background Tokio thread merely to close,
        // finish, or inspect an uninitialized child handle (or a handle closed before `fork()`).
        let Some(inner) = self.inner.get_if_owned(now_pid) else {
            self.closed.store(true, Ordering::Release);
            return Ok(SyncStats::default());
        };
        // Serialize concurrent shutdown callers so the spool lock is never dropped while another
        // thread is still draining the background uploader.
        let mut state_guard = inner.shutdown_state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some((was_finished, cached)) = state_guard.as_ref() {
            if mark_finished && !*was_finished {
                return Err(ClientError::Invalid("run handle was already closed without finishing".into()));
            }
            return Ok(cached.clone());
        }

        #[cfg(feature = "hardware")]
        if let Some(mut sampler) = inner.hw_sampler.lock().unwrap_or_else(|e| e.into_inner()).take() {
            sampler.stop();
        }

        // Atomically mark closed and capture exact `target_seq` while holding `inner.writer`,
        // eliminating any race with concurrent `append_record()` calls.
        let target_seq = {
            let w = inner.writer.lock().unwrap_or_else(|e| e.into_inner());
            inner.closed.store(true, Ordering::Release);
            self.closed.store(true, Ordering::Release);
            w.last_seq().max(inner.progress.latest_seq.load(Ordering::Acquire))
        };
        let deadline = Instant::now() + timeout;
        let (reply_tx, reply_rx) = mpsc::sync_channel(1);

        let worker = inner.worker.lock().unwrap_or_else(|e| e.into_inner()).take();
        let (stats, worker_joined) = if let Some(mut worker) = worker {
            let send_ok =
                worker.tx.send(WorkerCommand::Finish { target_seq, deadline, mark_finished, reply: reply_tx }).is_ok();

            let stats = if send_ok {
                match reply_rx.recv_timeout(timeout + Duration::from_millis(250)) {
                    Ok(stats) => stats,
                    Err(_) => {
                        let err = inner.progress.fatal_error().or_else(|| Some("finish timed out".into()));
                        inner.progress.snapshot(target_seq, err)
                    }
                }
            } else {
                let err = inner.progress.fatal_error().unwrap_or_else(|| "uploader thread exited unexpectedly".into());
                inner.progress.snapshot(target_seq, Some(err))
            };

            let joined = worker.stop_and_wait(Duration::from_millis(200));
            (stats, joined)
        } else {
            (inner.progress.snapshot(target_seq, None), true)
        };

        // Release the exclusive spool directory lock ONLY once the worker thread is confirmed
        // stopped and joined, so no concurrent sync or reopen can race with a still-running worker.
        if worker_joined {
            let _ = inner.lock.lock().unwrap_or_else(|e| e.into_inner()).take();
        }

        *state_guard = Some((mark_finished, stats.clone()));
        Ok(stats)
    }

    /// Convenience wrapper around [`Self::finish`] using `config.finish_timeout`.
    pub fn finish_default(self) -> Result<SyncStats> {
        let timeout = self.base_config.finish_timeout;
        self.finish(timeout)
    }

    /// Reads current local WAL and cursor progress in O(1) without touching the network or
    /// rescanning `spool.wal`.
    pub fn stats(&self) -> Result<SyncStats> {
        let Some(inner) = self.inner.get_if_owned(current_pid()) else {
            return Ok(SyncStats::default());
        };
        let target_seq = inner.progress.latest_seq.load(Ordering::Acquire);
        Ok(inner.progress.snapshot(target_seq, None))
    }

    /// Path to this handle's active local spool directory (isolated in forked children once they
    /// begin logging; never creates a child spool directory or background thread on inspection).
    pub fn spool_dir(&self) -> &Path {
        match self.inner.get_if_owned(current_pid()) {
            Some(inner) => &inner.config.spool_dir,
            None => &self.base_config.spool_dir,
        }
    }

    /// Project slug configured for this run.
    pub fn project(&self) -> &str {
        &self.base_config.project
    }

    /// Run name configured for this run.
    pub fn run_name(&self) -> &str {
        &self.base_config.run_name
    }

    /// Server URL configured for this run.
    pub fn server(&self) -> &str {
        &self.base_config.server
    }

    /// Active attempt token resolved for this run.
    pub fn active_attempt_token(&self) -> &str {
        &self.active_attempt_token
    }
}

impl Drop for RunHandle {
    fn drop(&mut self) {
        let _ = self.inner.drop_if_owned_with(current_pid(), HandleInner::release_lock_and_forget);
    }
}

/// Replays all unacknowledged frames from `spool_dir` (and any pending `fork-*` child spools) to
/// `server` idempotently.
pub fn sync_spool(spool_dir: impl AsRef<Path>, server: Option<&str>, token: Option<&str>) -> Result<SyncStats> {
    sync_spool_with_options(spool_dir, server, token, SyncOptions::default())
}

/// Like [`sync_spool`], with customizable retry, finish, and rejected-metric options.
pub fn sync_spool_with_options(
    spool_dir: impl AsRef<Path>,
    server: Option<&str>,
    token: Option<&str>,
    opts: SyncOptions,
) -> Result<SyncStats> {
    let dir = spool_dir.as_ref().to_path_buf();
    let server = server.map(str::to_owned);
    let token = token.map(str::to_owned);

    let run = move || -> Result<SyncStats> {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|e| ClientError::Uploader(format!("failed to build sync runtime: {e}")))?;
        let res = rt.block_on(sync_spool_async_inner(&dir, server.as_deref(), token, opts));
        rt.shutdown_background();
        res
    };

    if tokio::runtime::Handle::try_current().is_ok() {
        std::thread::Builder::new()
            .name("trk-sync".into())
            .spawn(run)
            .map_err(|e| ClientError::Uploader(format!("failed to spawn sync thread: {e}")))?
            .join()
            .map_err(|_| ClientError::Uploader("sync thread panicked".into()))?
    } else {
        run()
    }
}

/// Async version of [`sync_spool`] for callers already inside an async runtime (such as `trk-cli`).
pub async fn sync_spool_async(
    spool_dir: impl AsRef<Path>,
    server: Option<&str>,
    token: Option<&str>,
) -> Result<SyncStats> {
    sync_spool_async_with_options(spool_dir, server, token, SyncOptions::default()).await
}

/// Async version of [`sync_spool_with_options`].
pub async fn sync_spool_async_with_options(
    spool_dir: impl AsRef<Path>,
    server: Option<&str>,
    token: Option<&str>,
    opts: SyncOptions,
) -> Result<SyncStats> {
    sync_spool_async_inner(spool_dir.as_ref(), server, token.map(str::to_owned), opts).await
}

/// Uploads a [`trk_core::trace::TraceUpload`] over HTTP/HTTPS (`rustls + ring`) with timeouts.
pub async fn upload_trace_async(
    server: &str,
    token: Option<&str>,
    project: &str,
    run: &str,
    upload: &trk_core::trace::TraceUpload,
) -> Result<trk_core::trace::TraceInfo> {
    upload_trace_async_inner(server, token.map(str::to_owned), project, run, upload).await
}

fn validate_config(cfg: &ClientConfig) -> Result<()> {
    if !cfg.offline || !cfg.server.trim().is_empty() {
        let _ = validate_server_url(&cfg.server)?;
    }
    trk_core::check_slug("project", &cfg.project)?;
    trk_core::check_slug("run", &cfg.run_name)?;
    if cfg.run_name == "columns" {
        return Err(ClientError::Invalid("'columns' is a reserved route; pick another run name".into()));
    }
    if cfg.writer_label.trim().is_empty() {
        return Err(ClientError::Invalid("writer_label cannot be empty".into()));
    }
    trk_core::check_text("writer_label", &cfg.writer_label, 128)?;
    if cfg.client_attempt_token.trim().is_empty() {
        return Err(ClientError::Invalid("client_attempt_token cannot be empty".into()));
    }
    trk_core::check_text("client_attempt_token", &cfg.client_attempt_token, 128)?;
    if let Some(display_name) = &cfg.display_name {
        trk_core::check_text("display_name", display_name, 256)?;
    }
    if let Some(notes) = &cfg.notes {
        trk_core::check_text("notes", notes, 65_536)?;
    }
    if let Some(group) = &cfg.group {
        trk_core::check_text("group", group, 128)?;
    }
    if cfg.tags.len() > 64 {
        return Err(ClientError::Invalid("at most 64 tags are allowed".into()));
    }
    for tag in &cfg.tags {
        trk_core::check_text("tag", tag, 128)?;
    }
    if cfg.max_batch_points == 0 {
        return Err(ClientError::Invalid("max_batch_points must be at least 1".into()));
    }
    if let Some(hp) = &cfg.fork_from {
        trk_core::check_slug("parent_run", &hp.parent_run)?;
        trk_core::check_step(hp.fork_step_inclusive)?;
    }
    Ok(())
}

fn validate_fixed_counts(entries: &[WalFixedCounts]) -> Result<()> {
    if entries.is_empty() {
        return Err(ClientError::Invalid("at least one fixed_counts entry is required".into()));
    }
    for fc in entries {
        if fc.metric.is_empty() {
            return Err(ClientError::Invalid("metric name cannot be empty".into()));
        }
        trk_core::check_text("metric", &fc.metric, 512)?;
        fc.spec.check()?;
        let expected_width = match &fc.spec {
            SchemaOrPlacementSpec::Histogram { edges } => edges.len() - 1,
            SchemaOrPlacementSpec::Routing { experts } => *experts as usize,
            SchemaOrPlacementSpec::Placement { .. } => {
                return Err(ClientError::Invalid(
                    "fixed_counts spec must be Histogram or Routing (pass Placement via `placement`)".into(),
                ));
            }
        };
        if fc.counts.len() != expected_width {
            return Err(ClientError::Invalid(format!(
                "metric '{}' has {} counts but schema expects {expected_width}",
                fc.metric,
                fc.counts.len()
            )));
        }
        if let Some(logical) = &fc.placement {
            if logical.len() != expected_width {
                return Err(ClientError::Invalid(format!(
                    "metric '{}' placement length {} does not match counts length {expected_width}",
                    fc.metric,
                    logical.len()
                )));
            }
            SchemaOrPlacementSpec::Placement { logical: logical.clone() }.check()?;
        }
    }
    Ok(())
}

fn validate_time_ms(time_ms: i64) -> Result<()> {
    if !(0..MAX_TIME_MS).contains(&time_ms) {
        return Err(ClientError::Invalid(format!(
            "time_ms {time_ms} is out of range [0, 2^53) (expected milliseconds since epoch)"
        )));
    }
    Ok(())
}

fn validate_metrics(metrics: &[(&str, f64)]) -> Result<()> {
    if metrics.is_empty() {
        return Err(ClientError::Invalid("at least one metric is required".into()));
    }
    for &(name, _) in metrics {
        if name.is_empty() {
            return Err(ClientError::Invalid("metric name cannot be empty".into()));
        }
        trk_core::check_text("metric", name, 512)?;
    }
    Ok(())
}

fn fresh_attempt_token() -> String {
    let nonce = ATTEMPT_NONCE.fetch_add(1, Ordering::Relaxed);
    format!("{AUTO_TOKEN_PREFIX}{}-{}-{nonce}", current_pid(), now_ms())
}

fn current_pid() -> u32 {
    std::process::id()
}

fn now_ms() -> i64 {
    let raw = SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_millis() as i64);
    raw.clamp(0, MAX_TIME_MS - 1)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_slugs_time_clocks_and_metrics() {
        let dir = tempfile::tempdir().unwrap();
        let bad_url = ClientConfig::new("ftp://127.0.0.1:1", "proj", "run", dir.path());
        assert!(RunHandle::open(bad_url).is_err());

        let empty_url = ClientConfig::new("   ", "proj", "run", dir.path());
        assert!(RunHandle::open(empty_url).is_err());

        let bad_run = ClientConfig::new("http://127.0.0.1:1", "proj", "../bad", dir.path());
        assert!(RunHandle::open(bad_run).is_err());

        let reserved = ClientConfig::new("http://127.0.0.1:1", "proj", "columns", dir.path());
        assert!(RunHandle::open(reserved).is_err());

        let mut bad_token = ClientConfig::new("http://127.0.0.1:1", "proj", "run", dir.path());
        bad_token.client_attempt_token = "a".repeat(200);
        assert!(RunHandle::open(bad_token).is_err());

        let ok = ClientConfig::new("http://127.0.0.1:1", "proj", "good-run", dir.path());
        let handle = RunHandle::open(ok).unwrap();
        assert!(handle.log(-1, &[("loss", 1.0)]).is_err());
        assert!(handle.log(0, &[]).is_err());
        assert!(handle.log(0, &[("", 1.0)]).is_err());
        assert!(handle.log_wall_time(1_700_000_000_000_000_000, &[("gpu", 1.0)]).is_err());
        assert!(handle.log_wall_time(-1, &[("gpu", 1.0)]).is_err());
        assert_eq!(handle.log_point(0, "loss", 1.0).unwrap(), 1);
        assert!(handle.log_wall_time(1_700_000_000_000, &[("loss", 1.0)]).is_err());
        assert_eq!(handle.log_wall_time(1_700_000_000_000, &[("gpu/temp", 55.0)]).unwrap(), 2);
        assert!(handle.log_point(1, "gpu/temp", 56.0).is_err());
        drop(handle);
    }

    #[test]
    fn fork_pid_change_isolates_child_cleanly() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = ClientConfig::new("http://127.0.0.1:1", "proj", "fork-test", dir.path());
        let handle = RunHandle::open(cfg).unwrap();
        assert_eq!(handle.log_point(0, "loss", 1.0).unwrap(), 1);

        let fake_parent_pid = current_pid().wrapping_add(1).max(1);
        handle.inner.set_owner_pid_for_test(fake_parent_pid);

        assert_eq!(handle.log_point(1, "loss", 0.5).unwrap(), 1);
        assert_eq!(handle.inner.owner_pid(), current_pid());
        assert!(handle.spool_dir().ends_with(format!("fork-{}", current_pid())));

        let stats = handle.finish(Duration::from_millis(50)).unwrap();
        assert_eq!(stats.latest_seq, 1);
    }

    #[test]
    fn reused_fork_dir_adopts_new_attempt_token_after_finish() {
        let dir = tempfile::tempdir().unwrap();
        let pid = current_pid();
        let fake_parent_pid = pid.wrapping_add(1).max(1);

        // First run: simulate child writing into `fork-<pid>/` under attempt 1.
        let h1 = RunHandle::open(ClientConfig::new("http://127.0.0.1:1", "proj", "reused-fork", dir.path())).unwrap();
        let token1 = h1.active_attempt_token.clone();
        h1.inner.set_owner_pid_for_test(fake_parent_pid);
        assert_eq!(h1.log_point(0, "child", 1.0).unwrap(), 1);
        let child_dir = dir.path().join(format!("fork-{pid}"));
        let meta1 = load_meta(&child_dir).unwrap();
        assert_eq!(meta1.active_attempt_token(), token1);
        drop(h1);

        // Second run on a fresh parent spool (new auto attempt token) with the same pre-existing
        // `fork-<pid>/` child directory: child reinit must force-adopt attempt 2's token.
        let dir2 = tempfile::tempdir().unwrap();
        let reused_child_dir = dir2.path().join(format!("fork-{pid}"));
        std::fs::create_dir_all(&reused_child_dir).unwrap();
        for f in ["meta.json", "cursor.json", "spool.wal"] {
            if child_dir.join(f).exists() {
                std::fs::copy(child_dir.join(f), reused_child_dir.join(f)).unwrap();
            }
        }
        let h2 = RunHandle::open(ClientConfig::new("http://127.0.0.1:1", "proj", "reused-fork", dir2.path())).unwrap();
        let token2 = h2.active_attempt_token.clone();
        assert_ne!(token1, token2);
        h2.inner.set_owner_pid_for_test(fake_parent_pid);
        assert_eq!(h2.log_point(1, "child", 2.0).unwrap(), 2);
        let meta2 = load_meta(&reused_child_dir).unwrap();
        assert_eq!(meta2.active_attempt_token(), token2);
        drop(h2);
    }

    #[test]
    fn offline_and_in_place_finish_release_lock_and_reject_further_logs() {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = ClientConfig::new("", "proj", "offline-in-place", dir.path());
        cfg.offline = true;
        cfg.display_name = Some("Offline Run".into());
        cfg.notes = Some("offline note".into());
        let handle = RunHandle::open(cfg).unwrap();
        assert_eq!(handle.log_with_time(0, 1_700_000_000_123, &[("loss", 1.5)]).unwrap(), 1);
        assert!(!handle.is_closed());

        let fl = handle.flush(Duration::from_millis(50)).unwrap();
        assert_eq!(fl.latest_seq, 1);
        assert_eq!(fl.acked_seq, 0);

        let fin = handle.finish_in_place(Duration::from_millis(50)).unwrap();
        assert_eq!(fin.latest_seq, 1);
        assert!(handle.is_closed());
        assert!(handle.log_point(1, "loss", 1.0).is_err());

        // Lock was released immediately by `finish_in_place`, even while `handle` is still alive.
        let mut cfg2 = ClientConfig::new("", "proj", "offline-in-place", dir.path());
        cfg2.offline = true;
        let handle2 = RunHandle::open(cfg2).unwrap();
        assert_eq!(handle2.log_point(1, "loss", 1.0).unwrap(), 2);
        drop(handle2);
        drop(handle);
    }

    #[test]
    fn post_fork_readonly_and_closed_calls_never_create_child_spool() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = ClientConfig::new("http://127.0.0.1:1", "proj", "no-side-effect", dir.path());
        let handle = RunHandle::open(cfg).unwrap();
        let child_dir = dir.path().join(format!("fork-{}", current_pid()));

        // Simulate a forked child that inspects spool_dir / stats / flush without logging.
        let fake_parent_pid = current_pid().wrapping_add(1).max(1);
        handle.inner.set_owner_pid_for_test(fake_parent_pid);

        assert_eq!(handle.spool_dir(), dir.path());
        assert_eq!(handle.stats().unwrap(), SyncStats::default());
        assert_eq!(handle.flush(Duration::from_millis(50)).unwrap(), SyncStats::default());
        assert!(!handle.should_stop());
        assert!(!handle.check_stop(Duration::from_millis(50)).unwrap());
        assert!(!child_dir.exists(), "spool_dir/stats/flush/check_stop in child must not create fork-<pid>");

        // Closing an uninitialized child handle must also create no fork-<pid> directory.
        assert_eq!(handle.close_in_place(Duration::from_millis(50)).unwrap(), SyncStats::default());
        assert!(handle.is_closed());
        assert!(!child_dir.exists(), "close_in_place in uninitialized child must not create fork-<pid>");
        drop(handle);
    }
}
