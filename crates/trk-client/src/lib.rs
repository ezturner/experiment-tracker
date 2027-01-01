//! Disk-backed, non-blocking, crash-safe Rust logging client for `trk` (`spec/clients.md`).
//!
//! `log()` appends a sequenced, BLAKE3-checksummed frame to a local WAL file (`spool.wal`) and
//! returns immediately without touching the network. A dedicated background thread uploads
//! unacknowledged records in binary `TRKB` batches using idempotent `(attempt, writer, seq)`
//! sequence numbers and advances `cursor.json` atomically only after server acknowledgement.

mod error;
mod spool;
mod uploader;

pub use error::{ClientError, Result};

use serde_json::json;
use spool::{
    SpoolCursor, SpoolMeta, SpoolWriter, load_cursor, load_cursor_checked, load_meta, meta_path, save_cursor,
    save_meta, scan_wal, wal_path,
};
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    sync::{
        Mutex,
        atomic::{AtomicU32, AtomicU64, Ordering},
        mpsc,
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use uploader::{WorkerCommand, WorkerHandle, normalize_server, spawn_worker, sync_spool_async_inner};

/// Default background flush cadence.
pub const DEFAULT_FLUSH_INTERVAL: Duration = Duration::from_secs(1);
/// Default time budget for [`RunHandle::finish`].
pub const DEFAULT_FINISH_TIMEOUT: Duration = Duration::from_secs(10);
/// Default maximum scalar points packed into a single HTTP `TRKB` batch.
pub const DEFAULT_MAX_BATCH_POINTS: usize = 8_192;

static ATTEMPT_NONCE: AtomicU64 = AtomicU64::new(0);

/// Configuration for opening a disk-backed [`RunHandle`].
#[derive(Clone, Debug)]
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
    pub group: Option<String>,
    pub tags: Vec<String>,
    pub writer_label: String,
    pub client_attempt_token: String,
}

impl ClientConfig {
    /// Creates a config with sensible defaults (`flush_interval = 1s`, `finish_timeout = 10s`,
    /// `max_batch_points = 8192`, `writer_label = "rank-0"`, and a unique attempt token).
    pub fn new(
        server: impl Into<String>,
        project: impl Into<String>,
        run_name: impl Into<String>,
        spool_dir: impl Into<PathBuf>,
    ) -> Self {
        let nonce = ATTEMPT_NONCE.fetch_add(1, Ordering::Relaxed);
        let token = format!("trk-{}-{}-{nonce}", current_pid(), now_ms());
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
            group: None,
            tags: Vec::new(),
            writer_label: "rank-0".into(),
            client_attempt_token: token,
        }
    }
}

/// Options for standalone [`sync_spool_with_options`] / [`sync_spool_async_with_options`].
#[derive(Clone, Copy, Debug)]
pub struct SyncOptions {
    /// Number of retries for transient network / 503 / 429 failures.
    pub max_retries: usize,
    /// When `true`, marks the run `finished` once all pending records are acknowledged.
    pub mark_finished: bool,
}

impl Default for SyncOptions {
    fn default() -> Self {
        Self { max_retries: 3, mark_finished: false }
    }
}

/// Summary returned by [`RunHandle::flush`], [`RunHandle::finish`], [`RunHandle::stats`], and
/// [`sync_spool`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SyncStats {
    pub acked_seq: u64,
    pub latest_seq: u64,
    pub uploaded_records: u64,
    pub uploaded_points: u64,
    pub duplicates: u64,
    pub pending_bytes: u64,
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

/// Non-blocking, disk-backed, fork-safe handle to a single `trk` run writer.
pub struct RunHandle {
    config: ClientConfig,
    writer: Mutex<SpoolWriter>,
    worker: Mutex<Option<WorkerHandle>>,
    spawn_pid: AtomicU32,
}

impl RunHandle {
    /// Initializes or reopens `cfg.spool_dir`, repairs any torn trailing WAL frame from an earlier
    /// crash, and spawns the background uploader thread.
    pub fn open(cfg: ClientConfig) -> Result<Self> {
        validate_config(&cfg)?;
        std::fs::create_dir_all(&cfg.spool_dir)?;

        let normalized_server = uploader::validate_server_url(&cfg.server)?;
        let mut cursor = load_cursor_checked(&cfg.spool_dir)?;

        if meta_path(&cfg.spool_dir).exists() {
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
            if normalize_server(&existing.server) != normalized_server {
                existing.server = normalized_server;
                existing.clear_server_state();
                save_meta(&cfg.spool_dir, &existing)?;
                cursor = SpoolCursor::default();
                save_cursor(&cfg.spool_dir, &cursor)?;
            }
        } else {
            let meta = SpoolMeta {
                version: 1,
                server: normalized_server,
                project: cfg.project.clone(),
                run_name: cfg.run_name.clone(),
                config: cfg.config.clone(),
                group: cfg.group.clone(),
                tags: cfg.tags.clone(),
                writer_label: cfg.writer_label.clone(),
                client_attempt_token: cfg.client_attempt_token.clone(),
                max_batch_points: cfg.max_batch_points.clamp(1, trk_core::frame::MAX_POINTS),
                run_id: None,
                attempt_id: None,
                writer_id: None,
                metric_ids: BTreeMap::new(),
            };
            save_meta(&cfg.spool_dir, &meta)?;
            save_cursor(&cfg.spool_dir, &cursor)?;
        }

        let writer = SpoolWriter::open(&cfg.spool_dir, cursor)?;
        let pid = current_pid();
        let worker = spawn_worker(cfg.spool_dir.clone(), cfg.token.clone(), cfg.flush_interval)?;
        if writer.last_seq() > cursor.acked_seq {
            let _ = worker.tx.send(WorkerCommand::Wake);
        }

        Ok(Self {
            config: cfg,
            writer: Mutex::new(writer),
            worker: Mutex::new(Some(worker)),
            spawn_pid: AtomicU32::new(pid),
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

    /// Convenience wrapper around [`Self::log`] for a single scalar metric.
    pub fn log_point(&self, step: i64, metric: &str, value: f64) -> Result<u64> {
        self.log(step, &[(metric, value)])
    }

    /// Appends wall-time-only metrics (no step) to `spool.wal` and wakes the background uploader.
    pub fn log_wall_time(&self, time_ms: i64, metrics: &[(&str, f64)]) -> Result<u64> {
        if time_ms == trk_core::NULL {
            return Err(ClientError::Invalid("time_ms cannot equal sentinel i64::MIN".into()));
        }
        validate_metrics(metrics)?;
        self.append_record(None, Some(time_ms), metrics)
    }

    fn append_record(&self, step: Option<i64>, time_ms: Option<i64>, metrics: &[(&str, f64)]) -> Result<u64> {
        self.ensure_uploader_after_fork()?;
        let seq = {
            let mut w = self.writer.lock().unwrap_or_else(|e| e.into_inner());
            w.append(step, time_ms, metrics)?
        };
        let guard = self.worker.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(worker) = guard.as_ref() {
            let _ = worker.tx.send(WorkerCommand::Wake);
        }
        Ok(seq)
    }

    /// Waits up to `timeout` for all currently logged records to be acknowledged by the server.
    ///
    /// Never hangs indefinitely; if the timeout expires while the server is unreachable, returns
    /// `Ok(stats)` with `stats.is_drained() == false` and the remaining records safely on disk.
    pub fn flush(&self, timeout: Duration) -> Result<SyncStats> {
        self.ensure_uploader_after_fork()?;
        let target_seq = self.writer.lock().unwrap_or_else(|e| e.into_inner()).last_seq();
        let deadline = Instant::now() + timeout;
        let (reply_tx, reply_rx) = mpsc::sync_channel(1);

        {
            let guard = self.worker.lock().unwrap_or_else(|e| e.into_inner());
            let Some(worker) = guard.as_ref() else {
                return Err(ClientError::Uploader("uploader thread is not running".into()));
            };
            worker
                .tx
                .send(WorkerCommand::Flush { target_seq, deadline, reply: reply_tx })
                .map_err(|_| ClientError::Uploader("uploader thread exited unexpectedly".into()))?;
        }

        match reply_rx.recv_timeout(timeout + Duration::from_millis(250)) {
            Ok(stats) => Ok(stats),
            Err(_) => self.local_stats(target_seq, Some("flush timed out".into())),
        }
    }

    /// Drains pending records up to `timeout`, marks the run `finished` if fully drained, and
    /// shuts down the background uploader thread cleanly.
    pub fn finish(self, timeout: Duration) -> Result<SyncStats> {
        self.ensure_uploader_after_fork()?;
        let target_seq = self.writer.lock().unwrap_or_else(|e| e.into_inner()).last_seq();
        let deadline = Instant::now() + timeout;
        let (reply_tx, reply_rx) = mpsc::sync_channel(1);

        let worker = self.worker.lock().unwrap_or_else(|e| e.into_inner()).take();
        let Some(worker) = worker else {
            return self.local_stats(target_seq, None);
        };

        let send_ok = worker
            .tx
            .send(WorkerCommand::Finish { target_seq, deadline, mark_finished: true, reply: reply_tx })
            .is_ok();

        let stats = if send_ok {
            match reply_rx.recv_timeout(timeout + Duration::from_millis(500)) {
                Ok(stats) => stats,
                Err(_) => {
                    let _ = worker.tx.send(WorkerCommand::Stop);
                    self.local_stats(target_seq, Some("finish timed out".into()))?
                }
            }
        } else {
            self.local_stats(target_seq, Some("uploader thread exited unexpectedly".into()))?
        };

        let _ = worker.tx.send(WorkerCommand::Stop);
        let _ = worker.join.join();
        Ok(stats)
    }

    /// Convenience wrapper around [`Self::finish`] using `config.finish_timeout`.
    pub fn finish_default(self) -> Result<SyncStats> {
        let timeout = self.config.finish_timeout;
        self.finish(timeout)
    }

    /// Reads current local WAL and cursor progress without touching the network.
    pub fn stats(&self) -> Result<SyncStats> {
        let target_seq = self.writer.lock().unwrap_or_else(|e| e.into_inner()).last_seq();
        self.local_stats(target_seq, None)
    }

    /// Path to this handle's local spool directory.
    pub fn spool_dir(&self) -> &Path {
        &self.config.spool_dir
    }

    fn local_stats(&self, latest_seq: u64, last_error: Option<String>) -> Result<SyncStats> {
        let cursor = load_cursor(&self.config.spool_dir)?;
        let scan = scan_wal(&wal_path(&self.config.spool_dir), cursor.acked_offset)?;
        let latest = latest_seq.max(scan.last_seq).max(cursor.acked_seq);
        let pending_bytes = scan.valid_end_offset.saturating_sub(cursor.acked_offset);
        Ok(SyncStats {
            acked_seq: cursor.acked_seq,
            latest_seq: latest,
            uploaded_records: 0,
            uploaded_points: 0,
            duplicates: 0,
            pending_bytes,
            run_finished: false,
            last_snapshot: None,
            last_error,
        })
    }

    /// Detects a Unix `fork()` by comparing the current PID against the PID that spawned the
    /// uploader thread. If forked, abandons the dead pre-fork thread handle safely (without
    /// joining or touching its locks) and spawns a fresh uploader thread in the child process.
    fn ensure_uploader_after_fork(&self) -> Result<()> {
        let now_pid = current_pid();
        if self.spawn_pid.load(Ordering::Acquire) == now_pid {
            return Ok(());
        }
        let mut guard = self.worker.lock().unwrap_or_else(|e| e.into_inner());
        if self.spawn_pid.load(Ordering::Acquire) == now_pid {
            return Ok(());
        }
        tracing::info!(
            old_pid = self.spawn_pid.load(Ordering::Relaxed),
            new_pid = now_pid,
            "detected process fork; respawning trk-client uploader thread"
        );
        if let Some(dead_worker) = guard.take() {
            // Do not join or drop the pre-fork handle/channel: its thread does not exist in this
            // child process and dropping internal sync primitives could deadlock if forked mid-lock.
            std::mem::forget(dead_worker);
        }
        let fresh = spawn_worker(self.config.spool_dir.clone(), self.config.token.clone(), self.config.flush_interval)?;
        let _ = fresh.tx.send(WorkerCommand::Wake);
        *guard = Some(fresh);
        self.spawn_pid.store(now_pid, Ordering::Release);
        Ok(())
    }
}

impl Drop for RunHandle {
    fn drop(&mut self) {
        let now_pid = current_pid();
        if self.spawn_pid.load(Ordering::Acquire) != now_pid {
            // In a forked child: never signal or join the dead pre-fork thread.
            if let Some(dead_worker) = self.worker.get_mut().unwrap_or_else(|e| e.into_inner()).take() {
                std::mem::forget(dead_worker);
            }
            return;
        }
        if let Some(worker) = self.worker.get_mut().unwrap_or_else(|e| e.into_inner()).take() {
            let _ = worker.tx.send(WorkerCommand::Stop);
            let _ = worker.join.join();
        }
    }
}

/// Replays all unacknowledged frames from `spool_dir` to `server` idempotently.
///
/// Tolerates a partial or corrupt trailing frame left by a hard crash (`kill -9`).
/// Safe to call from both synchronous code and inside an existing Tokio runtime.
pub fn sync_spool(spool_dir: impl AsRef<Path>, server: Option<&str>, token: Option<&str>) -> Result<SyncStats> {
    sync_spool_with_options(spool_dir, server, token, SyncOptions::default())
}

/// Like [`sync_spool`], with customizable retry and finish options.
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
        rt.block_on(sync_spool_async_inner(&dir, server.as_deref(), token, opts))
    };

    // Never call block_on on a thread already driving a Tokio runtime.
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

fn validate_config(cfg: &ClientConfig) -> Result<()> {
    let _ = uploader::validate_server_url(&cfg.server)?;
    trk_core::check_slug("project", &cfg.project)?;
    trk_core::check_slug("run", &cfg.run_name)?;
    if cfg.run_name == "columns" {
        return Err(ClientError::Invalid("'columns' is a reserved route; pick another run name".into()));
    }
    if cfg.writer_label.trim().is_empty() {
        return Err(ClientError::Invalid("writer_label cannot be empty".into()));
    }
    if cfg.client_attempt_token.trim().is_empty() {
        return Err(ClientError::Invalid("client_attempt_token cannot be empty".into()));
    }
    if cfg.max_batch_points == 0 {
        return Err(ClientError::Invalid("max_batch_points must be at least 1".into()));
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

#[cfg(unix)]
fn current_pid() -> u32 {
    // SAFETY: `libc::getpid()` is always safe and async-signal-safe on Unix.
    unsafe { libc::getpid() as u32 }
}

#[cfg(not(unix))]
fn current_pid() -> u32 {
    std::process::id()
}

fn now_ms() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_millis() as i64)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_slugs_and_metrics() {
        let dir = tempfile::tempdir().unwrap();
        let bad_url = ClientConfig::new("ftp://127.0.0.1:1", "proj", "run", dir.path());
        assert!(RunHandle::open(bad_url).is_err());

        let empty_url = ClientConfig::new("   ", "proj", "run", dir.path());
        assert!(RunHandle::open(empty_url).is_err());

        let bad_run = ClientConfig::new("http://127.0.0.1:1", "proj", "../bad", dir.path());
        assert!(RunHandle::open(bad_run).is_err());

        let reserved = ClientConfig::new("http://127.0.0.1:1", "proj", "columns", dir.path());
        assert!(RunHandle::open(reserved).is_err());

        let ok = ClientConfig::new("http://127.0.0.1:1", "proj", "good-run", dir.path());
        let handle = RunHandle::open(ok).unwrap();
        assert!(handle.log(-1, &[("loss", 1.0)]).is_err());
        assert!(handle.log(0, &[]).is_err());
        assert!(handle.log(0, &[("", 1.0)]).is_err());
        drop(handle);
    }

    #[test]
    fn fork_pid_change_respawns_uploader_cleanly() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = ClientConfig::new("http://127.0.0.1:1", "proj", "fork-test", dir.path());
        let handle = RunHandle::open(cfg).unwrap();
        assert_eq!(handle.log_point(0, "loss", 1.0).unwrap(), 1);

        // Simulate a process fork by mutating `spawn_pid` to a different PID.
        // `ensure_uploader_after_fork()` must detect the mismatch, abandon the old handle
        // safely without deadlocking, and spawn a fresh uploader thread for the current PID.
        let fake_parent_pid = current_pid().wrapping_add(1).max(1);
        handle.spawn_pid.store(fake_parent_pid, Ordering::Release);

        assert_eq!(handle.log_point(1, "loss", 0.5).unwrap(), 2);
        assert_eq!(handle.spawn_pid.load(Ordering::Acquire), current_pid());

        let stats = handle.finish(Duration::from_millis(50)).unwrap();
        assert_eq!(stats.latest_seq, 2);
    }
}
