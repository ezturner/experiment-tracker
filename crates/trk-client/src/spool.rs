//! Local append-only, BLAKE3-checksummed WAL spool (`meta.json`, `cursor.json`, `spool.wal`,
//! `batches.log`, `quarantine.wal`, `spool.lock`).

use crate::error::{ClientError, Result};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    fmt::Write as _,
    fs::{File, OpenOptions},
    io::{BufReader, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
};
use trk_core::SchemaOrPlacementSpec;

pub const META_FILE: &str = "meta.json";
pub const CURSOR_FILE: &str = "cursor.json";
pub const WAL_FILE: &str = "spool.wal";
pub const BATCHES_FILE: &str = "batches.log";
pub const QUARANTINE_FILE: &str = "quarantine.wal";
pub const LOCK_FILE: &str = "spool.lock";

pub const WAL_MAGIC: [u8; 4] = *b"TRKW";
pub const WAL_FRAME_HEADER_LEN: usize = 4 + 4 + 32;
pub const WAL_RECORD_VERSION: u8 = 1;
pub const WAL_RECORD_VERSION_V2: u8 = 2;
pub const WAL_RECORD_VERSION_V3: u8 = 3;
pub const MAX_WAL_FRAME_LEN: usize = 32 << 20;
const BATCH_PLAN_ENTRY_LEN: usize = 32;

const FLAG_HAS_STEP: u8 = 1 << 0;
const FLAG_HAS_TIME_MS: u8 = 1 << 1;

const SCHEMA_TAG_HISTOGRAM: u8 = 0;
const SCHEMA_TAG_ROUTING: u8 = 1;

static TMP_COUNTER: AtomicU64 = AtomicU64::new(0);

/// One fixed-width count sample (`Histogram` or MoE `Routing`, with optional physical-to-logical
/// `Placement`) stored durably in `spool.wal` and uploaded in binary `TRKB` batches.
#[derive(Clone, Debug, PartialEq)]
pub struct WalFixedCounts {
    pub metric: String,
    pub spec: SchemaOrPlacementSpec,
    pub placement: Option<Vec<u32>>,
    pub counts: Vec<u64>,
}

/// Deterministic cache key for a [`SchemaOrPlacementSpec`] persisted in `SpoolMeta::schema_ids`.
pub fn schema_cache_key(spec: &SchemaOrPlacementSpec) -> String {
    match spec {
        SchemaOrPlacementSpec::Histogram { edges } => {
            let mut s = String::from("H:");
            for (i, &e) in edges.iter().enumerate() {
                if i > 0 {
                    s.push(',');
                }
                let bits = if e == 0.0 { 0.0f64.to_bits() } else { e.to_bits() };
                let _ = write!(&mut s, "{bits:016x}");
            }
            s
        }
        SchemaOrPlacementSpec::Routing { experts } => format!("R:{experts}"),
        SchemaOrPlacementSpec::Placement { logical } => {
            let mut s = String::from("P:");
            for (i, &l) in logical.iter().enumerate() {
                if i > 0 {
                    s.push(',');
                }
                let _ = write!(&mut s, "{l}");
            }
            s
        }
    }
}

/// Clock axis for a scalar metric (step-indexed vs wall-time-only).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MetricClock {
    Step,
    WallTime,
}

/// Scheduled attempt-token transition at `from_seq` so records logged under an earlier attempt
/// are uploaded under the earlier attempt before switching to the new attempt token.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TokenTransition {
    pub from_seq: u64,
    pub token: String,
    #[serde(default)]
    pub started_at_ms: Option<i64>,
}

/// Persisted spool metadata (`meta.json`).
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SpoolMeta {
    pub version: u32,
    pub server: String,
    #[serde(default)]
    pub store_id: Option<String>,
    pub project: String,
    pub run_name: String,
    #[serde(default)]
    pub config: serde_json::Value,
    #[serde(default)]
    pub display_name: Option<String>,
    #[serde(default)]
    pub notes: Option<String>,
    #[serde(default)]
    pub group: Option<String>,
    #[serde(default)]
    pub tags: Vec<String>,
    pub writer_label: String,
    pub client_attempt_token: String,
    #[serde(default)]
    pub token_transitions: Vec<TokenTransition>,
    #[serde(default = "default_max_batch_points")]
    pub max_batch_points: usize,
    #[serde(default)]
    pub run_id: Option<i64>,
    #[serde(default)]
    pub attempt_id: Option<i32>,
    #[serde(default)]
    pub writer_id: Option<i32>,
    #[serde(default)]
    pub metric_ids: BTreeMap<String, i32>,
    #[serde(default)]
    pub metric_clocks: BTreeMap<String, MetricClock>,
    #[serde(default)]
    pub rejected_metrics: BTreeSet<String>,
    #[serde(default)]
    pub run_finished: bool,
    /// When `true`, `UploadEngine` transitions the run back to `running` via `PATCH` without
    /// creating a separate private attempt (used when reopening with the same explicit token).
    #[serde(default)]
    pub reopen_running: bool,
    // Reproducibility & lineage metadata captured at `RunHandle::open()` (sent on `POST /runs`).
    #[serde(default)]
    pub git_sha: Option<String>,
    #[serde(default)]
    pub git_dirty: bool,
    #[serde(default)]
    pub command: Option<String>,
    #[serde(default)]
    pub host_meta: serde_json::Value,
    #[serde(default)]
    pub fork_from: Option<trk_core::api::ForkSpec>,
    #[serde(default)]
    pub checkpoint_inputs: Vec<trk_core::CheckpointInput>,
    #[serde(default)]
    pub hw_writer_id: Option<i32>,
    #[serde(default)]
    pub schema_ids: BTreeMap<String, u32>,
}

fn default_max_batch_points() -> usize {
    crate::DEFAULT_MAX_BATCH_POINTS
}

impl SpoolMeta {
    pub fn clear_server_state(&mut self) {
        self.run_id = None;
        self.attempt_id = None;
        self.writer_id = None;
        self.hw_writer_id = None;
        self.schema_ids.clear();
        self.metric_ids.clear();
        self.rejected_metrics.clear();
        self.run_finished = false;
        self.reopen_running = false;
    }

    /// Returns the attempt token that applies to new records appended right now.
    pub fn active_attempt_token(&self) -> &str {
        self.token_transitions.last().map(|t| t.token.as_str()).unwrap_or(self.client_attempt_token.as_str())
    }

    /// Returns the full non-destructive `(from_seq, token)` history for this spool, synthesizing
    /// a `from_seq: 1` base entry if loaded from a legacy `meta.json` with empty `token_transitions`.
    pub fn attempt_history(&self) -> Vec<TokenTransition> {
        if self.token_transitions.is_empty() {
            return vec![TokenTransition {
                from_seq: 1,
                token: self.client_attempt_token.clone(),
                started_at_ms: None,
            }];
        }
        let mut out = Vec::with_capacity(self.token_transitions.len() + 1);
        if self.token_transitions[0].from_seq > 1 {
            out.push(TokenTransition { from_seq: 1, token: self.client_attempt_token.clone(), started_at_ms: None });
        }
        out.extend(self.token_transitions.iter().cloned());
        out
    }

    /// Appends a new `(from_seq, token, started_at_ms)` entry to the immutable attempt history
    /// (preserving all earlier sequence ranges so every store knows which attempt owned every record).
    pub fn record_attempt_token(&mut self, from_seq: u64, token: String, started_at_ms: i64) {
        if self.token_transitions.is_empty() {
            self.token_transitions.push(TokenTransition {
                from_seq: 1,
                token: self.client_attempt_token.clone(),
                started_at_ms: None,
            });
        }
        // Keep earlier empty attempts in the history (clamped to `from_seq`) so forked child
        // spools created during an attempt where the parent logged nothing still find their token
        // in the parent's ordered token list.
        for t in &mut self.token_transitions {
            t.from_seq = t.from_seq.min(from_seq);
        }
        if self.token_transitions.last().is_none_or(|last| last.token != token) {
            self.token_transitions.push(TokenTransition { from_seq, token, started_at_ms: Some(started_at_ms) });
        }
    }
}

/// Per-store saved progress stored inside `cursor.json` so switching `A -> B -> A` restores
/// store A's exact offset and IDs without replaying from offset 0.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoreProgress {
    pub acked_seq: u64,
    pub acked_offset: u64,
    #[serde(default)]
    pub acked_points: u64,
    #[serde(default)]
    pub quarantined_records: u64,
    #[serde(default)]
    pub dropped_points: u64,
    #[serde(default)]
    pub run_id: Option<i64>,
    #[serde(default)]
    pub attempt_id: Option<i32>,
    #[serde(default)]
    pub attempt_token: Option<String>,
    #[serde(default)]
    pub writer_id: Option<i32>,
    #[serde(default)]
    pub metric_ids: BTreeMap<String, i32>,
    #[serde(default)]
    pub schema_ids: BTreeMap<String, u32>,
    #[serde(default)]
    pub rejected_metrics: BTreeSet<String>,
    #[serde(default)]
    pub run_finished: bool,
}

/// Persisted acknowledgement cursor (`cursor.json`), updated atomically after server ACK.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SpoolCursor {
    pub acked_seq: u64,
    pub acked_offset: u64,
    #[serde(default)]
    pub acked_points: u64,
    #[serde(default)]
    pub store_id: Option<String>,
    #[serde(default)]
    pub quarantined_records: u64,
    #[serde(default)]
    pub dropped_points: u64,
    #[serde(default)]
    pub per_store: BTreeMap<String, StoreProgress>,
}

/// Extended non-scalar payloads stored in `TRKW` WAL v2 frames (backward-compatible with v1).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "data", rename_all = "snake_case")]
pub enum WalExtra {
    FixedCounts {
        metric: String,
        schema: trk_core::SchemaOrPlacementSpec,
        #[serde(default)]
        placement: Option<Vec<u32>>,
        step: i64,
        #[serde(default)]
        time_ms: Option<i64>,
        counts: Vec<u64>,
    },
    Trace(Box<trk_core::trace::TraceUpload>),
    Rollouts(Box<trk_core::rollout::RolloutUpload>),
    ConsoleLog(trk_core::console::ConsoleChunkUpload),
    HardwareScalars {
        time_ms: i64,
        points: Vec<(String, f64)>,
    },
    MetricDef(trk_core::MetricSpec),
}

/// One sequenced record in `spool.wal` (v1 scalar points or v2 extended payload).
#[derive(Clone, Debug, PartialEq)]
pub struct WalRecord {
    pub seq: u64,
    pub step: Option<i64>,
    pub time_ms: Option<i64>,
    pub points: Vec<(String, f64)>,
    pub fixed_counts: Vec<WalFixedCounts>,
    pub extra: Option<Box<WalExtra>>,
}

impl WalRecord {
    /// Total number of scalar points plus fixed-count samples in this record.
    pub fn sample_count(&self) -> usize {
        self.points.len() + self.fixed_counts.len()
    }
}

/// Details of mid-file corruption when an intact frame follows damaged bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WalCorruption {
    pub offset: u64,
    pub next_valid_offset: u64,
}

/// A batch of contiguous validated records read from `spool.wal`.
#[derive(Clone, Debug, Default)]
pub struct WalBatch {
    pub records: Vec<WalRecord>,
    pub start_offset: u64,
    pub next_offset: u64,
    pub total_points: usize,
    pub truncated_tail_bytes: u64,
    pub corruption: Option<WalCorruption>,
}

/// Result of scanning `spool.wal` from a starting offset.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct WalScan {
    pub last_seq: u64,
    pub valid_end_offset: u64,
    pub file_len: u64,
    pub records: u64,
    pub points: u64,
    pub corruption: Option<WalCorruption>,
    pub metric_clocks: BTreeMap<String, MetricClock>,
}

/// Persisted batch boundary written to `batches.log` before `POST /batches` so replays after a
/// lost ACK or missing `cursor.json` produce byte-identical `(attempt, writer, seq)` frames.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PlannedBatch {
    pub start_offset: u64,
    pub end_offset: u64,
    pub last_seq: u64,
}

pub fn meta_path(spool_dir: &Path) -> PathBuf {
    spool_dir.join(META_FILE)
}

pub fn cursor_path(spool_dir: &Path) -> PathBuf {
    spool_dir.join(CURSOR_FILE)
}

pub fn wal_path(spool_dir: &Path) -> PathBuf {
    spool_dir.join(WAL_FILE)
}

pub fn batches_path(spool_dir: &Path, key: Option<&str>) -> PathBuf {
    match key {
        Some(k) => spool_dir.join(format!("batches-{}.log", &blake3::hash(k.as_bytes()).to_hex()[..16])),
        None => spool_dir.join(BATCHES_FILE),
    }
}

pub fn quarantine_path(spool_dir: &Path) -> PathBuf {
    spool_dir.join(QUARANTINE_FILE)
}

pub fn lock_path(spool_dir: &Path) -> PathBuf {
    spool_dir.join(LOCK_FILE)
}

/// Exclusive advisory lock on `spool.lock` preventing concurrent writers or `trk sync` runs
/// against the same spool directory.
pub struct SpoolLock {
    file: File,
    #[cfg(unix)]
    owner_pid: u32,
    #[cfg(not(unix))]
    key: PathBuf,
}

#[cfg(not(unix))]
static IN_PROCESS_LOCKS: std::sync::LazyLock<std::sync::Mutex<std::collections::HashSet<PathBuf>>> =
    std::sync::LazyLock::new(Default::default);

impl SpoolLock {
    pub fn acquire(spool_dir: &Path) -> Result<Self> {
        std::fs::create_dir_all(spool_dir)?;
        let path = lock_path(spool_dir);
        let file = OpenOptions::new().create(true).append(true).open(&path)?;

        #[cfg(unix)]
        {
            match file.try_lock() {
                Ok(()) => {}
                Err(std::fs::TryLockError::WouldBlock) => {
                    return Err(ClientError::Locked(format!(
                        "spool directory {} is already open by another trk writer or sync process",
                        spool_dir.display()
                    )));
                }
                Err(std::fs::TryLockError::Error(err)) => return Err(err.into()),
            }
            Ok(Self { file, owner_pid: std::process::id() })
        }

        #[cfg(not(unix))]
        {
            let key = std::fs::canonicalize(spool_dir).unwrap_or_else(|_| spool_dir.to_path_buf());
            let mut set = IN_PROCESS_LOCKS.lock().unwrap_or_else(|e| e.into_inner());
            if !set.insert(key.clone()) {
                return Err(ClientError::Locked(format!(
                    "spool directory {} is already open by another trk writer or sync process",
                    spool_dir.display()
                )));
            }
            Ok(Self { file, key })
        }
    }
}

impl Drop for SpoolLock {
    fn drop(&mut self) {
        #[cfg(unix)]
        {
            // Explicitly unlock in the owning process so a forked child that inherited this open
            // file description (and never touched `RunHandle`) does not keep the spool locked
            // after the parent drops or finishes its handle.
            if std::process::id() == self.owner_pid {
                let _ = self.file.unlock();
            }
        }
        #[cfg(not(unix))]
        {
            let _ = &self.file;
            let mut set = IN_PROCESS_LOCKS.lock().unwrap_or_else(|e| e.into_inner());
            set.remove(&self.key);
        }
    }
}

#[cfg(unix)]
fn sync_parent_dir(parent: &Path) {
    if let Ok(dir) = File::open(parent) {
        let _ = dir.sync_all();
    }
}

#[cfg(not(unix))]
fn sync_parent_dir(_parent: &Path) {}

/// Writes JSON atomically via sibling temp file + `sync_all` + `rename` + directory sync.
pub fn write_json_atomic<T: Serialize>(path: &Path, value: &T) -> Result<()> {
    let parent =
        path.parent().ok_or_else(|| ClientError::Invalid(format!("path has no parent: {}", path.display())))?;
    std::fs::create_dir_all(parent)?;
    let file_name = path.file_name().and_then(|n| n.to_str()).unwrap_or("tmp");
    let nonce = TMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    let tmp = parent.join(format!(".{file_name}.tmp.{}.{nonce}", std::process::id()));
    let bytes = serde_json::to_vec_pretty(value)?;
    let write_res: std::io::Result<()> = (|| {
        let mut f = OpenOptions::new().create_new(true).write(true).open(&tmp)?;
        f.write_all(&bytes)?;
        f.sync_all()?;
        Ok(())
    })();
    if let Err(e) = write_res {
        let _ = std::fs::remove_file(&tmp);
        return Err(e.into());
    }
    if let Err(e) = std::fs::rename(&tmp, path) {
        let _ = std::fs::remove_file(&tmp);
        return Err(e.into());
    }
    sync_parent_dir(parent);
    Ok(())
}

pub fn load_meta(spool_dir: &Path) -> Result<SpoolMeta> {
    let bytes = std::fs::read(meta_path(spool_dir))?;
    Ok(serde_json::from_slice(&bytes)?)
}

pub fn save_meta(spool_dir: &Path, meta: &SpoolMeta) -> Result<()> {
    write_json_atomic(&meta_path(spool_dir), meta)
}

pub fn load_cursor(spool_dir: &Path) -> Result<SpoolCursor> {
    match std::fs::read(cursor_path(spool_dir)) {
        Ok(bytes) => Ok(serde_json::from_slice(&bytes)?),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(SpoolCursor::default()),
        Err(e) => Err(e.into()),
    }
}

/// Loads `cursor.json` and reconciles `acked_offset` if `spool.wal` is shorter than the persisted
/// offset (e.g. after power loss where the fsynced cursor outran the OS page cache for `spool.wal`).
/// Frames already acknowledged (`seq <= cursor.acked_seq`) are skipped rather than re-sent.
pub fn load_cursor_checked(spool_dir: &Path) -> Result<SpoolCursor> {
    let mut cursor = load_cursor(spool_dir)?;
    let wal = wal_path(spool_dir);
    let wal_len = match std::fs::metadata(&wal) {
        Ok(m) => m.len(),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => 0,
        Err(e) => return Err(e.into()),
    };
    if cursor.acked_offset > wal_len {
        tracing::warn!(
            acked_offset = cursor.acked_offset,
            acked_seq = cursor.acked_seq,
            wal_len,
            "spool.wal is shorter than cursor.acked_offset; reconciling offset past acknowledged seqs"
        );
        let reconciled = offset_after_acked_seq(&wal, cursor.acked_seq)?;
        cursor.acked_offset = reconciled;
        save_cursor(spool_dir, &cursor)?;
    }
    Ok(cursor)
}

fn offset_after_acked_seq(path: &Path, acked_seq: u64) -> Result<u64> {
    let file = match File::open(path) {
        Ok(f) => f,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(0),
        Err(e) => return Err(e.into()),
    };
    let file_len = file.metadata()?.len();
    let mut reader = BufReader::with_capacity(64 * 1024, file);
    let mut pos = 0u64;
    while let FrameRead::Ok(rec, next) = read_one_frame(&mut reader, pos, file_len)? {
        if rec.seq > acked_seq {
            break;
        }
        pos = next;
    }
    Ok(pos)
}

pub fn save_cursor(spool_dir: &Path, cursor: &SpoolCursor) -> Result<()> {
    write_json_atomic(&cursor_path(spool_dir), cursor)
}

/// Loads previously planned batch boundaries from `batches.log` (or a per-store plan file),
/// ignoring any truncated tail.
pub fn load_batch_plan(spool_dir: &Path, key: Option<&str>) -> Result<BTreeMap<u64, PlannedBatch>> {
    let bytes = match std::fs::read(batches_path(spool_dir, key)) {
        Ok(b) => b,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(BTreeMap::new()),
        Err(e) => return Err(e.into()),
    };
    let mut plan = BTreeMap::new();
    for chunk in bytes.as_chunks::<BATCH_PLAN_ENTRY_LEN>().0 {
        let digest = blake3::hash(&chunk[0..24]);
        if digest.as_bytes()[0..8] != chunk[24..32] {
            break;
        }
        let start_offset = u64::from_le_bytes(chunk[0..8].try_into().unwrap());
        let end_offset = u64::from_le_bytes(chunk[8..16].try_into().unwrap());
        let last_seq = u64::from_le_bytes(chunk[16..24].try_into().unwrap());
        if end_offset > start_offset {
            plan.insert(start_offset, PlannedBatch { start_offset, end_offset, last_seq });
        }
    }
    Ok(plan)
}

/// Appends one planned batch boundary to `batches.log` and syncs it to disk before transmitting
/// the HTTP frame so power loss after a lost ACK cannot drop the boundary or reuse seq numbers.
pub fn append_batch_plan(spool_dir: &Path, key: Option<&str>, entry: PlannedBatch) -> Result<()> {
    let mut buf = [0u8; BATCH_PLAN_ENTRY_LEN];
    buf[0..8].copy_from_slice(&entry.start_offset.to_le_bytes());
    buf[8..16].copy_from_slice(&entry.end_offset.to_le_bytes());
    buf[16..24].copy_from_slice(&entry.last_seq.to_le_bytes());
    let digest = blake3::hash(&buf[0..24]);
    buf[24..32].copy_from_slice(&digest.as_bytes()[0..8]);
    let mut f = OpenOptions::new().create(true).append(true).open(batches_path(spool_dir, key))?;
    f.write_all(&buf)?;
    f.sync_data()?;
    Ok(())
}

/// Syncs `spool.wal` to disk before an HTTP upload so a power loss after server commit cannot
/// discard transmitted records and cause sequence-number reuse on restart.
pub fn sync_wal_file(spool_dir: &Path) -> Result<()> {
    match OpenOptions::new().write(true).open(wal_path(spool_dir)) {
        Ok(f) => {
            f.sync_data()?;
            Ok(())
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e.into()),
    }
}

/// Lists all `fork-*` child spool directories inside `spool_dir` recursively (depth-first)
/// that contain `meta.json`.
pub fn list_fork_spools(spool_dir: &Path) -> Vec<PathBuf> {
    let mut dirs = Vec::new();
    collect_fork_spools(spool_dir, &mut dirs);
    dirs
}

fn collect_fork_spools(dir: &Path, out: &mut Vec<PathBuf>) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    let mut children = Vec::new();
    for entry in entries.flatten() {
        let path = entry.path();
        let is_fork = path.file_name().and_then(|n| n.to_str()).is_some_and(|n| n.starts_with("fork-"));
        if is_fork && path.is_dir() && meta_path(&path).is_file() {
            children.push(path);
        }
    }
    children.sort();
    for child in children {
        out.push(child.clone());
        collect_fork_spools(&child, out);
    }
}

/// Fast O(1) local check: returns `true` when `child_dir` is already completely drained against
/// `target_store_id` (no pending WAL bytes and matching `store_id`), so `finish()` and `trk sync`
/// can skip historical `fork-*` directories in 0 HTTP requests.
pub fn is_child_spool_already_drained(child_dir: &Path, target_store_id: Option<&str>) -> bool {
    let Some(target_sid) = target_store_id else {
        return false;
    };
    let Ok(cursor) = load_cursor(child_dir) else {
        return false;
    };
    let wal_len = match std::fs::metadata(wal_path(child_dir)) {
        Ok(m) => m.len(),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => 0,
        Err(_) => return false,
    };
    if cursor.store_id.as_deref() == Some(target_sid) && cursor.acked_offset == wal_len {
        return true;
    }
    if let Some(saved) = cursor.per_store.get(target_sid)
        && saved.acked_offset == wal_len
    {
        return true;
    }
    false
}

/// Copies the raw WAL bytes `[start_offset..end_offset)` of a permanently rejected record to
/// `quarantine.wal` so it can be inspected without blocking later valid records.
pub fn quarantine_wal_slice(spool_dir: &Path, start_offset: u64, end_offset: u64) -> Result<()> {
    if end_offset <= start_offset {
        return Ok(());
    }
    let len = (end_offset - start_offset) as usize;
    let mut src = File::open(wal_path(spool_dir))?;
    src.seek(SeekFrom::Start(start_offset))?;
    let mut buf = vec![0u8; len];
    src.read_exact(&mut buf)?;
    let mut dst = OpenOptions::new().create(true).append(true).open(quarantine_path(spool_dir))?;
    dst.write_all(&buf)?;
    dst.flush()?;
    Ok(())
}

/// Encodes a single `WalRecord` into a framed `[TRKW | len | blake3 | payload]` buffer.
pub fn encode_wal_frame(
    seq: u64,
    step: Option<i64>,
    time_ms: Option<i64>,
    metrics: &[(&str, f64)],
    out: &mut Vec<u8>,
) -> Result<()> {
    if metrics.len() > trk_core::frame::MAX_POINTS {
        return Err(ClientError::Invalid(format!(
            "record has {} points, exceeding max {}",
            metrics.len(),
            trk_core::frame::MAX_POINTS
        )));
    }
    out.clear();
    let approx_payload = 1 + 1 + 8 + 8 + 8 + 4 + metrics.iter().map(|(n, _)| 4 + n.len() + 8).sum::<usize>();
    if approx_payload > MAX_WAL_FRAME_LEN {
        return Err(ClientError::Invalid(format!(
            "encoded WAL record ({approx_payload} bytes) exceeds max frame size ({MAX_WAL_FRAME_LEN} bytes)"
        )));
    }
    out.reserve(WAL_FRAME_HEADER_LEN + approx_payload);

    // Reserve header space; filled once payload is encoded.
    out.resize(WAL_FRAME_HEADER_LEN, 0);

    let flags = if step.is_some() { FLAG_HAS_STEP } else { 0 } | if time_ms.is_some() { FLAG_HAS_TIME_MS } else { 0 };
    out.push(WAL_RECORD_VERSION);
    out.push(flags);
    out.extend_from_slice(&seq.to_le_bytes());
    out.extend_from_slice(&step.unwrap_or(trk_core::NULL).to_le_bytes());
    out.extend_from_slice(&time_ms.unwrap_or(trk_core::NULL).to_le_bytes());
    out.extend_from_slice(&(metrics.len() as u32).to_le_bytes());
    for &(name, value) in metrics {
        let nb = name.as_bytes();
        out.extend_from_slice(&(nb.len() as u32).to_le_bytes());
        out.extend_from_slice(nb);
        out.extend_from_slice(&value.to_le_bytes());
    }

    let payload = &out[WAL_FRAME_HEADER_LEN..];
    let payload_len =
        u32::try_from(payload.len()).map_err(|_| ClientError::Invalid("encoded WAL record exceeds u32::MAX".into()))?;
    let digest = blake3::hash(payload);

    out[0..4].copy_from_slice(&WAL_MAGIC);
    out[4..8].copy_from_slice(&payload_len.to_le_bytes());
    out[8..40].copy_from_slice(digest.as_bytes());
    Ok(())
}

/// Encodes a `TRKW` WAL v2 extended payload into `[TRKW | len | blake3 | payload]`.
pub fn encode_wal_extra_frame(seq: u64, extra: &WalExtra, out: &mut Vec<u8>) -> Result<()> {
    let json_bytes = serde_json::to_vec(extra)?;
    let payload_len_usize = 1 + 8 + 4 + json_bytes.len();
    if payload_len_usize > MAX_WAL_FRAME_LEN {
        return Err(ClientError::Invalid(format!(
            "encoded WAL v2 record ({payload_len_usize} bytes) exceeds max frame size ({MAX_WAL_FRAME_LEN} bytes)"
        )));
    }
    out.clear();
    out.reserve(WAL_FRAME_HEADER_LEN + payload_len_usize);
    out.resize(WAL_FRAME_HEADER_LEN, 0);
    out.push(WAL_RECORD_VERSION_V2);
    out.extend_from_slice(&seq.to_le_bytes());
    out.extend_from_slice(&(json_bytes.len() as u32).to_le_bytes());
    out.extend_from_slice(&json_bytes);

    let payload = &out[WAL_FRAME_HEADER_LEN..];
    let payload_len =
        u32::try_from(payload.len()).map_err(|_| ClientError::Invalid("encoded WAL record exceeds u32::MAX".into()))?;
    let digest = blake3::hash(payload);
    out[0..4].copy_from_slice(&WAL_MAGIC);
    out[4..8].copy_from_slice(&payload_len.to_le_bytes());
    out[8..40].copy_from_slice(digest.as_bytes());
    Ok(())
}

/// Encodes a `TRKW` WAL v3 binary frame carrying optional scalar metrics and batched
/// [`WalFixedCounts`] entries (e.g. all 48 MoE layers in one frame). Scalar-only records
/// emit `WAL_RECORD_VERSION` (v1) for byte-level backwards compatibility.
pub fn encode_wal_frame_v3(
    seq: u64,
    step: Option<i64>,
    time_ms: Option<i64>,
    metrics: &[(&str, f64)],
    fixed_counts: &[WalFixedCounts],
    out: &mut Vec<u8>,
) -> Result<()> {
    if fixed_counts.is_empty() {
        return encode_wal_frame(seq, step, time_ms, metrics, out);
    }
    let total_samples = metrics.len().saturating_add(fixed_counts.len());
    if total_samples > trk_core::frame::MAX_POINTS {
        return Err(ClientError::Invalid(format!(
            "record has {total_samples} samples, exceeding max {}",
            trk_core::frame::MAX_POINTS
        )));
    }
    let mut approx_payload: usize = 1 + 1 + 8 + 8 + 8 + 4 + 4;
    for &(name, _) in metrics {
        approx_payload = approx_payload.saturating_add(4 + name.len() + 8);
    }
    for fc in fixed_counts {
        approx_payload = approx_payload.saturating_add(4 + fc.metric.len() + 1);
        match &fc.spec {
            SchemaOrPlacementSpec::Histogram { edges } => {
                approx_payload = approx_payload.saturating_add(4 + edges.len().saturating_mul(8));
            }
            SchemaOrPlacementSpec::Routing { .. } => {
                approx_payload = approx_payload.saturating_add(4);
            }
            SchemaOrPlacementSpec::Placement { .. } => {
                return Err(ClientError::Invalid(
                    "fixed_counts spec must be Histogram or Routing (pass Placement via `placement`)".into(),
                ));
            }
        }
        let plac_len = fc.placement.as_ref().map_or(0, Vec::len);
        approx_payload = approx_payload.saturating_add(4 + plac_len.saturating_mul(4));
        approx_payload = approx_payload.saturating_add(4 + fc.counts.len().saturating_mul(8));
    }
    if approx_payload > MAX_WAL_FRAME_LEN {
        return Err(ClientError::Invalid(format!(
            "encoded WAL record ({approx_payload} bytes) exceeds max frame size ({MAX_WAL_FRAME_LEN} bytes)"
        )));
    }

    out.clear();
    out.reserve(WAL_FRAME_HEADER_LEN + approx_payload);
    out.resize(WAL_FRAME_HEADER_LEN, 0);

    let flags = if step.is_some() { FLAG_HAS_STEP } else { 0 } | if time_ms.is_some() { FLAG_HAS_TIME_MS } else { 0 };
    out.push(WAL_RECORD_VERSION_V3);
    out.push(flags);
    out.extend_from_slice(&seq.to_le_bytes());
    out.extend_from_slice(&step.unwrap_or(trk_core::NULL).to_le_bytes());
    out.extend_from_slice(&time_ms.unwrap_or(trk_core::NULL).to_le_bytes());
    out.extend_from_slice(&(metrics.len() as u32).to_le_bytes());
    for &(name, value) in metrics {
        let nb = name.as_bytes();
        out.extend_from_slice(&(nb.len() as u32).to_le_bytes());
        out.extend_from_slice(nb);
        out.extend_from_slice(&value.to_le_bytes());
    }
    out.extend_from_slice(&(fixed_counts.len() as u32).to_le_bytes());
    for fc in fixed_counts {
        let nb = fc.metric.as_bytes();
        out.extend_from_slice(&(nb.len() as u32).to_le_bytes());
        out.extend_from_slice(nb);
        match &fc.spec {
            SchemaOrPlacementSpec::Histogram { edges } => {
                out.push(SCHEMA_TAG_HISTOGRAM);
                out.extend_from_slice(&(edges.len() as u32).to_le_bytes());
                for &e in edges {
                    out.extend_from_slice(&e.to_le_bytes());
                }
            }
            SchemaOrPlacementSpec::Routing { experts } => {
                out.push(SCHEMA_TAG_ROUTING);
                out.extend_from_slice(&experts.to_le_bytes());
            }
            SchemaOrPlacementSpec::Placement { .. } => unreachable!(),
        }
        match &fc.placement {
            Some(logical) => {
                out.extend_from_slice(&(logical.len() as u32).to_le_bytes());
                for &l in logical {
                    out.extend_from_slice(&l.to_le_bytes());
                }
            }
            None => out.extend_from_slice(&0u32.to_le_bytes()),
        }
        out.extend_from_slice(&(fc.counts.len() as u32).to_le_bytes());
        for &c in &fc.counts {
            out.extend_from_slice(&c.to_le_bytes());
        }
    }

    let payload = &out[WAL_FRAME_HEADER_LEN..];
    let payload_len =
        u32::try_from(payload.len()).map_err(|_| ClientError::Invalid("encoded WAL record exceeds u32::MAX".into()))?;
    let digest = blake3::hash(payload);

    out[0..4].copy_from_slice(&WAL_MAGIC);
    out[4..8].copy_from_slice(&payload_len.to_le_bytes());
    out[8..40].copy_from_slice(digest.as_bytes());
    Ok(())
}

/// Decodes a verified v1, v2 (`WalExtra`), or v3 (binary `WalFixedCounts`) payload slice into a
/// [`WalRecord`]. Returns `None` on malformed bytes.
fn decode_wal_payload(payload: &[u8]) -> Option<WalRecord> {
    let version = *payload.first()?;
    if version == WAL_RECORD_VERSION_V2 {
        if payload.len() < 13 {
            return None;
        }
        let seq = u64::from_le_bytes(payload[1..9].try_into().ok()?);
        let json_len = u32::from_le_bytes(payload[9..13].try_into().ok()?) as usize;
        if 13 + json_len != payload.len() {
            return None;
        }
        let extra: WalExtra = serde_json::from_slice(&payload[13..]).ok()?;
        let (step, time_ms) = match &extra {
            WalExtra::FixedCounts { step, time_ms, .. } => (Some(*step), *time_ms),
            WalExtra::Trace(t) => (Some(t.step), None),
            WalExtra::Rollouts(r) => (Some(r.step), None),
            WalExtra::ConsoleLog(c) => (None, c.time_ms),
            WalExtra::HardwareScalars { time_ms, .. } => (None, Some(*time_ms)),
            WalExtra::MetricDef(_) => (None, None),
        };
        return Some(WalRecord {
            seq,
            step,
            time_ms,
            points: Vec::new(),
            fixed_counts: Vec::new(),
            extra: Some(Box::new(extra)),
        });
    }
    if payload.len() < 30 || (version != WAL_RECORD_VERSION && version != WAL_RECORD_VERSION_V3) {
        return None;
    }
    let flags = payload[1];
    if flags & !(FLAG_HAS_STEP | FLAG_HAS_TIME_MS) != 0 {
        return None;
    }
    let seq = u64::from_le_bytes(payload[2..10].try_into().ok()?);
    let raw_step = i64::from_le_bytes(payload[10..18].try_into().ok()?);
    let raw_time = i64::from_le_bytes(payload[18..26].try_into().ok()?);
    let n_points = u32::from_le_bytes(payload[26..30].try_into().ok()?) as usize;

    let step = (flags & FLAG_HAS_STEP != 0).then_some(raw_step);
    let time_ms = (flags & FLAG_HAS_TIME_MS != 0).then_some(raw_time);

    // Each point needs at least 4 bytes name_len + 8 bytes f64.
    let mut pos = 30;
    if n_points.checked_mul(12).is_none_or(|min| pos + min > payload.len()) {
        return None;
    }
    let mut points = Vec::with_capacity(n_points);
    for _ in 0..n_points {
        let name_len = u32::from_le_bytes(payload.get(pos..pos + 4)?.try_into().ok()?) as usize;
        pos += 4;
        let name_bytes = payload.get(pos..pos + name_len)?;
        let name = std::str::from_utf8(name_bytes).ok()?.to_owned();
        pos += name_len;
        let val_bytes = payload.get(pos..pos + 8)?;
        let value = f64::from_le_bytes(val_bytes.try_into().ok()?);
        pos += 8;
        points.push((name, value));
    }

    let mut fixed_counts = Vec::new();
    if version == WAL_RECORD_VERSION_V3 {
        let n_counts = u32::from_le_bytes(payload.get(pos..pos + 4)?.try_into().ok()?) as usize;
        pos += 4;
        // Each fixed_counts entry has at least 4(name_len)+1(tag)+4(spec)+4(plac_len)+4(counts_len) = 17 bytes.
        if n_counts.checked_mul(17).is_none_or(|min| pos + min > payload.len()) {
            return None;
        }
        fixed_counts.reserve(n_counts);
        for _ in 0..n_counts {
            let metric_len = u32::from_le_bytes(payload.get(pos..pos + 4)?.try_into().ok()?) as usize;
            pos += 4;
            let metric_bytes = payload.get(pos..pos + metric_len)?;
            let metric = std::str::from_utf8(metric_bytes).ok()?.to_owned();
            pos += metric_len;

            let schema_tag = *payload.get(pos)?;
            pos += 1;
            let (spec, expected_width) = match schema_tag {
                SCHEMA_TAG_HISTOGRAM => {
                    let n_edges = u32::from_le_bytes(payload.get(pos..pos + 4)?.try_into().ok()?) as usize;
                    pos += 4;
                    if n_edges < 2 || n_edges.checked_mul(8).is_none_or(|bytes| pos + bytes > payload.len()) {
                        return None;
                    }
                    let mut edges = Vec::with_capacity(n_edges);
                    for _ in 0..n_edges {
                        let e = f64::from_le_bytes(payload.get(pos..pos + 8)?.try_into().ok()?);
                        pos += 8;
                        edges.push(e);
                    }
                    let spec = SchemaOrPlacementSpec::Histogram { edges };
                    spec.check().ok()?;
                    let width = n_edges - 1;
                    (spec, width)
                }
                SCHEMA_TAG_ROUTING => {
                    let experts = u32::from_le_bytes(payload.get(pos..pos + 4)?.try_into().ok()?);
                    pos += 4;
                    let spec = SchemaOrPlacementSpec::Routing { experts };
                    spec.check().ok()?;
                    (spec, experts as usize)
                }
                _ => return None,
            };

            let plac_len = u32::from_le_bytes(payload.get(pos..pos + 4)?.try_into().ok()?) as usize;
            pos += 4;
            let placement = if plac_len == 0 {
                None
            } else {
                if plac_len != expected_width || plac_len.checked_mul(4).is_none_or(|bytes| pos + bytes > payload.len())
                {
                    return None;
                }
                let mut logical = Vec::with_capacity(plac_len);
                for _ in 0..plac_len {
                    let l = u32::from_le_bytes(payload.get(pos..pos + 4)?.try_into().ok()?);
                    pos += 4;
                    logical.push(l);
                }
                SchemaOrPlacementSpec::Placement { logical: logical.clone() }.check().ok()?;
                Some(logical)
            };

            let counts_len = u32::from_le_bytes(payload.get(pos..pos + 4)?.try_into().ok()?) as usize;
            pos += 4;
            if counts_len != expected_width || counts_len.checked_mul(8).is_none_or(|bytes| pos + bytes > payload.len())
            {
                return None;
            }
            let mut counts = Vec::with_capacity(counts_len);
            for _ in 0..counts_len {
                let c = u64::from_le_bytes(payload.get(pos..pos + 8)?.try_into().ok()?);
                pos += 8;
                counts.push(c);
            }
            fixed_counts.push(WalFixedCounts { metric, spec, placement, counts });
        }
    }

    if pos != payload.len() {
        return None;
    }
    Some(WalRecord { seq, step, time_ms, points, fixed_counts, extra: None })
}

enum FrameRead {
    Ok(WalRecord, u64),
    Eof,
    Bad,
}

fn read_one_frame<R: Read>(reader: &mut R, pos: u64, file_len: u64) -> Result<FrameRead> {
    if pos >= file_len {
        return Ok(FrameRead::Eof);
    }
    let remaining = file_len - pos;
    if remaining < WAL_FRAME_HEADER_LEN as u64 {
        return Ok(FrameRead::Bad);
    }
    let mut header = [0u8; WAL_FRAME_HEADER_LEN];
    reader.read_exact(&mut header)?;
    if header[0..4] != WAL_MAGIC {
        return Ok(FrameRead::Bad);
    }
    let payload_len = u32::from_le_bytes(header[4..8].try_into().unwrap()) as usize;
    if payload_len > MAX_WAL_FRAME_LEN || (payload_len as u64) > remaining - WAL_FRAME_HEADER_LEN as u64 {
        return Ok(FrameRead::Bad);
    }
    let mut payload = vec![0u8; payload_len];
    reader.read_exact(&mut payload)?;
    let expected = &header[8..40];
    let actual = blake3::hash(&payload);
    if actual.as_bytes() != expected {
        return Ok(FrameRead::Bad);
    }
    let Some(record) = decode_wal_payload(&payload) else {
        return Ok(FrameRead::Bad);
    };
    let next_pos = pos + WAL_FRAME_HEADER_LEN as u64 + payload_len as u64;
    Ok(FrameRead::Ok(record, next_pos))
}

/// Checks whether any intact BLAKE3-verified frame follows a damaged byte offset `bad_pos`.
/// If so, the WAL has mid-file corruption (not a torn trailing write) and must never be truncated.
fn find_next_valid_frame(path: &Path, bad_pos: u64, file_len: u64) -> Result<Option<u64>> {
    if bad_pos + 1 + WAL_FRAME_HEADER_LEN as u64 > file_len {
        return Ok(None);
    }
    let mut file = File::open(path)?;
    const CHUNK: usize = 256 * 1024;
    let mut scan_pos = bad_pos + 1;
    let mut buf = vec![0u8; CHUNK + 3];
    let mut carry = 0usize;

    while scan_pos < file_len {
        file.seek(SeekFrom::Start(scan_pos))?;
        let to_read = ((file_len - scan_pos) as usize).min(CHUNK);
        file.read_exact(&mut buf[carry..carry + to_read])?;
        let window_start = scan_pos - carry as u64;
        let slice_len = carry + to_read;
        let slice = &buf[..slice_len];

        let mut i = 0usize;
        while i + 4 <= slice.len() {
            if slice[i..i + 4] == WAL_MAGIC {
                let cand = window_start + i as u64;
                if cand > bad_pos {
                    let mut probe = File::open(path)?;
                    probe.seek(SeekFrom::Start(cand))?;
                    let mut br = BufReader::with_capacity(4096, probe);
                    if let FrameRead::Ok(_, _) = read_one_frame(&mut br, cand, file_len)? {
                        return Ok(Some(cand));
                    }
                }
                i += 4;
            } else {
                i += 1;
            }
        }

        scan_pos += to_read as u64;
        let keep = slice_len.min(3);
        buf.copy_within(slice_len - keep..slice_len, 0);
        carry = keep;
    }
    Ok(None)
}

/// Scans `spool.wal` from `start_offset` to find the last valid sequence number, end offset,
/// point count, and whether any damaged bytes are followed by intact frames (mid-file corruption).
pub fn scan_wal(path: &Path, start_offset: u64) -> Result<WalScan> {
    let file = match File::open(path) {
        Ok(f) => f,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(WalScan::default()),
        Err(e) => return Err(e.into()),
    };
    let file_len = file.metadata()?.len();
    let mut pos = if start_offset <= file_len { start_offset } else { 0 };
    let mut reader = BufReader::with_capacity(64 * 1024, file);
    reader.seek(SeekFrom::Start(pos))?;

    let mut last_seq = 0;
    let mut records = 0;
    let mut points = 0;
    let mut corruption = None;
    let mut metric_clocks = BTreeMap::new();

    loop {
        match read_one_frame(&mut reader, pos, file_len)? {
            FrameRead::Ok(rec, next) => {
                last_seq = last_seq.max(rec.seq);
                records += 1;
                points += rec.sample_count() as u64;
                let clock =
                    if rec.step.is_none() && rec.time_ms.is_some() { MetricClock::WallTime } else { MetricClock::Step };
                for (name, _) in rec.points {
                    metric_clocks.entry(name).or_insert(clock);
                }
                for fc in rec.fixed_counts {
                    metric_clocks.entry(fc.metric).or_insert(MetricClock::Step);
                }
                pos = next;
            }
            FrameRead::Eof => break,
            FrameRead::Bad => {
                if let Some(next_valid) = find_next_valid_frame(path, pos, file_len)? {
                    corruption = Some(WalCorruption { offset: pos, next_valid_offset: next_valid });
                }
                break;
            }
        }
    }
    Ok(WalScan { last_seq, valid_end_offset: pos, file_len, records, points, corruption, metric_clocks })
}

/// Scans `spool.wal` from offset 0 to recover previously logged metric clocks when reopening a
/// spool whose `meta.json` predates `metric_clocks`.
pub fn scan_metric_clocks(path: &Path) -> Result<BTreeMap<String, MetricClock>> {
    let file = match File::open(path) {
        Ok(f) => f,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(BTreeMap::new()),
        Err(e) => return Err(e.into()),
    };
    let file_len = file.metadata()?.len();
    let mut reader = BufReader::with_capacity(64 * 1024, file);
    let mut pos = 0u64;
    let mut clocks = BTreeMap::new();
    while let FrameRead::Ok(rec, next) = read_one_frame(&mut reader, pos, file_len)? {
        let clock = if rec.step.is_none() && rec.time_ms.is_some() { MetricClock::WallTime } else { MetricClock::Step };
        for (name, _) in rec.points {
            clocks.entry(name).or_insert(clock);
        }
        for fc in rec.fixed_counts {
            clocks.entry(fc.metric).or_insert(MetricClock::Step);
        }
        pos = next;
    }
    Ok(clocks)
}

/// Reads an exact previously planned byte range `[start_offset..end_offset)` from `spool.wal`.
pub fn read_wal_exact_range(path: &Path, start_offset: u64, end_offset: u64) -> Result<Option<WalBatch>> {
    if end_offset <= start_offset {
        return Ok(None);
    }
    let file = match File::open(path) {
        Ok(f) => f,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    let file_len = file.metadata()?.len();
    if end_offset > file_len {
        return Ok(None);
    }
    let mut reader = BufReader::with_capacity(64 * 1024, file);
    reader.seek(SeekFrom::Start(start_offset))?;

    let mut pos = start_offset;
    let mut records = Vec::new();
    let mut total_points = 0usize;
    while pos < end_offset {
        match read_one_frame(&mut reader, pos, end_offset)? {
            FrameRead::Ok(rec, next) => {
                total_points += rec.sample_count();
                records.push(rec);
                pos = next;
            }
            FrameRead::Eof | FrameRead::Bad => return Ok(None),
        }
    }
    if pos != end_offset || records.is_empty() {
        return Ok(None);
    }
    Ok(Some(WalBatch {
        records,
        start_offset,
        next_offset: end_offset,
        total_points,
        truncated_tail_bytes: 0,
        corruption: None,
    }))
}

/// Reads up to `max_points` (and `max_approx_bytes` / `max_records` / `max_seq`) of validated
/// records starting at `start_offset`. Tolerates a true torn trailing frame cleanly; reports
/// mid-file corruption via `WalBatch::corruption` whenever valid frames follow damaged bytes.
pub fn read_wal_batch(
    path: &Path,
    start_offset: u64,
    max_points: usize,
    max_approx_bytes: usize,
    max_records: Option<usize>,
    max_seq: Option<u64>,
) -> Result<WalBatch> {
    let file = match File::open(path) {
        Ok(f) => f,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            return Ok(WalBatch { start_offset, next_offset: start_offset, ..WalBatch::default() });
        }
        Err(e) => return Err(e.into()),
    };
    let file_len = file.metadata()?.len();
    if start_offset >= file_len {
        return Ok(WalBatch { start_offset, next_offset: start_offset, ..WalBatch::default() });
    }
    let mut pos = start_offset;
    let mut reader = BufReader::with_capacity(64 * 1024, file);
    reader.seek(SeekFrom::Start(pos))?;

    let mut records = Vec::new();
    let mut total_points = 0usize;
    let mut approx_bytes = 0usize;
    let mut truncated_tail_bytes = 0u64;
    let mut corruption = None;

    loop {
        match read_one_frame(&mut reader, pos, file_len)? {
            FrameRead::Ok(rec, next) => {
                if max_seq.is_some_and(|cap| rec.seq > cap) {
                    break;
                }
                let rec_points = rec.sample_count();
                let rec_bytes = (next - pos) as usize;
                let is_extra = rec.extra.is_some();
                // Keep v2 extended records isolated (1 per batch) so scalar TRKB batches stay pure.
                if !records.is_empty()
                    && (is_extra
                        || total_points + rec_points > max_points
                        || approx_bytes + rec_bytes > max_approx_bytes
                        || max_records.is_some_and(|cap| records.len() >= cap))
                {
                    break;
                }
                total_points += rec_points;
                approx_bytes += rec_bytes;
                records.push(rec);
                pos = next;
                if is_extra
                    || total_points >= max_points
                    || approx_bytes >= max_approx_bytes
                    || max_records.is_some_and(|cap| records.len() >= cap)
                    || max_seq.is_some_and(|cap| records.last().is_some_and(|r| r.seq >= cap))
                {
                    break;
                }
            }
            FrameRead::Eof => break,
            FrameRead::Bad => {
                if let Some(next_valid) = find_next_valid_frame(path, pos, file_len)? {
                    corruption = Some(WalCorruption { offset: pos, next_valid_offset: next_valid });
                } else {
                    truncated_tail_bytes = file_len - pos;
                }
                break;
            }
        }
    }

    Ok(WalBatch { records, start_offset, next_offset: pos, total_points, truncated_tail_bytes, corruption })
}

/// Append-only WAL writer owned exclusively by [`crate::RunHandle`] callers (never locked by the
/// background uploader thread, ensuring fork safety).
pub struct SpoolWriter {
    file: File,
    /// Highest sequence number actually present in `spool.wal` (or already acked).
    wal_last_seq: u64,
    /// Minimum sequence floor for newly appended records (includes `batches.log` `max_planned_seq`
    /// so power loss after a lost ACK never reuses a sequence number).
    next_seq_floor: u64,
    wal_len: u64,
    logged_points: u64,
    metric_clocks: BTreeMap<String, MetricClock>,
    buf: Vec<u8>,
}

impl SpoolWriter {
    /// Opens or creates `spool.wal`, truncating a true torn trailing frame left by a previous
    /// crash while refusing to truncate mid-file corruption when intact frames follow.
    pub fn open(
        spool_dir: &Path,
        cursor: &SpoolCursor,
        mut initial_clocks: BTreeMap<String, MetricClock>,
    ) -> Result<Self> {
        std::fs::create_dir_all(spool_dir)?;
        let path = wal_path(spool_dir);
        let mut file = OpenOptions::new().create(true).read(true).write(true).truncate(false).open(&path)?;
        let file_len = file.metadata()?.len();
        let scan_start = if cursor.acked_offset <= file_len { cursor.acked_offset } else { 0 };
        let scan = scan_wal(&path, scan_start)?;
        if let Some(c) = scan.corruption {
            return Err(ClientError::Corrupt(format!(
                "corrupt WAL frame at byte offset {} in {} (intact frame follows at byte {}); refusing to truncate",
                c.offset,
                path.display(),
                c.next_valid_offset,
            )));
        }
        if scan.valid_end_offset < scan.file_len {
            let dropped = scan.file_len - scan.valid_end_offset;
            tracing::warn!(
                path = %path.display(),
                dropped_bytes = dropped,
                valid_end = scan.valid_end_offset,
                "truncating torn trailing WAL frame"
            );
            file.set_len(scan.valid_end_offset)?;
            file.sync_data()?;
        }
        let wal_len = file.seek(SeekFrom::End(0))?;
        let max_planned_seq = load_batch_plan(spool_dir, None)?.values().map(|p| p.last_seq).max().unwrap_or(0);
        let wal_last_seq = scan.last_seq.max(cursor.acked_seq);
        let next_seq_floor = wal_last_seq.max(max_planned_seq);
        let logged_points = cursor.acked_points.saturating_add(scan.points);
        if initial_clocks.is_empty() && scan_start > 0 {
            initial_clocks = scan_metric_clocks(&path)?;
        }
        for (name, clock) in scan.metric_clocks {
            initial_clocks.entry(name).or_insert(clock);
        }
        Ok(Self {
            file,
            wal_last_seq,
            next_seq_floor,
            wal_len,
            logged_points,
            metric_clocks: initial_clocks,
            buf: Vec::with_capacity(4096),
        })
    }

    /// Appends a single sequenced, BLAKE3-checksummed frame to `spool.wal` and flushes it to the OS.
    /// Enforces per-metric clock consistency (step vs wall-time) and rolls back cleanly on write error.
    pub fn append(&mut self, step: Option<i64>, time_ms: Option<i64>, metrics: &[(&str, f64)]) -> Result<u64> {
        let clock = if step.is_none() && time_ms.is_some() { MetricClock::WallTime } else { MetricClock::Step };
        for &(name, _) in metrics {
            if let Some(&prev) = self.metric_clocks.get(name)
                && prev != clock
            {
                let (was, now) = match (prev, clock) {
                    (MetricClock::Step, MetricClock::WallTime) => ("step-indexed", "wall-time"),
                    _ => ("wall-time", "step-indexed"),
                };
                return Err(ClientError::Invalid(format!(
                    "metric '{name}' was already logged as {was} and cannot also be logged as {now}"
                )));
            }
        }
        let seq = self
            .next_seq_floor
            .checked_add(1)
            .ok_or_else(|| ClientError::Invalid("sequence number overflow".into()))?;
        encode_wal_frame(seq, step, time_ms, metrics, &mut self.buf)?;
        if let Err(e) = self.file.write_all(&self.buf).and_then(|()| self.file.flush()) {
            let _ = self.file.set_len(self.wal_len);
            let _ = self.file.seek(SeekFrom::Start(self.wal_len));
            return Err(e.into());
        }
        for &(name, _) in metrics {
            self.metric_clocks.entry(name.to_owned()).or_insert(clock);
        }
        self.wal_last_seq = seq;
        self.next_seq_floor = seq;
        self.wal_len += self.buf.len() as u64;
        self.logged_points = self.logged_points.saturating_add(metrics.len() as u64);
        Ok(seq)
    }

    /// Appends a sequenced `TRKW` WAL v2 extended record (`FixedCounts`, `Trace`, `Rollouts`,
    /// `ConsoleLog`, `HardwareScalars`, `MetricDef`) with rollback-on-error safety.
    pub fn append_extra(&mut self, extra: &WalExtra) -> Result<u64> {
        let seq = self
            .next_seq_floor
            .checked_add(1)
            .ok_or_else(|| ClientError::Invalid("sequence number overflow".into()))?;
        encode_wal_extra_frame(seq, extra, &mut self.buf)?;
        if let Err(e) = self.file.write_all(&self.buf).and_then(|()| self.file.flush()) {
            let _ = self.file.set_len(self.wal_len);
            let _ = self.file.seek(SeekFrom::Start(self.wal_len));
            return Err(e.into());
        }
        self.wal_last_seq = seq;
        self.next_seq_floor = seq;
        self.wal_len += self.buf.len() as u64;
        Ok(seq)
    }

    /// Appends a sequenced, BLAKE3-checksummed v3 binary frame containing one or more
    /// [`WalFixedCounts`] entries (`Histogram` or MoE `Routing`, with optional `Placement`) to `spool.wal`.
    pub fn append_fixed_counts(&mut self, step: i64, time_ms: Option<i64>, entries: &[WalFixedCounts]) -> Result<u64> {
        for fc in entries {
            if let Some(&prev) = self.metric_clocks.get(fc.metric.as_str())
                && prev != MetricClock::Step
            {
                return Err(ClientError::Invalid(format!(
                    "metric '{}' was already logged as wall-time and cannot also be logged as step-indexed fixed_counts",
                    fc.metric
                )));
            }
        }
        let seq = self
            .next_seq_floor
            .checked_add(1)
            .ok_or_else(|| ClientError::Invalid("sequence number overflow".into()))?;
        encode_wal_frame_v3(seq, Some(step), time_ms, &[], entries, &mut self.buf)?;
        if let Err(e) = self.file.write_all(&self.buf).and_then(|()| self.file.flush()) {
            let _ = self.file.set_len(self.wal_len);
            let _ = self.file.seek(SeekFrom::Start(self.wal_len));
            return Err(e.into());
        }
        for fc in entries {
            self.metric_clocks.entry(fc.metric.clone()).or_insert(MetricClock::Step);
        }
        self.wal_last_seq = seq;
        self.next_seq_floor = seq;
        self.wal_len += self.buf.len() as u64;
        self.logged_points = self.logged_points.saturating_add(entries.len() as u64);
        Ok(seq)
    }

    pub fn last_seq(&self) -> u64 {
        self.wal_last_seq
    }

    /// The sequence number that will be assigned to the next newly appended record.
    pub fn next_seq(&self) -> u64 {
        self.next_seq_floor.saturating_add(1)
    }

    pub fn wal_len(&self) -> u64 {
        self.wal_len
    }

    pub fn logged_points(&self) -> u64 {
        self.logged_points
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wal_round_trips_special_floats_and_tolerates_torn_tail() {
        let dir = tempfile::tempdir().unwrap();
        let mut w = SpoolWriter::open(dir.path(), &SpoolCursor::default(), BTreeMap::new()).unwrap();
        let s1 = w.append(Some(0), Some(1_700_000_000_000), &[("loss", 2.5), ("nan_m", f64::NAN)]).unwrap();
        let s2 = w
            .append(Some(1), Some(1_700_000_000_010), &[("inf_m", f64::INFINITY), ("ninf", f64::NEG_INFINITY)])
            .unwrap();
        let s3 = w.append(None, Some(1_700_000_000_020), &[("gpu/temp", 64.25)]).unwrap();
        assert_eq!((s1, s2, s3), (1, 2, 3));
        let valid_end = w.wal_len();
        drop(w);

        // Append torn trailing bytes (simulating kill -9 mid-write).
        let wal = wal_path(dir.path());
        let mut raw = OpenOptions::new().append(true).open(&wal).unwrap();
        raw.write_all(b"TRKW\x99\x00\x00\x00partial_corrupt_tail").unwrap();
        drop(raw);

        let batch = read_wal_batch(&wal, 0, 1000, 1 << 20, None, None).unwrap();
        assert_eq!(batch.records.len(), 3);
        assert_eq!(batch.next_offset, valid_end);
        assert!(batch.truncated_tail_bytes > 0);
        assert!(batch.corruption.is_none());
        assert_eq!(batch.records[0].step, Some(0));
        assert!(batch.records[0].points[1].1.is_nan());
        assert_eq!(batch.records[1].points[0].1, f64::INFINITY);
        assert_eq!(batch.records[1].points[1].1, f64::NEG_INFINITY);
        assert_eq!(batch.records[2].step, None);

        // Reopening SpoolWriter truncates the torn tail cleanly and continues seq numbering.
        let mut w2 = SpoolWriter::open(dir.path(), &SpoolCursor::default(), BTreeMap::new()).unwrap();
        assert_eq!(w2.wal_len(), valid_end);
        assert_eq!(w2.last_seq(), 3);
        let s4 = w2.append(Some(2), Some(1_700_000_000_030), &[("loss", 1.25)]).unwrap();
        assert_eq!(s4, 4);

        let all = read_wal_batch(&wal, 0, 1000, 1 << 20, None, None).unwrap();
        assert_eq!(all.records.len(), 4);
        assert_eq!(all.truncated_tail_bytes, 0);
        assert_eq!(all.records[3].seq, 4);
    }

    #[test]
    fn wal_detects_bitflip_checksum_mismatch_and_mid_file_corruption() {
        let dir = tempfile::tempdir().unwrap();
        let mut w = SpoolWriter::open(dir.path(), &SpoolCursor::default(), BTreeMap::new()).unwrap();
        w.append(Some(0), None, &[("loss", 1.0)]).unwrap();
        let first_end = w.wal_len();
        w.append(Some(1), None, &[("loss", 2.0)]).unwrap();
        let second_end = w.wal_len();
        w.append(Some(2), None, &[("loss", 3.0)]).unwrap();
        drop(w);

        let wal = wal_path(dir.path());
        let orig = std::fs::read(&wal).unwrap();

        // Bitflip in the middle frame (frame 2 of 3) must be reported as corruption, not torn tail,
        // and SpoolWriter::open must refuse to truncate intact frame 3.
        let mut mid = orig.clone();
        mid[(second_end - 1) as usize] ^= 0x42;
        std::fs::write(&wal, &mid).unwrap();

        let batch = read_wal_batch(&wal, 0, 100, 1 << 20, None, None).unwrap();
        assert_eq!(batch.records.len(), 1);
        assert_eq!(batch.next_offset, first_end);
        assert_eq!(batch.truncated_tail_bytes, 0);
        assert_eq!(batch.corruption, Some(WalCorruption { offset: first_end, next_valid_offset: second_end }));
        assert!(matches!(
            SpoolWriter::open(dir.path(), &SpoolCursor::default(), BTreeMap::new()),
            Err(ClientError::Corrupt(_))
        ));
        assert_eq!(std::fs::metadata(&wal).unwrap().len(), orig.len() as u64, "WAL must not be truncated");

        // Bitflip in the final frame (no valid frame follows) is treated as damaged tail.
        let mut tail = orig.clone();
        let last = tail.len() - 1;
        tail[last] ^= 0x42;
        std::fs::write(&wal, &tail).unwrap();

        let tail_batch = read_wal_batch(&wal, 0, 100, 1 << 20, None, None).unwrap();
        assert_eq!(tail_batch.records.len(), 2);
        assert_eq!(tail_batch.next_offset, second_end);
        assert!(tail_batch.corruption.is_none());
        assert_eq!(tail_batch.truncated_tail_bytes, (tail.len() as u64) - second_end);
    }

    #[test]
    fn wal_v2_coexists_with_v1_and_isolates_extended_records() {
        let dir = tempfile::tempdir().unwrap();
        let mut w = SpoolWriter::open(dir.path(), &SpoolCursor::default(), BTreeMap::new()).unwrap();
        let s1 = w.append(Some(0), Some(1000), &[("loss", 2.0)]).unwrap();
        let s2 = w
            .append_extra(&WalExtra::ConsoleLog(trk_core::console::ConsoleChunkUpload {
                chunk_seq: 0,
                lines: vec!["hello".into()],
                ..Default::default()
            }))
            .unwrap();
        let s3 = w.append(Some(1), Some(2000), &[("loss", 1.5)]).unwrap();
        assert_eq!((s1, s2, s3), (1, 2, 3));
        drop(w);

        let wal = wal_path(dir.path());
        let b1 = read_wal_batch(&wal, 0, 100, 1 << 20, None, None).unwrap();
        assert_eq!(b1.records.len(), 1);
        assert!(b1.records[0].extra.is_none());
        let b2 = read_wal_batch(&wal, b1.next_offset, 100, 1 << 20, None, None).unwrap();
        assert_eq!(b2.records.len(), 1);
        assert!(matches!(b2.records[0].extra.as_deref(), Some(WalExtra::ConsoleLog(_))));
        let b3 = read_wal_batch(&wal, b2.next_offset, 100, 1 << 20, None, None).unwrap();
        assert_eq!(b3.records.len(), 1);
        assert_eq!(b3.records[0].seq, 3);
    }

    #[test]
    fn wal_v3_round_trips_histogram_and_routing_with_placement_and_torn_tail() {
        let dir = tempfile::tempdir().unwrap();
        let mut w = SpoolWriter::open(dir.path(), &SpoolCursor::default(), BTreeMap::new()).unwrap();
        let s1 = w.append(Some(0), Some(1_700_000_000_000), &[("train/loss", 2.5)]).unwrap();
        let s2 = w
            .append_fixed_counts(
                0,
                Some(1_700_000_000_001),
                &[
                    WalFixedCounts {
                        metric: "grad_hist".into(),
                        spec: SchemaOrPlacementSpec::Histogram { edges: vec![0.0, 0.5, 1.0] },
                        placement: None,
                        counts: vec![12, 34],
                    },
                    WalFixedCounts {
                        metric: "moe/layer_0/expert_counts".into(),
                        spec: SchemaOrPlacementSpec::Routing { experts: 4 },
                        placement: Some(vec![2, 0, 3, 1]),
                        counts: vec![100, 200, 5_000_000_000, 400],
                    },
                ],
            )
            .unwrap();
        assert_eq!((s1, s2), (1, 2));
        let valid_end = w.wal_len();
        assert_eq!(w.logged_points(), 3);
        drop(w);

        // Append torn trailing bytes to simulate SIGKILL mid-write.
        let wal = wal_path(dir.path());
        let mut raw = OpenOptions::new().append(true).open(&wal).unwrap();
        raw.write_all(b"TRKW\x40\x00\x00\x00partial").unwrap();
        drop(raw);

        let batch = read_wal_batch(&wal, 0, 1000, 1 << 20, None, None).unwrap();
        assert_eq!(batch.records.len(), 2);
        assert_eq!(batch.total_points, 3);
        assert_eq!(batch.next_offset, valid_end);
        assert!(batch.truncated_tail_bytes > 0);
        assert!(batch.records[0].fixed_counts.is_empty());
        assert_eq!(batch.records[1].fixed_counts.len(), 2);
        assert_eq!(batch.records[1].fixed_counts[0].metric, "grad_hist");
        assert_eq!(batch.records[1].fixed_counts[0].counts, vec![12, 34]);
        assert_eq!(batch.records[1].fixed_counts[1].metric, "moe/layer_0/expert_counts");
        assert_eq!(batch.records[1].fixed_counts[1].placement, Some(vec![2, 0, 3, 1]));
        assert_eq!(batch.records[1].fixed_counts[1].counts, vec![100, 200, 5_000_000_000, 400]);

        // Reopen truncates torn tail and keeps MetricClock::Step for fixed_counts metrics.
        let w2 = SpoolWriter::open(dir.path(), &SpoolCursor::default(), BTreeMap::new()).unwrap();
        assert_eq!(w2.wal_len(), valid_end);
        assert_eq!(w2.last_seq(), 2);
        assert_eq!(w2.logged_points(), 3);
    }
}
