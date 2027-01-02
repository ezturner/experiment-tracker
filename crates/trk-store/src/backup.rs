//! Point-in-time, BLAKE3-verified store backup, offline verification, and safe empty-target restore
//! across all storage modes (`file`, `sqlite`, `local`, `cluster`).

use crate::{
    BlobBackend, BlobStore, CatalogBackend, Mode, Store, StoreConfig, blocking,
    catalog::{Op, State, file as file_catalog, pg},
    check,
    cluster::{self, ObjectIo},
    io_err, log, now_ms,
    wire::crc32c,
};
use serde::{Deserialize, Serialize};
use sqlx::Row;
use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet},
    fs::{File, OpenOptions},
    io::{Read, Write},
    path::{Component, Path, PathBuf},
    process::Command,
    sync::atomic::{AtomicU64, Ordering::Relaxed},
};
use trk_core::{Error, ProjectId, Result, RunId, artifact::ArtifactFile};

/// Current `manifest.json` schema version.
pub const BACKUP_FORMAT_VERSION: u32 = 1;
/// Filename of the backup manifest written atomically last into a backup directory.
pub const MANIFEST_FILE: &str = "manifest.json";
/// Filename of the PostgreSQL custom-format catalog dump (`Mode::Local` and `Mode::Cluster`).
pub const PG_DUMP_FILE: &str = "catalog.pgdump";

/// Chunk size for streaming reads, copies, and BLAKE3 hashing (64 KiB).
const STREAM_BUF_BYTES: usize = 64 * 1024;
/// Range size for streaming remote objects from `ObjectIo` without buffering segments in RAM (4 MiB).
const OBJECT_STREAM_RANGE_BYTES: u64 = 4 << 20;
/// Maximum retries when concurrent `file` catalog compaction or read-only SQLite WAL shifts mid-copy.
const SNAPSHOT_MAX_RETRIES: usize = 5;
/// Local store directories holding immutable or append-only data files.
const DATA_DIRS: [&str; 6] = ["wal", "segments", "tables", "files", "blobs", "logs"];

static STAGING_NONCE: AtomicU64 = AtomicU64::new(0);

/// `store.json` identity marker stored at the root of a local data directory.
#[derive(Clone, Debug, Serialize, Deserialize)]
struct Identity {
    store_id: String,
    mode: Mode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    backends: Option<crate::config::BackendTags>,
}

/// How object/segment files are captured in a backup archive.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ObjectsMode {
    /// Local files embedded directly under `<backup_dir>/<path>` (`file`, `sqlite`, `local`).
    #[serde(alias = "Embedded")]
    Embedded,
    /// Catalog object inventory recorded in `manifest.json` with zero S3 egress (`cluster` + S3 Versioning/CRR).
    #[serde(alias = "manifest_only", alias = "ManifestOnly")]
    ManifestOnly,
    /// Remote objects streamed from object storage into `<backup_dir>/objects/<path>` (`cluster` air-gapped DR).
    #[serde(alias = "Download")]
    Download,
}

impl ObjectsMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Embedded => "embedded",
            Self::ManifestOnly => "manifest-only",
            Self::Download => "download",
        }
    }

    pub fn parse_cli(raw: &str) -> Result<Self> {
        match raw {
            "embedded" => Ok(Self::Embedded),
            "manifest-only" | "manifest_only" => Ok(Self::ManifestOnly),
            "download" => Ok(Self::Download),
            "copy" => Err(Error::Unsupported(
                "cross-bucket `--objects copy` arrives after P3a-2; use `--objects manifest-only` (paired with S3 \
                 Versioning/CRR) or `--objects download`"
                    .into(),
            )),
            other => {
                Err(Error::Invalid(format!("unknown --objects mode '{other}'; expected manifest-only or download")))
            }
        }
    }
}

/// Classification of a file entry recorded in [`BackupManifest`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EntryKind {
    Catalog,
    Wal,
    Segment,
    Sidecar,
    Table,
    File,
    Blob,
    Log,
    Marker,
}

/// Metadata for an embedded `pg_dump --format=custom` archive.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PgDumpEntry {
    pub file: String,
    pub bytes: u64,
    pub blake3: String,
    pub wal_lsn: Option<String>,
    pub schema: String,
}

/// Non-secret object-storage origin metadata recorded for `Mode::Cluster` backups.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct S3SourceMeta {
    pub endpoint: String,
    pub bucket: String,
    pub region: String,
}

/// One file or object recorded in [`BackupManifest`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackupEntry {
    /// Clean relative POSIX path (never absolute, never `..`).
    pub path: String,
    /// Exact byte size.
    pub bytes: u64,
    /// Lowercase 64-char hex BLAKE3 digest (empty string only for un-downloaded `ManifestOnly` entries).
    pub blake3: String,
    pub kind: EntryKind,
}

/// Deterministic `manifest.json` (`format_version: 1`) describing a point-in-time backup.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackupManifest {
    pub format_version: u32,
    pub created_at_ms: i64,
    pub trk_version: String,
    pub mode: String,
    pub store_id: String,
    pub catalog_seq: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wal_lsn: Option<String>,
    pub pg_dump: Option<PgDumpEntry>,
    pub objects_mode: ObjectsMode,
    pub s3_source: Option<S3SourceMeta>,
    pub entries: Vec<BackupEntry>,
}

/// Options controlling [`backup_store`].
#[derive(Clone, Debug)]
pub struct BackupOptions {
    pub output: PathBuf,
    pub objects_mode: Option<ObjectsMode>,
    pub skip_pg_dump: bool,
    pub dry_run: bool,
}

impl BackupOptions {
    pub fn new(output: impl Into<PathBuf>) -> Self {
        Self { output: output.into(), objects_mode: None, skip_pg_dump: false, dry_run: false }
    }
}

/// Summary returned by [`backup_store`].
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct BackupReport {
    pub output: PathBuf,
    pub manifest: BackupManifest,
    pub total_files: usize,
    pub total_bytes: u64,
    pub dry_run: bool,
}

/// Structured findings returned by [`verify_backup`].
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct VerifyReport {
    pub backup_dir: PathBuf,
    pub ok: bool,
    pub mode: String,
    pub store_id: String,
    pub objects_mode: ObjectsMode,
    pub verified_files: usize,
    pub verified_bytes: u64,
    pub pg_dump_verified: bool,
    pub missing: Vec<String>,
    pub corrupt: Vec<String>,
    pub size_mismatches: Vec<String>,
    pub extra_files: Vec<String>,
    pub invalid_paths: Vec<String>,
    pub symlinks: Vec<String>,
    pub problems: Vec<String>,
    pub manifest: BackupManifest,
}

impl VerifyReport {
    /// True when the backup manifest and every file on disk passed all safety and BLAKE3 checks.
    pub fn is_ok(&self) -> bool {
        self.ok
            && self.missing.is_empty()
            && self.corrupt.is_empty()
            && self.size_mismatches.is_empty()
            && self.extra_files.is_empty()
            && self.invalid_paths.is_empty()
            && self.symlinks.is_empty()
            && self.problems.is_empty()
    }

    /// Converts any verification finding into [`Error::Corrupt`].
    pub fn into_result(self) -> Result<Self> {
        if self.is_ok() {
            Ok(self)
        } else {
            let detail = self.problems.first().cloned().unwrap_or_else(|| "backup verification failed".into());
            Err(Error::Corrupt(format!(
                "backup at {} failed verification ({} problem(s)): {detail}",
                self.backup_dir.display(),
                self.problems.len().max(1)
            )))
        }
    }
}

/// Options controlling [`restore_backup`].
#[derive(Clone, Copy, Debug, Default)]
pub struct RestoreOptions {
    pub dry_run: bool,
    pub skip_integrity_check: bool,
}

/// Summary returned by [`restore_backup`].
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RestoreReport {
    pub backup_dir: PathBuf,
    pub target_data: PathBuf,
    pub mode: String,
    pub store_id: String,
    pub restored_files: usize,
    pub restored_bytes: u64,
    pub pg_restored: bool,
    pub integrity_checked: bool,
    pub segments_verified: usize,
    pub rows_verified: u64,
    pub tables_verified: usize,
    pub dry_run: bool,
}

/// Validates that `path` is a safe, canonical relative POSIX path with zero traversal, NUL bytes,
/// control characters, backslashes, or Windows drive/UNC prefixes.
pub fn validate_rel_path(path: &str) -> Result<()> {
    if path.is_empty() || path.len() > 4096 {
        return Err(Error::Invalid("relative path must be non-empty and at most 4096 bytes".into()));
    }
    if path.bytes().any(|b| b == 0 || b < 0x20 || b == 0x7F) {
        return Err(Error::Invalid("relative path must not contain NUL or control characters".into()));
    }
    if path.contains('\\') {
        return Err(Error::Invalid("relative path must use POSIX '/' separators, not '\\'".into()));
    }
    if path.starts_with('/') || path.ends_with('/') {
        return Err(Error::Invalid("relative path must not start or end with '/'".into()));
    }
    for (idx, seg) in path.split('/').enumerate() {
        if seg.is_empty() || seg == "." || seg == ".." {
            return Err(Error::Invalid(format!("relative path '{path}' contains forbidden segment '{seg}'")));
        }
        if seg.len() > 255 {
            return Err(Error::Invalid(format!("relative path '{path}' has a segment exceeding 255 bytes")));
        }
        // Reject Windows drive prefixes like `C:foo` or `C:/foo`.
        if idx == 0 && seg.contains(':') {
            return Err(Error::Invalid(format!("relative path '{path}' must not start with a drive prefix")));
        }
    }
    for comp in Path::new(path).components() {
        if !matches!(comp, Component::Normal(_)) {
            return Err(Error::Invalid(format!("relative path '{path}' contains non-normal path component")));
        }
    }
    Ok(())
}

fn check_blake3_lower(raw: &str) -> Result<()> {
    if raw.len() != 64 || !raw.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)) {
        return Err(Error::Corrupt(format!("invalid lowercase 64-char hex BLAKE3 digest '{raw}'")));
    }
    Ok(())
}

fn sidecar_path_os(base: &Path, suffix: &str) -> PathBuf {
    let mut os = base.as_os_str().to_os_string();
    os.push(suffix);
    PathBuf::from(os)
}

/// RAII cleanup guard for an in-progress backup/restore directory or temporary scratch directory.
struct OutputDirGuard {
    path: PathBuf,
    remove_root: bool,
    committed: bool,
}

impl OutputDirGuard {
    fn prepare_backup_output(output: &Path, dry_run: bool) -> Result<Option<Self>> {
        match std::fs::symlink_metadata(output) {
            Ok(meta) => {
                if meta.file_type().is_symlink() {
                    return Err(Error::Invalid(format!("refusing symlink output path {}", output.display())));
                }
                if !meta.is_dir() {
                    return Err(Error::Invalid(format!("output path {} is not a directory", output.display())));
                }
                if dry_run {
                    return Ok(None);
                }
                if std::fs::read_dir(output).map_err(io_err("inspect backup output directory"))?.next().is_some() {
                    return Err(Error::Conflict(format!(
                        "backup output directory {} is not empty; pass an empty or new directory",
                        output.display()
                    )));
                }
                Ok(Some(Self { path: output.to_owned(), remove_root: false, committed: false }))
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                if dry_run {
                    ensure_no_symlink_ancestors(output)?;
                    return Ok(None);
                }
                ensure_no_symlink_ancestors(output)?;
                std::fs::create_dir_all(output).map_err(io_err("create backup output directory"))?;
                Ok(Some(Self { path: output.to_owned(), remove_root: true, committed: false }))
            }
            Err(e) => Err(io_err("stat backup output directory")(e)),
        }
    }

    fn new_temp_dir(prefix: &str) -> Result<Self> {
        let nonce = STAGING_NONCE.fetch_add(1, Relaxed);
        let name = format!("{prefix}-{}-{:x}-{nonce}", std::process::id(), now_ms());
        let path = std::env::temp_dir().join(name);
        std::fs::create_dir_all(&path).map_err(io_err("create temporary staging directory"))?;
        Ok(Self { path, remove_root: true, committed: false })
    }

    fn commit(&mut self) {
        self.committed = true;
    }
}

impl Drop for OutputDirGuard {
    fn drop(&mut self) {
        if self.committed {
            return;
        }
        if self.remove_root {
            let _ = std::fs::remove_dir_all(&self.path);
        } else if let Ok(entries) = std::fs::read_dir(&self.path) {
            for entry in entries.flatten() {
                let p = entry.path();
                if p.is_dir() {
                    let _ = std::fs::remove_dir_all(p);
                } else {
                    let _ = std::fs::remove_file(p);
                }
            }
        }
    }
}

/// RAII rollback guard for a custom `--sqlite-path` outside `target.data` (including `-wal`/`-shm`).
struct ExternalSqliteGuard {
    db_path: Option<PathBuf>,
    committed: bool,
}

impl ExternalSqliteGuard {
    fn new(db_path: Option<PathBuf>) -> Self {
        Self { db_path, committed: false }
    }

    fn commit(&mut self) {
        self.committed = true;
    }
}

impl Drop for ExternalSqliteGuard {
    fn drop(&mut self) {
        if self.committed {
            return;
        }
        if let Some(db) = &self.db_path {
            let _ = std::fs::remove_file(db);
            let _ = std::fs::remove_file(sidecar_path_os(db, "-wal"));
            let _ = std::fs::remove_file(sidecar_path_os(db, "-shm"));
        }
    }
}

/// Ensures no existing ancestor of `path` is a symlink.
fn ensure_no_symlink_ancestors(path: &Path) -> Result<()> {
    for ancestor in path.ancestors() {
        if ancestor.as_os_str().is_empty() {
            continue;
        }
        match std::fs::symlink_metadata(ancestor) {
            Ok(meta) if meta.file_type().is_symlink() => {
                return Err(Error::Invalid(format!("refusing symlink directory component {}", ancestor.display())));
            }
            Ok(_) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(io_err("inspect path ancestor")(e)),
        }
    }
    Ok(())
}

/// Verifies `path` exists, is not a symlink, and returns its metadata.
fn lstat_regular_file(path: &Path) -> Result<std::fs::Metadata> {
    let meta = std::fs::symlink_metadata(path).map_err(|e| {
        if e.kind() == std::io::ErrorKind::NotFound {
            Error::NotFound(format!("missing file {}", path.display()))
        } else {
            io_err("stat file")(e)
        }
    })?;
    if meta.file_type().is_symlink() {
        return Err(Error::Invalid(format!("refusing symlink at {}", path.display())));
    }
    if !meta.file_type().is_file() {
        return Err(Error::Invalid(format!("expected a regular file at {}", path.display())));
    }
    Ok(meta)
}

/// Verifies `path` exists, is a real directory (not a symlink), and returns its metadata.
fn lstat_dir(path: &Path) -> Result<std::fs::Metadata> {
    let meta = std::fs::symlink_metadata(path).map_err(|e| {
        if e.kind() == std::io::ErrorKind::NotFound {
            Error::NotFound(format!("no store directory at {}", path.display()))
        } else {
            io_err("stat directory")(e)
        }
    })?;
    if meta.file_type().is_symlink() {
        return Err(Error::Invalid(format!("refusing symlink directory at {}", path.display())));
    }
    if !meta.file_type().is_dir() {
        return Err(Error::Invalid(format!("expected a directory at {}", path.display())));
    }
    Ok(meta)
}

/// Returns `(byte_len, mtime_nanos)` for `path` if present, rejecting symlinks and non-regular files.
fn regular_file_stamp(path: &Path) -> Result<Option<(u64, u128)>> {
    match std::fs::symlink_metadata(path) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                return Err(Error::Invalid(format!("refusing symlink at {}", path.display())));
            }
            if !meta.file_type().is_file() {
                return Err(Error::Invalid(format!("expected regular file at {}", path.display())));
            }
            let mtime = meta
                .modified()
                .ok()
                .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
                .map_or(0, |d| d.as_nanos());
            Ok(Some((meta.len(), mtime)))
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(io_err("stat file")(e)),
    }
}

/// Creates subdirectories for `rel_path` inside `root`, verifying no component is a symlink.
fn create_rel_parent_dirs(root: &Path, rel_path: &str) -> Result<PathBuf> {
    validate_rel_path(rel_path)?;
    let mut cur = root.to_owned();
    let parts: Vec<&str> = rel_path.split('/').collect();
    for dir_seg in &parts[..parts.len().saturating_sub(1)] {
        cur.push(dir_seg);
        match std::fs::symlink_metadata(&cur) {
            Ok(meta) => {
                if meta.file_type().is_symlink() {
                    return Err(Error::Invalid(format!("refusing symlink directory at {}", cur.display())));
                }
                if !meta.file_type().is_dir() {
                    return Err(Error::Invalid(format!("path component {} is not a directory", cur.display())));
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                std::fs::create_dir(&cur).map_err(io_err("create backup subdirectory"))?;
            }
            Err(e) => return Err(io_err("stat backup subdirectory")(e)),
        }
    }
    cur.push(parts[parts.len() - 1]);
    Ok(cur)
}

/// Streams `src` in 64 KiB chunks computing BLAKE3 without loading the file into memory.
fn stream_hash_file(src: &Path) -> Result<(u64, String)> {
    let _ = lstat_regular_file(src)?;
    let mut reader = File::open(src).map_err(io_err("open file for hashing"))?;
    let mut buf = vec![0u8; STREAM_BUF_BYTES];
    let mut hasher = blake3::Hasher::new();
    let mut total = 0u64;
    loop {
        let n = reader.read(&mut buf).map_err(io_err("read file for hashing"))?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
        total += n as u64;
    }
    Ok((total, hasher.finalize().to_hex().to_string()))
}

/// Streams `src` -> `dst` in 64 KiB chunks using `create_new(true)` (never following symlinks at
/// `dst`), computing BLAKE3 on the fly and `sync_all`-ing `dst`.
fn stream_copy_and_hash(src: &Path, dst: &Path) -> Result<(u64, String)> {
    let _ = lstat_regular_file(src)?;
    if let Ok(meta) = std::fs::symlink_metadata(dst) {
        if meta.file_type().is_symlink() {
            return Err(Error::Invalid(format!("refusing symlink destination {}", dst.display())));
        }
        return Err(Error::Conflict(format!("destination file {} already exists", dst.display())));
    }
    let mut reader = File::open(src).map_err(io_err("open source file"))?;
    let mut writer =
        OpenOptions::new().write(true).create_new(true).open(dst).map_err(io_err("create destination file"))?;
    let mut buf = vec![0u8; STREAM_BUF_BYTES];
    let mut hasher = blake3::Hasher::new();
    let mut total = 0u64;
    loop {
        let n = reader.read(&mut buf).map_err(io_err("read source file"))?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
        writer.write_all(&buf[..n]).map_err(io_err("write destination file"))?;
        total += n as u64;
    }
    writer.sync_all().map_err(io_err("fsync destination file"))?;
    Ok((total, hasher.finalize().to_hex().to_string()))
}

/// Fsyncs every directory inside `root` (bottom-up, including `root`).
fn sync_tree_dirs(root: &Path) -> Result<()> {
    let mut dirs = vec![root.to_owned()];
    let mut idx = 0;
    while idx < dirs.len() {
        let cur = dirs[idx].clone();
        idx += 1;
        for entry in std::fs::read_dir(&cur).map_err(io_err("list directory for sync"))? {
            let entry = entry.map_err(io_err("read directory entry for sync"))?;
            let p = entry.path();
            let meta = std::fs::symlink_metadata(&p).map_err(io_err("stat directory entry for sync"))?;
            if meta.file_type().is_symlink() {
                return Err(Error::Invalid(format!("refusing symlink {}", p.display())));
            }
            if meta.file_type().is_dir() {
                dirs.push(p);
            }
        }
    }
    for dir in dirs.iter().rev() {
        log::sync_dir(dir)?;
    }
    Ok(())
}

fn classify_data_entry(top_dir: &str, rel_path: &str) -> EntryKind {
    match top_dir {
        "wal" => EntryKind::Wal,
        "segments" if rel_path.ends_with(".trkp") => EntryKind::Sidecar,
        "segments" => EntryKind::Segment,
        "tables" => EntryKind::Table,
        "files" => EntryKind::File,
        "blobs" => EntryKind::Blob,
        "logs" => EntryKind::Log,
        _ => EntryKind::File,
    }
}

fn read_local_identity(data: &Path, expected_mode: Mode) -> Result<Identity> {
    let _ = lstat_dir(data)?;
    ensure_no_symlink_ancestors(data)?;
    let marker = data.join("store.json");
    let _ = lstat_regular_file(&marker).map_err(|e| match e {
        Error::NotFound(_) => Error::NotFound(format!("no store at {} (missing store.json)", data.display())),
        other => other,
    })?;
    let bytes = std::fs::read(&marker).map_err(io_err("read store.json"))?;
    let id: Identity = serde_json::from_slice(&bytes).map_err(|_| Error::Corrupt("store.json is unreadable".into()))?;
    if id.mode != expected_mode {
        return Err(Error::Conflict(format!(
            "{} holds a --mode {} store, not --mode {}",
            data.display(),
            id.mode.as_str(),
            expected_mode.as_str()
        )));
    }
    if id.store_id.is_empty() {
        return Err(Error::Corrupt("store.json has an empty store_id".into()));
    }
    Ok(id)
}

fn holds_local_data(data: &Path) -> bool {
    DATA_DIRS.iter().any(|d| std::fs::read_dir(data.join(d)).is_ok_and(|mut it| it.next().is_some()))
}

/// Only internal engine directories write `.tmp` staging files (`LocalIo::staging` / `log::replace`).
/// User-uploaded run files under `files/` may legitimately end with `.tmp` and must never be skipped!
fn should_skip_staging_tmp(sub_dir: &str, file_name: &str) -> bool {
    matches!(sub_dir, "segments" | "tables" | "blobs" | "logs" | "catalog") && file_name.ends_with(".tmp")
}

/// Walks `data/<sub_dir>` rejecting symlinks, skipping transient `*.tmp` staging files only in
/// internal engine directories, and either stream-copying into `output` or stream-hashing in place.
fn snapshot_data_subdir(
    data: &Path,
    sub_dir: &str,
    output: &Path,
    dry_run: bool,
    allow_vanished_files: bool,
) -> Result<Vec<BackupEntry>> {
    let root = data.join(sub_dir);
    match std::fs::symlink_metadata(&root) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                return Err(Error::Invalid(format!("refusing symlink directory {}", root.display())));
            }
            if !meta.file_type().is_dir() {
                return Err(Error::Invalid(format!("expected directory at {}", root.display())));
            }
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(vec![]),
        Err(e) => return Err(io_err("stat store data subdirectory")(e)),
    }

    let mut rel_files: Vec<String> = vec![];
    let mut stack = vec![(root, sub_dir.to_owned())];
    while let Some((dir_path, rel_prefix)) = stack.pop() {
        for entry in std::fs::read_dir(&dir_path).map_err(io_err("list store data subdirectory"))? {
            let entry = entry.map_err(io_err("read store data entry"))?;
            let name_os = entry.file_name();
            let name = name_os
                .to_str()
                .ok_or_else(|| Error::Invalid(format!("non-UTF-8 filename in {}", dir_path.display())))?;
            let child_path = dir_path.join(name);
            let meta = match std::fs::symlink_metadata(&child_path) {
                Ok(m) => m,
                Err(e) if allow_vanished_files && e.kind() == std::io::ErrorKind::NotFound => continue,
                Err(e) => return Err(io_err("stat store data entry")(e)),
            };
            if meta.file_type().is_symlink() {
                return Err(Error::Invalid(format!("refusing symlink in source store at {}", child_path.display())));
            }
            let child_rel = format!("{rel_prefix}/{name}");
            if meta.file_type().is_dir() {
                stack.push((child_path, child_rel));
            } else if meta.file_type().is_file() {
                if should_skip_staging_tmp(sub_dir, name) {
                    continue;
                }
                validate_rel_path(&child_rel)?;
                rel_files.push(child_rel);
            } else {
                return Err(Error::Invalid(format!("unsupported special file at {}", child_path.display())));
            }
        }
    }

    rel_files.sort();
    let mut entries = Vec::with_capacity(rel_files.len());
    for rel in rel_files {
        let src = data.join(&rel);
        let copied = if dry_run {
            stream_hash_file(&src)
        } else {
            let dst = create_rel_parent_dirs(output, &rel)?;
            stream_copy_and_hash(&src, &dst)
        };
        let (bytes, blake3) = match copied {
            Ok(v) => v,
            Err(Error::NotFound(_)) if allow_vanished_files => continue,
            Err(e) => return Err(e),
        };
        entries.push(BackupEntry { path: rel.clone(), bytes, blake3, kind: classify_data_entry(sub_dir, &rel) });
    }
    Ok(entries)
}

fn snapshot_marker_file(data: &Path, output: &Path, dry_run: bool) -> Result<BackupEntry> {
    let src = data.join("store.json");
    let (bytes, blake3) = if dry_run {
        stream_hash_file(&src)?
    } else {
        let dst = create_rel_parent_dirs(output, "store.json")?;
        stream_copy_and_hash(&src, &dst)?
    };
    Ok(BackupEntry { path: "store.json".into(), bytes, blake3, kind: EntryKind::Marker })
}

#[derive(Clone, Debug)]
struct ExpectedLocalObject {
    path: String,
    kind: EntryKind,
    expected_bytes: Option<u64>,
    expected_blake3: Option<String>,
}

/// Extracts every live or fork-pinned immutable object referenced by `state` (`parts` + `.trkp`
/// sidecars, `tables`, `blobs`, `artifact_versions` local blobs, `console_chunks`).
fn expected_objects_from_state(state: &State) -> Result<Vec<ExpectedLocalObject>> {
    let ops = state.dump();
    let mut project_orgs: HashMap<ProjectId, String> = HashMap::new();
    let mut fork_pins: HashMap<RunId, Option<i64>> = HashMap::new();
    let mut runs_with_fork_children: HashSet<RunId> = HashSet::new();

    for op in &ops {
        match op {
            Op::Project(p) => {
                project_orgs.insert(p.id, p.org.clone());
            }
            Op::LineageRef(lr) => {
                runs_with_fork_children.insert(lr.parent);
                let slot = fork_pins.entry(lr.parent).or_insert(Some(lr.pinned_snapshot));
                if let Some(cur) = slot {
                    *cur = (*cur).max(lr.pinned_snapshot);
                }
            }
            Op::Run(r) if r.deleted_at.is_none() => {
                if let Some(hp) = r.history_parent {
                    runs_with_fork_children.insert(hp.parent_run);
                    let slot = fork_pins.entry(hp.parent_run).or_insert(Some(hp.pinned_snapshot));
                    if let Some(cur) = slot {
                        *cur = (*cur).max(hp.pinned_snapshot);
                    }
                }
            }
            _ => {}
        }
    }

    let mut required: BTreeMap<String, ExpectedLocalObject> = BTreeMap::new();
    let mut add = |obj: ExpectedLocalObject| -> Result<()> {
        validate_rel_path(&obj.path)?;
        required.entry(obj.path.clone()).or_insert(obj);
        Ok(())
    };

    for op in ops {
        match op {
            Op::Part(p) => {
                let pinned = fork_pins.get(&p.run).is_some_and(|pin| pin.is_none_or(|snap| p.rev_lo <= snap));
                if p.retired_at.is_none() || pinned {
                    add(ExpectedLocalObject {
                        path: p.path,
                        kind: EntryKind::Segment,
                        expected_bytes: Some(p.bytes.max(0) as u64),
                        expected_blake3: None,
                    })?;
                    if let Some(sc) = p.sidecar {
                        add(ExpectedLocalObject {
                            path: sc,
                            kind: EntryKind::Sidecar,
                            expected_bytes: Some(p.sidecar_bytes.max(0) as u64),
                            expected_blake3: None,
                        })?;
                    }
                }
            }
            Op::Table(t) => {
                if t.retired_at.is_none() || runs_with_fork_children.contains(&t.run) {
                    add(ExpectedLocalObject {
                        path: t.path,
                        kind: EntryKind::Table,
                        expected_bytes: Some(t.bytes.max(0) as u64),
                        expected_blake3: None,
                    })?;
                }
            }
            Op::Blob(b) => {
                let norm = trk_core::artifact::check_blake3(&b.blake3)?;
                add(ExpectedLocalObject {
                    path: crate::blobs::blob_path(&b.org, &norm),
                    kind: EntryKind::Blob,
                    expected_bytes: Some(b.size),
                    expected_blake3: Some(norm),
                })?;
            }
            Op::ArtifactVersion(v) => {
                if let Some(org) = project_orgs.get(&v.project) {
                    if let Some(mb) = v.manifest_blob
                        && let Ok(norm) = trk_core::artifact::check_blake3(&mb)
                    {
                        add(ExpectedLocalObject {
                            path: crate::blobs::blob_path(org, &norm),
                            kind: EntryKind::Blob,
                            expected_bytes: None,
                            expected_blake3: Some(norm),
                        })?;
                    }
                    for f in v.files {
                        if f.uri.is_none()
                            && let Some(h) = f.blake3
                            && let Ok(norm) = trk_core::artifact::check_blake3(&h)
                        {
                            add(ExpectedLocalObject {
                                path: crate::blobs::blob_path(org, &norm),
                                kind: EntryKind::Blob,
                                expected_bytes: Some(f.size),
                                expected_blake3: Some(norm),
                            })?;
                        }
                    }
                }
            }
            Op::ConsoleChunk(c) => {
                add(ExpectedLocalObject {
                    path: c.path,
                    kind: EntryKind::Log,
                    expected_bytes: Some(c.bytes.max(0) as u64),
                    expected_blake3: None,
                })?;
            }
            _ => {}
        }
    }

    Ok(required.into_values().collect())
}

/// Ensures every immutable file referenced by the snapshotted catalog `state` is present in `entries`
/// (backfilling any newly sealed immutable file if needed) and matches catalog byte size / digest.
fn verify_and_backfill_catalog_objects(
    state: &State,
    data: &Path,
    output: &Path,
    dry_run: bool,
    entries: &mut Vec<BackupEntry>,
) -> Result<()> {
    let required = expected_objects_from_state(state)?;
    let mut index_by_path: HashMap<String, usize> =
        entries.iter().enumerate().map(|(i, e)| (e.path.clone(), i)).collect();

    for req in required {
        let idx = if let Some(&existing_idx) = index_by_path.get(&req.path) {
            existing_idx
        } else {
            let src = data.join(&req.path);
            let res = if dry_run {
                stream_hash_file(&src)
            } else {
                let dst = create_rel_parent_dirs(output, &req.path)?;
                stream_copy_and_hash(&src, &dst)
            };
            let (bytes, blake3) = res.map_err(|e| match e {
                Error::NotFound(_) => {
                    Error::Corrupt(format!("catalog references missing immutable file '{}'", req.path))
                }
                other => other,
            })?;
            let new_idx = entries.len();
            entries.push(BackupEntry { path: req.path.clone(), bytes, blake3, kind: req.kind });
            index_by_path.insert(req.path.clone(), new_idx);
            new_idx
        };

        let got = &entries[idx];
        if let Some(exp_bytes) = req.expected_bytes
            && exp_bytes > 0
            && got.bytes != exp_bytes
        {
            return Err(Error::Corrupt(format!(
                "catalog expects {} bytes for '{}', found {} bytes on disk",
                exp_bytes, req.path, got.bytes
            )));
        }
        if let Some(exp_b3) = &req.expected_blake3
            && &got.blake3 != exp_b3
        {
            return Err(Error::Corrupt(format!(
                "catalog expects BLAKE3 {} for '{}', computed {}",
                exp_b3, req.path, got.blake3
            )));
        }
    }
    Ok(())
}

/// Snapshots Mode 1 (`file`) `catalog/` using a `CURRENT` generation + `.log` length/mtime stability
/// retry loop so concurrent commits or compactions never produce a torn or racing catalog snapshot.
fn snapshot_file_catalog(data: &Path, output: &Path, dry_run: bool) -> Result<(i64, Vec<BackupEntry>, State)> {
    let cat_dir = data.join("catalog");
    let _ = lstat_dir(&cat_dir).map_err(|e| match e {
        Error::NotFound(_) => Error::Corrupt(format!("{} holds store.json, but catalog/ is missing", data.display())),
        other => other,
    })?;
    for entry in std::fs::read_dir(&cat_dir).map_err(io_err("list catalog directory"))? {
        let entry = entry.map_err(io_err("read catalog entry"))?;
        let meta = std::fs::symlink_metadata(entry.path()).map_err(io_err("stat catalog entry"))?;
        if meta.file_type().is_symlink() {
            return Err(Error::Invalid(format!("refusing symlink in catalog at {}", entry.path().display())));
        }
    }

    for _attempt in 0..SNAPSHOT_MAX_RETRIES {
        let gen_before = file_catalog::generation(&cat_dir)?;
        let log_path_for_gen = cat_dir.join(format!("catalog-{gen_before:06}.log"));
        let log_stamp_before = if gen_before > 0 { regular_file_stamp(&log_path_for_gen)? } else { None };
        let found = file_catalog::load(&cat_dir)?;
        if found.is_new() && holds_local_data(data) {
            return Err(Error::Corrupt(format!("{} holds data files, but catalog/CURRENT is missing", data.display())));
        }
        if file_catalog::generation(&cat_dir)? != gen_before || found.generation != gen_before {
            continue;
        }

        let mut names: Vec<String> = vec![];
        if gen_before > 0 {
            names.push("CURRENT".into());
            let snap_name = format!("catalog-{gen_before:06}.snap");
            let log_name = format!("catalog-{gen_before:06}.log");
            names.push(snap_name);
            if cat_dir.join(&log_name).exists() {
                names.push(log_name);
            } else if gen_before > 1 {
                let prev = gen_before - 1;
                let prev_snap = format!("catalog-{prev:06}.snap");
                let prev_log = format!("catalog-{prev:06}.log");
                if cat_dir.join(&prev_snap).exists() {
                    names.push(prev_snap);
                }
                if cat_dir.join(&prev_log).exists() {
                    names.push(prev_log);
                }
            }
        }
        names.sort();

        if !dry_run {
            let out_cat = output.join("catalog");
            if out_cat.exists() {
                std::fs::remove_dir_all(&out_cat).map_err(io_err("reset staged catalog directory"))?;
            }
        }

        let mut copied = Vec::with_capacity(names.len());
        let mut vanished = false;
        for name in &names {
            let rel = format!("catalog/{name}");
            validate_rel_path(&rel)?;
            let src = cat_dir.join(name);
            let res = if dry_run {
                stream_hash_file(&src)
            } else {
                let dst = create_rel_parent_dirs(output, &rel)?;
                stream_copy_and_hash(&src, &dst)
            };
            match res {
                Ok((bytes, blake3)) => {
                    copied.push(BackupEntry { path: rel, bytes, blake3, kind: EntryKind::Catalog });
                }
                Err(Error::NotFound(_)) => {
                    vanished = true;
                    break;
                }
                Err(e) => return Err(e),
            }
        }
        if vanished {
            continue;
        }

        let gen_after = file_catalog::generation(&cat_dir)?;
        let log_stamp_after = if gen_before > 0 { regular_file_stamp(&log_path_for_gen)? } else { None };
        if gen_after != gen_before || log_stamp_after != log_stamp_before {
            continue;
        }

        let verified_state = if !dry_run && gen_before > 0 {
            let verified = file_catalog::load(&output.join("catalog"))?;
            if verified.generation != gen_before {
                continue;
            }
            verified.state
        } else {
            found.state
        };
        return Ok((gen_before as i64, copied, verified_state));
    }

    Err(Error::Conflict(
        "catalog/CURRENT or journal kept mutating during backup; retry after active catalog commits settle".into(),
    ))
}

#[cfg(feature = "sqlite")]
fn sqlite_source_path(cfg: &StoreConfig) -> PathBuf {
    match &cfg.backends.catalog {
        CatalogBackend::Sqlite { path: Some(p) } => p.clone(),
        _ => cfg.data.join("catalog.db"),
    }
}

#[cfg(feature = "sqlite")]
fn verify_sqlite_wal_page_size(db_path: &Path) -> Result<()> {
    let wal_path = sidecar_path_os(db_path, "-wal");
    if !db_path.exists() || !wal_path.exists() {
        return Ok(());
    }
    let _ = lstat_regular_file(db_path)?;
    let _ = lstat_regular_file(&wal_path)?;
    let mut db_hdr = [0u8; 18];
    let mut db_file = File::open(db_path).map_err(io_err("open SQLite database header"))?;
    if db_file.read_exact(&mut db_hdr).is_err() {
        return Ok(());
    }
    let mut wal_hdr = [0u8; 12];
    let mut wal_file = File::open(&wal_path).map_err(io_err("open SQLite WAL header"))?;
    if wal_file.read_exact(&mut wal_hdr).is_err() {
        return Ok(());
    }
    let raw_db = u16::from_be_bytes([db_hdr[16], db_hdr[17]]);
    let db_page_size: u32 = if raw_db == 1 { 65_536 } else { u32::from(raw_db) };
    let wal_page_size = u32::from_be_bytes([wal_hdr[8], wal_hdr[9], wal_hdr[10], wal_hdr[11]]);
    if db_page_size != wal_page_size {
        return Err(Error::Corrupt(format!(
            "SQLite WAL page size ({wal_page_size}) does not match database page size ({db_page_size}) at {}",
            db_path.display()
        )));
    }
    Ok(())
}

/// Captures `(len, mtime_ns)`, the 100-byte SQLite database header (change counter + schema cookie),
/// and the 32-byte WAL header (`ckpt_seq`, `salt1`, `salt2`, `page_size`) plus matching WAL frame
/// count and last matching frame header so in-place checkpointing or coarse-mtime writes are caught.
#[cfg(feature = "sqlite")]
#[derive(Clone, Debug, PartialEq, Eq)]
struct SqliteSourceFingerprint {
    db_stamp: Option<(u64, u128)>,
    wal_stamp: Option<(u64, u128)>,
    shm_stamp: Option<(u64, u128)>,
    db_header: Vec<u8>,
    wal_header: Vec<u8>,
    wal_matching_frames: u64,
    wal_last_frame_hdr: [u8; 24],
}

#[cfg(feature = "sqlite")]
fn sqlite_source_fingerprint(source_db: &Path) -> Result<SqliteSourceFingerprint> {
    use std::io::{Seek, SeekFrom};
    let wal_path = sidecar_path_os(source_db, "-wal");
    let shm_path = sidecar_path_os(source_db, "-shm");
    let db_stamp = regular_file_stamp(source_db)?;
    let wal_stamp = regular_file_stamp(&wal_path)?;
    let shm_stamp = regular_file_stamp(&shm_path)?;

    let mut db_header = vec![0u8; 100];
    if db_stamp.is_some() {
        let mut f = File::open(source_db).map_err(io_err("read SQLite header"))?;
        let n = f.read(&mut db_header).map_err(io_err("read SQLite header"))?;
        db_header.truncate(n);
    } else {
        db_header.clear();
    }

    let mut wal_header = vec![0u8; 32];
    let mut wal_matching_frames = 0u64;
    let mut wal_last_frame_hdr = [0u8; 24];
    if let Some((wal_len, _)) = wal_stamp {
        if let Ok(mut wf) = File::open(&wal_path) {
            let n = wf.read(&mut wal_header).map_err(io_err("read SQLite WAL header"))?;
            wal_header.truncate(n);
            if wal_header.len() == 32 {
                let page_size = u32::from_be_bytes([wal_header[8], wal_header[9], wal_header[10], wal_header[11]]);
                let salt = &wal_header[16..24];
                let frame_stride = 24u64 + u64::from(page_size);
                if page_size >= 512 && frame_stride > 24 && wal_len >= 32 + frame_stride {
                    let total_slots = (wal_len - 32) / frame_stride;
                    let mut fhdr = [0u8; 24];
                    for slot in 0..total_slots {
                        let pos = 32 + slot * frame_stride;
                        if wf.seek(SeekFrom::Start(pos)).is_err() || wf.read_exact(&mut fhdr).is_err() {
                            break;
                        }
                        if &fhdr[8..16] == salt {
                            wal_matching_frames += 1;
                            wal_last_frame_hdr = fhdr;
                        } else {
                            break;
                        }
                    }
                }
            }
        } else {
            wal_header.clear();
        }
    } else {
        wal_header.clear();
    }

    Ok(SqliteSourceFingerprint {
        db_stamp,
        wal_stamp,
        shm_stamp,
        db_header,
        wal_header,
        wal_matching_frames,
        wal_last_frame_hdr,
    })
}

#[cfg(feature = "sqlite")]
fn dir_is_readonly_mode(dir: &Path) -> Result<bool> {
    let meta = lstat_dir(dir)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if (meta.permissions().mode() & 0o222) == 0 {
            return Ok(true);
        }
    }
    Ok(meta.permissions().readonly())
}

#[cfg(feature = "sqlite")]
async fn verify_sqlite_integrity_check(db_path: &Path, read_only_conn: bool) -> Result<()> {
    use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};
    use std::time::Duration;

    let opts = SqliteConnectOptions::new()
        .filename(db_path)
        .create_if_missing(false)
        .read_only(read_only_conn)
        .busy_timeout(Duration::from_secs(10))
        .foreign_keys(true);
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .acquire_timeout(Duration::from_secs(10))
        .connect_with(opts)
        .await
        .map_err(|e| Error::Corrupt(format!("failed to open staged SQLite catalog for integrity_check: {e}")))?;
    let rows: Vec<String> = sqlx::query_scalar("PRAGMA integrity_check")
        .fetch_all(&pool)
        .await
        .map_err(|e| Error::Corrupt(format!("SQLite PRAGMA integrity_check failed: {e}")))?;
    pool.close().await;
    if rows.len() != 1 || !rows[0].eq_ignore_ascii_case("ok") {
        return Err(Error::Corrupt(format!(
            "SQLite PRAGMA integrity_check reported corruption at {}: {}",
            db_path.display(),
            rows.join("; ")
        )));
    }
    Ok(())
}

#[cfg(feature = "sqlite")]
async fn run_sqlite_vacuum_into(
    source_db: &Path,
    dest_db: &Path,
    read_only_conn: bool,
) -> std::result::Result<(), sqlx::Error> {
    use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};
    use std::time::Duration;

    let opts = SqliteConnectOptions::new()
        .filename(source_db)
        .create_if_missing(false)
        .read_only(read_only_conn)
        .busy_timeout(Duration::from_secs(10))
        .foreign_keys(true);
    let pool =
        SqlitePoolOptions::new().max_connections(1).acquire_timeout(Duration::from_secs(10)).connect_with(opts).await?;
    let dest_str = dest_db.to_string_lossy().into_owned();
    let res = sqlx::query("VACUUM INTO ?").bind(dest_str).execute(&pool).await;
    pool.close().await;
    res.map(drop)
}

#[cfg(feature = "sqlite")]
async fn vacuum_sqlite_via_tmpdir(source_db: &Path, dest_db: &Path) -> Result<()> {
    let stage = OutputDirGuard::new_temp_dir("trk-sqlite-ro-stage")?;
    let wal_src = sidecar_path_os(source_db, "-wal");
    let shm_src = sidecar_path_os(source_db, "-shm");
    let staged_db = stage.path.join("catalog.db");
    let staged_wal = stage.path.join("catalog.db-wal");
    let staged_shm = stage.path.join("catalog.db-shm");

    let mut stable = false;
    for _attempt in 0..SNAPSHOT_MAX_RETRIES {
        for p in [&staged_db, &staged_wal, &staged_shm] {
            let _ = std::fs::remove_file(p);
        }
        let src_db = source_db.to_owned();
        let w_src = wal_src.clone();
        let s_src = shm_src.clone();
        let s_db = staged_db.clone();
        let s_wal = staged_wal.clone();
        let s_shm = staged_shm.clone();

        let copied_stable = blocking(move || {
            let before = sqlite_source_fingerprint(&src_db)?;
            let _ = stream_copy_and_hash(&src_db, &s_db)?;
            if before.wal_stamp.is_some() {
                match stream_copy_and_hash(&w_src, &s_wal) {
                    Ok(_) => {}
                    Err(Error::NotFound(_)) => return Ok(false),
                    Err(e) => return Err(e),
                }
            }
            if before.shm_stamp.is_some() {
                match stream_copy_and_hash(&s_src, &s_shm) {
                    Ok(_) => {}
                    Err(Error::NotFound(_)) => return Ok(false),
                    Err(e) => return Err(e),
                }
            }
            let after = sqlite_source_fingerprint(&src_db)?;
            Ok(before == after)
        })
        .await?;

        if copied_stable {
            stable = true;
            break;
        }
    }
    if !stable {
        return Err(Error::Conflict(
            "SQLite catalog or WAL header/frames kept mutating under read-only mount during snapshot; quiesce active \
             writer or mount source writable so SQLite shared WAL locks can coordinate VACUUM INTO"
                .into(),
        ));
    }

    verify_sqlite_wal_page_size(&staged_db)?;
    // Validate B-tree and WAL replay integrity on the staged copy BEFORE `VACUUM INTO`.
    verify_sqlite_integrity_check(&staged_db, false).await?;
    let _ = std::fs::remove_file(dest_db);
    run_sqlite_vacuum_into(&staged_db, dest_db, false).await.map_err(|e| {
        tracing::error!("sqlite staged VACUUM INTO failed: {e}");
        Error::Unavailable("failed to produce SQLite VACUUM INTO snapshot from read-only source".into())
    })
}

/// Produces a clean, single-file `catalog.db` snapshot via SQLite `VACUUM INTO`, automatically
/// staging through `TMPDIR` (with zero writes to `source_db`'s parent directory) when the source
/// directory is read-only (`chmod 0555` or Kubernetes `readOnly: true` PVC mount).
#[cfg(feature = "sqlite")]
async fn snapshot_sqlite_catalog(
    cfg: &StoreConfig,
    expected_store_id: &str,
    output: &Path,
    dry_run: bool,
) -> Result<(Option<i64>, BackupEntry, State)> {
    let source_db = sqlite_source_path(cfg);
    let _ = lstat_regular_file(&source_db).map_err(|e| match e {
        Error::NotFound(_) => Error::NotFound(format!("no SQLite catalog at {}", source_db.display())),
        other => other,
    })?;
    for suffix in ["-wal", "-shm"] {
        let sidecar = sidecar_path_os(&source_db, suffix);
        let _ = regular_file_stamp(&sidecar)?;
    }
    verify_sqlite_wal_page_size(&source_db)?;

    let dry_guard = if dry_run { Some(OutputDirGuard::new_temp_dir("trk-sqlite-dryrun")?) } else { None };
    let dest_db = match &dry_guard {
        Some(g) => g.path.join("catalog.db"),
        None => create_rel_parent_dirs(output, "catalog.db")?,
    };
    if let Ok(meta) = std::fs::symlink_metadata(&dest_db) {
        if meta.file_type().is_symlink() {
            return Err(Error::Invalid(format!("refusing symlink destination {}", dest_db.display())));
        }
        return Err(Error::Conflict(format!("destination {} already exists", dest_db.display())));
    }

    let parent = source_db.parent().unwrap_or(&cfg.data);
    let force_ro_stage = dir_is_readonly_mode(parent)?;
    if force_ro_stage {
        vacuum_sqlite_via_tmpdir(&source_db, &dest_db).await?;
    } else if let Err(direct_err) = run_sqlite_vacuum_into(&source_db, &dest_db, true).await {
        tracing::debug!("direct read-only SQLite VACUUM INTO fell back to TMPDIR staging: {direct_err}");
        let _ = std::fs::remove_file(&dest_db);
        vacuum_sqlite_via_tmpdir(&source_db, &dest_db).await?;
    }

    File::open(&dest_db).and_then(|f| f.sync_all()).map_err(io_err("fsync snapshotted catalog.db"))?;
    verify_sqlite_integrity_check(&dest_db, true).await?;

    let opened = crate::catalog::sqlite::load(&dest_db, true).await?;
    let epoch: Option<i64> = sqlx::query_scalar("SELECT epoch FROM trk_instance WHERE id = 1")
        .fetch_optional(&opened.pool)
        .await
        .ok()
        .flatten();
    opened.pool.close().await;
    if opened.store_id.as_deref() != Some(expected_store_id) {
        return Err(Error::Conflict(format!(
            "SQLite catalog store_id ({:?}) does not match store.json store_id ('{}')",
            opened.store_id, expected_store_id
        )));
    }

    let (bytes, blake3) = blocking({
        let dest_db = dest_db.clone();
        move || stream_hash_file(&dest_db)
    })
    .await?;
    Ok((epoch, BackupEntry { path: "catalog.db".into(), bytes, blake3, kind: EntryKind::Catalog }, opened.state))
}

// ----------------------------------------------------------------------- PostgreSQL CLI sanitization

struct SanitizedPgConn {
    /// URI with password stripped from both userinfo (`user:pass@`) and query (`?password=...`).
    uri_without_password: String,
    /// Extracted plaintext password to pass exclusively via child `PGPASSWORD` env.
    password: Option<String>,
    /// Enforce `PGSSLMODE=verify-full` for non-loopback hosts when URL omits `sslmode`.
    force_verify_full: bool,
}

fn percent_decode(raw: &str) -> Result<String> {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    let hex = |b: u8| -> Option<u8> {
        match b {
            b'0'..=b'9' => Some(b - b'0'),
            b'a'..=b'f' => Some(b - b'a' + 10),
            b'A'..=b'F' => Some(b - b'A' + 10),
            _ => None,
        }
    };
    while i < bytes.len() {
        if bytes[i] == b'%' {
            if i + 2 >= bytes.len() {
                return Err(Error::Invalid("malformed percent-encoding in database URL".into()));
            }
            let hi = hex(bytes[i + 1]).ok_or_else(|| Error::Invalid("invalid hex escape in database URL".into()))?;
            let lo = hex(bytes[i + 2]).ok_or_else(|| Error::Invalid("invalid hex escape in database URL".into()))?;
            out.push((hi << 4) | lo);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).map_err(|_| Error::Invalid("database URL credentials must be valid UTF-8".into()))
}

fn url_has_explicit_sslmode(url: &reqwest::Url) -> bool {
    url.query_pairs().any(|(k, _)| k.eq_ignore_ascii_case("sslmode"))
}

fn is_loopback_host(host: &str) -> bool {
    let trimmed = host.trim().trim_start_matches('[').trim_end_matches(']');
    trimmed.is_empty()
        || trimmed.starts_with('/')
        || trimmed.eq_ignore_ascii_case("localhost")
        || trimmed == "127.0.0.1"
        || trimmed == "::1"
}

/// Validates `database_url` and strips any password from userinfo and query parameters so secrets
/// are NEVER passed on `pg_dump` or `pg_restore` `argv`.
fn sanitize_pg_url(database_url: &str) -> Result<SanitizedPgConn> {
    let opts = pg::connect_options(database_url, None)?;
    let mut parsed = reqwest::Url::parse(database_url)
        .map_err(|_| Error::invalid("the database URL is not a valid postgres:// URL"))?;
    let mut password = parsed.password().map(percent_decode).transpose()?;
    let _ = parsed.set_password(None);

    let kept_pairs: Vec<(String, String)> = parsed
        .query_pairs()
        .filter_map(|(k, v)| {
            if k.eq_ignore_ascii_case("password") {
                if password.is_none() {
                    password = Some(v.into_owned());
                }
                None
            } else {
                Some((k.into_owned(), v.into_owned()))
            }
        })
        .collect();
    if kept_pairs.is_empty() {
        parsed.set_query(None);
    } else {
        let mut qp = parsed.query_pairs_mut();
        qp.clear();
        for (k, v) in &kept_pairs {
            qp.append_pair(k, v);
        }
        drop(qp);
    }

    let force_verify_full = !is_loopback_host(opts.get_host()) && !url_has_explicit_sslmode(&parsed);
    Ok(SanitizedPgConn { uri_without_password: parsed.into(), password, force_verify_full })
}

fn validate_pg_snapshot_id(snapshot_id: &str) -> Result<()> {
    if snapshot_id.is_empty()
        || snapshot_id.len() > 128
        || !snapshot_id.bytes().all(|b| b.is_ascii_hexdigit() || b == b'-')
    {
        return Err(Error::Corrupt(format!("unexpected pg_export_snapshot() format '{snapshot_id}'")));
    }
    Ok(())
}

fn check_pg_binary_installed(bin: &str) -> Result<()> {
    match Command::new(bin).arg("--version").output() {
        Ok(out) if out.status.success() => Ok(()),
        Ok(out) => Err(Error::Unavailable(format!("{bin} --version exited with {}", out.status))),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Err(Error::Unavailable(format!(
            "'{bin}' was not found in PATH; install postgresql-client-17 (or run inside the `--target runtime-ops` \
             container image)"
        ))),
        Err(e) => Err(io_err("check PostgreSQL client binary")(e)),
    }
}

fn run_pg_dump(
    conn: &SanitizedPgConn,
    schema: &str,
    dest_file: &Path,
    wal_lsn: Option<String>,
    snapshot_id: Option<&str>,
) -> Result<PgDumpEntry> {
    trk_core::check_slug("schema", schema)?;
    if let Some(snap) = snapshot_id {
        validate_pg_snapshot_id(snap)?;
    }
    check_pg_binary_installed("pg_dump")?;

    let mut cmd = Command::new("pg_dump");
    cmd.arg("--format=custom").arg("--no-owner").arg("--no-privileges").arg(format!("--schema={schema}"));
    if let Some(snap) = snapshot_id {
        cmd.arg(format!("--snapshot={snap}"));
    }
    cmd.arg(format!("--file={}", dest_file.display())).arg(format!("--dbname={}", conn.uri_without_password));
    if let Some(pw) = &conn.password {
        cmd.env("PGPASSWORD", pw);
    }
    if conn.force_verify_full {
        cmd.env("PGSSLMODE", "verify-full");
    }

    let out = cmd.output().map_err(|e| {
        if e.kind() == std::io::ErrorKind::NotFound {
            Error::Unavailable(
                "'pg_dump' was not found in PATH; install postgresql-client-17 (or run inside the `--target \
                 runtime-ops` container image)"
                    .into(),
            )
        } else {
            io_err("execute pg_dump")(e)
        }
    })?;
    if !out.status.success() {
        let stderr = trk_core::redact::text(&String::from_utf8_lossy(&out.stderr));
        return Err(Error::Unavailable(format!("pg_dump failed ({}): {}", out.status, stderr.trim())));
    }
    let meta = lstat_regular_file(dest_file)?;
    if meta.len() == 0 {
        return Err(Error::Unavailable("pg_dump produced an empty catalog.pgdump file".into()));
    }
    File::open(dest_file).and_then(|f| f.sync_all()).map_err(io_err("fsync catalog.pgdump"))?;
    let (bytes, blake3) = stream_hash_file(dest_file)?;
    Ok(PgDumpEntry { file: PG_DUMP_FILE.into(), bytes, blake3, wal_lsn, schema: schema.to_owned() })
}

fn run_pg_restore(conn: &SanitizedPgConn, schema: &str, dump_file: &Path) -> Result<()> {
    trk_core::check_slug("schema", schema)?;
    check_pg_binary_installed("pg_restore")?;
    let _ = lstat_regular_file(dump_file)?;

    let mut cmd = Command::new("pg_restore");
    cmd.arg("--single-transaction")
        .arg("--exit-on-error")
        .arg("--no-owner")
        .arg("--no-privileges")
        .arg(format!("--schema={schema}"))
        .arg(format!("--dbname={}", conn.uri_without_password))
        .arg(dump_file);
    if let Some(pw) = &conn.password {
        cmd.env("PGPASSWORD", pw);
    }
    if conn.force_verify_full {
        cmd.env("PGSSLMODE", "verify-full");
    }

    let out = cmd.output().map_err(|e| {
        if e.kind() == std::io::ErrorKind::NotFound {
            Error::Unavailable(
                "'pg_restore' was not found in PATH; install postgresql-client-17 (or run inside the `--target \
                 runtime-ops` container image)"
                    .into(),
            )
        } else {
            io_err("execute pg_restore")(e)
        }
    })?;
    if !out.status.success() {
        let stderr = trk_core::redact::text(&String::from_utf8_lossy(&out.stderr));
        return Err(Error::Unavailable(format!("pg_restore failed ({}): {}", out.status, stderr.trim())));
    }
    Ok(())
}

async fn query_pg_wal_lsn(conn: &mut sqlx::PgConnection) -> Option<String> {
    let sql = "SELECT CASE WHEN pg_is_in_recovery() THEN pg_last_wal_replay_lsn()::text \
               ELSE pg_current_wal_lsn()::text END";
    match sqlx::query_scalar::<_, Option<String>>(sql).fetch_one(conn).await {
        Ok(lsn) => lsn,
        Err(e) => {
            tracing::warn!("could not query PostgreSQL WAL LSN (continuing without wal_lsn): {e}");
            None
        }
    }
}

/// Checks whether a PostgreSQL schema exists and counts ALL objects inside it across `pg_class`
/// (tables, partitioned/foreign tables, views, matviews, sequences, indexes), `pg_proc`, and `pg_type`.
async fn inspect_pg_schema_emptiness(conn: &mut sqlx::PgConnection, schema: &str) -> Result<(bool, i64, i64, i64)> {
    let exists: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = $1)")
        .bind(schema)
        .fetch_one(&mut *conn)
        .await
        .map_err(pg::db)?;
    if !exists {
        return Ok((false, 0, 0, 0));
    }
    let classes: i64 = sqlx::query_scalar(
        "SELECT count(*)::BIGINT FROM pg_class c \
         JOIN pg_namespace n ON n.oid = c.relnamespace \
         WHERE n.nspname = $1",
    )
    .bind(schema)
    .fetch_one(&mut *conn)
    .await
    .map_err(pg::db)?;
    let procs: i64 = sqlx::query_scalar(
        "SELECT count(*)::BIGINT FROM pg_proc p \
         JOIN pg_namespace n ON n.oid = p.pronamespace \
         WHERE n.nspname = $1",
    )
    .bind(schema)
    .fetch_one(&mut *conn)
    .await
    .map_err(pg::db)?;
    let types: i64 = sqlx::query_scalar(
        "SELECT count(*)::BIGINT FROM pg_type t \
         JOIN pg_namespace n ON n.oid = t.typnamespace \
         WHERE n.nspname = $1",
    )
    .bind(schema)
    .fetch_one(&mut *conn)
    .await
    .map_err(pg::db)?;
    Ok((true, classes, procs, types))
}

fn s3_source_meta(cfg: &StoreConfig) -> Option<S3SourceMeta> {
    match cfg.resolved_blobs() {
        BlobBackend::Local => None,
        BlobBackend::S3(s3) => Some(S3SourceMeta { endpoint: s3.endpoint, bucket: s3.bucket, region: s3.region }),
        BlobBackend::Gcs(gcs) => Some(S3SourceMeta {
            endpoint: gcs.endpoint.unwrap_or_else(|| "https://storage.googleapis.com".into()),
            bucket: gcs.bucket,
            region: "gcs".into(),
        }),
        BlobBackend::Azure(az) => Some(S3SourceMeta {
            endpoint: az.endpoint.unwrap_or_else(|| format!("https://{}.blob.core.windows.net", az.account)),
            bucket: az.container,
            region: "azure".into(),
        }),
    }
}

async fn open_cluster_blobs_for_backup(
    cfg: &StoreConfig,
    store_id: &str,
    scratch_root: &Path,
) -> Result<std::sync::Arc<dyn BlobStore>> {
    let blob_backend = cfg.resolved_blobs();
    let prefix = store_id.to_owned();
    let scratch = scratch_root.join("obj-staging");
    match blob_backend {
        BlobBackend::Local => Err(Error::Invalid("cluster mode requires an object-storage blob backend".into())),
        BlobBackend::S3(s3) => {
            let io = blocking(move || ObjectIo::open(&s3, &prefix, &scratch, 0, false)).await?;
            Ok(std::sync::Arc::new(io))
        }
        BlobBackend::Gcs(gcs) => {
            #[cfg(feature = "cloud-storage")]
            {
                let io = blocking(move || ObjectIo::open_gcs(&gcs, &prefix, &scratch, 0)).await?;
                Ok(std::sync::Arc::new(io))
            }
            #[cfg(not(feature = "cloud-storage"))]
            {
                let _ = (gcs, prefix, scratch);
                Err(Error::Unsupported("trk-store was built without the `cloud-storage` feature".into()))
            }
        }
        BlobBackend::Azure(azure) => {
            #[cfg(feature = "cloud-storage")]
            {
                let io = blocking(move || ObjectIo::open_azure(&azure, &prefix, &scratch, 0)).await?;
                Ok(std::sync::Arc::new(io))
            }
            #[cfg(not(feature = "cloud-storage"))]
            {
                let _ = (azure, prefix, scratch);
                Err(Error::Unsupported("trk-store was built without the `cloud-storage` feature".into()))
            }
        }
    }
}

/// Authoritative catalog metadata expectations for verifying downloaded cluster objects.
#[derive(Clone, Debug, Default)]
struct CatalogObjectExpectation {
    expected_bytes: Option<u64>,
    expected_crc32c: Option<u32>,
    expected_blake3: Option<String>,
    expected_plain_zstd_blake3: Option<String>,
}

struct ClusterInventoryItem {
    entry: BackupEntry,
    expect: CatalogObjectExpectation,
}

/// Streams a remote object from `io` into `dst` in bounded range chunks, computing BLAKE3 and CRC32C
/// on the fly and validating against authoritative catalog metadata before recording in `manifest.json`.
fn stream_download_and_verify_object(
    io: &dyn BlobStore,
    remote_path: &str,
    dst: &Path,
    expect: &CatalogObjectExpectation,
) -> Result<(u64, String)> {
    let size = io.size(remote_path)?;
    if let Some(exp_len) = expect.expected_bytes
        && size != exp_len
    {
        return Err(Error::Corrupt(format!(
            "remote object '{remote_path}' has size {size} bytes, catalog expects {exp_len} bytes"
        )));
    }
    if let Ok(meta) = std::fs::symlink_metadata(dst) {
        if meta.file_type().is_symlink() {
            return Err(Error::Invalid(format!("refusing symlink destination {}", dst.display())));
        }
        return Err(Error::Conflict(format!("destination {} already exists", dst.display())));
    }
    let mut writer =
        OpenOptions::new().write(true).create_new(true).open(dst).map_err(io_err("create downloaded object file"))?;
    let mut hasher = blake3::Hasher::new();
    let mut crc = 0u32;
    let mut offset = 0u64;
    while offset < size {
        let end = (offset + OBJECT_STREAM_RANGE_BYTES).min(size);
        let chunks = io.get_ranges(remote_path, &[offset..end])?;
        let data = chunks
            .into_iter()
            .next()
            .ok_or_else(|| Error::Unavailable(format!("empty range read for object '{remote_path}'")))?;
        if data.len() as u64 != end - offset {
            return Err(Error::Corrupt(format!(
                "short read on object '{remote_path}': expected {} bytes, got {}",
                end - offset,
                data.len()
            )));
        }
        for slice in data.chunks(STREAM_BUF_BYTES) {
            hasher.update(slice);
            if expect.expected_crc32c.is_some() {
                crc = crc32c(crc, slice);
            }
            writer.write_all(slice).map_err(io_err("write downloaded object chunk"))?;
        }
        offset = end;
    }
    writer.sync_all().map_err(io_err("fsync downloaded object file"))?;

    let actual_blake3 = hasher.finalize().to_hex().to_string();
    if let Some(exp_crc) = expect.expected_crc32c
        && crc != exp_crc
    {
        return Err(Error::Corrupt(format!(
            "downloaded segment '{remote_path}' failed CRC32C check: computed {crc:#010x}, catalog expects {exp_crc:#010x}"
        )));
    }
    if let Some(exp_b3) = &expect.expected_blake3
        && &actual_blake3 != exp_b3
    {
        return Err(Error::Corrupt(format!(
            "downloaded object '{remote_path}' failed BLAKE3 check: computed {actual_blake3}, catalog expects {exp_b3}"
        )));
    }
    if let Some(exp_plain_b3) = &expect.expected_plain_zstd_blake3 {
        let raw = std::fs::read(dst).map_err(io_err("read downloaded console chunk"))?;
        let plain = zstd::bulk::decompress(&raw, trk_core::console::MAX_CONSOLE_CHUNK_BYTES + 1)
            .map_err(|e| Error::Corrupt(format!("corrupt console chunk '{remote_path}': {e}")))?;
        let plain_b3 = blake3::hash(&plain).to_hex().to_string();
        if &plain_b3 != exp_plain_b3 {
            return Err(Error::Corrupt(format!(
                "downloaded console chunk '{remote_path}' failed decompressed BLAKE3 check: computed {plain_b3}, \
                 catalog expects {exp_plain_b3}"
            )));
        }
    }

    Ok((size, actual_blake3))
}

/// Inventories all live and fork-pinned objects referenced across PostgreSQL catalog tables plus `files/`.
async fn inventory_cluster_objects(
    conn: &mut sqlx::PgConnection,
    io: &std::sync::Arc<dyn BlobStore>,
    store_id: &str,
) -> Result<Vec<ClusterInventoryItem>> {
    let mut by_path: BTreeMap<String, ClusterInventoryItem> = BTreeMap::new();
    let mut insert =
        |path: String, bytes: u64, blake3: String, kind: EntryKind, expect: CatalogObjectExpectation| -> Result<()> {
            validate_rel_path(&path)?;
            by_path
                .entry(path.clone())
                .or_insert(ClusterInventoryItem { entry: BackupEntry { path, bytes, blake3, kind }, expect });
            Ok(())
        };

    // 1. Live and fork-pinned metric segments + `.trkp` pyramid sidecars.
    let part_rows = sqlx::query(
        "SELECT p.path, p.bytes, p.crc32c, p.sidecar, p.sidecar_bytes \
         FROM trk_parts p \
         WHERE p.retired_at IS NULL \
            OR EXISTS ( \
                SELECT 1 FROM trk_lineage_refs lr \
                WHERE lr.parent_run_id = p.run_id AND p.rev_lo <= lr.pinned_snapshot \
            ) \
            OR EXISTS ( \
                SELECT 1 FROM trk_runs r \
                WHERE r.history_parent_id = p.run_id \
                  AND r.deleted_at IS NULL \
                  AND (r.fork_pinned_snapshot IS NULL OR p.rev_lo <= r.fork_pinned_snapshot) \
            ) \
         ORDER BY p.path",
    )
    .fetch_all(&mut *conn)
    .await
    .map_err(pg::db)?;
    for row in &part_rows {
        let path: String = row.try_get("path").map_err(pg::db)?;
        let bytes: i64 = row.try_get("bytes").map_err(pg::db)?;
        let part_crc: i64 = row.try_get("crc32c").map_err(pg::db)?;
        let len = bytes.max(0) as u64;
        insert(
            path,
            len,
            String::new(),
            EntryKind::Segment,
            CatalogObjectExpectation {
                expected_bytes: Some(len),
                expected_crc32c: Some(part_crc as u32),
                ..CatalogObjectExpectation::default()
            },
        )?;
        let sidecar: Option<String> = row.try_get("sidecar").map_err(pg::db)?;
        if let Some(sc) = sidecar {
            let sc_bytes: i64 = row.try_get("sidecar_bytes").map_err(pg::db)?;
            let sc_len = sc_bytes.max(0) as u64;
            insert(
                sc,
                sc_len,
                String::new(),
                EntryKind::Sidecar,
                CatalogObjectExpectation {
                    expected_bytes: (sc_len > 0).then_some(sc_len),
                    ..CatalogObjectExpectation::default()
                },
            )?;
        }
    }

    // 2. Live and fork-pinned auxiliary Parquet tables, profiler traces, and RL rollouts.
    let table_rows = sqlx::query(
        "SELECT t.path, t.bytes \
         FROM trk_tables t \
         WHERE t.retired_at IS NULL \
            OR EXISTS (SELECT 1 FROM trk_lineage_refs lr WHERE lr.parent_run_id = t.run_id) \
            OR EXISTS (SELECT 1 FROM trk_runs r WHERE r.history_parent_id = t.run_id AND r.deleted_at IS NULL) \
         ORDER BY t.path",
    )
    .fetch_all(&mut *conn)
    .await
    .map_err(pg::db)?;
    for row in &table_rows {
        let path: String = row.try_get("path").map_err(pg::db)?;
        let bytes: i64 = row.try_get("bytes").map_err(pg::db)?;
        let len = bytes.max(0) as u64;
        insert(
            path,
            len,
            String::new(),
            EntryKind::Table,
            CatalogObjectExpectation { expected_bytes: Some(len), ..CatalogObjectExpectation::default() },
        )?;
    }

    // 3. Content-addressed blobs (`trk_blobs` + local blob refs on `trk_artifact_versions`).
    let blob_rows = sqlx::query("SELECT org_id, blake3, size FROM trk_blobs ORDER BY org_id, blake3")
        .fetch_all(&mut *conn)
        .await
        .map_err(pg::db)?;
    for row in &blob_rows {
        let org: String = row.try_get("org_id").map_err(pg::db)?;
        let hash: String = row.try_get("blake3").map_err(pg::db)?;
        let size: i64 = row.try_get("size").map_err(pg::db)?;
        let norm = trk_core::artifact::check_blake3(&hash)?;
        let len = size.max(0) as u64;
        insert(
            crate::blobs::blob_path(&org, &norm),
            len,
            norm.clone(),
            EntryKind::Blob,
            CatalogObjectExpectation {
                expected_bytes: Some(len),
                expected_blake3: Some(norm),
                ..CatalogObjectExpectation::default()
            },
        )?;
    }

    let av_rows = sqlx::query(
        "SELECT p.org_id, v.manifest_blob, v.files \
         FROM trk_artifact_versions v \
         JOIN trk_projects p ON p.project_id = v.project_id \
         ORDER BY v.version_id",
    )
    .fetch_all(&mut *conn)
    .await
    .map_err(pg::db)?;
    for row in &av_rows {
        let org: String = row.try_get("org_id").map_err(pg::db)?;
        let manifest_blob: Option<String> = row.try_get("manifest_blob").map_err(pg::db)?;
        if let Some(mb) = manifest_blob
            && let Ok(norm) = trk_core::artifact::check_blake3(&mb)
        {
            insert(
                crate::blobs::blob_path(&org, &norm),
                0,
                norm.clone(),
                EntryKind::Blob,
                CatalogObjectExpectation { expected_blake3: Some(norm), ..CatalogObjectExpectation::default() },
            )?;
        }
        let sqlx::types::Json(files): sqlx::types::Json<Vec<ArtifactFile>> = row.try_get("files").map_err(pg::db)?;
        for f in files {
            if f.uri.is_none()
                && let Some(h) = f.blake3
                && let Ok(norm) = trk_core::artifact::check_blake3(&h)
            {
                insert(
                    crate::blobs::blob_path(&org, &norm),
                    f.size,
                    norm.clone(),
                    EntryKind::Blob,
                    CatalogObjectExpectation {
                        expected_bytes: Some(f.size),
                        expected_blake3: Some(norm),
                        ..CatalogObjectExpectation::default()
                    },
                )?;
            }
        }
    }

    // 4. Compressed console log chunks (`trk_console_chunks`).
    let log_rows = sqlx::query("SELECT path, bytes, blake3 FROM trk_console_chunks ORDER BY path")
        .fetch_all(&mut *conn)
        .await
        .map_err(pg::db)?;
    for row in &log_rows {
        let path: String = row.try_get("path").map_err(pg::db)?;
        let bytes: i64 = row.try_get("bytes").map_err(pg::db)?;
        let plain_b3: String = row.try_get("blake3").map_err(pg::db)?;
        let len = bytes.max(0) as u64;
        insert(
            path,
            len,
            String::new(),
            EntryKind::Log,
            CatalogObjectExpectation {
                expected_bytes: (len > 0).then_some(len),
                expected_plain_zstd_blake3: (!plain_b3.is_empty()).then_some(plain_b3),
                ..CatalogObjectExpectation::default()
            },
        )?;
    }

    // 5. Run files (`files/`) and bucket `store.json` marker via list/exists (zero object GET egress).
    let io_list = io.clone();
    let expected_marker_len = store_id.len() as u64;
    let (run_files, has_marker) = blocking(move || Ok((io_list.list("files")?, io_list.exists("store.json")?))).await?;
    for (path, bytes, _) in run_files {
        insert(
            path,
            bytes,
            String::new(),
            EntryKind::File,
            CatalogObjectExpectation { expected_bytes: Some(bytes), ..CatalogObjectExpectation::default() },
        )?;
    }
    if has_marker {
        let marker_hash = blake3::hash(store_id.as_bytes()).to_hex().to_string();
        insert(
            "store.json".into(),
            expected_marker_len,
            marker_hash.clone(),
            EntryKind::Marker,
            CatalogObjectExpectation {
                expected_bytes: Some(expected_marker_len),
                expected_blake3: Some(marker_hash),
                ..CatalogObjectExpectation::default()
            },
        )?;
    }

    Ok(by_path.into_values().collect())
}

// ------------------------------------------------------------------------------------ backup_store

/// Creates a consistent, BLAKE3-verified point-in-time backup of `cfg` into `opts.output`.
pub async fn backup_store(cfg: &StoreConfig, opts: BackupOptions) -> Result<BackupReport> {
    let objects_mode = match (cfg.mode, opts.objects_mode) {
        (Mode::Cluster, Some(ObjectsMode::Embedded)) => {
            return Err(Error::Invalid(
                "--objects embedded is not valid for --mode cluster; use --objects manifest-only or --objects download"
                    .into(),
            ));
        }
        (Mode::Cluster, Some(m)) => m,
        (Mode::Cluster, None) => ObjectsMode::ManifestOnly,
        (_, Some(ObjectsMode::Embedded) | None) => ObjectsMode::Embedded,
        (m, Some(other)) => {
            return Err(Error::Invalid(format!(
                "--objects {} is only valid for --mode cluster (--mode {} always embeds local files)",
                other.as_str(),
                m.as_str()
            )));
        }
    };
    if opts.skip_pg_dump && !matches!(cfg.mode, Mode::Cluster | Mode::Local) {
        return Err(Error::Invalid(format!(
            "--skip-pg-dump is only supported for PostgreSQL modes (got --mode {})",
            cfg.mode.as_str()
        )));
    }
    if cfg.mode == Mode::Local && opts.skip_pg_dump {
        return Err(Error::Invalid("--skip-pg-dump is only supported for --mode cluster PITR pairings".into()));
    }

    let mut guard = OutputDirGuard::prepare_backup_output(&opts.output, opts.dry_run)?;
    let output = opts.output.clone();
    let dry_run = opts.dry_run;

    let (store_id, catalog_seq, wal_lsn, pg_dump, s3_source, mut entries) = match cfg.mode {
        Mode::File => {
            let out_for_files = output.clone();
            let data = cfg.data.clone();
            let (id, seq, items) = blocking(move || {
                let id = read_local_identity(&data, Mode::File)?;
                // 1. Copy `wal/` BEFORE `catalog/` so concurrent seal retirement cannot leave a gap.
                let mut all = snapshot_data_subdir(&data, "wal", &out_for_files, dry_run, true)?;
                // 2. Snapshot `catalog/` checking both `CURRENT` generation and `.log` size/mtime stability.
                let (generation, cat_entries, cat_state) = snapshot_file_catalog(&data, &out_for_files, dry_run)?;
                all.extend(cat_entries);
                // 3. Copy immutable/data directories AFTER `catalog/`, then verify & backfill every
                //    immutable object referenced by `cat_state`.
                for dir in ["segments", "tables", "files", "blobs", "logs"] {
                    all.extend(snapshot_data_subdir(&data, dir, &out_for_files, dry_run, false)?);
                }
                verify_and_backfill_catalog_objects(&cat_state, &data, &out_for_files, dry_run, &mut all)?;
                all.push(snapshot_marker_file(&data, &out_for_files, dry_run)?);
                Ok((id.store_id, Some(generation), all))
            })
            .await?;
            (id, seq, None, None, None, items)
        }
        Mode::Sqlite => {
            #[cfg(feature = "sqlite")]
            {
                let data = cfg.data.clone();
                let out_for_wal = output.clone();
                let (id, mut all) = blocking(move || {
                    let id = read_local_identity(&data, Mode::Sqlite)?;
                    let wal_entries = snapshot_data_subdir(&data, "wal", &out_for_wal, dry_run, true)?;
                    Ok((id, wal_entries))
                })
                .await?;
                let (epoch, cat_entry, cat_state) =
                    snapshot_sqlite_catalog(cfg, &id.store_id, &output, dry_run).await?;
                all.push(cat_entry);
                let data = cfg.data.clone();
                let out_for_rest = output.clone();
                let all = blocking(move || {
                    for dir in ["segments", "tables", "files", "blobs", "logs"] {
                        all.extend(snapshot_data_subdir(&data, dir, &out_for_rest, dry_run, false)?);
                    }
                    verify_and_backfill_catalog_objects(&cat_state, &data, &out_for_rest, dry_run, &mut all)?;
                    all.push(snapshot_marker_file(&data, &out_for_rest, dry_run)?);
                    Ok(all)
                })
                .await?;
                (id.store_id, epoch, None, None, None, all)
            }
            #[cfg(not(feature = "sqlite"))]
            {
                return Err(Error::Unsupported("trk-store was built without the `sqlite` feature".into()));
            }
        }
        Mode::Local => {
            let pg_conn = sanitize_pg_url(&cfg.database_url)?;
            blocking(|| check_pg_binary_installed("pg_dump")).await?;

            let data = cfg.data.clone();
            let out_for_wal = output.clone();
            let (id, mut all) = blocking(move || {
                let id = read_local_identity(&data, Mode::Local)?;
                let wal_entries = snapshot_data_subdir(&data, "wal", &out_for_wal, dry_run, true)?;
                Ok((id, wal_entries))
            })
            .await?;

            let pool = pg::connect(&cfg.database_url, cfg.database_schema.as_deref(), false).await?;
            let mut conn = pool.acquire().await.map_err(pg::db)?;
            sqlx::query("BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
                .execute(&mut *conn)
                .await
                .map_err(pg::db)?;
            let exported_snapshot: Option<String> = if dry_run {
                None
            } else {
                Some(sqlx::query_scalar("SELECT pg_export_snapshot()").fetch_one(&mut *conn).await.map_err(pg::db)?)
            };
            let effective_schema: String = match &cfg.database_schema {
                Some(s) => s.clone(),
                None => {
                    sqlx::query_scalar("SELECT current_schema()::text").fetch_one(&mut *conn).await.map_err(pg::db)?
                }
            };
            trk_core::check_slug("schema", &effective_schema)?;
            let row = sqlx::query("SELECT store_id, catalog_seq FROM trk_instance WHERE id = 1")
                .fetch_optional(&mut *conn)
                .await
                .map_err(pg::db)?
                .ok_or_else(|| Error::NotFound(format!("no catalog initialized in schema '{effective_schema}'")))?;
            let db_store_id: Option<String> = row.try_get("store_id").map_err(pg::db)?;
            let catalog_seq: i64 = row.try_get("catalog_seq").unwrap_or(0);
            if db_store_id.as_deref() != Some(id.store_id.as_str()) {
                let _ = sqlx::query("ROLLBACK").execute(&mut *conn).await;
                return Err(Error::Conflict(format!(
                    "PostgreSQL trk_instance.store_id ({db_store_id:?}) does not match {}/store.json ('{}')",
                    cfg.data.display(),
                    id.store_id
                )));
            }
            let lsn = query_pg_wal_lsn(&mut conn).await;

            // Keep the `REPEATABLE READ READ ONLY` transaction open while `pg_dump --snapshot=<id>` runs!
            let dump_res = if dry_run {
                Ok(None)
            } else {
                let dump_dst = output.join(PG_DUMP_FILE);
                let lsn_clone = lsn.clone();
                let schema_clone = effective_schema.clone();
                let snap = exported_snapshot.clone();
                blocking(move || run_pg_dump(&pg_conn, &schema_clone, &dump_dst, lsn_clone, snap.as_deref()))
                    .await
                    .map(Some)
            };
            let _ = sqlx::query("COMMIT").execute(&mut *conn).await;
            drop(conn);
            pool.close().await;
            let dump_entry = dump_res?;

            let data = cfg.data.clone();
            let out_for_rest = output.clone();
            let rest = blocking(move || {
                let mut items = vec![];
                for dir in ["segments", "tables", "files", "blobs", "logs"] {
                    items.extend(snapshot_data_subdir(&data, dir, &out_for_rest, dry_run, false)?);
                }
                items.push(snapshot_marker_file(&data, &out_for_rest, dry_run)?);
                Ok(items)
            })
            .await?;
            all.extend(rest);
            (id.store_id, Some(catalog_seq), lsn, dump_entry, None, all)
        }
        Mode::Cluster => {
            let pg_conn = sanitize_pg_url(&cfg.database_url)?;
            if !opts.skip_pg_dump {
                blocking(|| check_pg_binary_installed("pg_dump")).await?;
            }
            let schema = cfg.database_schema.as_deref().unwrap_or(cluster::DEFAULT_SCHEMA).to_owned();
            trk_core::check_slug("schema", &schema)?;

            // Open a single dedicated `REPEATABLE READ READ ONLY` transaction, export its MVCC snapshot ID,
            // run ALL catalog metadata + inventory queries inside it, and keep it open while `pg_dump`
            // attaches to `--snapshot=<id>` so the dump and object inventory share one exact MVCC snapshot!
            let pool = pg::connect(&cfg.database_url, Some(&schema), false).await?;
            let mut conn = pool.acquire().await.map_err(pg::db)?;
            sqlx::query("BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
                .execute(&mut *conn)
                .await
                .map_err(pg::db)?;
            let exported_snapshot: Option<String> = if opts.skip_pg_dump || dry_run {
                None
            } else {
                Some(sqlx::query_scalar("SELECT pg_export_snapshot()").fetch_one(&mut *conn).await.map_err(pg::db)?)
            };

            let tx_res: Result<(
                String,
                i64,
                Option<String>,
                Option<PgDumpEntry>,
                std::sync::Arc<dyn BlobStore>,
                OutputDirGuard,
                Vec<ClusterInventoryItem>,
            )> = async {
                let row = sqlx::query("SELECT store_id, catalog_seq FROM trk_instance WHERE id = 1")
                    .fetch_optional(&mut *conn)
                    .await
                    .map_err(pg::db)?
                    .ok_or_else(|| Error::NotFound(format!("no cluster store initialized in schema '{schema}'")))?;
                let store_id: String = row
                    .try_get::<Option<String>, _>("store_id")
                    .map_err(pg::db)?
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| Error::NotFound(format!("cluster schema '{schema}' has no store_id")))?;
                let catalog_seq: i64 = row.try_get("catalog_seq").unwrap_or(0);

                if cfg.data.join("store.json").exists() {
                    let local_id = read_local_identity(&cfg.data, Mode::Cluster)?;
                    if local_id.store_id != store_id {
                        return Err(Error::Conflict(format!(
                            "local {}/store.json ('{}') does not match cluster database store_id ('{store_id}')",
                            cfg.data.display(),
                            local_id.store_id
                        )));
                    }
                }

                let lsn = query_pg_wal_lsn(&mut conn).await;
                let scratch_guard = OutputDirGuard::new_temp_dir("trk-cluster-bkp")?;
                let io = open_cluster_blobs_for_backup(cfg, &store_id, &scratch_guard.path).await?;
                let inventoried = inventory_cluster_objects(&mut conn, &io, &store_id).await?;

                let dump_entry = if opts.skip_pg_dump || dry_run {
                    None
                } else {
                    let dump_dst = output.join(PG_DUMP_FILE);
                    let lsn_clone = lsn.clone();
                    let schema_clone = schema.clone();
                    let snap = exported_snapshot.clone();
                    Some(
                        blocking(move || run_pg_dump(&pg_conn, &schema_clone, &dump_dst, lsn_clone, snap.as_deref()))
                            .await?,
                    )
                };
                Ok((store_id, catalog_seq, lsn, dump_entry, io, scratch_guard, inventoried))
            }
            .await;

            let _ = sqlx::query("COMMIT").execute(&mut *conn).await;
            drop(conn);
            pool.close().await;

            let (store_id, catalog_seq, lsn, dump_entry, io, _scratch_guard, mut inventoried) = tx_res?;

            if objects_mode == ObjectsMode::Download && !dry_run {
                let out_objects_root = output.join("objects");
                std::fs::create_dir_all(&out_objects_root).map_err(io_err("create backup objects directory"))?;
                for item in &mut inventoried {
                    let remote_path = item.entry.path.clone();
                    let expect = item.expect.clone();
                    let dst = create_rel_parent_dirs(&out_objects_root, &remote_path)?;
                    let io_dl = io.clone();
                    let (bytes, blake3) =
                        blocking(move || stream_download_and_verify_object(&*io_dl, &remote_path, &dst, &expect))
                            .await?;
                    item.entry.bytes = bytes;
                    item.entry.blake3 = blake3;
                }
            }

            let entries: Vec<BackupEntry> = inventoried.into_iter().map(|i| i.entry).collect();
            (store_id, Some(catalog_seq), lsn, dump_entry, s3_source_meta(cfg), entries)
        }
    };

    entries.sort_by(|a, b| a.path.cmp(&b.path));
    let mut seen = HashSet::with_capacity(entries.len());
    for e in &entries {
        validate_rel_path(&e.path)?;
        if !seen.insert(e.path.as_str()) {
            return Err(Error::Corrupt(format!("duplicate backup entry path '{}'", e.path)));
        }
    }

    let pg_bytes = pg_dump.as_ref().map_or(0, |d| d.bytes);
    let pg_files = usize::from(pg_dump.is_some());
    let total_files = entries.len() + pg_files;
    let total_bytes = entries.iter().map(|e| e.bytes).sum::<u64>() + pg_bytes;

    let manifest = BackupManifest {
        format_version: BACKUP_FORMAT_VERSION,
        created_at_ms: now_ms(),
        trk_version: env!("CARGO_PKG_VERSION").to_owned(),
        mode: cfg.mode.as_str().to_owned(),
        store_id,
        catalog_seq,
        wal_lsn,
        pg_dump,
        objects_mode,
        s3_source,
        entries,
    };

    if !dry_run {
        let out_for_sync = output.clone();
        let mut json_bytes =
            serde_json::to_vec_pretty(&manifest).map_err(|e| Error::Invalid(format!("serialize manifest: {e}")))?;
        json_bytes.push(b'\n');
        blocking(move || {
            sync_tree_dirs(&out_for_sync)?;
            // Write `manifest.json` LAST via temp-file + fsync + atomic rename + parent dir fsync.
            log::replace(&out_for_sync.join(MANIFEST_FILE), &json_bytes)
        })
        .await?;
        if let Some(g) = &mut guard {
            g.commit();
        }
    }

    Ok(BackupReport { output, manifest, total_files, total_bytes, dry_run })
}

// ---------------------------------------------------------------------------------- verify_backup

/// Offline-verifies a backup directory's `manifest.json`, path safety, symlink absence, file sizes,
/// and streaming 64 KiB BLAKE3 checksums.
pub fn verify_backup(backup_dir: &Path) -> Result<VerifyReport> {
    let root_meta = std::fs::symlink_metadata(backup_dir).map_err(|e| {
        if e.kind() == std::io::ErrorKind::NotFound {
            Error::NotFound(format!("backup directory {} does not exist", backup_dir.display()))
        } else {
            io_err("stat backup directory")(e)
        }
    })?;
    if root_meta.file_type().is_symlink() {
        return Err(Error::Invalid(format!("refusing symlink backup directory {}", backup_dir.display())));
    }
    if !root_meta.file_type().is_dir() {
        return Err(Error::Invalid(format!("backup path {} is not a directory", backup_dir.display())));
    }

    let manifest_path = backup_dir.join(MANIFEST_FILE);
    let manifest_meta = std::fs::symlink_metadata(&manifest_path).map_err(|e| {
        if e.kind() == std::io::ErrorKind::NotFound {
            Error::NotFound(format!("missing {} in {}", MANIFEST_FILE, backup_dir.display()))
        } else {
            io_err("stat manifest.json")(e)
        }
    })?;
    if manifest_meta.file_type().is_symlink() {
        return Err(Error::Corrupt(format!("refusing symlink {}", manifest_path.display())));
    }
    if !manifest_meta.file_type().is_file() {
        return Err(Error::Corrupt(format!("{} is not a regular file", manifest_path.display())));
    }

    let raw_manifest = std::fs::read(&manifest_path).map_err(io_err("read manifest.json"))?;
    let manifest: BackupManifest = serde_json::from_slice(&raw_manifest)
        .map_err(|e| Error::Corrupt(format!("unreadable {}: {e}", manifest_path.display())))?;
    if manifest.format_version != BACKUP_FORMAT_VERSION {
        return Err(Error::Unsupported(format!(
            "unsupported backup manifest format_version {} (expected {BACKUP_FORMAT_VERSION})",
            manifest.format_version
        )));
    }
    let parsed_mode = Mode::parse(&manifest.mode)
        .ok_or_else(|| Error::Corrupt(format!("unknown store mode '{}' in manifest.json", manifest.mode)))?;
    if manifest.store_id.is_empty() {
        return Err(Error::Corrupt("manifest.json has an empty store_id".into()));
    }

    let mut report = VerifyReport {
        backup_dir: backup_dir.to_owned(),
        ok: true,
        mode: manifest.mode.clone(),
        store_id: manifest.store_id.clone(),
        objects_mode: manifest.objects_mode,
        verified_files: 0,
        verified_bytes: 0,
        pg_dump_verified: false,
        missing: vec![],
        corrupt: vec![],
        size_mismatches: vec![],
        extra_files: vec![],
        invalid_paths: vec![],
        symlinks: vec![],
        problems: vec![],
        manifest: manifest.clone(),
    };

    match (parsed_mode, manifest.objects_mode) {
        (Mode::File | Mode::Sqlite | Mode::Local, ObjectsMode::Embedded) => {}
        (Mode::Cluster, ObjectsMode::ManifestOnly | ObjectsMode::Download) => {}
        (m, om) => {
            report.problems.push(format!(
                "incompatible objects_mode '{}' for store mode '{}'",
                om.as_str(),
                m.as_str()
            ));
        }
    }

    // 1. Walk `backup_dir` top-down without following symlinks to discover all on-disk files & symlinks.
    let mut disk_files: BTreeSet<String> = BTreeSet::new();
    let mut symlink_set: BTreeSet<String> = BTreeSet::new();
    let mut stack: Vec<(PathBuf, String)> = vec![(backup_dir.to_owned(), String::new())];
    while let Some((dir_path, rel_prefix)) = stack.pop() {
        for entry in std::fs::read_dir(&dir_path).map_err(io_err("scan backup directory"))? {
            let entry = entry.map_err(io_err("read backup directory entry"))?;
            let name_os = entry.file_name();
            let Some(name) = name_os.to_str() else {
                report.problems.push(format!("non-UTF-8 entry in {}", dir_path.display()));
                continue;
            };
            let child_path = dir_path.join(name);
            let child_rel = if rel_prefix.is_empty() { name.to_owned() } else { format!("{rel_prefix}/{name}") };
            let meta = std::fs::symlink_metadata(&child_path).map_err(io_err("stat backup entry"))?;
            if meta.file_type().is_symlink() {
                symlink_set.insert(child_rel.clone());
                report.symlinks.push(child_rel.clone());
                report.problems.push(format!("symlink forbidden in backup directory: {child_rel}"));
            } else if meta.file_type().is_dir() {
                stack.push((child_path, child_rel));
            } else if meta.file_type().is_file() {
                disk_files.insert(child_rel);
            } else {
                report.problems.push(format!("unsupported special file in backup directory: {child_rel}"));
            }
        }
    }
    report.symlinks.sort();

    let under_symlink = |rel: &str, symlinks: &BTreeSet<String>| -> bool {
        symlinks.contains(rel)
            || symlinks.iter().any(|s| rel.strip_prefix(s.as_str()).is_some_and(|rest| rest.starts_with('/')))
    };

    let mut expected_disk_files: HashSet<String> = HashSet::new();
    expected_disk_files.insert(MANIFEST_FILE.to_owned());

    // 2. Verify `pg_dump` file if present (required in `local` mode).
    if parsed_mode == Mode::Local && manifest.pg_dump.is_none() {
        report.missing.push(PG_DUMP_FILE.into());
        report.problems.push("local-mode backup manifest is missing pg_dump entry".into());
    }
    if let Some(pg_entry) = &manifest.pg_dump {
        if let Err(e) = validate_rel_path(&pg_entry.file) {
            report.invalid_paths.push(pg_entry.file.clone());
            report.problems.push(format!("invalid pg_dump path '{}': {e}", pg_entry.file));
        } else if pg_entry.file == MANIFEST_FILE {
            report.invalid_paths.push(pg_entry.file.clone());
            report.problems.push("pg_dump file cannot alias manifest.json".into());
        } else {
            expected_disk_files.insert(pg_entry.file.clone());
            if check_blake3_lower(&pg_entry.blake3).is_err() {
                report.corrupt.push(pg_entry.file.clone());
                report.problems.push(format!("invalid BLAKE3 digest in manifest for '{}'", pg_entry.file));
            } else if !under_symlink(&pg_entry.file, &symlink_set) {
                let full = backup_dir.join(&pg_entry.file);
                match stream_hash_file(&full) {
                    Ok((actual_bytes, actual_hash)) => {
                        let mut entry_ok = true;
                        if actual_bytes != pg_entry.bytes {
                            entry_ok = false;
                            report.size_mismatches.push(pg_entry.file.clone());
                            report.problems.push(format!(
                                "size mismatch for '{}': expected {} bytes, found {}",
                                pg_entry.file, pg_entry.bytes, actual_bytes
                            ));
                        }
                        if actual_hash != pg_entry.blake3 {
                            entry_ok = false;
                            report.corrupt.push(pg_entry.file.clone());
                            report.problems.push(format!(
                                "BLAKE3 mismatch for '{}': expected {}, computed {}",
                                pg_entry.file, pg_entry.blake3, actual_hash
                            ));
                        }
                        if entry_ok {
                            report.pg_dump_verified = true;
                            report.verified_files += 1;
                            report.verified_bytes += actual_bytes;
                        }
                    }
                    Err(Error::NotFound(_)) => {
                        report.missing.push(pg_entry.file.clone());
                        report.problems.push(format!("missing pg_dump file '{}'", pg_entry.file));
                    }
                    Err(e) => {
                        report.corrupt.push(pg_entry.file.clone());
                        report.problems.push(format!("cannot verify '{}': {e}", pg_entry.file));
                    }
                }
            }
        }
    }

    // 3. Validate all manifest entries, checking path safety, uniqueness, size, and streaming BLAKE3.
    let mut seen_entry_paths: HashSet<String> = HashSet::with_capacity(manifest.entries.len());
    let mut marker_verified_on_disk = false;
    for entry in &manifest.entries {
        if let Err(e) = validate_rel_path(&entry.path) {
            report.invalid_paths.push(entry.path.clone());
            report.problems.push(format!("invalid manifest entry path '{}': {e}", entry.path));
            continue;
        }
        if !seen_entry_paths.insert(entry.path.clone()) {
            report.invalid_paths.push(entry.path.clone());
            report.problems.push(format!("duplicate manifest entry path '{}'", entry.path));
            continue;
        }
        let disk_rel = match manifest.objects_mode {
            ObjectsMode::Download => format!("objects/{}", entry.path),
            ObjectsMode::Embedded | ObjectsMode::ManifestOnly => entry.path.clone(),
        };
        if manifest.objects_mode != ObjectsMode::ManifestOnly
            && (disk_rel == MANIFEST_FILE
                || manifest.pg_dump.as_ref().is_some_and(|pg_entry| pg_entry.file == disk_rel))
        {
            report.invalid_paths.push(entry.path.clone());
            report.problems.push(format!("manifest entry '{}' collides with backup metadata file", entry.path));
            continue;
        }

        if manifest.objects_mode == ObjectsMode::ManifestOnly {
            if !entry.blake3.is_empty() && check_blake3_lower(&entry.blake3).is_err() {
                report.corrupt.push(entry.path.clone());
                report.problems.push(format!("invalid BLAKE3 format on manifest-only entry '{}'", entry.path));
            }
            continue;
        }

        expected_disk_files.insert(disk_rel.clone());
        if check_blake3_lower(&entry.blake3).is_err() {
            report.corrupt.push(disk_rel.clone());
            report.problems.push(format!("invalid BLAKE3 digest in manifest for '{disk_rel}'"));
            continue;
        }
        if under_symlink(&disk_rel, &symlink_set) {
            continue;
        }

        let full = backup_dir.join(&disk_rel);
        match stream_hash_file(&full) {
            Ok((actual_bytes, actual_hash)) => {
                let mut entry_ok = true;
                if actual_bytes != entry.bytes {
                    entry_ok = false;
                    report.size_mismatches.push(disk_rel.clone());
                    report.problems.push(format!(
                        "size mismatch for '{disk_rel}': expected {} bytes, found {actual_bytes}",
                        entry.bytes
                    ));
                }
                if actual_hash != entry.blake3 {
                    entry_ok = false;
                    report.corrupt.push(disk_rel.clone());
                    report.problems.push(format!(
                        "BLAKE3 mismatch for '{disk_rel}': expected {}, computed {actual_hash}",
                        entry.blake3
                    ));
                }
                if entry_ok {
                    report.verified_files += 1;
                    report.verified_bytes += actual_bytes;
                    if manifest.objects_mode == ObjectsMode::Embedded && entry.path == "store.json" {
                        marker_verified_on_disk = true;
                    }
                }
            }
            Err(Error::NotFound(_)) => {
                report.missing.push(disk_rel.clone());
                report.problems.push(format!("missing backup file '{disk_rel}'"));
            }
            Err(e) => {
                report.corrupt.push(disk_rel.clone());
                report.problems.push(format!("cannot verify '{disk_rel}': {e}"));
            }
        }
    }

    // 4. Verify required structural files and `store.json` identity consistency for embedded backups.
    if manifest.objects_mode == ObjectsMode::Embedded {
        if !seen_entry_paths.contains("store.json") {
            report.missing.push("store.json".into());
            report.problems.push("embedded backup manifest is missing required 'store.json' entry".into());
        } else if marker_verified_on_disk {
            match std::fs::read(backup_dir.join("store.json"))
                .ok()
                .and_then(|b| serde_json::from_slice::<Identity>(&b).ok())
            {
                Some(id) => {
                    if id.store_id != manifest.store_id {
                        report.corrupt.push("store.json".into());
                        report.problems.push(format!(
                            "store.json store_id ('{}') does not match manifest.json ('{}')",
                            id.store_id, manifest.store_id
                        ));
                    }
                    if id.mode != parsed_mode {
                        report.corrupt.push("store.json".into());
                        report.problems.push(format!(
                            "store.json mode ('{}') does not match manifest.json ('{}')",
                            id.mode.as_str(),
                            manifest.mode
                        ));
                    }
                }
                None => {
                    report.corrupt.push("store.json".into());
                    report.problems.push("backed-up store.json is not valid JSON".into());
                }
            }
        }
        if parsed_mode == Mode::Sqlite && !seen_entry_paths.contains("catalog.db") {
            report.missing.push("catalog.db".into());
            report.problems.push("sqlite backup manifest is missing required 'catalog.db' entry".into());
        }
    }

    // 5. Flag any unexpected extra files inside `backup_dir`.
    for disk_rel in disk_files {
        if !expected_disk_files.contains(&disk_rel) {
            report.extra_files.push(disk_rel.clone());
            report.problems.push(format!("unexpected extra file in backup directory: {disk_rel}"));
        }
    }

    report.ok = report.missing.is_empty()
        && report.corrupt.is_empty()
        && report.size_mismatches.is_empty()
        && report.extra_files.is_empty()
        && report.invalid_paths.is_empty()
        && report.symlinks.is_empty()
        && report.problems.is_empty();
    Ok(report)
}

// --------------------------------------------------------------------------------- restore_backup

fn verify_empty_target_dir(target_data: &Path) -> Result<bool> {
    ensure_no_symlink_ancestors(target_data)?;
    match std::fs::symlink_metadata(target_data) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                return Err(Error::Invalid(format!("refusing symlink restore target {}", target_data.display())));
            }
            if !meta.file_type().is_dir() {
                return Err(Error::Invalid(format!("restore target {} is not a directory", target_data.display())));
            }
            if std::fs::read_dir(target_data).map_err(io_err("inspect restore target directory"))?.next().is_some() {
                return Err(Error::Conflict(format!(
                    "restore target directory {} is not empty; restore refuses to overwrite existing files",
                    target_data.display()
                )));
            }
            Ok(true)
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(io_err("stat restore target directory")(e)),
    }
}

/// Atomically restores all embedded files from `backup_dir` into `target.data` (plus any external
/// `sqlite_path` guarded by `ExternalSqliteGuard`), syncing all data files and subdirectories
/// BEFORE committing `store.json` as the final atomic marker.
fn restore_embedded_files(
    backup_dir: &Path,
    target: &StoreConfig,
    manifest: &BackupManifest,
    existed_empty: bool,
) -> Result<(OutputDirGuard, ExternalSqliteGuard)> {
    let custom_sqlite_target = match &target.backends.catalog {
        CatalogBackend::Sqlite { path: Some(p) } if p != &target.data.join("catalog.db") => Some(p.clone()),
        _ => None,
    };
    let ext_sqlite_guard = ExternalSqliteGuard::new(custom_sqlite_target.clone());

    let copy_into_root = |root: &Path| -> Result<()> {
        let mut deferred_marker: Option<&BackupEntry> = None;
        for entry in &manifest.entries {
            if entry.path == "store.json" {
                deferred_marker = Some(entry);
                continue;
            }
            let src = backup_dir.join(&entry.path);
            let dst = if entry.path == "catalog.db"
                && let Some(custom) = &custom_sqlite_target
            {
                if let Some(parent) = custom.parent().filter(|p| !p.as_os_str().is_empty()) {
                    ensure_no_symlink_ancestors(parent)?;
                    std::fs::create_dir_all(parent).map_err(io_err("create custom SQLite parent directory"))?;
                }
                custom.clone()
            } else {
                create_rel_parent_dirs(root, &entry.path)?
            };
            let (bytes, blake3) = stream_copy_and_hash(&src, &dst)?;
            if bytes != entry.bytes || blake3 != entry.blake3 {
                return Err(Error::Corrupt(format!("concurrent corruption detected while restoring '{}'", entry.path)));
            }
            if entry.path == "catalog.db"
                && let Some(custom) = &custom_sqlite_target
                && let Some(parent) = custom.parent().filter(|p| !p.as_os_str().is_empty())
            {
                log::sync_dir(parent)?;
            }
        }
        for d in DATA_DIRS {
            std::fs::create_dir_all(root.join(d)).map_err(io_err("create store subdirectory"))?;
        }
        // Sync all subdirectories and data files BEFORE writing `store.json` very last!
        sync_tree_dirs(root)?;
        if let Some(marker) = deferred_marker {
            let raw = std::fs::read(backup_dir.join(&marker.path)).map_err(io_err("read backed-up store.json"))?;
            if raw.len() as u64 != marker.bytes || blake3::hash(&raw).to_hex().as_str() != marker.blake3 {
                return Err(Error::Corrupt("store.json changed during restore".into()));
            }
            // `log::replace` writes `store.json.tmp`, `sync_all`s it, atomically renames to
            // `store.json`, and `sync_dir`s `root` as the final commit marker.
            log::replace(&root.join("store.json"), &raw)?;
        }
        Ok(())
    };

    if existed_empty {
        let mut guard = OutputDirGuard { path: target.data.clone(), remove_root: false, committed: false };
        copy_into_root(&target.data)?;
        guard.commit();
        let rollback_guard = OutputDirGuard { path: target.data.clone(), remove_root: false, committed: false };
        Ok((rollback_guard, ext_sqlite_guard))
    } else {
        let parent = target.data.parent().filter(|p| !p.as_os_str().is_empty()).unwrap_or_else(|| Path::new("."));
        ensure_no_symlink_ancestors(parent)?;
        std::fs::create_dir_all(parent).map_err(io_err("create parent of restore target directory"))?;
        let nonce = STAGING_NONCE.fetch_add(1, Relaxed);
        let stage_name = format!(".trk-restore-staging-{}-{:x}-{nonce}", std::process::id(), now_ms());
        let stage_dir = parent.join(stage_name);
        std::fs::create_dir(&stage_dir).map_err(io_err("create restore staging directory"))?;
        let mut stage_guard = OutputDirGuard { path: stage_dir.clone(), remove_root: true, committed: false };

        copy_into_root(&stage_dir)?;
        std::fs::rename(&stage_dir, &target.data).map_err(io_err("promote staged restore directory"))?;
        log::sync_dir(parent)?;
        stage_guard.commit();

        let rollback_guard = OutputDirGuard { path: target.data.clone(), remove_root: true, committed: false };
        Ok((rollback_guard, ext_sqlite_guard))
    }
}

struct PgRestorePlan {
    pg_conn: SanitizedPgConn,
    target_schema: String,
    target_schema_existed_before: bool,
    dump_entry: PgDumpEntry,
}

async fn rollback_pg_schema(database_url: &str, plan: &PgRestorePlan) {
    let Ok(pool) = pg::connect(database_url, None, false).await else { return };
    if plan.target_schema != plan.dump_entry.schema {
        let drop_dump = format!("DROP SCHEMA IF EXISTS \"{}\" CASCADE", plan.dump_entry.schema);
        let _ = sqlx::query(&drop_dump).execute(&pool).await;
    }
    let drop_target = format!("DROP SCHEMA IF EXISTS \"{}\" CASCADE", plan.target_schema);
    let _ = sqlx::query(&drop_target).execute(&pool).await;
    if plan.target_schema_existed_before {
        let recreate = format!("CREATE SCHEMA IF NOT EXISTS \"{}\"", plan.target_schema);
        let _ = sqlx::query(&recreate).execute(&pool).await;
    }
    pool.close().await;
}

/// Verifies `backup_dir` offline, enforces mode and empty-target safety, restores files / objects /
/// PostgreSQL catalog atomically (with full rollback on post-commit or integrity failure), and runs
/// `check::integrity` on the reopened store.
pub async fn restore_backup(backup_dir: &Path, target: &StoreConfig, opts: RestoreOptions) -> Result<RestoreReport> {
    let dir_for_verify = backup_dir.to_owned();
    let verified = blocking(move || verify_backup(&dir_for_verify)).await?.into_result()?;
    let manifest = verified.manifest;

    if manifest.mode != target.mode.as_str() {
        return Err(Error::Conflict(format!(
            "backup is from a --mode {} store and cannot be restored into --mode {}; restore into --mode {} first and \
             use `trk store copy` for cross-backend migration",
            manifest.mode,
            target.mode.as_str(),
            manifest.mode
        )));
    }
    if target.mode == Mode::Sqlite && cfg!(not(feature = "sqlite")) {
        return Err(Error::Unsupported("trk-store was built without the `sqlite` feature".into()));
    }
    if matches!(target.mode, Mode::Local | Mode::Cluster) && manifest.pg_dump.is_none() {
        return Err(Error::Unsupported(
            "this backup has no embedded catalog.pgdump (created with --skip-pg-dump for cloud PITR); restore \
             PostgreSQL to the manifest's wal_lsn via managed PITR"
                .into(),
        ));
    }

    // Target directory and custom SQLite path emptiness checks (run in `--dry-run` too).
    let target_data = target.data.clone();
    let custom_sqlite = match &target.backends.catalog {
        CatalogBackend::Sqlite { path: Some(p) } if p != &target.data.join("catalog.db") => Some(p.clone()),
        _ => None,
    };
    let existed_empty = blocking(move || {
        let existed = verify_empty_target_dir(&target_data)?;
        if let Some(db_path) = custom_sqlite {
            ensure_no_symlink_ancestors(&db_path)?;
            for candidate in [db_path.clone(), sidecar_path_os(&db_path, "-wal"), sidecar_path_os(&db_path, "-shm")] {
                if std::fs::symlink_metadata(&candidate).is_ok() {
                    return Err(Error::Conflict(format!(
                        "restore target SQLite path {} already exists",
                        candidate.display()
                    )));
                }
            }
        }
        Ok(existed)
    })
    .await?;

    // PostgreSQL schema emptiness & binary availability checks (`local` and `cluster`).
    let pg_plan = if matches!(target.mode, Mode::Local | Mode::Cluster) {
        let pg_conn = sanitize_pg_url(&target.database_url)?;
        blocking(|| check_pg_binary_installed("pg_restore")).await?;
        let dump_entry =
            manifest.pg_dump.as_ref().ok_or_else(|| Error::Corrupt("missing pg_dump metadata in manifest".into()))?;

        let pool = pg::connect(&target.database_url, None, false).await?;
        let mut conn = pool.acquire().await.map_err(pg::db)?;
        let target_schema: String = match (target.mode, &target.database_schema) {
            (_, Some(s)) => s.clone(),
            (Mode::Cluster, None) => cluster::DEFAULT_SCHEMA.to_owned(),
            (_, None) => {
                sqlx::query_scalar("SELECT current_schema()::text").fetch_one(&mut *conn).await.map_err(pg::db)?
            }
        };
        trk_core::check_slug("schema", &target_schema)?;
        trk_core::check_slug("dump schema", &dump_entry.schema)?;

        let (target_schema_existed_before, classes, procs, types) =
            inspect_pg_schema_emptiness(&mut conn, &target_schema).await?;
        if classes + procs + types > 0 {
            return Err(Error::Conflict(format!(
                "restore target PostgreSQL schema '{target_schema}' is not empty ({classes} relation(s), {procs} \
                 routine(s), {types} type(s)); restore requires an empty schema or database"
            )));
        }

        if target_schema != dump_entry.schema {
            let (dump_schema_exists, _, _, _) = inspect_pg_schema_emptiness(&mut conn, &dump_entry.schema).await?;
            if dump_schema_exists {
                return Err(Error::Conflict(format!(
                    "backup catalog.pgdump was recorded from schema '{}', which already exists on the target \
                     database; restore into a fresh database (with schema '{}') so the existing schema is untouched",
                    dump_entry.schema, dump_entry.schema
                )));
            }
        }
        drop(conn);
        pool.close().await;
        Some(PgRestorePlan { pg_conn, target_schema, target_schema_existed_before, dump_entry: dump_entry.clone() })
    } else {
        None
    };

    // Cluster target bucket safety check (run in `--dry-run` too).
    let cluster_io = if target.mode == Mode::Cluster {
        let scratch = OutputDirGuard::new_temp_dir("trk-cluster-restore")?;
        let io = open_cluster_blobs_for_backup(target, &manifest.store_id, &scratch.path).await?;
        let io_check = io.clone();
        let mode_copy = manifest.objects_mode;
        let entries_copy = manifest.entries.clone();
        let sid = manifest.store_id.clone();
        blocking(move || match mode_copy {
            ObjectsMode::Download => {
                let existing = io_check.list("")?;
                if !existing.is_empty() {
                    return Err(Error::Conflict(format!(
                        "target bucket already contains {} object(s) under store_id '{sid}'; restore requires an \
                         empty target bucket/prefix",
                        existing.len()
                    )));
                }
                Ok(())
            }
            ObjectsMode::ManifestOnly => {
                for e in &entries_copy {
                    match io_check.size(&e.path) {
                        Ok(actual) if e.bytes == 0 || actual == e.bytes => {}
                        Ok(actual) => {
                            return Err(Error::Corrupt(format!(
                                "object '{}' in target bucket has size {actual}, expected {}",
                                e.path, e.bytes
                            )));
                        }
                        Err(_) => {
                            return Err(Error::NotFound(format!(
                                "manifest-only restore requires object '{}' in target bucket, but it was not found",
                                e.path
                            )));
                        }
                    }
                }
                Ok(())
            }
            ObjectsMode::Embedded => Err(Error::Corrupt("invalid embedded objects_mode for cluster backup".into())),
        })
        .await?;
        Some((scratch, io))
    } else {
        None
    };

    let restored_files = manifest.entries.len() + usize::from(manifest.pg_dump.is_some());
    let restored_bytes =
        manifest.entries.iter().map(|e| e.bytes).sum::<u64>() + manifest.pg_dump.as_ref().map_or(0, |d| d.bytes);

    if opts.dry_run {
        return Ok(RestoreReport {
            backup_dir: backup_dir.to_owned(),
            target_data: target.data.clone(),
            mode: manifest.mode,
            store_id: manifest.store_id,
            restored_files,
            restored_bytes,
            pg_restored: false,
            integrity_checked: false,
            segments_verified: 0,
            rows_verified: 0,
            tables_verified: 0,
            dry_run: true,
        });
    }

    // Track newly uploaded cluster objects and PostgreSQL schema mutations so ANY failure during
    // upload, `pg_restore`, or post-restore `check::integrity()` rolls back cleanly for retries.
    let mut uploaded_cluster_objects: Vec<String> = Vec::new();
    let mut cluster_cleanup_io: Option<std::sync::Arc<dyn BlobStore>> = None;
    let mut pg_schema_dirty = false;

    let outcome: Result<(OutputDirGuard, ExternalSqliteGuard, bool, bool, usize, u64, usize)> = async {
        let (local_dir_guard, ext_sqlite_guard) = if target.mode == Mode::Cluster {
            let (_scratch, io) = cluster_io.expect("cluster_io prepared for Mode::Cluster");
            cluster_cleanup_io = Some(io.clone());

            if manifest.objects_mode == ObjectsMode::Download {
                for entry in &manifest.entries {
                    let src = backup_dir.join("objects").join(&entry.path);
                    let remote_path = entry.path.clone();
                    let expected_bytes = entry.bytes;
                    let expected_hash = entry.blake3.clone();
                    let io_up = io.clone();
                    blocking(move || {
                        let staged = io_up.staging(&remote_path)?;
                        let copy_res = stream_copy_and_hash(&src, &staged);
                        let (bytes, hash) = match copy_res {
                            Ok(v) => v,
                            Err(e) => {
                                let _ = std::fs::remove_file(&staged);
                                return Err(e);
                            }
                        };
                        if bytes != expected_bytes || hash != expected_hash {
                            let _ = std::fs::remove_file(&staged);
                            return Err(Error::Corrupt(format!(
                                "concurrent corruption detected while uploading '{remote_path}'"
                            )));
                        }
                        io_up.publish(&staged, &remote_path)
                    })
                    .await?;
                    uploaded_cluster_objects.push(entry.path.clone());
                }
            }
            let io_mark = io.clone();
            let sid = manifest.store_id.clone();
            let wrote_marker = blocking(move || {
                if !io_mark.exists("store.json")? {
                    io_mark.put("store.json", sid.as_bytes())?;
                    Ok(true)
                } else {
                    Ok(false)
                }
            })
            .await?;
            if wrote_marker {
                uploaded_cluster_objects.push("store.json".into());
            }

            let mut dir_guard = if existed_empty {
                OutputDirGuard { path: target.data.clone(), remove_root: false, committed: false }
            } else {
                std::fs::create_dir_all(&target.data).map_err(io_err("create cluster target data directory"))?;
                OutputDirGuard { path: target.data.clone(), remove_root: true, committed: false }
            };
            let marker_bytes = serde_json::to_vec(&Identity {
                store_id: manifest.store_id.clone(),
                mode: Mode::Cluster,
                backends: Some(target.backends.tags()),
            })
            .unwrap_or_default();
            let target_dir_clone = target.data.clone();
            blocking(move || {
                sync_tree_dirs(&target_dir_clone)?;
                log::replace(&target_dir_clone.join("store.json"), &marker_bytes)
            })
            .await?;
            dir_guard.commit();
            (
                OutputDirGuard { path: target.data.clone(), remove_root: !existed_empty, committed: false },
                ExternalSqliteGuard::new(None),
            )
        } else {
            let bdir = backup_dir.to_owned();
            let tgt = target.clone();
            let mf = manifest.clone();
            blocking(move || restore_embedded_files(&bdir, &tgt, &mf, existed_empty)).await?
        };

        // Restore PostgreSQL catalog dump (`local` and `cluster`).
        let pg_restored = if let Some(plan) = &pg_plan {
            let pool = pg::connect(&target.database_url, None, false).await?;
            pg_schema_dirty = true;
            let create_sql = format!("CREATE SCHEMA IF NOT EXISTS \"{}\"", plan.dump_entry.schema);
            if let Err(e) = sqlx::query(&create_sql).execute(&pool).await.map_err(pg::db) {
                pool.close().await;
                return Err(e);
            }

            let dump_path = backup_dir.join(&plan.dump_entry.file);
            let dump_schema = plan.dump_entry.schema.clone();
            let conn_copy = SanitizedPgConn {
                uri_without_password: plan.pg_conn.uri_without_password.clone(),
                password: plan.pg_conn.password.clone(),
                force_verify_full: plan.pg_conn.force_verify_full,
            };
            if let Err(e) = blocking(move || run_pg_restore(&conn_copy, &dump_schema, &dump_path)).await {
                pool.close().await;
                return Err(e);
            }

            if plan.target_schema != plan.dump_entry.schema {
                let drop_empty = format!("DROP SCHEMA IF EXISTS \"{}\"", plan.target_schema);
                if let Err(e) = sqlx::query(&drop_empty).execute(&pool).await.map_err(pg::db) {
                    pool.close().await;
                    return Err(e);
                }
                let rename_sql =
                    format!("ALTER SCHEMA \"{}\" RENAME TO \"{}\"", plan.dump_entry.schema, plan.target_schema);
                if let Err(e) = sqlx::query(&rename_sql).execute(&pool).await.map_err(pg::db) {
                    pool.close().await;
                    return Err(e);
                }
            }
            pool.close().await;
            true
        } else {
            false
        };

        // Post-restore `check::integrity` on the reopened store.
        let mut segments_verified = 0;
        let mut rows_verified = 0;
        let mut tables_verified = 0;
        let integrity_checked = !opts.skip_integrity_check;
        if integrity_checked {
            let reopened = Store::open(StoreConfig { read_only: true, background: false, ..target.clone() }).await?;
            if reopened.store_id != manifest.store_id {
                return Err(Error::Corrupt(format!(
                    "restored store opened with store_id '{}', expected '{}'",
                    reopened.store_id, manifest.store_id
                )));
            }
            let checked = check::integrity(&reopened).await?;
            if !checked.problems.is_empty() {
                return Err(Error::Corrupt(format!(
                    "restored store failed post-restore segment integrity check: {}",
                    checked.problems.join("; ")
                )));
            }
            segments_verified = checked.segments;
            rows_verified = checked.rows;
            tables_verified = checked.tables;
        }

        Ok((
            local_dir_guard,
            ext_sqlite_guard,
            pg_restored,
            integrity_checked,
            segments_verified,
            rows_verified,
            tables_verified,
        ))
    }
    .await;

    match outcome {
        Ok((
            mut local_dir_guard,
            mut ext_sqlite_guard,
            pg_restored,
            integrity_checked,
            segments_verified,
            rows_verified,
            tables_verified,
        )) => {
            local_dir_guard.commit();
            ext_sqlite_guard.commit();
            Ok(RestoreReport {
                backup_dir: backup_dir.to_owned(),
                target_data: target.data.clone(),
                mode: manifest.mode,
                store_id: manifest.store_id,
                restored_files,
                restored_bytes,
                pg_restored,
                integrity_checked,
                segments_verified,
                rows_verified,
                tables_verified,
                dry_run: false,
            })
        }
        Err(err) => {
            if let Some(io) = cluster_cleanup_io
                && !uploaded_cluster_objects.is_empty()
            {
                let _ = blocking(move || io.remove(&uploaded_cluster_objects)).await;
            }
            if pg_schema_dirty && let Some(plan) = &pg_plan {
                rollback_pg_schema(&target.database_url, plan).await;
            }
            Err(err)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validate_rel_path_rejects_traversals_and_windows_prefixes() {
        for valid in [
            "store.json",
            "catalog/CURRENT",
            "segments/1/a_b-01.parquet",
            "blobs/local/ab/abcd",
            "files/1/user_upload.tmp",
        ] {
            assert!(validate_rel_path(valid).is_ok(), "expected valid: {valid}");
        }
        for invalid in [
            "",
            ".",
            "..",
            "../escape",
            "a/../b",
            "a/./b",
            "a/..",
            "/etc/passwd",
            "segments/trailing/",
            "segments//double",
            "segments\\backslash.parquet",
            "C:evil.parquet",
            "C:/Windows/System32",
            "nul\0byte",
            "ctrl\nchar",
        ] {
            assert!(validate_rel_path(invalid).is_err(), "expected invalid: {invalid:?}");
        }
    }

    #[test]
    fn staging_tmp_filter_preserves_user_files_tmp() {
        assert!(should_skip_staging_tmp("segments", "part.parquet.123.0.tmp"));
        assert!(should_skip_staging_tmp("tables", "trace.parquet.tmp"));
        assert!(should_skip_staging_tmp("blobs", "blob.tmp"));
        assert!(should_skip_staging_tmp("logs", "chunk.log.zst.tmp"));
        assert!(!should_skip_staging_tmp("files", "foo.tmp"));
        assert!(!should_skip_staging_tmp("files", "scratch.123.tmp"));
        assert!(!should_skip_staging_tmp("wal", "wal-000001.log"));
    }

    #[test]
    fn sanitize_pg_url_strips_userinfo_and_query_passwords_never_leaking_to_argv() {
        let s =
            sanitize_pg_url("postgres://trk:s3cr3t%40pw%3A1@db.internal.example:5432/trkprod?sslmode=require").unwrap();
        assert!(!s.uri_without_password.contains("s3cr3t"));
        assert!(!s.uri_without_password.contains("pw"));
        assert_eq!(s.password.as_deref(), Some("s3cr3t@pw:1"));
        assert_eq!(s.uri_without_password, "postgres://trk@db.internal.example:5432/trkprod?sslmode=require");
        assert!(!s.force_verify_full);

        let q =
            sanitize_pg_url("postgresql://trk@remote-pg.example/trk?password=querysecret&connect_timeout=5").unwrap();
        assert!(!q.uri_without_password.contains("querysecret"));
        assert!(!q.uri_without_password.contains("password="));
        assert_eq!(q.password.as_deref(), Some("querysecret"));
        assert!(q.force_verify_full, "non-loopback without explicit sslmode must enforce verify-full");
    }
}
