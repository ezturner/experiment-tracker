//! Local append-only, BLAKE3-checksummed WAL spool (`meta.json`, `cursor.json`, `spool.wal`).

use crate::error::{ClientError, Result};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    fs::{File, OpenOptions},
    io::{Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
};

pub const META_FILE: &str = "meta.json";
pub const CURSOR_FILE: &str = "cursor.json";
pub const WAL_FILE: &str = "spool.wal";

pub const WAL_MAGIC: [u8; 4] = *b"TRKW";
pub const WAL_FRAME_HEADER_LEN: usize = 4 + 4 + 32;
pub const WAL_RECORD_VERSION: u8 = 1;
pub const MAX_WAL_FRAME_LEN: usize = 32 << 20;

const FLAG_HAS_STEP: u8 = 1 << 0;
const FLAG_HAS_TIME_MS: u8 = 1 << 1;

static TMP_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Persisted spool metadata (`meta.json`).
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SpoolMeta {
    pub version: u32,
    pub server: String,
    pub project: String,
    pub run_name: String,
    #[serde(default)]
    pub config: serde_json::Value,
    #[serde(default)]
    pub group: Option<String>,
    #[serde(default)]
    pub tags: Vec<String>,
    pub writer_label: String,
    pub client_attempt_token: String,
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
}

fn default_max_batch_points() -> usize {
    crate::DEFAULT_MAX_BATCH_POINTS
}

impl SpoolMeta {
    pub fn clear_server_state(&mut self) {
        self.run_id = None;
        self.attempt_id = None;
        self.writer_id = None;
        self.metric_ids.clear();
    }
}

/// Persisted acknowledgement cursor (`cursor.json`), updated atomically after server ACK.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SpoolCursor {
    pub acked_seq: u64,
    pub acked_offset: u64,
    #[serde(default)]
    pub acked_points: u64,
}

/// One sequenced record in `spool.wal`.
#[derive(Clone, Debug, PartialEq)]
pub struct WalRecord {
    pub seq: u64,
    pub step: Option<i64>,
    pub time_ms: Option<i64>,
    pub points: Vec<(String, f64)>,
}

/// A batch of contiguous validated records read from `spool.wal`.
#[derive(Clone, Debug, Default)]
pub struct WalBatch {
    pub records: Vec<WalRecord>,
    pub next_offset: u64,
    pub total_points: usize,
    pub truncated_tail_bytes: u64,
}

/// Result of scanning `spool.wal` from a starting offset.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct WalScan {
    pub last_seq: u64,
    pub valid_end_offset: u64,
    pub file_len: u64,
    pub records: u64,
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

/// Writes JSON atomically via sibling temp file + `sync_all` + `rename`.
pub fn write_json_atomic<T: Serialize>(path: &Path, value: &T) -> Result<()> {
    let parent =
        path.parent().ok_or_else(|| ClientError::Invalid(format!("path has no parent: {}", path.display())))?;
    std::fs::create_dir_all(parent)?;
    let file_name = path.file_name().and_then(|n| n.to_str()).unwrap_or("tmp");
    let nonce = TMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    let tmp = parent.join(format!(".{file_name}.tmp.{}.{nonce}", std::process::id()));
    let bytes = serde_json::to_vec_pretty(value)?;
    {
        let mut f = OpenOptions::new().create_new(true).write(true).open(&tmp)?;
        f.write_all(&bytes)?;
        f.sync_all()?;
    }
    if let Err(e) = std::fs::rename(&tmp, path) {
        let _ = std::fs::remove_file(&tmp);
        return Err(e.into());
    }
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

/// Loads `cursor.json` and clamps/resets `acked_offset` to `0` if `spool.wal` was externally
/// truncated or recreated shorter than the persisted offset so new records are never skipped.
pub fn load_cursor_checked(spool_dir: &Path) -> Result<SpoolCursor> {
    let mut cursor = load_cursor(spool_dir)?;
    let wal_len = match std::fs::metadata(wal_path(spool_dir)) {
        Ok(m) => m.len(),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => 0,
        Err(e) => return Err(e.into()),
    };
    if cursor.acked_offset > wal_len {
        tracing::warn!(
            acked_offset = cursor.acked_offset,
            wal_len,
            "spool.wal is shorter than cursor.acked_offset; resetting offset to 0"
        );
        cursor.acked_offset = 0;
        save_cursor(spool_dir, &cursor)?;
    }
    Ok(cursor)
}

pub fn save_cursor(spool_dir: &Path, cursor: &SpoolCursor) -> Result<()> {
    write_json_atomic(&cursor_path(spool_dir), cursor)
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

/// Decodes a verified payload slice into a [`WalRecord`]. Returns `None` on malformed bytes.
fn decode_wal_payload(payload: &[u8]) -> Option<WalRecord> {
    if payload.len() < 30 {
        return None;
    }
    let version = payload[0];
    if version != WAL_RECORD_VERSION {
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
    if pos != payload.len() {
        return None;
    }
    Some(WalRecord { seq, step, time_ms, points })
}

enum FrameRead {
    Ok(WalRecord, u64),
    Eof,
    Torn,
}

fn read_one_frame(file: &mut File, pos: u64, file_len: u64) -> Result<FrameRead> {
    if pos >= file_len {
        return Ok(FrameRead::Eof);
    }
    let remaining = file_len - pos;
    if remaining < WAL_FRAME_HEADER_LEN as u64 {
        return Ok(FrameRead::Torn);
    }
    let mut header = [0u8; WAL_FRAME_HEADER_LEN];
    file.read_exact(&mut header)?;
    if header[0..4] != WAL_MAGIC {
        return Ok(FrameRead::Torn);
    }
    let payload_len = u32::from_le_bytes(header[4..8].try_into().unwrap()) as usize;
    if payload_len > MAX_WAL_FRAME_LEN || (payload_len as u64) > remaining - WAL_FRAME_HEADER_LEN as u64 {
        return Ok(FrameRead::Torn);
    }
    let mut payload = vec![0u8; payload_len];
    file.read_exact(&mut payload)?;
    let expected = &header[8..40];
    let actual = blake3::hash(&payload);
    if actual.as_bytes() != expected {
        return Ok(FrameRead::Torn);
    }
    let Some(record) = decode_wal_payload(&payload) else {
        return Ok(FrameRead::Torn);
    };
    let next_pos = pos + WAL_FRAME_HEADER_LEN as u64 + payload_len as u64;
    Ok(FrameRead::Ok(record, next_pos))
}

/// Scans `spool.wal` from `start_offset` to find the last valid sequence number and end offset.
pub fn scan_wal(path: &Path, start_offset: u64) -> Result<WalScan> {
    let mut file = match File::open(path) {
        Ok(f) => f,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(WalScan::default()),
        Err(e) => return Err(e.into()),
    };
    let file_len = file.metadata()?.len();
    let mut pos = if start_offset <= file_len { start_offset } else { 0 };
    file.seek(SeekFrom::Start(pos))?;

    let mut last_seq = 0;
    let mut records = 0;
    while let FrameRead::Ok(rec, next) = read_one_frame(&mut file, pos, file_len)? {
        last_seq = last_seq.max(rec.seq);
        records += 1;
        pos = next;
    }
    Ok(WalScan { last_seq, valid_end_offset: pos, file_len, records })
}

/// Reads up to `max_points` (and `max_approx_bytes`) of validated records starting at `start_offset`.
/// Tolerates a torn or corrupt trailing frame cleanly by stopping at the last valid frame boundary.
pub fn read_wal_batch(path: &Path, start_offset: u64, max_points: usize, max_approx_bytes: usize) -> Result<WalBatch> {
    let mut file = match File::open(path) {
        Ok(f) => f,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            return Ok(WalBatch { next_offset: start_offset, ..WalBatch::default() });
        }
        Err(e) => return Err(e.into()),
    };
    let file_len = file.metadata()?.len();
    if start_offset >= file_len {
        return Ok(WalBatch { next_offset: start_offset, ..WalBatch::default() });
    }
    let mut pos = start_offset;
    file.seek(SeekFrom::Start(pos))?;

    let mut records = Vec::new();
    let mut total_points = 0usize;
    let mut approx_bytes = 0usize;
    let mut truncated_tail_bytes = 0u64;

    loop {
        match read_one_frame(&mut file, pos, file_len)? {
            FrameRead::Ok(rec, next) => {
                let rec_points = rec.points.len();
                let rec_bytes = (next - pos) as usize;
                // Always include at least one record so forward progress is guaranteed.
                if !records.is_empty()
                    && (total_points + rec_points > max_points || approx_bytes + rec_bytes > max_approx_bytes)
                {
                    break;
                }
                total_points += rec_points;
                approx_bytes += rec_bytes;
                records.push(rec);
                pos = next;
                if total_points >= max_points || approx_bytes >= max_approx_bytes {
                    break;
                }
            }
            FrameRead::Eof => break,
            FrameRead::Torn => {
                truncated_tail_bytes = file_len - pos;
                break;
            }
        }
    }

    Ok(WalBatch { records, next_offset: pos, total_points, truncated_tail_bytes })
}

/// Append-only WAL writer owned exclusively by [`crate::RunHandle`] callers (never locked by the
/// background uploader thread, ensuring fork safety).
pub struct SpoolWriter {
    file: File,
    last_seq: u64,
    wal_len: u64,
    buf: Vec<u8>,
}

impl SpoolWriter {
    /// Opens or creates `spool.wal`, truncating any torn trailing frame left by a previous crash.
    pub fn open(spool_dir: &Path, cursor: SpoolCursor) -> Result<Self> {
        std::fs::create_dir_all(spool_dir)?;
        let path = wal_path(spool_dir);
        let mut file = OpenOptions::new().create(true).read(true).write(true).truncate(false).open(&path)?;
        let file_len = file.metadata()?.len();
        let scan_start = if cursor.acked_offset <= file_len { cursor.acked_offset } else { 0 };
        let scan = scan_wal(&path, scan_start)?;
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
        let last_seq = scan.last_seq.max(cursor.acked_seq);
        Ok(Self { file, last_seq, wal_len, buf: Vec::with_capacity(4096) })
    }

    /// Appends a single sequenced, BLAKE3-checksummed frame to `spool.wal` and flushes it to the OS.
    /// Rolls back to the previous valid frame boundary if writing fails mid-frame.
    pub fn append(&mut self, step: Option<i64>, time_ms: Option<i64>, metrics: &[(&str, f64)]) -> Result<u64> {
        let seq =
            self.last_seq.checked_add(1).ok_or_else(|| ClientError::Invalid("sequence number overflow".into()))?;
        encode_wal_frame(seq, step, time_ms, metrics, &mut self.buf)?;
        if let Err(e) = self.file.write_all(&self.buf).and_then(|()| self.file.flush()) {
            let _ = self.file.set_len(self.wal_len);
            let _ = self.file.seek(SeekFrom::Start(self.wal_len));
            return Err(e.into());
        }
        self.last_seq = seq;
        self.wal_len += self.buf.len() as u64;
        Ok(seq)
    }

    pub fn last_seq(&self) -> u64 {
        self.last_seq
    }

    #[cfg(test)]
    pub fn wal_len(&self) -> u64 {
        self.wal_len
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wal_round_trips_special_floats_and_tolerates_torn_tail() {
        let dir = tempfile::tempdir().unwrap();
        let mut w = SpoolWriter::open(dir.path(), SpoolCursor::default()).unwrap();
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

        let batch = read_wal_batch(&wal, 0, 1000, 1 << 20).unwrap();
        assert_eq!(batch.records.len(), 3);
        assert_eq!(batch.next_offset, valid_end);
        assert!(batch.truncated_tail_bytes > 0);
        assert_eq!(batch.records[0].step, Some(0));
        assert!(batch.records[0].points[1].1.is_nan());
        assert_eq!(batch.records[1].points[0].1, f64::INFINITY);
        assert_eq!(batch.records[1].points[1].1, f64::NEG_INFINITY);
        assert_eq!(batch.records[2].step, None);

        // Reopening SpoolWriter truncates the torn tail cleanly and continues seq numbering.
        let mut w2 = SpoolWriter::open(dir.path(), SpoolCursor::default()).unwrap();
        assert_eq!(w2.wal_len(), valid_end);
        assert_eq!(w2.last_seq(), 3);
        let s4 = w2.append(Some(2), Some(1_700_000_000_030), &[("loss", 1.25)]).unwrap();
        assert_eq!(s4, 4);

        let all = read_wal_batch(&wal, 0, 1000, 1 << 20).unwrap();
        assert_eq!(all.records.len(), 4);
        assert_eq!(all.truncated_tail_bytes, 0);
        assert_eq!(all.records[3].seq, 4);
    }

    #[test]
    fn wal_detects_bitflip_checksum_mismatch() {
        let dir = tempfile::tempdir().unwrap();
        let mut w = SpoolWriter::open(dir.path(), SpoolCursor::default()).unwrap();
        w.append(Some(0), None, &[("loss", 1.0)]).unwrap();
        let first_end = w.wal_len();
        w.append(Some(1), None, &[("loss", 2.0)]).unwrap();
        drop(w);

        let wal = wal_path(dir.path());
        let mut bytes = std::fs::read(&wal).unwrap();
        // Flip a byte in the second frame's payload.
        let last = bytes.len() - 1;
        bytes[last] ^= 0x42;
        std::fs::write(&wal, &bytes).unwrap();

        let batch = read_wal_batch(&wal, 0, 100, 1 << 20).unwrap();
        assert_eq!(batch.records.len(), 1);
        assert_eq!(batch.next_offset, first_end);
        assert_eq!(batch.truncated_tail_bytes, (bytes.len() as u64) - first_end);
    }
}
