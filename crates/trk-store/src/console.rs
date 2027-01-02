//! Append-only, secret-redacted, zstd-compressed console log chunks stored via `SegmentIo`
//! (local disk in `file`/`local` modes, S3 object store in `cluster` mode).

use crate::{Store, blocking, io_err, now_ms, traits::ConsoleChunkRecord};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use trk_core::{
    Error, GlobalAttemptId, Result, RunId, WriterId,
    console::{
        ConsoleChunkInfo, ConsoleChunkUpload, ConsoleLine, ConsoleLogPage, ConsoleLogQuery, ConsoleStream,
        DEFAULT_CONSOLE_TAIL, MAX_CONSOLE_CHUNK_BYTES, MAX_CONSOLE_TAIL,
    },
};

/// Maximum decompressed bytes scanned in a single `GET .../logs` request (16 MiB).
const MAX_CONSOLE_SCAN_BYTES: usize = 16 << 20;
/// Maximum response line text bytes returned in a single `GET .../logs` request (2 MiB).
const MAX_CONSOLE_RESPONSE_BYTES: usize = 2 << 20;

static CHUNK_NONCE: AtomicU64 = AtomicU64::new(0);

fn chunk_path(
    run: RunId,
    attempt: GlobalAttemptId,
    writer: WriterId,
    stream: ConsoleStream,
    seq: i64,
    digest_prefix: &str,
) -> String {
    let nonce = CHUNK_NONCE.fetch_add(1, Relaxed);
    format!(
        "logs/run_{}/a{}_w{}_{}_{:08}_{}_{}_{nonce}.log.zst",
        run.0,
        attempt.0,
        writer.0,
        stream.as_str(),
        seq,
        now_ms(),
        digest_prefix,
    )
}

impl Store {
    /// Stores an append-only, secret-redacted, zstd-compressed console log chunk.
    /// Re-uploading identical bytes for the same `(attempt, writer, stream, chunk_seq)` is idempotent.
    pub async fn put_console_chunk(&self, run: RunId, mut up: ConsoleChunkUpload) -> Result<ConsoleChunkInfo> {
        if self.is_read_only() {
            return Err(Error::Unsupported("the store is open read-only".into()));
        }
        up.validate_and_redact()?;
        let graph = self.runs.graph(run).await?;
        if graph.deleted {
            return Err(Error::NotFound(format!("run {run} not found")));
        }

        let attempt = match up.attempt {
            Some(a) => {
                if a < 0 {
                    return Err(Error::invalid("attempt id must be >= 0"));
                }
                if a != 0 && graph.attempt(GlobalAttemptId(a)).is_none_or(|x| x.deleted) {
                    return Err(Error::NotFound(format!("attempt {a} not found")));
                }
                GlobalAttemptId(a)
            }
            None => graph.attempts.iter().rev().find(|a| !a.deleted).map_or(GlobalAttemptId(0), |a| a.id),
        };

        let (writer, writer_label) = match (up.writer, up.writer_label.as_deref().filter(|s| !s.is_empty())) {
            (Some(wid), explicit_label) => {
                if wid < 0 {
                    return Err(Error::invalid("writer id must be >= 0"));
                }
                let registered = graph.writers.iter().find(|w| w.id.0 == wid);
                if wid != 0 && registered.is_none() {
                    return Err(Error::NotFound(format!("writer {wid} not found")));
                }
                let label = explicit_label
                    .map(str::to_owned)
                    .or_else(|| registered.map(|w| w.spec.label.clone()))
                    .unwrap_or_else(|| if wid == 0 { "main".into() } else { format!("writer-{wid}") });
                (WriterId(wid), label)
            }
            (None, Some(lbl)) => {
                if let Some(w) = graph.writers.iter().find(|w| w.spec.label == lbl) {
                    (w.id, w.spec.label.clone())
                } else if graph.writers.is_empty() {
                    (WriterId(0), lbl.to_owned())
                } else {
                    return Err(Error::NotFound(format!("writer '{lbl}' not found")));
                }
            }
            (None, None) => (WriterId(0), "main".into()),
        };

        let line_count = up.lines.len();
        let plain = up.lines.join("\n").into_bytes();
        let digest = blake3::hash(&plain).to_hex().to_string();

        // Fast idempotency / conflict check before writing a blob to disk or S3.
        let existing = self.runs.console_chunks(run).await?;
        if let Some(prev) = existing.iter().find(|c| {
            c.attempt == attempt && c.writer == writer && c.stream == up.stream && c.chunk_seq == up.chunk_seq
        }) {
            if prev.blake3 == digest {
                return Ok(ConsoleChunkInfo {
                    attempt: attempt.0,
                    writer: writer.0,
                    writer_label: prev.writer_label.clone(),
                    chunk_seq: prev.chunk_seq,
                    stream: prev.stream,
                    lines: prev.lines as usize,
                    bytes: prev.bytes as usize,
                    duplicate: true,
                });
            }
            return Err(Error::Conflict(format!(
                "console chunk ({}, {}, {}, seq {}) already exists with different content",
                attempt.0,
                writer.0,
                up.stream.as_str(),
                up.chunk_seq
            )));
        }

        let compressed =
            blocking(move || zstd::bulk::compress(&plain, 1).map_err(io_err("compress console log"))).await?;
        let bytes = compressed.len();
        let path = chunk_path(run, attempt, writer, up.stream, up.chunk_seq, &digest[..12]);
        let io = self.engine().io().clone();
        let write_path = path.clone();
        blocking(move || {
            io.put(&write_path, &compressed)?;
            io.sync(&[&write_path])
        })
        .await?;

        let now = now_ms();
        let record = ConsoleChunkRecord {
            path: path.clone(),
            run,
            attempt,
            writer,
            writer_label: writer_label.clone(),
            chunk_seq: up.chunk_seq,
            ingest_seq: 0,
            base_line: 0,
            stream: up.stream,
            lines: line_count as i32,
            bytes: bytes as i64,
            time_ms: up.time_ms.unwrap_or(now),
            blake3: digest,
            created_at: now,
        };
        let inserted = match self.runs.put_console_chunk(&record).await {
            Ok(true) => true,
            Ok(false) => {
                // Concurrent duplicate won the race: remove our orphaned blob best-effort.
                let io_rm = self.engine().io().clone();
                let orphan = path;
                let _ = blocking(move || io_rm.remove(&[orphan])).await;
                false
            }
            Err(e) => {
                // Only remove the blob on definite rejections; on ambiguous DB/network errors the
                // commit may have landed, and `Store::garbage` collects any genuine orphans under `logs/`.
                if matches!(e, Error::Conflict(_) | Error::NotFound(_) | Error::Invalid(_)) {
                    let io_rm = self.engine().io().clone();
                    let orphan = path;
                    let _ = blocking(move || io_rm.remove(&[orphan])).await;
                }
                return Err(e);
            }
        };
        Ok(ConsoleChunkInfo {
            attempt: attempt.0,
            writer: writer.0,
            writer_label,
            chunk_seq: up.chunk_seq,
            stream: up.stream,
            lines: line_count,
            bytes,
            duplicate: !inserted,
        })
    }

    /// Reads console log lines for a run, scanning from the newest chunks backward (by per-run
    /// monotonic `ingest_seq`) until `tail` matching lines or the scan/response byte cap is reached.
    pub async fn console_logs(&self, run: RunId, q: &ConsoleLogQuery) -> Result<ConsoleLogPage> {
        let graph = self.runs.graph(run).await?;
        if graph.deleted {
            return Err(Error::NotFound(format!("run {run} not found")));
        }

        let mut chunks = self.runs.console_chunks(run).await?;
        // Never surface console chunks from deleted attempts.
        chunks.retain(|c| c.attempt.0 == 0 || graph.attempt(c.attempt).is_none_or(|a| !a.deleted));
        if let Some(a) = q.attempt {
            chunks.retain(|c| c.attempt.0 == a);
        }
        if let Some(w) = q.writer.as_deref().filter(|s| !s.is_empty()) {
            let wid = w.parse::<i32>().ok();
            chunks.retain(|c| c.writer_label == w || wid == Some(c.writer.0));
        }
        if let Some(st) = q.stream.as_deref().filter(|s| !s.is_empty()) {
            let want = ConsoleStream::parse(st)?;
            if want != ConsoleStream::Combined {
                chunks.retain(|c| c.stream == want);
            }
        }
        // Sort by per-run `ingest_seq` so late stderr tracebacks or secondary ranks always land
        // at the tail regardless of their independent per-stream `chunk_seq`.
        chunks.sort_by_key(|c| (c.attempt.0, c.ingest_seq, c.chunk_seq, c.writer.0, c.stream));

        if let Some(after) = q.after_seq {
            chunks.retain(|c| c.ingest_seq > after);
        }

        let total_chunks = chunks.len();
        let total_lines: usize = chunks.iter().map(|c| c.lines.max(0) as usize).sum();
        // Echo `q.after_seq` when nothing is new so pollers never restart from the beginning.
        let next_seq = chunks.iter().map(|c| c.ingest_seq).max().or(q.after_seq);
        let tail = q.tail.unwrap_or(DEFAULT_CONSOLE_TAIL).clamp(1, MAX_CONSOLE_TAIL);
        let needle = q.q.as_deref().map(str::trim).filter(|s| !s.is_empty()).map(str::to_ascii_lowercase);

        let io = self.engine().io().clone();
        let mut collected: Vec<ConsoleLine> = Vec::new();
        let mut scanned_bytes = 0usize;
        let mut response_bytes = 0usize;
        let mut truncated = false;

        for c in chunks.iter().rev() {
            if c.bytes <= 0 {
                continue;
            }
            if scanned_bytes >= MAX_CONSOLE_SCAN_BYTES {
                truncated = true;
                break;
            }
            let path = c.path.clone();
            let len = c.bytes as u64;
            let io_c = io.clone();
            let read_res = blocking(move || {
                let raw = io_c.get_ranges(&path, &[0..len])?;
                let bytes = raw.into_iter().next().unwrap_or_default();
                let plain = zstd::bulk::decompress(&bytes, MAX_CONSOLE_CHUNK_BYTES + 1)
                    .map_err(|e| Error::Corrupt(format!("corrupt console log chunk {path}: {e}")))?;
                String::from_utf8(plain).map_err(|e| Error::Corrupt(format!("non-utf8 console log chunk {path}: {e}")))
            })
            .await;

            let text = match read_res {
                Ok(t) => t,
                Err(e) => {
                    tracing::warn!(run = run.0, path = %c.path, error = %e, "skipping unreadable console log chunk");
                    if needle.is_none() && collected.len() < tail {
                        collected.push(ConsoleLine {
                            attempt: c.attempt.0,
                            writer: c.writer_label.clone(),
                            stream: c.stream,
                            chunk_seq: c.chunk_seq,
                            line_no: c.base_line,
                            time_ms: c.time_ms,
                            text: format!("[unreadable console chunk: {}]", c.path),
                        });
                    }
                    continue;
                }
            };
            scanned_bytes = scanned_bytes.saturating_add(text.len());

            let lines: Vec<&str> = text.split('\n').collect();
            for (idx, line) in lines.iter().enumerate().rev() {
                if let Some(ref pat) = needle
                    && !line.to_ascii_lowercase().contains(pat)
                {
                    continue;
                }
                if collected.len() >= tail || response_bytes.saturating_add(line.len()) > MAX_CONSOLE_RESPONSE_BYTES {
                    truncated = true;
                    break;
                }
                response_bytes = response_bytes.saturating_add(line.len());
                collected.push(ConsoleLine {
                    attempt: c.attempt.0,
                    writer: c.writer_label.clone(),
                    stream: c.stream,
                    chunk_seq: c.chunk_seq,
                    line_no: c.base_line + idx as i64,
                    time_ms: c.time_ms,
                    text: (*line).to_owned(),
                });
            }
            if truncated {
                break;
            }
        }
        collected.reverse();
        let matched_lines = collected.len();
        Ok(ConsoleLogPage { lines: collected, total_chunks, total_lines, matched_lines, next_seq, truncated })
    }
}
