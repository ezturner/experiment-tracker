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

static CHUNK_NONCE: AtomicU64 = AtomicU64::new(0);

fn chunk_path(run: RunId, attempt: GlobalAttemptId, writer: WriterId, stream: ConsoleStream, seq: i64) -> String {
    let nonce = CHUNK_NONCE.fetch_add(1, Relaxed);
    format!(
        "logs/run_{}/a{}_w{}_{}_{:08}_{}_{nonce}.log.zst",
        run.0,
        attempt.0,
        writer.0,
        stream.as_str(),
        seq,
        now_ms()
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
                if a != 0 && graph.attempt(GlobalAttemptId(a)).is_none_or(|x| x.deleted) {
                    return Err(Error::NotFound(format!("attempt {a} not found")));
                }
                GlobalAttemptId(a)
            }
            None => graph.attempts.iter().rev().find(|a| !a.deleted).map_or(GlobalAttemptId(0), |a| a.id),
        };
        let writer = WriterId(up.writer.unwrap_or(0));
        let writer_label = up
            .writer_label
            .clone()
            .filter(|s| !s.is_empty())
            .or_else(|| graph.writers.iter().find(|w| w.id == writer).map(|w| w.spec.label.clone()))
            .unwrap_or_else(|| if writer.0 == 0 { "main".into() } else { format!("writer-{}", writer.0) });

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
        let path = chunk_path(run, attempt, writer, up.stream, up.chunk_seq);
        let io = self.engine().io().clone();
        let write_path = path.clone();
        blocking(move || {
            io.put(&write_path, &compressed)?;
            io.sync(&[&write_path])
        })
        .await?;

        let now = now_ms();
        let record = ConsoleChunkRecord {
            path,
            run,
            attempt,
            writer,
            writer_label: writer_label.clone(),
            chunk_seq: up.chunk_seq,
            stream: up.stream,
            lines: line_count as i32,
            bytes: bytes as i64,
            time_ms: up.time_ms.unwrap_or(now),
            blake3: digest,
            created_at: now,
        };
        let inserted = self.runs.put_console_chunk(&record).await?;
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

    /// Reads console log lines for a run, scanning from the newest chunks backward until `tail`
    /// matching lines are gathered.
    pub async fn console_logs(&self, run: RunId, q: &ConsoleLogQuery) -> Result<ConsoleLogPage> {
        let mut chunks = self.runs.console_chunks(run).await?;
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
        if let Some(after) = q.after_seq {
            chunks.retain(|c| c.chunk_seq > after);
        }
        chunks.sort_by_key(|c| (c.attempt.0, c.chunk_seq, c.time_ms, c.writer.0, c.stream));

        let total_chunks = chunks.len();
        let total_lines: usize = chunks.iter().map(|c| c.lines.max(0) as usize).sum();
        let next_seq = chunks.iter().map(|c| c.chunk_seq).max();
        let tail = q.tail.unwrap_or(DEFAULT_CONSOLE_TAIL).clamp(1, MAX_CONSOLE_TAIL);
        let needle = q.q.as_deref().map(str::trim).filter(|s| !s.is_empty()).map(str::to_ascii_lowercase);

        // Precompute starting line number per chunk so returned `line_no` is stable.
        let mut chunk_start_line = Vec::with_capacity(chunks.len());
        let mut running_line = 0i64;
        for c in &chunks {
            chunk_start_line.push(running_line);
            running_line += i64::from(c.lines.max(0));
        }

        let io = self.engine().io().clone();
        let mut collected: Vec<ConsoleLine> = Vec::new();
        let mut truncated = false;

        for (c, base_line) in chunks.iter().zip(chunk_start_line).rev() {
            if c.bytes <= 0 {
                continue;
            }
            let path = c.path.clone();
            let len = c.bytes as u64;
            let io_c = io.clone();
            let text = blocking(move || {
                let raw = io_c.get_ranges(&path, &[0..len])?;
                let bytes = raw.into_iter().next().unwrap_or_default();
                let plain = zstd::bulk::decompress(&bytes, MAX_CONSOLE_CHUNK_BYTES + 1)
                    .map_err(|e| Error::Corrupt(format!("corrupt console log chunk {path}: {e}")))?;
                String::from_utf8(plain).map_err(|e| Error::Corrupt(format!("non-utf8 console log chunk {path}: {e}")))
            })
            .await?;

            let lines: Vec<&str> = text.split('\n').collect();
            for (idx, line) in lines.iter().enumerate().rev() {
                if let Some(ref pat) = needle
                    && !line.to_ascii_lowercase().contains(pat)
                {
                    continue;
                }
                if collected.len() >= tail {
                    truncated = true;
                    break;
                }
                collected.push(ConsoleLine {
                    attempt: c.attempt.0,
                    writer: c.writer_label.clone(),
                    stream: c.stream,
                    chunk_seq: c.chunk_seq,
                    line_no: base_line + idx as i64,
                    time_ms: c.time_ms,
                    text: (*line).to_owned(),
                });
            }
            if truncated {
                break;
            }
        }
        collected.reverse();
        Ok(ConsoleLogPage { lines: collected, total_chunks, total_lines, next_seq, truncated })
    }
}
