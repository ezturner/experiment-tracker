//! `file_stream`: history rows, hardware samples and the summary, sent as numbered lines of files.
//!
//! The client retries a timed-out request from the same line with newer lines added at the end, so
//! no two requests need to match. Each line is therefore its own batch, with `seq = line + 1`, and
//! a retry stores only what the first attempt did not.

use crate::wire;
use crate::{Adapter, Failure, MAX_BODY, Shared, history_writer, rows, system_writer};
use axum::{
    Json,
    body::Bytes,
    extract::{Path, State},
    http::{HeaderMap, header},
};
use serde::Deserialize;
use serde_json::Value;
use std::{
    collections::{BTreeSet, HashMap, HashSet},
    io::Read,
};
use trk_core::{
    AttemptSpec, Clock, Error, FixedCountsBatch, GlobalAttemptId, MetricId, MetricKind, MetricSpec, Result,
    RunRecordV4, RunState, ScalarColumns, SummaryValues, WriterSpec, api::PatchRun, check_step, frame::Key,
};
use trk_store::{MetricDict, catalog::RunGraph};

#[derive(Deserialize)]
struct Post {
    #[serde(default)]
    files: Option<HashMap<String, Chunk>>,
    #[serde(default)]
    complete: Option<bool>,
    #[serde(default)]
    exitcode: Option<i64>,
}

#[derive(Default, Deserialize)]
struct Chunk {
    #[serde(default)]
    offset: i64,
    #[serde(default)]
    content: Vec<String>,
}

/// One line of history or hardware samples.
struct Line {
    seq: i64,
    step: Option<i64>,
    time_ms: Option<i64>,
    values: Vec<(String, f64)>,
}

/// A parsed request, plus the kinds of values in it that are not scalars.
#[derive(Default)]
struct Parsed {
    history: Vec<Line>,
    system: Vec<Line>,
    summary: Vec<(String, f64)>,
    /// Streamed `output.log` chunk `(line_offset, lines)` routed into `ConsoleLog` storage.
    console: Option<(i64, Vec<String>)>,
    skipped: BTreeSet<String>,
    /// Exit code, once the run has ended.
    ended: Option<i64>,
}

fn lines(chunk: &Chunk, clock: Clock, skipped: &mut BTreeSet<String>) -> Result<Vec<Line>> {
    if !(0..i64::MAX / 2).contains(&chunk.offset) {
        return Err(Error::invalid("a file chunk needs a line offset of 0 or more"));
    }
    let mut out = vec![];
    for (i, text) in chunk.content.iter().enumerate() {
        let line = chunk.offset + i as i64;
        let Some(row) = rows::object(text) else {
            skipped.insert("unreadable line".into());
            continue;
        };
        let get = |k: &str| row.get(k).and_then(rows::number).filter(|v| v.is_finite());
        let time_ms = get("_timestamp").map(|t| (t * 1000.0).round() as i64).filter(|t| (0..1 << 53).contains(t));
        let step = match clock {
            // Rows logged without a step count lines instead.
            Clock::Step => Some(get("_step").map_or(line, |s| s as i64)),
            Clock::WallTime => None,
        };
        if step.is_some_and(|s| check_step(s).is_err()) || (clock == Clock::WallTime && time_ms.is_none()) {
            skipped.insert("line without a usable step or time".into());
            continue;
        }
        let mut values = vec![];
        rows::flatten(&row, &mut |k, v| values.push((k, v)), &mut |why| skipped.extend([why.to_owned()]));
        if !values.is_empty() {
            out.push(Line { seq: line + 1, step, time_ms, values });
        }
    }
    Ok(out)
}

fn parse(body: &[u8], gzip: bool) -> Result<Parsed> {
    let mut plain = vec![];
    let body = if gzip {
        let read = flate2::read::MultiGzDecoder::new(body).take(MAX_BODY as u64 + 1).read_to_end(&mut plain);
        read.map_err(|e| Error::Invalid(format!("gzip: {e}")))?;
        if plain.len() > MAX_BODY {
            return Err(Error::TooLarge(format!("a request holds at most {} MiB", MAX_BODY >> 20)));
        }
        &plain
    } else {
        body
    };
    // An empty body is a heartbeat.
    let post: Post = match body {
        b"" => Post { files: None, complete: None, exitcode: None },
        _ => serde_json::from_slice(body).map_err(|e| Error::Invalid(format!("file_stream body: {e}")))?,
    };
    let mut p = Parsed::default();
    for (name, chunk) in post.files.iter().flatten() {
        match name.as_str() {
            wire::HISTORY => p.history = lines(chunk, Clock::Step, &mut p.skipped)?,
            wire::EVENTS => p.system = lines(chunk, Clock::WallTime, &mut p.skipped)?,
            wire::SUMMARY => {
                if let Some(row) = chunk.content.last().and_then(|t| rows::object(t)) {
                    let kinds = &mut p.skipped;
                    rows::flatten(&row, &mut |k, v| p.summary.push((k, v)), &mut |why| kinds.extend([why.to_owned()]));
                    p.summary.extend(row.get("_runtime").and_then(rows::number).map(|v| ("_runtime".into(), v)));
                }
            }
            "output.log" => {
                if !(0..i64::MAX / 2).contains(&chunk.offset) {
                    return Err(Error::invalid("output.log chunk needs a line offset of 0 or more"));
                }
                if !chunk.content.is_empty() {
                    let lines: Vec<String> =
                        chunk.content.iter().map(|s| s.trim_end_matches(['\r', '\n']).to_owned()).collect();
                    p.console = Some((chunk.offset, lines));
                }
            }
            other => p.skipped.extend([format!("streamed file '{other}'")]),
        }
    }
    p.ended = post.complete.unwrap_or(false).then(|| post.exitcode.unwrap_or(0));
    Ok(p)
}

/// The metric a name stands for here. One that already holds something else, such as counts, keeps
/// its meaning, and the new values use the adapter’s conflict prefix.
fn metric(dict: &MetricDict, name: &str, clock: Clock) -> Found {
    for (renamed, name) in [(false, name.to_owned()), (true, format!("{}{name}", wire::CONFLICT_PREFIX))] {
        match dict.by_name.get(name.as_str()).and_then(|id| dict.by_id.get(id)) {
            None => return Found::New(name),
            Some(d) if d.spec.kind == MetricKind::Scalar && d.spec.clock == clock => return Found::Known(d.id),
            Some(_) if renamed => break,
            Some(_) => {}
        }
    }
    Found::Clash
}

enum Found {
    Known(MetricId),
    New(String),
    Clash,
}

impl Adapter {
    /// The attempt that a request without a process id belongs to: the newest.
    pub async fn attempt(&self, run: &RunRecordV4) -> Result<GlobalAttemptId> {
        let graph = self.store.runs.graph(run.id).await?;
        match graph.attempts.iter().rev().find(|a| !a.deleted) {
            Some(a) => Ok(a.id),
            None => self.next_attempt(&graph).await,
        }
    }

    /// Starts an attempt after those in `seen`. Requests that saw the same ones get the same new
    /// one, so a startup that arrives twice at once is one restart.
    pub async fn next_attempt(&self, seen: &RunGraph) -> Result<GlobalAttemptId> {
        let last = seen.attempts.last().map_or(0, |a| a.id.0);
        let spec = AttemptSpec { client_attempt_token: Some(format!("start-after-{last}")), ..AttemptSpec::default() };
        Ok(GlobalAttemptId(self.store.create_attempt(seen.run, spec).await?.attempt_id))
    }

    /// Stores the lines that are not stored yet, all at once so that they share one disk sync.
    async fn append(
        &self,
        run: &RunRecordV4,
        attempt: GlobalAttemptId,
        spec: WriterSpec,
        clock: Clock,
        lines: Vec<Line>,
    ) -> Result<()> {
        if lines.is_empty() {
            return Ok(());
        }
        let writer = self.store.runs.register_writer(run.id, &spec).await?.id;
        let mut dict = self.store.runs.metrics(run.project).await?;
        let mut seen = HashSet::new();
        let mut fresh = vec![];
        for (name, _) in lines.iter().flat_map(|l| &l.values) {
            if seen.insert(name.as_str())
                && let Found::New(name) = metric(&dict, name, clock)
            {
                fresh.push(MetricSpec { clock, ..MetricSpec::scalar(name) });
            }
        }
        if !fresh.is_empty() {
            self.store.runs.intern_metrics(run.project, &fresh).await?;
            dict = self.store.runs.metrics(run.project).await?;
        }
        // Receipts of very old lines are gone, but the client only moves on from lines it knows
        // were stored, so anything before the window is a repeat.
        let windows = self.store.metrics.seqs(run.id, writer).await?;
        let oldest = windows.iter().find(|(a, _)| *a == attempt).map_or(0, |(_, [oldest, _])| *oldest);

        let mut appends = vec![];
        for l in lines.into_iter().filter(|l| l.seq >= oldest) {
            let mut points: Vec<(i32, f64)> = Vec::with_capacity(l.values.len());
            for (name, value) in &l.values {
                match metric(&dict, name, clock) {
                    Found::Known(id) => points.push((id.0, *value)),
                    _ => self
                        .warn_once(run, format!("'{name}' already holds another kind of data; its values are skipped")),
                }
            }
            // `{"a.b": 1, "a": {"b": 2}}` names one metric twice.
            points.sort_by_key(|p| p.0);
            points.dedup_by_key(|p| p.0);
            if points.is_empty() {
                continue;
            }
            let mut c = ScalarColumns::with_capacity(points.len());
            points.iter().for_each(|(id, v)| c.push(*id, l.step, l.time_ms, None, *v));
            let key = Key { attempt: attempt.0, writer: writer.0, seq: l.seq };
            appends.push(self.store.append_columns(run.project, run.id, key, c, FixedCountsBatch::default()));
        }
        let mut failed = None;
        for r in futures::future::join_all(appends).await {
            failed = failed.or(r.err());
        }
        match failed {
            None => Ok(()),
            Some(Error::Conflict(_)) => Err(Error::Conflict(format!(
                "run '{}' already has other data on these lines. Several processes writing one run (mode=\"shared\") \
                 is not supported yet: give each its own id and one group",
                run.name
            ))),
            Some(e) => Err(e),
        }
    }

    async fn store_post(&self, run: RunRecordV4, p: Parsed) -> Result<()> {
        for what in &p.skipped {
            self.warn_once(&run, format!("{what} is not stored by this version of trk"));
        }
        let attempt = self.attempt(&run).await?;
        let last_step = p.history.last().and_then(|l| l.step);
        let sampled = !p.system.is_empty();
        let (history, system) = tokio::join!(
            self.append(&run, attempt, history_writer(), Clock::Step, p.history),
            self.append(&run, attempt, system_writer(), Clock::WallTime, p.system),
        );
        history.and(system)?;
        let writer = self.store.runs.register_writer(run.id, &history_writer()).await?.id;
        if let Some((offset, lines)) = p.console {
            // Never let console log issues fail history/summary/exit persistence.
            if let Err(e) = self.store_console_lines(&run, attempt, writer, offset, lines).await {
                tracing::warn!(run = %run.name, error = %e, "compat output.log chunk skipped");
                self.warn_once(&run, format!("some output.log lines were skipped: {e}"));
            }
        }
        self.store.heartbeat(run.id, writer, last_step).await?;
        if sampled {
            let writer = self.store.runs.register_writer(run.id, &system_writer()).await?.id;
            self.store.heartbeat(run.id, writer, None).await?;
        }

        let state = p.ended.map(|code| if code == 0 { RunState::Finished } else { RunState::Failed });
        // A repeated last request finds the run already ended.
        let state = state.filter(|_| !run.state.is_terminal());
        if state.is_some() || !p.summary.is_empty() {
            let explicit = |(k, v)| (k, SummaryValues { sum: Some(v), ..SummaryValues::default() });
            let summary = p.summary.into_iter().map(explicit).collect();
            self.store
                .patch_run(run.id, PatchRun { state, summary: Some(summary), ..PatchRun::default() }, None)
                .await?;
        }
        Ok(())
    }

    async fn store_console_lines(
        &self,
        run: &RunRecordV4,
        attempt: GlobalAttemptId,
        writer: trk_core::WriterId,
        offset: i64,
        lines: Vec<String>,
    ) -> Result<()> {
        use trk_core::console::{
            ConsoleChunkUpload, ConsoleStream, MAX_CONSOLE_CHUNK_BYTES, MAX_CONSOLE_LINES_PER_CHUNK,
        };
        if lines.is_empty() {
            return Ok(());
        }
        // Leave headroom below the 1 MiB ingest cap for redaction expansion & newline separators.
        let byte_budget = MAX_CONSOLE_CHUNK_BYTES / 2;

        // Keep 1 stored line per client line so `chunk_seq` offsets stay aligned with the client's
        // line counter; redact BEFORE truncating so secrets straddling the line cap cannot leak.
        let max_line = trk_core::console::MAX_CONSOLE_LINE_BYTES;
        let flat: Vec<String> = lines
            .into_iter()
            .map(|l| {
                let single = trk_core::redact::text(&l.replace(['\r', '\n'], " "));
                if single.len() <= max_line {
                    single
                } else {
                    let mut end = max_line.saturating_sub(12);
                    while end > 0 && !single.is_char_boundary(end) {
                        end -= 1;
                    }
                    format!("{} [truncated]", &single[..end])
                }
            })
            .collect();

        let mut cursor_offset = offset;
        let mut slice = &flat[..];
        let mut retries = 0usize;

        while !slice.is_empty() {
            let existing = self.store.runs.console_chunks(run.id).await?;
            // Skip any leading lines already covered by an existing chunk interval `[start, end)`.
            let mut covered: Vec<(i64, i64)> = existing
                .iter()
                .filter(|c| c.attempt == attempt && c.writer == writer && c.stream == ConsoleStream::Combined)
                .map(|c| (c.chunk_seq, c.chunk_seq.saturating_add(i64::from(c.lines.max(0)))))
                .collect();
            covered.sort_unstable();

            let mut skip = 0usize;
            while skip < slice.len() {
                let pos = cursor_offset + skip as i64;
                if let Some(&(_, end)) = covered.iter().find(|&&(s, e)| pos >= s && pos < e) {
                    let advance = (end - pos).max(1) as usize;
                    skip = (skip + advance).min(slice.len());
                } else {
                    break;
                }
            }
            if skip >= slice.len() {
                break;
            }
            cursor_offset += skip as i64;
            slice = &slice[skip..];

            // Stop this sub-chunk before any later already-covered interval, and stay within line/byte caps.
            let next_covered = covered.iter().find(|&&(s, _)| s > cursor_offset).map(|&(s, _)| s);
            let mut take = 0usize;
            let mut bytes = 0usize;
            while take < slice.len() && take < MAX_CONSOLE_LINES_PER_CHUNK {
                if let Some(limit) = next_covered
                    && cursor_offset + take as i64 >= limit
                {
                    break;
                }
                let line_len = slice[take].len().saturating_add(1);
                if take > 0 && bytes.saturating_add(line_len) > byte_budget {
                    break;
                }
                bytes = bytes.saturating_add(line_len);
                take += 1;
            }
            if take == 0 {
                break;
            }
            let chunk_lines = slice[..take].to_vec();
            let res = self
                .store
                .put_console_chunk(
                    run.id,
                    ConsoleChunkUpload {
                        attempt: Some(attempt.0),
                        writer: Some(writer.0),
                        writer_label: Some(wire::HISTORY_WRITER.into()),
                        chunk_seq: cursor_offset,
                        stream: ConsoleStream::Combined,
                        time_ms: None,
                        lines: chunk_lines,
                    },
                )
                .await;
            match res {
                Ok(_) => {
                    cursor_offset += take as i64;
                    slice = &slice[take..];
                    retries = 0;
                }
                Err(Error::Conflict(_)) if retries < 2 => {
                    // Concurrent extended retry won this offset: re-read covered intervals and advance.
                    retries += 1;
                }
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }
}

pub async fn file_stream(
    State(app): State<Shared>,
    Path((entity, project, run)): Path<(String, String, String)>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Json<Value>, Failure> {
    let run = app.run(&entity, &project, &run).await?;
    let gzip = headers.get(header::CONTENT_ENCODING).is_some_and(|v| v.as_bytes().eq_ignore_ascii_case(b"gzip"));
    let parsed = tokio::task::spawn_blocking(move || parse(&body, gzip)).await;
    app.store_post(run, parsed.map_err(|_| Error::Unavailable("the request was not read".into()))??).await?;
    Ok(Json(serde_json::json!({ "exitcode": null, "limits": {} })))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lines_are_numbered_from_their_offset() {
        let body = serde_json::json!({
            "files": {
                (wire::HISTORY): {"offset": 7, "content": [
                    r#"{"_step":70,"_timestamp":1.5,"loss":NaN}"#, "broken",
                    r#"{"_step":71,"note":"x"}"#, r#"{"loss":2}"#
                ]},
                (wire::EVENTS): {"offset": 0, "content": [
                    r#"{"system.cpu":5,"_timestamp":2}"#, r#"{"system.cpu":5}"#
                ]}
            },
            "complete": true, "exitcode": 3
        });
        let p = parse(&serde_json::to_vec(&body).unwrap(), false).unwrap();
        let keys: Vec<_> = p.history.iter().map(|l| (l.seq, l.step, l.time_ms)).collect();
        assert_eq!(keys, [(8, Some(70), Some(1500)), (11, Some(10), None)]);
        assert!(p.history[0].values[0].1.is_nan());
        assert_eq!(p.system.len(), 1);
        assert_eq!(p.system[0].time_ms, Some(2000));
        assert_eq!(p.ended, Some(3));
        assert_eq!(
            p.skipped.into_iter().collect::<Vec<_>>(),
            ["line without a usable step or time", "text", "unreadable line"]
        );
    }

    #[test]
    fn heartbeats_and_bad_bodies() {
        for ok in ["", "{}", r#"{"files":{}}"#, r#"{"files":null,"complete":false}"#] {
            assert!(parse(ok.as_bytes(), false).unwrap().ended.is_none());
        }
        let negative = serde_json::json!({"files": {(wire::HISTORY): {"offset": -1, "content": []}}}).to_string();
        for bad in ["[", "3", &negative, r#"{"files":{"a":3}}"#] {
            assert!(parse(bad.as_bytes(), false).is_err(), "{bad}");
        }
        assert!(parse(b"not gzip", true).is_err());
    }

    #[test]
    fn a_gzip_bomb_is_refused() {
        use std::io::Write;
        let mut gz = flate2::write::GzEncoder::new(vec![], flate2::Compression::fast());
        let zeros = vec![b' '; 1 << 20];
        (0..80).for_each(|_| gz.write_all(&zeros).unwrap());
        assert!(matches!(parse(&gz.finish().unwrap(), true), Err(Error::TooLarge(_))));
    }
}
