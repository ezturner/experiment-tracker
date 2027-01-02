//! `file_stream`: history rows, hardware samples, live console output, and the summary, sent as
//! numbered lines of files.
//!
//! The client retries a timed-out request from the same line with newer lines added at the end, so
//! no two requests need to match. Each line is therefore its own batch, with `seq = line + 1`, and
//! a retry stores only what the first attempt did not.

use crate::rows::{HistogramValue, InlineTable, MediaValue};
use crate::wire;
use crate::{Adapter, Failure, MAX_BODY, Shared, history_writer_for, rows, system_writer_for, table_slug};
use axum::{
    Json,
    body::Bytes,
    extract::{Path, State},
    http::{HeaderMap, header},
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::{BTreeSet, HashMap, HashSet},
    io::Read,
};
use trk_core::{
    AttemptSpec, Clock, Counts, Error, Event, FixedCountsBatch, FixedCountsSeries, GlobalAttemptId, MetricId,
    MetricKind, MetricSpec, Result, RunRecordV4, RunState, ScalarColumns, SchemaOrPlacementSpec, SummaryValues,
    WriterSpec, api::PatchRun, check_step, frame::Key,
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
    /// Optional shared-mode writer label.
    #[serde(default, alias = "x_label")]
    label: Option<String>,
    /// Optional shared-mode primary flag (defaults to true).
    #[serde(default, alias = "x_primary")]
    primary: Option<bool>,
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
    histograms: Vec<HistogramValue>,
    tables: Vec<InlineTable>,
    media: Vec<MediaValue>,
    lists: Vec<(String, Vec<Value>)>,
    texts: Vec<(String, String)>,
}

struct LogChunk {
    offset: i64,
    content: Vec<String>,
}

/// A parsed request, plus the kinds of values in it that could not be stored.
#[derive(Default)]
struct Parsed {
    history: Vec<Line>,
    system: Vec<Line>,
    summary: Vec<(String, f64)>,
    logs: Option<LogChunk>,
    skipped: BTreeSet<String>,
    /// Exit code, once the writer/run has ended.
    ended: Option<i64>,
    label: Option<String>,
    primary: Option<bool>,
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
        let ex = rows::extract(&row);
        for why in ex.skipped {
            skipped.insert(why);
        }
        let has_any = !ex.scalars.is_empty()
            || !ex.histograms.is_empty()
            || !ex.tables.is_empty()
            || !ex.media.is_empty()
            || !ex.lists.is_empty()
            || !ex.texts.is_empty();
        if has_any {
            out.push(Line {
                seq: line + 1,
                step,
                time_ms,
                values: ex.scalars,
                histograms: ex.histograms,
                tables: ex.tables,
                media: ex.media,
                lists: ex.lists,
                texts: ex.texts,
            });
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
        b"" => Post { files: None, complete: None, exitcode: None, label: None, primary: None },
        _ => serde_json::from_slice(body).map_err(|e| Error::Invalid(format!("file_stream body: {e}")))?,
    };
    let mut p = Parsed { label: post.label.filter(|s| !s.is_empty()), primary: post.primary, ..Parsed::default() };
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
                p.logs = Some(LogChunk { offset: chunk.offset, content: chunk.content.clone() });
            }
            other => p.skipped.extend([format!("streamed file '{other}'")]),
        }
    }
    p.ended = post.complete.unwrap_or(false).then(|| post.exitcode.unwrap_or(0));
    Ok(p)
}

/// The metric a name stands for here. One that already holds something else, such as counts vs
/// scalars, keeps its meaning, and the new values use the adapter's conflict prefix.
fn metric(dict: &MetricDict, name: &str, kind: MetricKind, clock: Clock) -> Found {
    for (renamed, name) in [(false, name.to_owned()), (true, format!("{}{name}", wire::CONFLICT_PREFIX))] {
        match dict.by_name.get(name.as_str()).and_then(|id| dict.by_id.get(id)) {
            None => return Found::New(name),
            Some(d) if d.spec.kind == kind && d.spec.clock == clock => return Found::Known(d.id),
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

    /// Checks whether structured non-scalar items for `(run, attempt, writer_label, seq)` were
    /// already persisted (either in memory or in the event log from before a restart).
    async fn mark_structured_once(
        &self,
        run: &RunRecordV4,
        attempt: GlobalAttemptId,
        writer_label: &str,
        seq: i64,
    ) -> Result<bool> {
        let key = (run.id, attempt, writer_label.to_owned(), seq);
        if self.recorded_structured.lock().contains(&key) {
            return Ok(false);
        }
        // Check persisted events once in case the server restarted before a retry.
        let existing = self.store.runs.events(run.id).await?;
        let already = existing.iter().any(|e| {
            e.attempt == Some(attempt)
                && e.detail.get("_seq").and_then(Value::as_i64) == Some(seq)
                && e.detail.get("_writer").and_then(Value::as_str) == Some(writer_label)
        });
        let mut set = self.recorded_structured.lock();
        if set.len() > 200_000 {
            set.clear();
        }
        set.insert(key);
        Ok(!already)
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
        let writer_label = spec.label.clone();
        let writer = self.store.runs.register_writer(run.id, &spec).await?.id;
        let mut dict = self.store.runs.metrics(run.project).await?;
        let mut seen: HashSet<(String, MetricKind)> = HashSet::new();
        let mut fresh = vec![];
        for l in &lines {
            for (name, _) in &l.values {
                if seen.insert((name.clone(), MetricKind::Scalar))
                    && let Found::New(name) = metric(&dict, name, MetricKind::Scalar, clock)
                {
                    fresh.push(MetricSpec { clock, ..MetricSpec::scalar(name) });
                }
            }
            if l.step.is_some() {
                for h in &l.histograms {
                    if seen.insert((h.key.clone(), MetricKind::FixedCounts))
                        && let Found::New(name) = metric(&dict, &h.key, MetricKind::FixedCounts, Clock::Step)
                    {
                        fresh.push(MetricSpec { clock: Clock::Step, ..MetricSpec::fixed_counts(name) });
                    }
                }
            }
        }
        if !fresh.is_empty() {
            self.store.runs.intern_metrics(run.project, &fresh).await?;
            dict = self.store.runs.metrics(run.project).await?;
        }

        // Register any histogram bin-edge schemas needed by this batch.
        let mut schema_ids: HashMap<Vec<u64>, u32> = HashMap::new();
        for l in &lines {
            if l.step.is_none() {
                continue;
            }
            for h in &l.histograms {
                let key: Vec<u64> = h.edges.iter().map(|e| e.to_bits()).collect();
                if let std::collections::hash_map::Entry::Vacant(e) = schema_ids.entry(key) {
                    let id = self
                        .store
                        .runs
                        .register_schema(run.id, &SchemaOrPlacementSpec::Histogram { edges: h.edges.clone() })
                        .await?;
                    e.insert(id);
                }
            }
        }

        // Receipts of very old lines are gone, but the client only moves on from lines it knows
        // were stored, so anything before the window is a repeat.
        let windows = self.store.metrics.seqs(run.id, writer).await?;
        let oldest = windows.iter().find(|(a, _)| *a == attempt).map_or(0, |(_, [oldest, _])| *oldest);

        let mut appends = vec![];
        let mut structured_lines = vec![];
        for l in lines.into_iter().filter(|l| l.seq >= oldest) {
            let mut points: Vec<(i32, f64)> = Vec::with_capacity(l.values.len());
            for (name, value) in &l.values {
                match metric(&dict, name, MetricKind::Scalar, clock) {
                    Found::Known(id) => points.push((id.0, *value)),
                    _ => self
                        .warn_once(run, format!("'{name}' already holds another kind of data; its values are skipped")),
                }
            }
            // `{"a.b": 1, "a": {"b": 2}}` names one metric twice.
            points.sort_by_key(|p| p.0);
            points.dedup_by_key(|p| p.0);

            let mut fc = FixedCountsBatch::default();
            if let Some(step) = l.step {
                for h in &l.histograms {
                    match metric(&dict, &h.key, MetricKind::FixedCounts, Clock::Step) {
                        Found::Known(id) => {
                            let edge_key: Vec<u64> = h.edges.iter().map(|e| e.to_bits()).collect();
                            let schema_id = schema_ids[&edge_key];
                            fc.series.push(FixedCountsSeries {
                                metric: id.0,
                                schema_id,
                                placement_id: 0,
                                width: h.counts.len() as u32,
                                steps: vec![step],
                                times_ms: vec![l.time_ms.unwrap_or(0)],
                                counts: Counts::U64(h.counts.clone()),
                            });
                        }
                        _ => self.warn_once(
                            run,
                            format!("'{}' already holds another kind of data; its histogram is skipped", h.key),
                        ),
                    }
                }
            }

            if !points.is_empty() || !fc.series.is_empty() {
                let mut c = ScalarColumns::with_capacity(points.len());
                points.iter().for_each(|(id, v)| c.push(*id, l.step, l.time_ms, None, *v));
                let key = Key { attempt: attempt.0, writer: writer.0, seq: l.seq };
                appends.push(self.store.append_columns(run.project, run.id, key, c, fc));
            }
            if !l.tables.is_empty() || !l.media.is_empty() || !l.lists.is_empty() || !l.texts.is_empty() {
                structured_lines.push((l.seq, l.step, l.time_ms, l.tables, l.media, l.lists, l.texts));
            }
        }
        let mut failed = None;
        for r in futures::future::join_all(appends).await {
            failed = failed.or(r.err());
        }
        match failed {
            None => {}
            Some(Error::Conflict(_)) => {
                return Err(Error::Conflict(format!(
                    "run '{}' already has other data on these lines. To write from several processes in shared mode, \
                     give each process its own writer label via X-WANDB-LABEL or label",
                    run.name
                )));
            }
            Some(e) => return Err(e),
        }

        // Persist structured non-scalar values (inline tables, media descriptors, lists, text).
        for (seq, step, time_ms, tables, media, lists, texts) in structured_lines {
            if !self.mark_structured_once(run, attempt, &writer_label, seq).await? {
                continue;
            }
            let ts = time_ms.unwrap_or_else(trk_store::now_ms);
            for t in tables {
                if let Ok(batch) = trk_store::json_table_to_batch(&t.columns, &t.rows) {
                    let table_name = table_slug(&t.key);
                    let _ = self.store.put_custom_table(run.id, &table_name, step.unwrap_or(0), batch).await;
                    let detail = json!({
                        "key": t.key, "table": table_name, "columns": t.columns, "rows": t.rows.len(),
                        "_seq": seq, "_writer": writer_label,
                    });
                    let _ = self
                        .store
                        .add_event(
                            run.id,
                            &Event {
                                attempt: Some(attempt),
                                time_ms: ts,
                                step,
                                kind: "table".into(),
                                detail,
                                ..Event::default()
                            },
                        )
                        .await;
                }
            }
            for m in media {
                let detail = json!({
                    "key": m.key, "type": m.kind, "media": m.detail,
                    "_seq": seq, "_writer": writer_label,
                });
                let _ = self
                    .store
                    .add_event(
                        run.id,
                        &Event {
                            attempt: Some(attempt),
                            time_ms: ts,
                            step,
                            kind: "media".into(),
                            detail,
                            ..Event::default()
                        },
                    )
                    .await;
            }
            for (k, vals) in lists {
                let detail = json!({ "key": k, "values": vals, "_seq": seq, "_writer": writer_label });
                let _ = self
                    .store
                    .add_event(
                        run.id,
                        &Event {
                            attempt: Some(attempt),
                            time_ms: ts,
                            step,
                            kind: "list".into(),
                            detail,
                            ..Event::default()
                        },
                    )
                    .await;
            }
            for (k, val) in texts {
                let detail = json!({
                    "key": k, "value": trk_core::redact::text(&val),
                    "_seq": seq, "_writer": writer_label,
                });
                let _ = self
                    .store
                    .add_event(
                        run.id,
                        &Event {
                            attempt: Some(attempt),
                            time_ms: ts,
                            step,
                            kind: "text".into(),
                            detail,
                            ..Event::default()
                        },
                    )
                    .await;
            }
        }
        Ok(())
    }

    async fn store_post(
        &self,
        run: RunRecordV4,
        p: Parsed,
        header_label: Option<String>,
        header_primary: Option<bool>,
    ) -> Result<()> {
        for what in &p.skipped {
            self.warn_once(&run, format!("{what} is not stored by this version of trk"));
        }
        let label = p.label.or(header_label);
        let primary = p.primary.or(header_primary).unwrap_or(true);
        let hist_spec = history_writer_for(label.as_deref());
        let sys_spec = system_writer_for(label.as_deref());

        let attempt = self.attempt(&run).await?;
        if let Some(lbl) = label.as_deref()
            && primary
        {
            self.primary_writers.lock().entry((run.id, attempt)).or_default().insert(lbl.to_owned());
        }
        let last_step = p.history.last().and_then(|l| l.step);
        let sampled = !p.system.is_empty();
        let (history, system) = tokio::join!(
            self.append(&run, attempt, hist_spec.clone(), Clock::Step, p.history),
            self.append(&run, attempt, sys_spec.clone(), Clock::WallTime, p.system),
        );
        history.and(system)?;
        let writer = self.store.runs.register_writer(run.id, &hist_spec).await?.id;
        if let Some(log) = p.logs {
            self.store.append_log_lines(run.id, log.offset, &log.content).await?;
            if !log.content.is_empty() {
                let trimmed: Vec<String> =
                    log.content.iter().map(|s| s.trim_end_matches(['\r', '\n']).to_owned()).collect();
                // Never let structured console chunk issues fail history/summary/exit persistence.
                if let Err(e) =
                    self.store_console_lines(&run, attempt, writer, &hist_spec.label, log.offset, trimmed).await
                {
                    tracing::warn!(run = %run.name, error = %e, "compat output.log console chunk skipped");
                    self.warn_once(&run, format!("some output.log lines were skipped: {e}"));
                }
            }
        }
        self.store.heartbeat(run.id, writer, last_step).await?;
        if sampled {
            let writer = self.store.runs.register_writer(run.id, &sys_spec).await?.id;
            self.store.heartbeat(run.id, writer, None).await?;
        }

        // Shared-mode completion: a non-primary writer (`primary == false`) never terminates the
        // run, and a primary writer only finishes the run once no other registered primary writers
        // remain active on this attempt.
        let mut should_finish = p.ended.is_some();
        if let Some(code) = p.ended {
            if !primary {
                should_finish = false;
            } else if let Some(lbl) = label.as_deref() {
                let mut map = self.primary_writers.lock();
                if let Some(set) = map.get_mut(&(run.id, attempt)) {
                    set.remove(lbl);
                    if !set.is_empty() {
                        should_finish = false;
                    }
                }
            }
            if !should_finish {
                let detail = json!({ "writer": label, "primary": primary, "exitcode": code });
                let _ = self
                    .store
                    .add_event(
                        run.id,
                        &Event {
                            attempt: Some(attempt),
                            step: last_step,
                            kind: "writer_finished".into(),
                            detail,
                            ..Event::default()
                        },
                    )
                    .await;
            }
        }

        let state = should_finish
            .then(|| p.ended.map(|code| if code == 0 { RunState::Finished } else { RunState::Failed }))
            .flatten()
            .filter(|_| !run.state.is_terminal());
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
        writer_label: &str,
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
                        writer_label: Some(writer_label.to_owned()),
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
    extensions: axum::http::Extensions,
    Path((entity, project, run)): Path<(String, String, String)>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Json<Value>, Failure> {
    crate::principal_from(&extensions)?
        .require_project(&crate::project_slug(&entity, &project), trk_core::auth::ProjectAction::Write)?;
    let run = app.run(&entity, &project, &run).await?;
    let gzip = headers.get(header::CONTENT_ENCODING).is_some_and(|v| v.as_bytes().eq_ignore_ascii_case(b"gzip"));
    let h = |k: &str| headers.get(k).and_then(|v| v.to_str().ok()).map(str::trim).filter(|s| !s.is_empty());
    let header_label = h("x-wandb-label").or_else(|| h("x-trk-writer-label")).map(str::to_owned);
    let header_primary = h("x-wandb-primary").and_then(|v| v.parse::<bool>().ok());
    let parsed = tokio::task::spawn_blocking(move || parse(&body, gzip)).await;
    app.store_post(
        run,
        parsed.map_err(|_| Error::Unavailable("the request was not read".into()))??,
        header_label,
        header_primary,
    )
    .await?;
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
                ]},
                "output.log": {"offset": 0, "content": ["epoch 1\n", "epoch 2\n"]}
            },
            "complete": true, "exitcode": 3
        });
        let p = parse(&serde_json::to_vec(&body).unwrap(), false).unwrap();
        let keys: Vec<_> = p.history.iter().map(|l| (l.seq, l.step, l.time_ms)).collect();
        assert_eq!(keys, [(8, Some(70), Some(1500)), (10, Some(71), None), (11, Some(10), None)]);
        assert!(p.history[0].values[0].1.is_nan());
        assert_eq!(p.history[1].texts, [("note".into(), "x".into())]);
        assert_eq!(p.system.len(), 1);
        assert_eq!(p.system[0].time_ms, Some(2000));
        assert_eq!(p.logs.as_ref().unwrap().content, ["epoch 1\n", "epoch 2\n"]);
        assert_eq!(p.ended, Some(3));
        assert_eq!(
            p.skipped.into_iter().collect::<Vec<_>>(),
            ["line without a usable step or time", "unreadable line"]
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
