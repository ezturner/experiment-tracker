//! Parquet files beside the metric history: the profile of a step, and the rollouts of a step. Any
//! Parquet reader opens them. Each belongs to one run and step; descendants see it up to their fork.

use crate::{
    blocking,
    engine::segment::{load_meta, read_rows},
    io_err, now_ms,
    store::Store,
    traits::{BlobStore, RunStoreV4, TableFile, TableKind, TableStoreV4, TraceStoreV4},
};
use arrow_array::{
    Array, ArrayRef, Float64Array, Int32Array, Int64Array, ListArray, RecordBatch, StringArray,
    builder::{Float32Builder, Int32Builder, ListBuilder},
    cast::AsArray,
    types::{ArrowPrimitiveType, Float32Type, Float64Type, Int32Type, Int64Type},
};
use arrow_schema::{DataType, Field, Schema};
use async_trait::async_trait;
use parquet::{
    arrow::ArrowWriter,
    basic::{Compression, Encoding, ZstdLevel},
    file::{
        metadata::KeyValue,
        properties::{EnabledStatistics, WriterProperties, WriterPropertiesBuilder},
    },
    schema::types::ColumnPath,
};
use serde::{Deserialize, Serialize};
use std::{
    collections::{HashMap, hash_map::Entry},
    ops::Range,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
};
use trk_core::{
    Error, ProjectId, Result, RunId,
    api::{RunSteps, TableList},
    rollout::{
        Episode, Filter, Healthy, Rollout, RolloutInfo, RolloutPage, RolloutQuery, RolloutUpload, Sort, Status,
        StatusCounts,
    },
    trace::{Category, Flame, Frame, Pick, Profile, RankFacts, RankTrace, Span, TraceInfo, TraceSummary, TraceUpload},
};

/// Decoded files, by path and whether transcripts were read.
pub(crate) type TableCache = moka::sync::Cache<(String, bool), Table>;

#[derive(Clone)]
pub(crate) enum Table {
    Profile(Arc<Profile>),
    Rollouts(Arc<Rollouts>),
}

pub(crate) fn cache() -> TableCache {
    let weigh = |_: &(String, bool), t: &Table| {
        let bytes = match t {
            Table::Profile(p) => p.self_ns.len() * 12 + p.frames.len() * 64 + p.ranks.len() * 64,
            Table::Rollouts(r) => r.bytes,
        };
        u32::try_from(bytes).unwrap_or(u32::MAX)
    };
    moka::sync::Cache::builder().max_capacity(128 << 20).weigher(weigh).build()
}

fn props(kind: TableKind) -> Result<WriterPropertiesBuilder> {
    let zstd = ZstdLevel::try_new(1).map_err(io_err("configure zstd"))?;
    let format = KeyValue::new("trk.table".into(), kind.as_str().to_owned());
    let mut p = WriterProperties::builder()
        .set_compression(Compression::ZSTD(zstd))
        .set_statistics_enabled(EnabledStatistics::Page)
        .set_created_by("trk".into())
        .set_key_value_metadata(Some(vec![format]));
    for name in ["start_ns", "dur_ns", "token_at.list.element"] {
        let path = ColumnPath::new(name.split('.').map(str::to_owned).collect());
        p = p.set_column_dictionary_enabled(path.clone(), false);
        p = p.set_column_encoding(path, Encoding::DELTA_BINARY_PACKED);
    }
    Ok(p)
}

fn corrupt(what: &str) -> Error {
    Error::Corrupt(format!("a table file has no usable '{what}'"))
}

fn values<'a, T: ArrowPrimitiveType>(b: &'a RecordBatch, name: &str) -> Result<&'a [T::Native]> {
    let a = b.column_by_name(name).and_then(|a| a.as_primitive_opt::<T>());
    a.map(|a| &a.values()[..]).ok_or_else(|| corrupt(name))
}

fn text<'a>(b: &'a RecordBatch, name: &str) -> Result<&'a StringArray> {
    b.column_by_name(name).and_then(|a| a.as_string_opt::<i32>()).ok_or_else(|| corrupt(name))
}

// ------------------------------------------------------------------------------------ profiles

/// What a reader needs before any row: the shape of the merged profile, and where ranks start.
#[derive(Serialize, Deserialize)]
struct TraceHead {
    step: i64,
    ranks: Vec<RankFacts>,
    frames: Vec<(String, Category, Option<u32>)>,
}
const HEAD: &str = "trk.trace";
/// Several small ranks share a row group; a rank never spans two.
const GROUP: usize = 64 << 10;

fn trace_schema() -> Arc<Schema> {
    let field = |name, kind, null| Field::new(name, kind, null);
    Arc::new(Schema::new(vec![
        // `frame` rows hold the own time per rank and call path, `span` rows single calls.
        field("kind", DataType::Utf8, false),
        field("rank", DataType::Int32, false),
        field("id", DataType::Int32, false),
        field("parent", DataType::Int32, true),
        field("name", DataType::Utf8, false),
        field("category", DataType::Utf8, false),
        field("track", DataType::Utf8, true),
        field("start_ns", DataType::Int64, true),
        field("dur_ns", DataType::Int64, false),
        field("calls", DataType::Int32, false),
    ]))
}

/// The file of one profile, and the line a list of profiles shows.
pub(crate) fn encode_trace(up: &TraceUpload) -> Result<(Vec<u8>, i64, TraceInfo)> {
    let mut ranks: Vec<&RankTrace> = up.ranks.iter().collect();
    ranks.sort_by_key(|r| r.rank);
    let profile = Profile::fold(up.step, &up.ranks)?;
    let head = TraceHead {
        step: up.step,
        ranks: profile.ranks.clone(),
        frames: profile.frames.iter().map(|f| (f.name.clone(), f.category, f.parent)).collect(),
    };
    let head = serde_json::to_string(&head).map_err(io_err("describe a profile"))?;
    let schema = trace_schema();
    let p = props(TableKind::Trace)?.set_max_row_group_row_count(None).build();
    let mut out = ArrowWriter::try_new(vec![], schema.clone(), Some(p)).map_err(io_err("write a profile"))?;
    out.append_key_value_metadata(KeyValue::new(HEAD.into(), head));

    let n = profile.frames.len();
    let cells = 0..profile.self_ns.len();
    let of = |i: usize| &profile.frames[i % n];
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(StringArray::from_iter_values(cells.clone().map(|_| "frame"))) as ArrayRef,
            Arc::new(Int32Array::from_iter_values(cells.clone().map(|i| profile.ranks[i / n].rank))),
            Arc::new(Int32Array::from_iter_values(cells.clone().map(|i| (i % n) as i32))),
            Arc::new(cells.clone().map(|i| of(i).parent.map(|p| p as i32)).collect::<Int32Array>()),
            Arc::new(StringArray::from_iter_values(cells.clone().map(|i| &of(i).name))),
            Arc::new(StringArray::from_iter_values(cells.clone().map(|i| of(i).category.short()))),
            Arc::new(StringArray::new_null(cells.len())),
            Arc::new(Int64Array::new_null(cells.len())),
            Arc::new(Int64Array::from(profile.self_ns.clone())),
            Arc::new(Int32Array::from_iter_values(profile.calls.iter().map(|c| *c as i32))),
        ],
    )?;
    let written = io_err::<parquet::errors::ParquetError>("write a profile");
    out.write(&batch).and_then(|()| out.flush()).map_err(&written)?;
    let mut held = 0;
    for r in ranks {
        if held > 0 && held + r.spans.len() > GROUP {
            out.flush().map_err(&written)?;
            held = 0;
        }
        held += r.spans.len();
        let s = &r.spans;
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from_iter_values(s.iter().map(|_| "span"))) as ArrayRef,
                Arc::new(Int32Array::from(vec![r.rank; s.len()])),
                Arc::new(Int32Array::from_iter_values(0..s.len() as i32)),
                Arc::new(s.iter().map(|s| s.parent.map(|p| p as i32)).collect::<Int32Array>()),
                Arc::new(StringArray::from_iter_values(s.iter().map(|s| &s.name))),
                Arc::new(StringArray::from_iter_values(s.iter().map(|s| s.category.short()))),
                Arc::new(StringArray::from_iter_values(s.iter().map(|s| &s.track))),
                Arc::new(Int64Array::from_iter_values(s.iter().map(|s| s.start_ns))),
                Arc::new(Int64Array::from_iter_values(s.iter().map(|s| s.dur_ns))),
                Arc::new(Int32Array::from(vec![1; s.len()])),
            ],
        )?;
        out.write(&batch).map_err(&written)?;
    }
    let data = out.into_inner().map_err(&written)?;
    let s = profile.summary();
    let info = TraceInfo {
        step: up.step,
        ranks: s.ranks.len() as i64,
        spans: s.spans,
        bytes: data.len() as i64,
        p50_ms: s.p50_ms,
        max_ms: s.ranks.iter().map(|r| r.total_ms).fold(0.0, f64::max),
        straggler_rank: s.straggler_rank,
        ..TraceInfo::default()
    };
    let rows = cells.len() as i64 + s.spans;
    Ok((data, rows, info))
}

fn trace_head(meta: &parquet::arrow::arrow_reader::ArrowReaderMetadata) -> Result<TraceHead> {
    let kv = meta.metadata().file_metadata().key_value_metadata();
    let head = kv.and_then(|kv| kv.iter().find(|k| k.key == HEAD)).and_then(|k| k.value.as_deref());
    head.and_then(|h| serde_json::from_str(h).ok()).ok_or_else(|| corrupt(HEAD))
}

fn read_profile(io: &dyn BlobStore, file: &TableFile) -> Result<Profile> {
    let (size, meta) = load_meta(io, &file.path, file.bytes as u64)?;
    let head = trace_head(&meta)?;
    let cells = head.ranks.len() * head.frames.len();
    let columns = [8, 9];
    let rows = read_rows(io, &file.path, &meta, size, &[0..cells as u64], |c| columns.contains(&c))?;
    let mut out = Profile { step: head.step, ranks: head.ranks, ..Profile::default() };
    out.frames = head.frames.into_iter().map(|(name, category, parent)| Frame { name, category, parent }).collect();
    for b in &rows {
        out.self_ns.extend_from_slice(values::<Int64Type>(b, "dur_ns")?);
        out.calls.extend(values::<Int32Type>(b, "calls")?.iter().map(|c| *c as u32));
    }
    if out.self_ns.len() != cells || out.frames.is_empty() {
        return Err(corrupt("frames"));
    }
    Ok(out)
}

/// The calls of one rank, from the byte ranges that hold them.
fn read_rank(io: &dyn BlobStore, file: &TableFile, rank: i32) -> Result<RankTrace> {
    let (size, meta) = load_meta(io, &file.path, file.bytes as u64)?;
    let head = trace_head(&meta)?;
    let mut at = (head.ranks.len() * head.frames.len()) as u64;
    let mut found: Option<(RankFacts, Range<u64>)> = None;
    for r in head.ranks {
        let rows = at..at + r.spans as u64;
        at = rows.end;
        if r.rank == rank {
            found = Some((r, rows));
            break;
        }
    }
    let Some((facts, rows)) = found else {
        return Err(Error::NotFound(format!("rank {rank} is not in this profile")));
    };
    let mut spans = Vec::with_capacity(facts.spans as usize);
    for b in read_rows(io, &file.path, &meta, size, &[rows], |c| c != 0 && c != 9)? {
        let (name, category, track) = (text(&b, "name")?, text(&b, "category")?, text(&b, "track")?);
        let parent = b
            .column_by_name("parent")
            .and_then(|a| a.as_primitive_opt::<Int32Type>())
            .ok_or_else(|| corrupt("parent"))?;
        let (start, dur) = (values::<Int64Type>(&b, "start_ns")?, values::<Int64Type>(&b, "dur_ns")?);
        for i in 0..b.num_rows() {
            spans.push(Span {
                name: name.value(i).to_owned(),
                category: Category::parse(category.value(i)).ok_or_else(|| corrupt("category"))?,
                start_ns: start[i],
                dur_ns: dur[i],
                parent: parent.is_valid(i).then(|| parent.value(i) as u32),
                track: track.value(i).to_owned(),
            });
        }
    }
    Ok(RankTrace {
        rank,
        node: facts.node,
        temp_c: facts.temp_c,
        clock_mhz: facts.clock_mhz,
        throttled: facts.throttled,
        spans,
    })
}

// ------------------------------------------------------------------------------------ rollouts

/// The episodes of one step, decoded.
#[derive(Default)]
pub(crate) struct Rollouts {
    pub step: i64,
    pub max_tokens: Option<i64>,
    pub rows: Vec<Rollout>,
    pub bytes: usize,
}

const MAX_TOKENS: &str = "trk.max_tokens";
/// Columns from here on hold transcripts and token arrays.
const TEXT: usize = 12;

fn rollout_schema() -> Arc<Schema> {
    let list = |kind| DataType::List(Arc::new(Field::new_list_field(kind, true)));
    let f = |name, kind| Field::new(name, kind, true);
    Arc::new(Schema::new(vec![
        f("step", DataType::Int64),
        f("episode_id", DataType::Int64),
        f("prompt_hash", DataType::Utf8),
        f("env_id", DataType::Utf8),
        f("reward", DataType::Float64),
        f("kl_mean", DataType::Float64),
        f("tokens", DataType::Int64),
        f("status", DataType::Utf8),
        f("verifier", DataType::Utf8),
        f("prompt_tokens", DataType::Int64),
        f("exit_code", DataType::Int32),
        f("verifier_ms", DataType::Float64),
        f("prompt", DataType::Utf8),
        f("completion", DataType::Utf8),
        f("verifier_output", DataType::Utf8),
        f("token_kl", list(DataType::Float32)),
        f("token_at", list(DataType::Int32)),
    ]))
}

fn rollout_batch(step: i64, rows: &[&Rollout]) -> Result<RecordBatch> {
    let strings =
        |f: fn(&Rollout) -> &str| -> ArrayRef { Arc::new(StringArray::from_iter_values(rows.iter().map(|r| f(r)))) };
    let longs =
        |f: fn(&Rollout) -> i64| -> ArrayRef { Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| f(r)))) };
    let floats =
        |f: fn(&Rollout) -> Option<f64>| -> ArrayRef { Arc::new(rows.iter().map(|r| f(r)).collect::<Float64Array>()) };
    let (mut kl, mut at) = (ListBuilder::new(Float32Builder::new()), ListBuilder::new(Int32Builder::new()));
    for r in rows {
        kl.values().append_slice(&r.token_kl);
        kl.append(!r.token_kl.is_empty());
        r.token_at.iter().for_each(|v| at.values().append_value(*v as i32));
        at.append(!r.token_at.is_empty());
    }
    Ok(RecordBatch::try_new(
        rollout_schema(),
        vec![
            Arc::new(Int64Array::from(vec![step; rows.len()])),
            longs(|r| r.episode_id),
            strings(|r| &r.prompt_hash),
            strings(|r| &r.env_id),
            floats(|r| Some(r.reward)),
            floats(|r| r.kl_mean),
            longs(|r| r.tokens),
            strings(|r| r.status.unwrap_or_default().as_str()),
            strings(|r| &r.verifier),
            longs(|r| r.prompt_tokens),
            Arc::new(rows.iter().map(|r| r.exit_code).collect::<Int32Array>()),
            floats(|r| r.verifier_ms),
            strings(|r| &r.prompt),
            strings(|r| &r.completion),
            strings(|r| &r.verifier_output),
            Arc::new(kl.finish()),
            Arc::new(at.finish()),
        ],
    )?)
}

/// Episodes as a Parquet file; the same columns whether stored or exported.
pub(crate) fn encode_rows(step: i64, max_tokens: Option<i64>, rows: &[&Rollout]) -> Result<Vec<u8>> {
    let batch = rollout_batch(step, rows)?;
    let failed = io_err::<parquet::errors::ParquetError>("write rollouts");
    let p = props(TableKind::Rollouts)?.build();
    let mut out = ArrowWriter::try_new(vec![], batch.schema(), Some(p)).map_err(&failed)?;
    if let Some(m) = max_tokens {
        out.append_key_value_metadata(KeyValue::new(MAX_TOKENS.into(), m.to_string()));
    }
    out.write(&batch).map_err(&failed)?;
    out.into_inner().map_err(&failed)
}

/// Facts of a rollout file: enough to draw a step picker without opening it.
pub(crate) fn encode_rollouts(up: RolloutUpload) -> Result<(Vec<u8>, i64, serde_json::Value)> {
    let up = up.finish()?;
    let data = encode_rows(up.step, up.max_tokens, &up.episodes.iter().collect::<Vec<_>>())?;
    let mut counts = StatusCounts::default();
    up.episodes.iter().for_each(|e| counts.add(e.status.unwrap_or_default()));
    let info = RolloutInfo { step: up.step, counts, ..RolloutInfo::default() };
    let facts = serde_json::to_value(info).map_err(io_err("describe rollouts"))?;
    Ok((data, up.episodes.len() as i64, facts))
}

fn read_rollouts(io: &dyn BlobStore, file: &TableFile, full: bool) -> Result<Rollouts> {
    let (size, meta) = load_meta(io, &file.path, file.bytes as u64)?;
    let kv = meta.metadata().file_metadata().key_value_metadata();
    let max = kv.and_then(|kv| kv.iter().find(|k| k.key == MAX_TOKENS)).and_then(|k| k.value.as_ref()?.parse().ok());
    let mut out = Rollouts { step: file.step, max_tokens: max, ..Rollouts::default() };
    for b in read_rows(io, &file.path, &meta, size, &[0..file.rows as u64], |c| full || c < TEXT)? {
        out.bytes += b.get_array_memory_size() + b.num_rows() * size_of::<Rollout>();
        let some = |name: &str, i: usize| -> Option<f64> {
            let a = b.column_by_name(name)?.as_primitive_opt::<Float64Type>()?;
            a.is_valid(i).then(|| a.value(i))
        };
        let (episode, tokens) = (values::<Int64Type>(&b, "episode_id")?, values::<Int64Type>(&b, "tokens")?);
        let (prompt_tokens, reward) = (values::<Int64Type>(&b, "prompt_tokens")?, values::<Float64Type>(&b, "reward")?);
        let (hash, env) = (text(&b, "prompt_hash")?, text(&b, "env_id")?);
        let (status, verifier) = (text(&b, "status")?, text(&b, "verifier")?);
        let exit = b.column_by_name("exit_code").and_then(|a| a.as_primitive_opt::<Int32Type>());
        let texts = if full {
            Some((text(&b, "prompt")?, text(&b, "completion")?, text(&b, "verifier_output")?))
        } else {
            None
        };
        let lists = |name: &str| -> Option<&ListArray> { b.column_by_name(name)?.as_list_opt::<i32>() };
        let (kl, at) = (lists("token_kl"), lists("token_at"));
        for i in 0..b.num_rows() {
            let mut r = Rollout {
                episode_id: episode[i],
                prompt_hash: hash.value(i).to_owned(),
                env_id: env.value(i).to_owned(),
                reward: reward[i],
                kl_mean: some("kl_mean", i),
                tokens: tokens[i],
                prompt_tokens: prompt_tokens[i],
                status: Status::parse(status.value(i)),
                verifier: verifier.value(i).to_owned(),
                exit_code: exit.filter(|a| a.is_valid(i)).map(|a| a.value(i)),
                verifier_ms: some("verifier_ms", i),
                ..Rollout::default()
            };
            if let Some((prompt, completion, output)) = texts {
                r.prompt = prompt.value(i).to_owned();
                r.completion = completion.value(i).to_owned();
                r.verifier_output = output.value(i).to_owned();
            }
            if let Some(kl) = kl.filter(|a| a.is_valid(i)) {
                r.token_kl = kl.value(i).as_primitive_opt::<Float32Type>().map_or(vec![], |a| a.values().to_vec());
            }
            if let Some(at) = at.filter(|a| a.is_valid(i)) {
                let at = at.value(i);
                let at = at.as_primitive_opt::<Int32Type>().ok_or_else(|| corrupt("token_at"))?;
                r.token_at = at.values().iter().map(|v| *v as u32).collect();
            }
            out.rows.push(r);
        }
    }
    Ok(out)
}

/// Whether any column or the transcript holds `needle`, which is lower case.
pub(crate) fn holds(r: &Rollout, needle: &str) -> bool {
    let has = |s: &str| {
        // Most text is ASCII; compare that in place.
        let n = needle.as_bytes();
        if s.is_ascii() {
            s.as_bytes().windows(n.len()).any(|w| w.eq_ignore_ascii_case(n))
        } else {
            s.to_lowercase().contains(needle)
        }
    };
    needle.is_empty()
        || has(&r.env_id)
        || has(&r.verifier)
        || has(&r.prompt_hash)
        || r.episode_id.to_string() == needle.trim_start_matches('#')
        || has(&r.prompt)
        || has(&r.completion)
        || has(&r.verifier_output)
}

/// Rows a filter leaves, in its order.
pub(crate) fn pick<'a>(t: &'a Rollouts, f: &Filter) -> Vec<&'a Rollout> {
    let mut rows: Vec<&Rollout> = t.rows.iter().collect();
    rows.retain(|r| f.status.is_none_or(|s| r.status == Some(s)) && holds(r, &f.needle));
    if let Some(ids) = &f.ids {
        rows.retain(|r| ids.contains(&r.episode_id));
    }
    let key = |r: &Rollout| match f.sort.0 {
        Sort::Id => 0.0,
        Sort::Reward => r.reward,
        Sort::Kl => r.kl_mean.unwrap_or(f64::NAN),
        Sort::Len => r.tokens as f64,
    };
    match f.sort {
        (Sort::Id, false) => {}
        (Sort::Id, true) => rows.reverse(),
        // Stable, so equal rows stay in the order of their ids. Unknown values go last.
        (_, desc) => rows.sort_by(|a, b| {
            let (a, b) = (key(a), key(b));
            let order = if desc { b.total_cmp(&a) } else { a.total_cmp(&b) };
            a.is_nan().cmp(&b.is_nan()).then(order)
        }),
    }
    rows
}

// --------------------------------------------------------------------------------------- store

/// A table file and the run that logged it.
pub(crate) struct Found {
    pub(crate) run: String,
    pub(crate) file: TableFile,
}

/// Where a new file goes. Paths are never used twice, so readers of the old one are not disturbed.
pub(crate) fn table_path(run: RunId, kind: TableKind, step: i64) -> String {
    static FILES: AtomicU64 = AtomicU64::new(0);
    let n = FILES.fetch_add(1, Relaxed);
    format!("tables/{run}/{}-{step}-{:x}-{:x}-{n}.parquet", kind.as_str(), now_ms(), std::process::id())
}

/// Files of `kind` that the run or its ancestors logged, by step.
pub(crate) async fn table_files(runs: &dyn RunStoreV4, run: RunId, kind: TableKind) -> Result<Vec<Found>> {
    let mut out: Vec<Found> = vec![];
    let (mut next, mut end) = (Some(run), i64::MAX);
    for _ in 0..1000 {
        let Some(run) = next else { break };
        let graph = runs.graph(run).await?;
        let files = runs.tables(run, kind).await?;
        if !files.is_empty() {
            let name = runs.get_run_by_id(run).await?.name;
            let live = files.into_iter().filter(|f| f.retired_at.is_none() && f.step < end);
            out.extend(live.map(|file| Found { run: name.clone(), file }));
        }
        // The run's own files hide those of an ancestor at the same step.
        next = graph.parent.map(|p| p.parent_run);
        end = end.min(graph.parent.map_or(end, |p| p.parent_end()));
    }
    out.sort_by_key(|f| f.file.step);
    out.dedup_by_key(|f| f.file.step);
    Ok(out)
}

pub(crate) async fn table_at(runs: &dyn RunStoreV4, run: RunId, kind: TableKind, step: Option<i64>) -> Result<Found> {
    let mut all = table_files(runs, run, kind).await?;
    let what = match kind {
        TableKind::Trace => "profile",
        TableKind::Rollouts => "rollouts",
    };
    let at = match step {
        None => all.len().checked_sub(1),
        Some(s) => all.iter().position(|f| f.file.step == s),
    };
    match (at, step) {
        (Some(i), _) => Ok(all.swap_remove(i)),
        (None, Some(s)) if !all.is_empty() => {
            let steps: Vec<String> = all.iter().rev().take(8).map(|f| f.file.step.to_string()).collect();
            Err(Error::NotFound(format!("no {what} at step {s}; the newest are at {}", steps.join(", "))))
        }
        _ => Err(Error::NotFound(format!("this run has no {what}"))),
    }
}

/// Parquet-backed [`TraceStoreV4`] reading and writing through a [`BlobStore`].
pub struct ParquetTraceStore {
    runs: Arc<dyn RunStoreV4>,
    blobs: Arc<dyn BlobStore>,
    cache: TableCache,
    read_only: bool,
}

impl ParquetTraceStore {
    pub fn new(runs: Arc<dyn RunStoreV4>, blobs: Arc<dyn BlobStore>, cache: TableCache, read_only: bool) -> Self {
        Self { runs, blobs, cache, read_only }
    }

    async fn profile(&self, run: RunId, step: Option<i64>) -> Result<(String, Arc<Profile>)> {
        let f = table_at(&*self.runs, run, TableKind::Trace, step).await?;
        let key = (f.file.path.clone(), true);
        if let Some(Table::Profile(p)) = self.cache.get(&key) {
            return Ok((f.run, p));
        }
        let io = self.blobs.clone();
        let p = Arc::new(blocking(move || read_profile(&*io, &f.file)).await?);
        self.cache.insert(key, Table::Profile(p.clone()));
        Ok((f.run, p))
    }
}

#[async_trait]
impl TraceStoreV4 for ParquetTraceStore {
    async fn put_trace(&self, run: RunId, up: TraceUpload) -> Result<TraceInfo> {
        if self.read_only {
            return Err(Error::Unsupported("the store is open read-only".into()));
        }
        let name = self.runs.get_run_by_id(run).await?.name;
        let step = up.step;
        let (data, rows, info) = blocking(move || encode_trace(&up)).await?;
        let facts = serde_json::to_value(&info).map_err(io_err("describe a profile"))?;
        put_blob_table(&*self.runs, &self.blobs, run, TableKind::Trace, step, data, rows, facts).await?;
        Ok(TraceInfo { run: name, ..info })
    }

    async fn traces(&self, run: RunId) -> Result<Vec<TraceInfo>> {
        let files = table_files(&*self.runs, run, TableKind::Trace).await?;
        let info = |f: Found| {
            let info: TraceInfo = serde_json::from_value(f.file.facts).map_err(|_| corrupt("facts"))?;
            Ok(TraceInfo { run: f.run, ..info })
        };
        files.into_iter().map(info).collect()
    }

    async fn trace_summary(&self, run: RunId, step: Option<i64>) -> Result<TraceSummary> {
        let (run, p) = self.profile(run, step).await?;
        Ok(TraceSummary { run, ..p.summary() })
    }

    async fn trace_flame(&self, run: RunId, step: Option<i64>, target: Pick, reference: Pick) -> Result<Flame> {
        self.profile(run, step).await?.1.flame(target, reference)
    }

    async fn rank_trace(&self, run: RunId, step: Option<i64>, rank: Pick) -> Result<(String, i64, RankTrace)> {
        let rank = match rank {
            Pick::Rank(r) => r,
            Pick::Slowest => self.profile(run, step).await?.1.summary().straggler_rank,
            Pick::Median => return Err(Error::invalid("the median is not one rank; name a rank to export")),
        };
        let f = table_at(&*self.runs, run, TableKind::Trace, step).await?;
        let io = self.blobs.clone();
        let step = f.file.step;
        Ok((f.run, step, blocking(move || read_rank(&*io, &f.file, rank)).await?))
    }
}

/// Parquet-backed [`TableStoreV4`] reading and writing RL rollouts through a [`BlobStore`].
pub struct ParquetTableStore {
    runs: Arc<dyn RunStoreV4>,
    blobs: Arc<dyn BlobStore>,
    cache: TableCache,
    read_only: bool,
}

impl ParquetTableStore {
    pub fn new(runs: Arc<dyn RunStoreV4>, blobs: Arc<dyn BlobStore>, cache: TableCache, read_only: bool) -> Self {
        Self { runs, blobs, cache, read_only }
    }

    async fn episodes(&self, file: TableFile, full: bool) -> Result<Arc<Rollouts>> {
        let key = |full| (file.path.clone(), full);
        for full in [true, full] {
            if let Some(Table::Rollouts(t)) = self.cache.get(&key(full)) {
                return Ok(t);
            }
        }
        let (io, key) = (self.blobs.clone(), key(full));
        let t = Arc::new(blocking(move || read_rollouts(&*io, &file, full)).await?);
        self.cache.insert(key, Table::Rollouts(t.clone()));
        Ok(t)
    }
}

#[async_trait]
impl TableStoreV4 for ParquetTableStore {
    async fn put_rollouts(&self, run: RunId, up: RolloutUpload) -> Result<usize> {
        if self.read_only {
            return Err(Error::Unsupported("the store is open read-only".into()));
        }
        self.runs.get_run_by_id(run).await?;
        let step = up.step;
        let (data, rows, facts) = blocking(move || encode_rollouts(up)).await?;
        put_blob_table(&*self.runs, &self.blobs, run, TableKind::Rollouts, step, data, rows, facts).await?;
        Ok(rows as usize)
    }

    async fn rollout_steps(&self, run: RunId) -> Result<Vec<RolloutInfo>> {
        let files = table_files(&*self.runs, run, TableKind::Rollouts).await?;
        let info = |f: Found| {
            let info: RolloutInfo = serde_json::from_value(f.file.facts).map_err(|_| corrupt("facts"))?;
            Ok(RolloutInfo { run: f.run, ..info })
        };
        files.into_iter().map(info).collect()
    }

    async fn rollouts(&self, run: RunId, q: &RolloutQuery) -> Result<RolloutPage> {
        let f = q.filter()?;
        let files = table_files(&*self.runs, run, TableKind::Rollouts).await?;
        let steps: Vec<i64> = files.iter().map(|f| f.file.step).collect();
        if files.is_empty() {
            return Ok(RolloutPage::default());
        }
        let Found { run, file } = table_at(&*self.runs, run, TableKind::Rollouts, q.step).await?;
        let meta = match q.fields.as_deref() {
            None | Some("" | "all") => false,
            Some("meta") => true,
            Some(x) => return Err(Error::Invalid(format!("fields is 'all' or 'meta', not '{x}'"))),
        };
        let t = self.episodes(file, !meta || !f.needle.is_empty()).await?;
        Ok(build_rollout_page(run, steps, &t, &f, meta, q.limit))
    }

    async fn healthy_rollout(&self, run: RunId, step: i64, episode: i64) -> Result<Healthy> {
        /// Steps looked through; each costs one small read the first time.
        const BACK: usize = 256;
        let f = table_at(&*self.runs, run, TableKind::Rollouts, Some(step)).await?;
        let t = self.episodes(f.file, false).await?;
        let Some(broken) = t.rows.iter().find(|r| r.episode_id == episode) else {
            return Err(Error::NotFound(format!("episode {episode} is not in step {step}")));
        };
        let mut earlier = table_files(&*self.runs, run, TableKind::Rollouts).await?;
        earlier.retain(|f| f.file.step < step);
        let mut fallback = None;
        let mut found = None;
        for f in earlier.into_iter().rev().take(BACK) {
            let t = self.episodes(f.file.clone(), false).await?;
            let mut passed = t.rows.iter().filter(|r| r.status == Some(Status::Pass));
            if let Some(r) = passed.clone().find(|r| r.prompt_hash == broken.prompt_hash) {
                found = Some(("prompt_hash", f.file, r.episode_id));
                break;
            }
            if fallback.is_none()
                && let Some(r) = passed.find(|r| r.env_id == broken.env_id)
            {
                fallback = Some(("env_id", f.file, r.episode_id));
            }
        }
        let Some((by, file, id)) = found.or(fallback) else {
            return Err(Error::NotFound(format!("no earlier episode of '{}' passed", broken.env_id)));
        };
        let t = self.episodes(file, true).await?;
        let r = t.rows.iter().find(|r| r.episode_id == id).ok_or_else(|| corrupt("episode_id"))?;
        let episode = Episode { step: t.step, rollout: r.clone(), repeats: r.repeats() };
        Ok(Healthy { matched_by: by.into(), episode })
    }

    async fn export_rollouts(&self, run: RunId, q: &RolloutQuery) -> Result<(i64, Vec<u8>)> {
        let f = q.filter()?;
        let file = table_at(&*self.runs, run, TableKind::Rollouts, q.step).await?.file;
        let t = self.episodes(file, true).await?;
        let limit = q.limit.unwrap_or(usize::MAX);
        let bytes = blocking(move || {
            let rows: Vec<&Rollout> = pick(&t, &f).into_iter().take(limit).collect();
            encode_rows(t.step, t.max_tokens, &rows).map(|b| (t.step, b))
        });
        bytes.await
    }

    async fn rollout_index(&self, run: RunId) -> Result<Vec<(i64, Rollout)>> {
        let mut out = vec![];
        for f in table_files(&*self.runs, run, TableKind::Rollouts).await? {
            let t = self.episodes(f.file, false).await?;
            out.extend(t.rows.iter().map(|r| (t.step, outline(r))));
        }
        Ok(out)
    }

    async fn rollout_version(&self, run: RunId) -> Result<i64> {
        let mut h = blake3::Hasher::new();
        for f in table_files(&*self.runs, run, TableKind::Rollouts).await? {
            h.update(f.file.path.as_bytes());
        }
        let hash = h.finalize();
        Ok(i64::from_le_bytes(std::array::from_fn(|i| hash.as_bytes()[i])))
    }
}

pub(crate) fn build_rollout_page(
    run: String,
    steps: Vec<i64>,
    t: &Rollouts,
    f: &Filter,
    meta: bool,
    limit: Option<usize>,
) -> RolloutPage {
    let mut page = RolloutPage { run, step: Some(t.step), steps, max_tokens: t.max_tokens, ..RolloutPage::default() };
    let mut kl = (0.0, 0);
    for r in &t.rows {
        let status = r.status.unwrap_or_default();
        page.total.add(status);
        if holds(r, &f.needle) {
            page.counts.add(status);
        }
        page.reward_mean += r.reward;
        page.tokens_mean += r.tokens as f64;
        if let Some(v) = r.kl_mean {
            kl = (kl.0 + v, kl.1 + 1);
        }
    }
    let n = t.rows.len().max(1) as f64;
    (page.reward_mean, page.tokens_mean) = (page.reward_mean / n, page.tokens_mean / n);
    page.kl_mean = (kl.1 > 0).then(|| kl.0 / f64::from(kl.1));
    let rows = pick(t, f);
    page.matched = rows.len();
    let show = |r: &Rollout| match meta {
        true => Episode { step: t.step, rollout: outline(r), repeats: vec![] },
        false => Episode { step: t.step, rollout: r.clone(), repeats: r.repeats() },
    };
    page.episodes = rows.into_iter().take(limit.unwrap_or(usize::MAX)).map(show).collect();
    page
}

#[allow(clippy::too_many_arguments)]
async fn put_blob_table(
    runs: &dyn RunStoreV4,
    blobs: &Arc<dyn BlobStore>,
    run: RunId,
    kind: TableKind,
    step: i64,
    data: Vec<u8>,
    rows: i64,
    facts: serde_json::Value,
) -> Result<()> {
    let path = table_path(run, kind, step);
    let file = TableFile {
        path: path.clone(),
        run,
        kind,
        step,
        rows,
        bytes: data.len() as i64,
        facts,
        created_at: now_ms(),
        retired_at: None,
    };
    let io = blobs.clone();
    blocking(move || {
        io.put(&path, &data)?;
        io.sync(&[&path])
    })
    .await?;
    runs.put_table(&file).await
}

impl Store {
    /// Stores the profile of a step. A later one for the same step replaces it.
    pub async fn put_trace(&self, run: RunId, up: TraceUpload) -> Result<TraceInfo> {
        let step = up.step;
        let info = self.traces.put_trace(run, up).await?;
        if let Ok(graph) = self.runs.graph(run).await {
            self.events.emit(crate::events::StoreEvent::RunTable {
                project: graph.project,
                run,
                kind: TableKind::Trace,
                step,
            });
        }
        Ok(info)
    }

    /// Every profile the run can show, by step.
    pub async fn traces(&self, run: RunId) -> Result<Vec<TraceInfo>> {
        self.traces.traces(run).await
    }

    /// Every step with rollouts the run can show.
    pub async fn rollout_steps(&self, run: RunId) -> Result<Vec<RolloutInfo>> {
        self.tables.rollout_steps(run).await
    }

    /// The runs of a project that logged profiles or rollouts themselves, latest first.
    pub async fn table_list(&self, project: ProjectId) -> Result<TableList> {
        let mut files: Vec<TableFile> = self.runs.all_tables().await?;
        files.retain(|f| f.retired_at.is_none());
        files.sort_by_key(|f| (std::cmp::Reverse(f.created_at), f.step));
        let mut out = TableList::default();
        // `None` for runs of other projects and deleted ones.
        let mut names: HashMap<RunId, Option<String>> = HashMap::new();
        for f in files {
            if let Entry::Vacant(e) = names.entry(f.run) {
                let r = self.runs.get_run_by_id(f.run).await?;
                e.insert((r.project == project && r.deleted_at.is_none()).then_some(r.name));
            }
            let Some(Some(name)) = names.get(&f.run) else { continue };
            let list = match f.kind {
                TableKind::Trace => &mut out.traces,
                TableKind::Rollouts => &mut out.rollouts,
            };
            match list.iter_mut().find(|r| r.run == *name) {
                Some(r) => r.steps.push(f.step),
                None => list.push(RunSteps { run: name.clone(), steps: vec![f.step] }),
            }
        }
        out.traces.iter_mut().chain(&mut out.rollouts).for_each(|r| r.steps.sort_unstable());
        Ok(out)
    }

    /// What every rank spent the step on. Without a step, the newest profile.
    pub async fn trace_summary(&self, run: RunId, step: Option<i64>) -> Result<TraceSummary> {
        self.traces.trace_summary(run, step).await
    }

    pub async fn trace_flame(&self, run: RunId, step: Option<i64>, target: Pick, reference: Pick) -> Result<Flame> {
        self.traces.trace_flame(run, step, target, reference).await
    }

    /// Every call of one rank, and the name of the run that recorded them.
    pub async fn rank_trace(&self, run: RunId, step: Option<i64>, rank: Pick) -> Result<(String, i64, RankTrace)> {
        self.traces.rank_trace(run, step, rank).await
    }

    /// Stores the episodes of a step. Later ones for the same step replace them.
    pub async fn put_rollouts(&self, run: RunId, up: RolloutUpload) -> Result<usize> {
        let step = up.step;
        let n = self.tables.put_rollouts(run, up).await?;
        if let Ok(graph) = self.runs.graph(run).await {
            self.events.emit(crate::events::StoreEvent::RunTable {
                project: graph.project,
                run,
                kind: TableKind::Rollouts,
                step,
            });
        }
        Ok(n)
    }

    /// Episodes of one step. A run without any gives an empty page rather than an error.
    pub async fn rollouts(&self, run: RunId, q: &RolloutQuery) -> Result<RolloutPage> {
        self.tables.rollouts(run, q).await
    }

    /// The nearest earlier step where the same prompt passed, or else another of its environment.
    pub async fn healthy_rollout(&self, run: RunId, step: i64, episode: i64) -> Result<Healthy> {
        self.tables.healthy_rollout(run, step, episode).await
    }

    /// The step and the matching episodes as a Parquet file of their own.
    pub async fn export_rollouts(&self, run: RunId, q: &RolloutQuery) -> Result<(i64, Vec<u8>)> {
        self.tables.export_rollouts(run, q).await
    }

    /// Every episode without its transcript, by step, and which files that covers.
    pub async fn rollout_index(&self, run: RunId) -> Result<Vec<(i64, Rollout)>> {
        self.tables.rollout_index(run).await
    }

    /// Changes whenever the rollouts a run shows do.
    pub async fn rollout_version(&self, run: RunId) -> Result<i64> {
        self.tables.rollout_version(run).await
    }

    /// Live non-retired table files visible to `run` (including fork ancestors up to `fork_step`).
    pub async fn live_table_files(&self, run: RunId, kind: TableKind) -> Result<Vec<(String, TableFile)>> {
        Ok(table_files(&*self.runs, run, kind).await?.into_iter().map(|f| (f.run, f.file)).collect())
    }
}

/// Everything but transcripts and token arrays.
pub(crate) fn outline(r: &Rollout) -> Rollout {
    Rollout {
        episode_id: r.episode_id,
        prompt_hash: r.prompt_hash.clone(),
        env_id: r.env_id.clone(),
        reward: r.reward,
        kl_mean: r.kl_mean,
        tokens: r.tokens,
        prompt_tokens: r.prompt_tokens,
        status: r.status,
        verifier: r.verifier.clone(),
        exit_code: r.exit_code,
        verifier_ms: r.verifier_ms,
        ..Rollout::default()
    }
}
