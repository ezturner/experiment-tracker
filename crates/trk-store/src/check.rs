//! `trk store check`: segment integrity, and a conformance suite against a naive reference.
//!
//! The suite writes a randomized history through the public API (restarts, a rewind, nested forks, late
//! corrections, NaNs, infinities), keeps every row in a plain list, and answers each query from that
//! list the slow and obvious way. Live, sealed, compacted, reopened and replayed data must all agree
//! with it. Which attempt owns which steps is the store's own word; `tests/conformance.rs` checks that.

use crate::{
    blocking,
    engine::{
        rows::Rows,
        segment::Columns,
        write::{self, SeriesSpec},
    },
    store::{Resolved, Store, StoreConfig},
    traits::*,
};
use arrow_array::{
    Array, RecordBatch,
    cast::AsArray,
    types::{Float32Type, Float64Type, Int32Type, Int64Type, UInt64Type},
};
use arrow_schema::DataType;
use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet},
    sync::Arc,
};
use trk_core::{
    AttemptSpec, Clock, Counts, Error, FixedCountsBatch, FixedCountsSeries, MetricSpec, NULL, ProjectId, Result, RunId,
    ScalarColumns, SchemaOrPlacementSpec, ViewMode, WriterSpec, api::*, bucket::floor_to, frame::Key,
    ingest::MetricRef,
};

// ----------------------------------------------------------------------------------- integrity

#[derive(Clone, Debug, Default)]
pub struct Integrity {
    pub segments: usize,
    pub rows: u64,
    /// Files with the profile or the rollouts of a step.
    pub tables: usize,
    pub bytes: u64,
    /// One line per damaged file.
    pub problems: Vec<String>,
}

/// Rereads every live segment and rebuilds its index and pyramid for comparison, then every live
/// profile and rollout file.
pub async fn integrity(store: &Store) -> Result<Integrity> {
    store.metrics.verify_integrity().await
}

pub(crate) async fn verify_segments(
    runs: &std::sync::Arc<dyn RunStoreV4>,
    io: &std::sync::Arc<dyn BlobStore>,
) -> Result<Integrity> {
    let mut out = Integrity::default();
    for part in runs.all_parts().await? {
        if part.retired_at.is_some() {
            continue;
        }
        out.segments += 1;
        out.rows += part.rows as u64;
        out.bytes += (part.bytes + part.sidecar_bytes) as u64;
        let (io, path) = (io.clone(), part.path.clone());
        if let Err(e) = blocking(move || crate::engine::segment::Segment::new(part, io).verify()).await {
            out.problems.push(format!("{path}: {e}"));
        }
    }
    for file in runs.all_tables().await? {
        if file.retired_at.is_some() {
            continue;
        }
        out.tables += 1;
        out.bytes += file.bytes as u64;
        let (io, path) = (io.clone(), file.path.clone());
        if let Err(e) = blocking(move || crate::tables::verify(&*io, &file)).await {
            out.problems.push(format!("{path}: {e}"));
        }
    }
    for chunk in runs.all_console_chunks().await? {
        out.bytes += chunk.bytes.max(0) as u64;
        let (io, path, len, digest) = (io.clone(), chunk.path.clone(), chunk.bytes.max(0) as u64, chunk.blake3.clone());
        let check = blocking(move || {
            let raw = io.get_ranges(&path, &[0..len])?;
            let bytes = raw.into_iter().next().unwrap_or_default();
            let plain = zstd::bulk::decompress(&bytes, trk_core::console::MAX_CONSOLE_CHUNK_BYTES + 1)
                .map_err(|e| Error::Corrupt(format!("corrupt console chunk: {e}")))?;
            let actual = blake3::hash(&plain).to_hex().to_string();
            if actual != digest {
                return Err(Error::Corrupt("console chunk checksum mismatch".into()));
            }
            Ok(())
        })
        .await;
        if let Err(e) = check {
            out.problems.push(format!("{}: {e}", chunk.path));
        }
    }
    Ok(out)
}

impl crate::engine::segment::Segment {
    fn verify(&self) -> Result<()> {
        let bad = |what: &str| Err(Error::Corrupt(what.to_owned()));
        if !self.intact()? {
            return bad("the file does not match its checksum");
        }
        let o = self.open()?;
        if o.index.rows() != self.part.rows as u64 {
            return bad("the row count differs from the manifest");
        }
        if !self.part.is_scalars() {
            let (index, body) = self.rebuilt(&o)?;
            let stored = self.body(&o, &[0..body.len() as u64])?;
            // Cells hold NaN, which never equals itself; compare the printed form.
            if format!("{index:?}") != format!("{:?}", o.index) || stored[0] != body {
                return bad("the routing sums do not match the counts");
            }
            return Ok(());
        }
        for m in &o.index.metrics {
            let series = o.index.series_of(m);
            let span = series[0].start..series[series.len() - 1].row_range().end;
            let block = self.read(&o, vec![span], Columns::ALL)?;
            let mut rows: Vec<(SeriesSpec, Rows)> = vec![];
            for s in series {
                let r = block.rows(s, m.clock, s.row_range())?;
                rows.push((SeriesSpec { metric: s.metric, writer: s.writer, clock: m.clock, rows: r.len() }, r));
            }
            let (mut fresh, body) = write::rebuild(rows)?;
            let mut start = series[0].start;
            for s in &mut fresh.series {
                s.start = start;
                start += s.rows;
            }
            if format!("{:?}", fresh.series) != format!("{series:?}") {
                return bad(&format!("the totals of metric {} do not match its rows", m.id));
            }
            let fresh = &fresh.metrics[0];
            // Small segments carry no tiles on disk; the ones just rebuilt are what a reader uses.
            if fresh.levels.len() != m.levels.len() {
                return bad(&format!("metric {} is missing pyramid levels", m.id));
            }
            let cache = moka::sync::Cache::new(0);
            for (a, b) in fresh.levels.iter().zip(&m.levels) {
                let all: Vec<usize> = (0..b.chunks.len()).collect();
                let stored = self.tiles(&o, b, &all, &cache)?;
                if (a.width, a.band, a.chunks.len()) != (b.width, b.band, b.chunks.len()) {
                    return bad(&format!("metric {} has a different pyramid shape", m.id));
                }
                for (c, t) in a.chunks.iter().zip(stored) {
                    let blob = &body[c.offset as usize..(c.offset + c.len) as usize];
                    let mut want = crate::engine::sidecar::Tiles::decode(blob, a.width)?;
                    if !a.band {
                        want.series.iter_mut().for_each(|s| s.0 += m.series.start);
                    }
                    if format!("{want:?}") != format!("{t:?}") {
                        return bad(&format!("a width-{} tile of metric {} does not match its rows", a.width, m.id));
                    }
                }
            }
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------------- reference

#[derive(Clone, Debug)]
struct Row {
    attempt: i32,
    slot: u64,
    metric: i32,
    at: i64,
    seq: i64,
    rev: i64,
    value: f64,
}

#[derive(Clone, Debug)]
struct CountRow {
    attempt: i32,
    slot: u64,
    metric: i32,
    at: i64,
    seq: i64,
    rev: i64,
    /// Already in logical order.
    counts: Vec<u64>,
}

/// Every row ever accepted, in arrival order.
#[derive(Default)]
struct Reference {
    rows: Vec<Row>,
    counts: Vec<CountRow>,
    clocks: HashMap<i32, Clock>,
}

/// A visible, winning sample.
#[derive(Clone, Copy, Debug)]
struct Sample {
    piece: usize,
    attempt: i32,
    writer: i32,
    at: i64,
    value: f64,
}

type Line = (Vec<i64>, Vec<f64>);

impl Reference {
    fn clip(&self, scope: &QueryScope, piece: usize, metric: i32) -> (i64, i64) {
        let p = &scope.pieces[piece];
        let (own, asked) = match self.clocks[&metric] {
            Clock::Step => (&p.step_range, &scope.step_range),
            Clock::WallTime => (&p.time_range_ms, &scope.time_range_ms),
        };
        let (a, b) = own.as_ref().map_or((0, i64::MAX), |r| (r.start, r.end));
        asked.as_ref().map_or((a, b), |r| (a.max(r.start), b.min(r.end)))
    }

    fn samples(&self, scope: &QueryScope, names: &HashMap<u64, i32>, metric: i32) -> Vec<Sample> {
        let keep = |slot: u64| scope.writers.as_ref().is_none_or(|w| w.iter().any(|w| w.0 == names[&slot]));
        let mut best: BTreeMap<(usize, i32, i64), (i64, usize)> = BTreeMap::new();
        for (piece, p) in scope.pieces.iter().enumerate() {
            let (lo, hi) = self.clip(scope, piece, metric);
            for (i, r) in self.rows.iter().enumerate() {
                let hit = r.attempt == p.attempt.0 && r.metric == metric && r.rev <= p.snapshot && keep(r.slot);
                if hit && r.at >= lo && r.at < hi {
                    let e = best.entry((piece, names[&r.slot], r.at)).or_insert((r.seq, i));
                    if (r.seq, i) >= *e {
                        *e = (r.seq, i);
                    }
                }
            }
        }
        best.into_iter()
            .map(|((piece, writer, at), (_, i))| Sample {
                piece,
                writer,
                at,
                attempt: scope.pieces[piece].attempt.0,
                value: self.rows[i].value,
            })
            .collect()
    }

    /// `(piece, writer, step)` of every visible count vector, and the newest row that holds it.
    fn counted(
        &self,
        scope: &QueryScope,
        names: &HashMap<u64, i32>,
        metric: i32,
    ) -> BTreeMap<(usize, i32, i64), (i64, usize)> {
        let mut best: BTreeMap<(usize, i32, i64), (i64, usize)> = BTreeMap::new();
        for (piece, p) in scope.pieces.iter().enumerate() {
            let (lo, hi) = self.clip(scope, piece, metric);
            for (i, c) in self.counts.iter().enumerate() {
                if c.metric != metric || c.attempt != p.attempt.0 || c.rev > p.snapshot {
                    continue;
                }
                // Other runs have writers that this one has no name for.
                let writer = names[&c.slot];
                let kept = scope.writers.as_ref().is_none_or(|w| w.iter().any(|w| w.0 == writer));
                if kept && c.at >= lo && c.at < hi {
                    let e = best.entry((piece, writer, c.at)).or_insert((c.seq, i));
                    *e = (*e).max((c.seq, i));
                }
            }
        }
        best
    }

    /// `(min, max, max_at, max_writer, count, nan, last per contributor)` per bucket.
    fn buckets(samples: &[Sample], width: i64, split: bool) -> BTreeMap<i64, Bucket> {
        let mut out: BTreeMap<i64, Bucket> = BTreeMap::new();
        for s in samples {
            let b = out.entry(floor_to(s.at, width)).or_default();
            b.count += 1;
            let who = (s.writer, if split { s.piece } else { 0 });
            let last = b.last.entry(who).or_insert((s.at, s.piece, s.value));
            if (s.at, s.piece) >= (last.0, last.1) {
                *last = (s.at, s.piece, s.value);
            }
            if s.value.is_nan() {
                b.nan += 1;
                continue;
            }
            b.min = Some(b.min.map_or(s.value, |m| m.min(s.value)));
            let better = b.max.is_none_or(|(v, at, w)| s.value > v || (s.value == v && (s.at, s.writer) < (at, w)));
            if better {
                b.max = Some((s.value, s.at, s.writer));
            }
        }
        out
    }
}

#[derive(Default)]
struct Bucket {
    min: Option<f64>,
    max: Option<(f64, i64, i32)>,
    count: i64,
    nan: i64,
    last: BTreeMap<(i32, usize), (i64, usize, f64)>,
}

impl Bucket {
    fn median(&self) -> f64 {
        let mut v: Vec<f64> = self.last.values().map(|l| l.2).filter(|v| !v.is_nan()).collect();
        v.sort_by(f64::total_cmp);
        if v.is_empty() { f64::NAN } else { v[(v.len() - 1) / 2] }
    }
    fn band(&self) -> ([f64; 3], [i64; 4]) {
        let (max, at, writer) = self.max.unwrap_or((f64::NAN, -1, -1));
        ([self.min.unwrap_or(f64::NAN), max, self.median()], [self.count, self.nan, at, i64::from(writer)])
    }
}

fn numbers(b: &RecordBatch, name: &str) -> Result<Vec<f64>> {
    let missing = || Error::Corrupt(format!("the answer has no column {name}"));
    let c = b.column_by_name(name).ok_or_else(missing)?;
    Ok(match c.data_type() {
        DataType::Float32 => c.as_primitive::<Float32Type>().iter().map(|v| v.map_or(f64::NAN, f64::from)).collect(),
        DataType::Float64 => c.as_primitive::<Float64Type>().iter().map(|v| v.unwrap_or(f64::NAN)).collect(),
        _ => return Err(missing()),
    })
}

fn integers(b: &RecordBatch, name: &str) -> Result<Vec<i64>> {
    let missing = || Error::Corrupt(format!("the answer has no column {name}"));
    let c = b.column_by_name(name).ok_or_else(missing)?;
    Ok(match c.data_type() {
        DataType::Int32 => c.as_primitive::<Int32Type>().values().iter().map(|v| i64::from(*v)).collect(),
        DataType::Int64 => c.as_primitive::<Int64Type>().iter().map(|v| v.unwrap_or(NULL)).collect(),
        DataType::UInt64 => c.as_primitive::<UInt64Type>().values().iter().map(|v| *v as i64).collect(),
        _ => return Err(missing()),
    })
}

/// Rows of an answer as integer and float columns.
fn lines(b: &RecordBatch, ints: &[&str], floats: &[&str]) -> Result<Vec<Line>> {
    let ints: Vec<Vec<i64>> = ints.iter().map(|n| integers(b, n)).collect::<Result<_>>()?;
    let floats: Vec<Vec<f64>> = floats.iter().map(|n| numbers(b, n)).collect::<Result<_>>()?;
    Ok((0..b.num_rows())
        .map(|i| (ints.iter().map(|c| c[i]).collect(), floats.iter().map(|c| c[i]).collect()))
        .collect())
}

/// Equal for equal lines: every NaN is the same, and so are -0.0 and 0.0, as in the data model.
fn key(l: &Line) -> (&[i64], Vec<u64>) {
    (&l.0, l.1.iter().map(|v| if v.is_nan() { f64::NAN } else { v + 0.0 }.to_bits()).collect())
}
fn same(a: &Line, b: &Line) -> bool {
    key(a) == key(b)
}

fn compare(what: &str, got: Vec<Line>, want: Vec<Line>) -> Result<()> {
    for i in 0..got.len().max(want.len()) {
        match (got.get(i), want.get(i)) {
            (Some(g), Some(w)) if same(g, w) => {}
            (g, w) => {
                let n = (got.len(), want.len());
                return Err(Error::Corrupt(format!("{what}: row {i} of {n:?} is {g:?}, expected {w:?}")));
            }
        }
    }
    Ok(())
}

// ------------------------------------------------------------------------------------- suite

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n.max(1)
    }
    fn chance(&mut self, percent: u64) -> bool {
        self.below(100) < percent
    }
    fn pick<T: Copy>(&mut self, v: &[T]) -> T {
        v[self.below(v.len() as u64) as usize]
    }
}

struct Writer {
    id: i32,
    slot: u64,
    seq: i64,
}

struct Bench {
    store: Arc<Store>,
    project: ProjectId,
    reference: Reference,
    rng: Rng,
    scalars: Vec<i32>,
    layers: Vec<i32>,
    counts: i32,
    placement: Vec<u32>,
    comparisons: usize,
}

const EXPERTS: u32 = 6;

/// Runs the suite on throwaway stores of the same kind as `cfg`; returns how many answers were
/// compared. Nothing in `cfg`'s own store is read or written.
pub async fn scratch(cfg: &StoreConfig, rounds: usize) -> Result<usize> {
    let id = format!("trk_check_{}_{:x}", std::process::id(), crate::now_ms());
    let mut compared = 0;
    for seed in 1..=3 {
        let name = format!("{id}_{seed}");
        let own = StoreConfig {
            data: std::env::temp_dir().join(&name),
            database_schema: Some(name.clone()),
            read_only: false,
            background: false,
            ..cfg.clone()
        };
        let result = async {
            let n = conformance(&own, seed, rounds).await?;
            let store = Store::open(own.clone()).await?;
            let checked = integrity(&store).await?;
            if cfg.mode == crate::Mode::Cluster {
                store.wipe().await?;
            }
            match checked.problems.first() {
                None => Ok(n),
                Some(p) => Err(Error::Corrupt(p.clone())),
            }
        }
        .await;
        // Clean up after a failure too, but report the failure.
        let _ = std::fs::remove_dir_all(&own.data);
        if cfg.mode != crate::Mode::File {
            crate::catalog::pg::drop_schema(&cfg.database_url, &name).await?;
        }
        compared += result?;
    }
    Ok(compared)
}

/// Runs the suite in a scratch project of the store of `cfg`, then asks again what fresh starts find
/// of it: one after everything was sealed, one after a crash. Returns how many answers were compared.
pub async fn conformance(cfg: &StoreConfig, seed: u64, rounds: usize) -> Result<usize> {
    let store = Store::open(cfg.clone()).await?;
    let project = store.runs.ensure_project("local", &format!("conformance-{seed}")).await?.id;
    let specs = [
        MetricSpec::scalar("train/loss"),
        MetricSpec::scalar("train/grad_norm"),
        MetricSpec::scalar("eval/bpb"),
        MetricSpec::wall_time("system/power"),
        MetricSpec::scalar("blocks.0.norm"),
        MetricSpec::scalar("blocks.1.norm"),
        MetricSpec::scalar("blocks.2.norm"),
        MetricSpec::scalar("blocks.3.norm"),
        MetricSpec::fixed_counts("moe/0/expert_counts"),
    ];
    let defs = store.runs.intern_metrics(project, &specs).await?;
    let ids: Vec<i32> = defs.iter().map(|d| d.id.0).collect();
    let mut b = Bench {
        store: store.clone(),
        project,
        reference: Reference { clocks: defs.iter().map(|d| (d.id.0, d.spec.clock)).collect(), ..Reference::default() },
        rng: Rng(seed),
        scalars: ids[..8].to_vec(),
        layers: ids[4..8].to_vec(),
        counts: ids[8],
        placement: vec![2, 0, 5, 1, 4, 3],
        comparisons: 0,
    };
    let new = CreateRun { name: "parent".into(), ..CreateRun::default() };
    let parent = RunId(store.create_run(project, new).await?.run_id);
    let mut ranks = b.register(parent, &[0, 1, 2, 3, 4]).await?;

    // First attempt: a long tiled stretch, sealed in two pieces that share a bucket.
    let a1 = store.create_attempt(parent, AttemptSpec::default()).await?.attempt_id;
    b.log(parent, a1, &mut ranks, 0, 2600, false).await?;
    b.verify(parent, rounds, "live").await?;
    store.metrics.seal(parent).await?;
    b.log(parent, a1, &mut ranks, 2600, 3000, false).await?;
    b.verify(parent, rounds, "sealed and live").await?;
    store.metrics.seal(parent).await?;
    // Corrections to sealed steps, seen live, then sealed, then merged.
    b.log(parent, a1, &mut ranks, 700, 760, true).await?;
    b.verify(parent, rounds, "late correction").await?;
    store.metrics.seal(parent).await?;
    b.verify(parent, rounds, "sealed correction").await?;

    // A restart that rewinds past logged steps.
    let spec = AttemptSpec { resume_step: Some(2001), ..AttemptSpec::default() };
    let a2 = store.create_attempt(parent, spec).await?.attempt_id;
    b.verify(parent, rounds, "rewind before data").await?;
    b.log(parent, a2, &mut ranks, 2001, 4200, false).await?;
    b.verify(parent, rounds, "rewind").await?;

    // A fork that inherits up to and including step 3333 while the parent carries on.
    let history_parent =
        Some(ForkSpec { parent_run: "parent".into(), fork_step_inclusive: 3333, pinned_snapshot: None });
    let new = CreateRun { name: "child".into(), history_parent, ..CreateRun::default() };
    let child = RunId(store.create_run(project, new).await?.run_id);
    b.log(parent, a2, &mut ranks, 3300, 3340, true).await?;
    // Ranks register in another order, and one is new.
    let mut child_ranks = b.register(child, &[3, 1, 0, 9]).await?;
    let a3 = store.create_attempt(child, AttemptSpec::default()).await?.attempt_id;
    b.log(child, a3, &mut child_ranks, 3334, 5000, false).await?;
    b.verify(child, rounds, "fork").await?;
    for run in [parent, child] {
        store.metrics.seal(run).await?;
        b.verify(run, rounds, "all sealed").await?;
    }
    store.metrics.compact(parent, 2).await?;
    store.metrics.compact(child, 2).await?;
    for run in [parent, child] {
        b.verify(run, rounds, "compacted").await?;
    }
    b.log(child, a3, &mut child_ranks, 4900, 5100, true).await?;
    b.verify(child, rounds, "live after compaction").await?;

    // A restart that names no step takes over where its samples begin, and the earliest come last.
    let a4 = store.create_attempt(child, AttemptSpec::default()).await?.attempt_id;
    b.verify(child, rounds, "undeclared restart before data").await?;
    b.log(child, a4, &mut child_ranks, 4600, 4800, false).await?;
    b.log(child, a4, &mut child_ranks, 4500, 4600, true).await?;
    b.verify(child, rounds, "undeclared restart").await?;
    store.metrics.seal(child).await?;
    b.verify(child, rounds, "sealed undeclared restart").await?;

    // A fork of the fork, from a step that the child itself inherited.
    let history_parent =
        Some(ForkSpec { parent_run: "child".into(), fork_step_inclusive: 3000, pinned_snapshot: None });
    let new = CreateRun { name: "grandchild".into(), history_parent, ..CreateRun::default() };
    let grandchild = RunId(store.create_run(project, new).await?.run_id);
    let mut ranks = b.register(grandchild, &[1, 9, 0]).await?;
    let a5 = store.create_attempt(grandchild, AttemptSpec::default()).await?.attempt_id;
    b.log(grandchild, a5, &mut ranks, 3001, 3600, false).await?;
    b.verify(grandchild, rounds, "nested fork").await?;

    // Everything from the files alone. Only one store may have them open.
    store.close().await?;
    drop((store, b.store));
    b.store = Store::open(cfg.clone()).await?;
    for run in [parent, child, grandchild] {
        b.verify(run, rounds, "reopened").await?;
    }
    b.log(child, a4, &mut child_ranks, 4700, 4900, true).await?;
    drop(b.store);
    b.store = Store::open(cfg.clone()).await?;
    b.verify(child, rounds, "reopened after a crash").await?;
    Ok(b.comparisons)
}

impl Bench {
    async fn register(&mut self, run: RunId, ranks: &[i32]) -> Result<Vec<Writer>> {
        let mut out = vec![];
        for rank in ranks {
            let spec = WriterSpec { label: format!("r{rank}"), rank: Some(*rank), ..WriterSpec::default() };
            let w = self.store.runs.register_writer(run, &spec).await?;
            out.push(Writer { id: w.id.0, slot: w.logical_slot, seq: 0 });
        }
        self.store.runs.register_schema(run, &SchemaOrPlacementSpec::Routing { experts: EXPERTS }).await?;
        let placement = SchemaOrPlacementSpec::Placement { logical: self.placement.clone() };
        self.store.runs.register_schema(run, &placement).await?;
        Ok(out)
    }

    fn value(&mut self, metric: i32) -> f64 {
        match self.rng.below(200) {
            0 => f64::NAN,
            1 => f64::INFINITY,
            2 => f64::NEG_INFINITY,
            3 => -0.0,
            // The second metric needs f64; the rest fit f32. Few distinct values force ties.
            n if metric == self.scalars[1] => n as f64 * 0.1,
            n => (n % 40) as f64 * 0.25,
        }
    }

    /// Logs `lo..hi` on every rank in batches of random length. `patchy` skips many points.
    async fn log(
        &mut self,
        run: RunId,
        attempt: i32,
        ranks: &mut [Writer],
        lo: i64,
        hi: i64,
        patchy: bool,
    ) -> Result<()> {
        let base_ms = 1_700_000_000_000 + i64::from(attempt) * 10_000_000;
        for (rank, w) in ranks.iter_mut().enumerate() {
            let mut step = lo;
            while step < hi {
                let end = (step + 1 + self.rng.below(900) as i64).min(hi);
                w.seq += 1;
                let mut c = ScalarColumns::default();
                let mut counts = FixedCountsBatch::default();
                let mut rows: Vec<Row> = vec![];
                let mut count_rows: Vec<CountRow> = vec![];
                for (i, metric) in self.scalars.clone().into_iter().enumerate() {
                    // Loss is dense on every rank, evals sparse, layers on some ranks only.
                    let stride = [1, 1, 97, 5, 3, 3, 3, 64][i];
                    if i >= 4 && rank > 2 {
                        continue;
                    }
                    for s in (step..end).filter(|s| s % stride == 0) {
                        if patchy && self.rng.chance(60) {
                            continue;
                        }
                        let times = if self.rng.chance(1) { 2 } else { 1 };
                        for _ in 0..times {
                            let value = self.value(metric);
                            let time = base_ms + s * 250;
                            let wall = self.reference.clocks[&metric] == Clock::WallTime;
                            c.push(metric, Some(s), Some(time), None, value);
                            let at = if wall { time } else { s };
                            rows.push(Row { attempt, slot: w.slot, metric, at, seq: w.seq, rev: 0, value });
                        }
                    }
                }
                if rank < 2 {
                    // Placement changes halfway through; the later half logs physical slots.
                    for (placement_id, from, to) in [(0, step, end.min(1500)), (2, step.max(1500), end)] {
                        let steps: Vec<i64> = (from..to).filter(|s| s % 2 == 0).collect();
                        if steps.is_empty() {
                            continue;
                        }
                        let raw: Vec<u32> =
                            (0..steps.len() * EXPERTS as usize).map(|_| self.rng.below(1000) as u32).collect();
                        for (s, v) in steps.iter().zip(raw.chunks(EXPERTS as usize)) {
                            let mut logical = vec![0; EXPERTS as usize];
                            for (slot, n) in v.iter().enumerate() {
                                let to = if placement_id == 0 { slot } else { self.placement[slot] as usize };
                                logical[to] = u64::from(*n);
                            }
                            let metric = self.counts;
                            let row =
                                CountRow { attempt, slot: w.slot, metric, at: *s, seq: w.seq, rev: 0, counts: logical };
                            count_rows.push(row);
                        }
                        counts.series.push(FixedCountsSeries {
                            metric: self.counts,
                            schema_id: 1,
                            placement_id,
                            width: EXPERTS,
                            times_ms: vec![NULL; steps.len()],
                            steps,
                            counts: Counts::U32(raw),
                        });
                    }
                }
                step = end;
                if c.is_empty() && counts.series.is_empty() {
                    continue;
                }
                let key = Key { attempt, writer: w.id, seq: w.seq };
                let receipt = self.store.append_columns(self.project, run, key, c, counts).await?;
                rows.iter_mut().for_each(|r| r.rev = receipt.snapshot);
                count_rows.iter_mut().for_each(|r| r.rev = receipt.snapshot);
                self.reference.rows.extend(rows);
                self.reference.counts.extend(count_rows);
            }
        }
        Ok(())
    }

    fn request(&mut self, kind: QueryKind, head: i64, floor: i64, attempts: &[i32], writers: &[i32]) -> QueryRequest {
        let mut q = QueryRequest::new(kind);
        q.view = self.rng.pick(&[ViewName::Lineage, ViewName::Lineage, ViewName::AllAttempts, ViewName::Execution]);
        if q.view == ViewName::Execution {
            q.attempt = Some(trk_core::GlobalAttemptId(self.rng.pick(attempts)));
        }
        if self.rng.chance(30) && q.view != ViewName::Execution {
            q.snapshot = Some(floor + self.rng.below((head - floor + 1) as u64) as i64);
        }
        q.max_buckets = self.rng.pick(&[1, 7, 40, 150, 300, 1024, 6000]);
        if self.rng.chance(60) {
            let (a, b) = (self.rng.below(5200) as i64, self.rng.below(5200) as i64);
            q.step_range = Some([a.min(b), a.max(b) + 1]);
        }
        if self.rng.chance(25) {
            q.writers = Some((0..1 + self.rng.below(3)).map(|_| self.rng.pick(writers)).collect());
        }
        q
    }

    async fn verify(&mut self, run: RunId, rounds: usize, stage: &str) -> Result<()> {
        let detail = self.store.run_detail(run).await?;
        let mut names: HashMap<u64, i32> = HashMap::new();
        for w in &detail.writers {
            names.entry(w.record.logical_slot).or_insert(w.canonical);
        }
        let writers: Vec<i32> = detail.writers.iter().map(|w| w.canonical).collect();
        let attempts: Vec<i32> = detail.attempts.iter().map(|a| a.record.id.0).collect();
        let head = detail.snapshot;
        let floor = self.store.runs.run_head(run).await?.snapshot_floor;
        for _ in 0..rounds.div_ceil(10) {
            let snapshot = floor + self.rng.below((head - floor + 1) as u64) as i64;
            self.check_lineage(stage, run, snapshot).await?;
            self.check_contents(stage, run, snapshot, &names).await?;
        }
        for round in 0..rounds {
            let kinds = [
                QueryKind::Bands,
                QueryKind::Chart,
                QueryKind::Summary,
                QueryKind::Heatmap,
                QueryKind::Find,
                QueryKind::Scan,
                QueryKind::RoutingSum,
            ];
            let mut q = self.request(kinds[round % kinds.len()], head, floor, &attempts, &writers);
            match q.kind {
                QueryKind::Heatmap => q.metrics = self.layers.iter().map(|m| MetricRef::Id(*m)).collect(),
                QueryKind::RoutingSum => q.metrics = vec![MetricRef::Id(self.counts)],
                _ => {
                    let picked: BTreeSet<i32> =
                        (0..1 + self.rng.below(3)).map(|_| self.rng.pick(&self.scalars)).collect();
                    q.metrics = picked.into_iter().map(MetricRef::Id).collect();
                }
            }
            if q.kind == QueryKind::Find {
                let tests = [
                    Test::Nan,
                    Test::Above { value: 9.5 },
                    Test::Below { value: 0.3 },
                    Test::Spike(Spike::default()),
                    Test::Anomaly(Spike { ratio: 1.0, spread: 0.0 }),
                ];
                q.test = Some(self.rng.pick(&tests));
                q.limit = Some(self.rng.pick(&[1, 10, 100_000]));
            }
            let (r, a) = self.store.query(run, &q).await?;
            let what = format!("{stage}, run {run}, {}", serde_json::to_string(&q).unwrap_or_default());
            self.check(&what, &q, &r, &a, &names)?;
            self.comparisons += 1;
            if matches!(q.kind, QueryKind::Bands | QueryKind::Chart) && q.snapshot.is_none() && head > floor {
                let since = floor + self.rng.below((head - floor) as u64) as i64;
                self.check_delta(&what, run, &q, since, &a).await?;
            }
        }
        self.check_tally(run, head, stage).await
    }

    /// Totals must agree with the list of everything they count.
    async fn check_tally(&mut self, run: RunId, head: i64, stage: &str) -> Result<()> {
        let all = self.store.tally(run, Some(head)).await?;
        let mut found = vec![];
        for test in [Test::Nan, Test::Spike(Spike::default())] {
            let q = QueryRequest {
                snapshot: Some(head),
                test: Some(test),
                limit: Some(MAX_FIND),
                ..QueryRequest::new(QueryKind::Find)
            };
            let b = self.store.query(run, &q).await?.1.batch;
            found.push(lines(&b, &["metric", "step", "writer", "attempt"], &["value"])?);
        }
        let attempts: BTreeSet<i64> = found[0].iter().map(|l| l.0[3]).collect();
        let first = found[0].iter().map(|l| l.0[1]).min();
        let top = found[1].iter().map(|l| l.1[0]).max_by(f64::total_cmp);
        let want = (found[0].len() as u64, found[1].len() as u64, attempts.into_iter().collect(), first, top);
        let listed = all.nan_attempts.iter().map(|a| i64::from(*a)).collect::<Vec<_>>();
        let got = (all.nans, all.spikes, listed, all.first_nan.map(|s| s.step), all.top.map(|s| s.value));
        self.comparisons += 1;
        if got == want {
            Ok(())
        } else {
            Err(Error::Corrupt(format!("{stage}, run {run}: {got:?}, expected {want:?}")))
        }
    }

    /// Where undeclared restarts begin and forks end, from the rows alone.
    async fn check_lineage(&mut self, stage: &str, run: RunId, snapshot: i64) -> Result<()> {
        let lineage = self.store.lineage(run, snapshot).await?;
        for l in &lineage.links {
            for (a, first) in l.graph.attempts.iter().zip(&l.first_steps).skip(1) {
                if a.resume_step.is_some() || a.created_rev > l.snapshot {
                    continue;
                }
                let own = |attempt, rev| attempt == a.id.0 && rev <= l.snapshot;
                let r = &self.reference;
                let scalars = r.rows.iter().filter(|x| own(x.attempt, x.rev) && r.clocks[&x.metric] == Clock::Step);
                let counts = r.counts.iter().filter(|x| own(x.attempt, x.rev)).map(|x| x.at);
                let want = scalars.map(|x| x.at).chain(counts).min();
                if *first != want {
                    let what = format!("{stage}, run {run}, snapshot {snapshot}: attempt {}", a.id);
                    return Err(Error::Corrupt(format!("{what} begins at {first:?}, expected {want:?}")));
                }
            }
            let fork = l.graph.parent.map_or(0, |p| p.parent_end());
            let older = lineage.links.iter().take_while(|o| o.graph.run != l.graph.run);
            if older.into_iter().any(|o| o.end.is_none_or(|end| end > fork)) {
                return Err(Error::Corrupt(format!("{stage}: run {run} inherits steps past {fork}")));
            }
        }
        self.comparisons += 1;
        Ok(())
    }

    /// The metrics of a run as its description lists them, against what `all_attempts` shows.
    async fn check_contents(
        &mut self,
        stage: &str,
        run: RunId,
        snapshot: i64,
        names: &HashMap<u64, i32>,
    ) -> Result<()> {
        let q = QueryRequest {
            view: ViewName::AllAttempts,
            snapshot: Some(snapshot),
            metrics: self.scalars.iter().map(|m| MetricRef::Id(*m)).collect(),
            ..QueryRequest::new(QueryKind::Scan)
        };
        let scope = self.store.resolve(run, &q).await?.scope;
        // Id, writers, samples, NaNs, and the first and last step.
        let mut want: Vec<Line> = vec![];
        let mut add = |metric: i32, seen: Vec<(i32, i64, bool)>| {
            let writers: BTreeSet<i32> = seen.iter().map(|s| s.0).collect();
            let nan = seen.iter().filter(|s| s.2).count();
            let at = || seen.iter().map(|s| s.1);
            if let (Some(first), Some(last)) = (at().min(), at().max()) {
                let counts = [writers.len(), seen.len(), nan].map(|n| n as i64);
                want.push((vec![metric.into(), counts[0], counts[1], counts[2], first, last], vec![]));
            }
        };
        for m in &self.scalars {
            let samples = self.reference.samples(&scope, names, *m);
            add(*m, samples.iter().map(|s| (s.writer, s.at, s.value.is_nan())).collect());
        }
        let counted = self.reference.counted(&scope, names, self.counts);
        add(self.counts, counted.keys().map(|(_, writer, at)| (*writer, *at, false)).collect());
        let detail = self.store.run_detail_at(run, Some(snapshot)).await?;
        let line =
            |m: &MetricInfo| (vec![m.id.0.into(), m.writers.into(), m.samples, m.nan_count, m.first, m.last], vec![]);
        let mut got: Vec<Line> = detail.metrics.iter().map(line).collect();
        got.sort_by_key(|l| l.0[0]);
        self.comparisons += 1;
        compare(&format!("{stage}, run {run}, metrics at snapshot {snapshot}"), got, want)
    }

    /// A delta must agree with the full answer and contain every bucket that changed.
    async fn check_delta(&mut self, what: &str, run: RunId, q: &QueryRequest, since: i64, full: &Answer) -> Result<()> {
        let since = since.abs();
        // Without a fixed range the bucket width may grow with the data; clients refetch then.
        if q.step_range.is_none() || q.view == ViewName::Execution {
            return Ok(());
        }
        let old = QueryRequest { snapshot: Some(since), ..q.clone() };
        let old = self.store.query(run, &old).await?.1;
        let delta = QueryRequest { since_snapshot: Some(since), ..q.clone() };
        let (resolved, delta) = self.store.query(run, &delta).await?;
        // Wall-time buckets have their own width, which no step range fixes.
        if (old.width, &old.metadata) != (full.width, &full.metadata) {
            return Ok(());
        }
        let mut ints = vec!["metric", "bucket", "count", "nan_count"];
        let third = if q.kind == QueryKind::Bands { "median" } else { "last" };
        ints.extend(if q.kind == QueryKind::Bands { ["max_step", "max_writer"] } else { ["last_step", "writer"] });
        if q.view == ViewName::AllAttempts {
            ints.push("attempt");
        }
        let floats = ["min", "max", third];
        let of = |a: &Answer| lines(&a.batch, &ints, &floats);
        let (old, delta, full) = (of(&old)?, of(&delta)?, of(full)?);
        fn keys(lines: &[Line]) -> HashSet<(&[i64], Vec<u64>)> {
            lines.iter().map(key).collect()
        }
        let (known, sent, all) = (keys(&old), keys(&delta), keys(&full));
        for d in &delta {
            if !all.contains(&key(d)) {
                return Err(Error::Corrupt(format!("{what}: delta row {d:?} is not in the full answer")));
            }
        }
        for f in full.iter().filter(|f| !known.contains(&key(f))) {
            if !sent.contains(&key(f)) {
                return Err(Error::Corrupt(format!("{what}: changed row {f:?} is missing after snapshot {since}")));
            }
        }
        // What a client still holds afterwards is either right or was replaced, bucket by bucket.
        let place =
            |l: &Line| (l.0[0], l.0[1], if q.kind == QueryKind::Chart { l.0[5] } else { 0 }, l.0.get(6).copied());
        let replaced: HashSet<_> = delta.iter().map(place).collect();
        for o in old.iter().filter(|o| resolved.truncate_from.is_none() && !all.contains(&key(o))) {
            if !replaced.contains(&place(o)) {
                return Err(Error::Corrupt(format!("{what}: nothing replaces {o:?} after snapshot {since}")));
            }
        }
        self.comparisons += 1;
        Ok(())
    }

    fn check(&self, what: &str, q: &QueryRequest, r: &Resolved, a: &Answer, names: &HashMap<u64, i32>) -> Result<()> {
        let scope = &r.scope;
        let split = scope.view == ViewMode::AllAttempts;
        let metrics: Vec<i32> = scope.metrics.iter().flatten().map(|m| m.0).collect();
        let sampled: Vec<(i32, Vec<Sample>)> = metrics
            .iter()
            .filter(|m| **m != self.counts)
            .map(|m| (*m, self.reference.samples(scope, names, *m)))
            .collect();
        // Width per clock, from first principles: the narrowest power of two that fits.
        let width = |metric: i32| -> i64 {
            let clock = self.reference.clocks[&metric];
            let asked = if clock == Clock::Step { &scope.step_range } else { &scope.time_range_ms };
            let own = || sampled.iter().filter(|(m, _)| self.reference.clocks[m] == clock).flat_map(|(_, s)| s);
            let (lo, hi) = match asked {
                Some(r) => (r.start, r.end - 1),
                None => (own().map(|s| s.at).min().unwrap_or(0), own().map(|s| s.at).max().unwrap_or(0)),
            };
            let mut w = 1;
            while hi.div_euclid(w) - lo.div_euclid(w) + 1 > i64::from(q.max_buckets) {
                w *= 2;
            }
            w
        };
        let mut want: Vec<Line> = vec![];
        match q.kind {
            QueryKind::Bands | QueryKind::Heatmap => {
                for (i, (metric, samples)) in sampled.iter().enumerate() {
                    // Bands keep attempts apart; a heatmap folds them into one band.
                    let groups: Vec<Vec<Sample>> = if split && q.kind == QueryKind::Bands {
                        (0..scope.pieces.len())
                            .map(|p| samples.iter().copied().filter(|s| s.piece == p).collect())
                            .collect()
                    } else {
                        vec![samples.clone()]
                    };
                    for g in groups {
                        for (bucket, b) in Reference::buckets(&g, width(*metric), split) {
                            let (floats, [count, nan, at, writer]) = b.band();
                            if q.kind == QueryKind::Heatmap {
                                let single = floats.iter().map(|v| f64::from(*v as f32)).collect();
                                want.push((vec![i as i64, bucket, count, nan], single));
                            } else {
                                let mut ints = vec![i64::from(*metric), bucket, count, nan, at, writer];
                                ints.extend(split.then(|| i64::from(g[0].attempt)));
                                want.push((ints, floats.to_vec()));
                            }
                        }
                    }
                }
                let mut ints = vec!["metric", "bucket", "count", "nan_count", "max_step", "max_writer"];
                if split {
                    ints.push("attempt");
                }
                if q.kind == QueryKind::Heatmap {
                    ints = vec!["layer", "bucket", "count", "nan_count"];
                }
                compare(what, lines(&a.batch, &ints, &["min", "max", "median"])?, want)
            }
            QueryKind::Chart => {
                for (metric, samples) in &sampled {
                    let mut groups: BTreeMap<(i32, usize), Vec<Sample>> = BTreeMap::new();
                    for s in samples {
                        groups.entry((s.writer, if split { s.piece } else { 0 })).or_default().push(*s);
                    }
                    for ((writer, _), g) in groups {
                        for (bucket, b) in Reference::buckets(&g, width(*metric), false) {
                            let (floats, [count, nan, ..]) = b.band();
                            let last = b.last.values().next().copied().unwrap_or((0, 0, f64::NAN));
                            let mut ints = vec![i64::from(writer), i64::from(*metric), bucket, count, nan, last.0];
                            ints.extend(split.then(|| i64::from(g[0].attempt)));
                            want.push((ints, vec![floats[0], floats[1], last.2]));
                        }
                    }
                }
                let mut ints = vec!["writer", "metric", "bucket", "count", "nan_count", "last_step"];
                if split {
                    ints.push("attempt");
                }
                // Attempt ids ascend with pieces, so a stable sort keeps the documented order.
                want.sort_by_key(|l| (l.0[0], l.0[1]));
                compare(what, lines(&a.batch, &ints, &["min", "max", "last"])?, want)
            }
            QueryKind::Summary => {
                for (metric, samples) in &sampled {
                    let mut groups: BTreeMap<i32, Vec<Sample>> = BTreeMap::new();
                    samples.iter().for_each(|s| groups.entry(s.writer).or_default().push(*s));
                    for (writer, g) in groups {
                        for b in Reference::buckets(&g, 1 << 62, false).values() {
                            let ([min, max, _], [count, nan, ..]) = b.band();
                            let last = b.last.values().next().map_or(f64::NAN, |l| l.2);
                            want.push((vec![i64::from(writer), i64::from(*metric), count, nan], vec![min, max, last]));
                        }
                    }
                }
                want.sort_by_key(|l| (l.0[0], l.0[1]));
                let ints = ["writer", "metric", "samples", "nan_count"];
                compare(what, lines(&a.batch, &ints, &["minimum", "maximum", "last"])?, want)
            }
            QueryKind::Find => {
                for (metric, samples) in &sampled {
                    let mut hits: Vec<&Sample> = match q.test {
                        Some(Test::Nan) => samples.iter().filter(|s| s.value.is_nan()).collect(),
                        Some(Test::Above { value }) => samples.iter().filter(|s| s.value > value).collect(),
                        Some(Test::Below { value }) => samples.iter().filter(|s| s.value < value).collect(),
                        Some(Test::Spike(t)) => self.spikes(*metric, samples, t, scope),
                        Some(Test::Anomaly(t)) => {
                            let mut hits = self.spikes(*metric, samples, t, scope);
                            hits.extend(samples.iter().filter(|s| s.value.is_nan()));
                            hits
                        }
                        None => vec![],
                    };
                    hits.sort_by_key(|s| (s.at, s.writer, s.attempt));
                    want.extend(hits.into_iter().map(|s| {
                        let ints = [*metric, s.writer, s.attempt].map(i64::from);
                        (vec![ints[0], s.at, ints[1], ints[2]], vec![s.value])
                    }));
                }
                want.truncate(q.limit.unwrap_or(1000));
                compare(what, lines(&a.batch, &["metric", "step", "writer", "attempt"], &["value"])?, want)
            }
            QueryKind::Scan => {
                for (metric, samples) in &sampled {
                    let wall = self.reference.clocks[metric] == Clock::WallTime;
                    for s in samples.iter().filter(|_| !wall) {
                        let ids = [s.writer, *metric, s.attempt].map(i64::from);
                        want.push((vec![ids[0], ids[1], s.at, ids[2]], vec![s.value]));
                    }
                    for s in samples.iter().filter(|_| wall) {
                        let ids = [s.writer, *metric, s.attempt].map(i64::from);
                        want.push((vec![ids[0], ids[1], s.at, ids[2]], vec![s.value]));
                    }
                }
                want.sort_by_key(|l| (l.0[0], l.0[1], l.0[2], l.0[3]));
                let mut got = lines(&a.batch, &["writer", "metric", "step", "attempt", "time_ms"], &["value"])?;
                for l in &mut got {
                    // The reference keeps only the clock a series is ordered by.
                    if let Some(time) = l.0.pop()
                        && self.reference.clocks[&(l.0[1] as i32)] == Clock::WallTime
                    {
                        l.0[2] = time;
                    }
                }
                compare(what, got, want)
            }
            QueryKind::RoutingSum => {
                let best = self.reference.counted(scope, names, self.counts);
                let steps: BTreeSet<i64> = best.keys().map(|k| k.2).collect();
                let mut total = vec![0u64; EXPERTS as usize];
                for (_, i) in best.values() {
                    total.iter_mut().zip(&self.reference.counts[*i].counts).for_each(|(t, v)| *t += v);
                }
                if !steps.is_empty() {
                    want = total
                        .iter()
                        .enumerate()
                        .map(|(e, n)| (vec![0, e as i64, *n as i64, steps.len() as i64], vec![]))
                        .collect();
                }
                compare(what, lines(&a.batch, &["layer", "expert", "count", "observed_steps"], &[])?, want)
            }
        }
    }

    /// Every sample against the history it belongs to: what `lineage` shows against `lineage`, the
    /// rest against its own attempt.
    fn spikes<'s>(&self, metric: i32, samples: &'s [Sample], t: Spike, scope: &QueryScope) -> Vec<&'s Sample> {
        if self.reference.clocks[&metric] != Clock::Step {
            return vec![];
        }
        if scope.view != ViewMode::AllAttempts {
            return above_neighbours(samples.iter().collect(), t);
        }
        let shown = |s: &Sample| {
            let mut pieces = scope.lineage.iter().filter(|p| p.attempt.0 == s.attempt);
            pieces.any(|p| p.step_range.as_ref().is_none_or(|r| r.contains(&s.at)))
        };
        let mut out = above_neighbours(samples.iter().filter(|s| shown(s)).collect(), t);
        for piece in 0..scope.pieces.len() {
            let own = above_neighbours(samples.iter().filter(|s| s.piece == piece).collect(), t);
            out.extend(own.into_iter().filter(|s| !shown(s)));
        }
        out
    }
}

/// Samples that break out of the filled buckets on both sides of their own.
fn above_neighbours(samples: Vec<&Sample>, t: Spike) -> Vec<&Sample> {
    let copies: Vec<Sample> = samples.iter().map(|s| **s).collect();
    let buckets = Reference::buckets(&copies, 256, false);
    let filled: Vec<(&i64, &Bucket)> = buckets.iter().filter(|(_, b)| b.max.is_some()).collect();
    let mut out = vec![];
    for i in 1..filled.len() {
        let near: Vec<&Bucket> =
            [Some(filled[i - 1]), filled.get(i + 1).copied()].into_iter().flatten().map(|n| n.1).collect();
        let baseline = near.iter().map(|n| n.median()).fold(f64::NAN, f64::max);
        let range = near.iter().map(|n| n.max.map_or(0.0, |m| m.0) - n.min.unwrap_or(0.0)).fold(0.0, f64::max);
        let bar = (t.ratio * baseline.abs()).max(baseline + t.spread * range);
        out.extend(samples.iter().filter(|s| floor_to(s.at, 256) == *filled[i].0 && s.value > bar));
    }
    out
}
