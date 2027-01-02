//! Query planning over segments, pyramids and the live tail.
//!
//! The rule that keeps every path exact: a series' clock is cut into **disjoint regions**, and
//! aggregates of disjoint regions merge without error. A region that a single, fully visible
//! segment covers can use tiles. Where several sources overlap (late corrections, retries) or a
//! snapshot hides part of a segment, the region is read raw and deduplicated first.
//!
//! Cross-writer medians cannot be merged, so a precomputed band tile is used only for a bucket that
//! exactly one segment touches. Every other bucket is rebuilt from per-writer cells.

use super::{
    Engine, View,
    mem::MemTable,
    rows::{Cell, Cells, Rows, push_cell, push_rows},
    segment::{Block, Columns, Opened, Segment, TileCache},
    sidecar::{Metric, Series, Tiles},
    write::{band, cells_in, fold_into},
};
use crate::{
    blocking,
    catalog::RunGraph,
    traits::{Answer, Layer, MetricDict, QueryScope, ReadPath},
};
use rayon::prelude::*;
use rustc_hash::FxHashMap;
use std::{ops::Range, sync::Arc};
use trk_core::{
    Clock, Error, MetricId, MetricKind, PieceV4, Result, RunId, SchemaOrPlacementSpec, ViewMode,
    api::{CountKind, MetricInfo},
    bucket::{floor_to, width_for},
    schema::{Bands, Chart, Heatmap, SummaryRows},
};

/// Every sample of a series in one bucket.
pub(super) const WHOLE: i64 = 1 << 62;

/// Raw writer id → the id the queried run knows that rank by.
pub(super) struct WriterMap {
    ids: FxHashMap<i32, i32>,
    /// Canonical ids sort like raw ones, so ties inside a band tile resolve the same way.
    ordered: bool,
}

impl WriterMap {
    pub fn get(&self, raw: i32) -> i32 {
        self.ids.get(&raw).copied().unwrap_or(raw)
    }
}

pub(super) struct PieceView {
    pub piece: PieceV4,
    pub graph: Arc<RunGraph>,
    pub writers: Arc<WriterMap>,
    pub view: View,
}

pub(super) struct Seg {
    pub piece: usize,
    pub seg: Arc<Segment>,
    pub open: Arc<Opened>,
}

/// A query with its sources opened. All methods run on a blocking thread.
pub struct Plan {
    pub(super) scope: QueryScope,
    pub(super) dict: Arc<MetricDict>,
    pub(super) pieces: Vec<PieceView>,
    pub(super) scalars: Vec<Seg>,
    pub(super) counts: Vec<Seg>,
    /// Canonical writer ids to keep.
    pub(super) filter: Option<Vec<i32>>,
    cache: TileCache,
}

impl Engine {
    pub(super) async fn plan(&self, scope: &QueryScope) -> Result<Plan> {
        let mut graphs: FxHashMap<RunId, Arc<RunGraph>> = FxHashMap::default();
        let mut next = Some(scope.run);
        while let Some(run) = next {
            let graph = self.runs.graph(run).await?;
            next = graph.parent.map(|p| p.parent_run).filter(|p| !graphs.contains_key(p));
            graphs.insert(run, graph);
        }
        let mut maps: FxHashMap<RunId, Arc<WriterMap>> = FxHashMap::default();
        for (run, graph) in &graphs {
            let id = |raw: i32| scope.renamed.get(&raw).copied().unwrap_or(raw);
            let ids: Vec<(i32, i32)> = graph.writers.iter().map(|w| (w.id.0, id(w.id.0))).collect();
            let ordered = ids.windows(2).all(|w| w[0].1 < w[1].1);
            maps.insert(*run, Arc::new(WriterMap { ids: ids.into_iter().collect(), ordered }));
        }
        let filter = match &scope.writers {
            None => None,
            Some(wanted) => {
                let mut ids = vec![];
                for w in wanted {
                    let id = maps.values().find_map(|m| m.ids.get(&w.0));
                    ids.push(*id.ok_or_else(|| Error::NotFound(format!("writer {w} is not part of this run")))?);
                }
                ids.sort_unstable();
                ids.dedup();
                Some(ids)
            }
        };
        let mut pieces = vec![];
        for piece in &scope.pieces {
            let missing = || Error::invalid("a piece names a run outside the lineage");
            let graph = graphs.get(&piece.run).ok_or_else(missing)?.clone();
            let writers = maps.get(&piece.run).ok_or_else(missing)?.clone();
            let view = self.hot_at(piece.run, piece.snapshot).await?.view();
            // Verify snapshot retention on every piece, including inherited ones (whose pins are
            // exempted by `retained` while live descendants exist).
            self.retained(piece.run, piece.snapshot, view.floor).await?;
            pieces.push(PieceView { piece: piece.clone(), graph, writers, view });
        }
        let dict = self.runs.metrics(scope.project).await?;
        if let Some(m) = scope.metrics.iter().flatten().find(|m| !dict.by_id.contains_key(m)) {
            return Err(Error::NotFound(format!("metric {m} not found")));
        }
        let (scope, cache) = (scope.clone(), self.cache.clone());
        blocking(move || {
            let mut wanted = vec![];
            for (i, p) in pieces.iter().enumerate() {
                for s in p.view.segments.iter() {
                    if s.part.attempt == p.piece.attempt && s.part.rev_lo <= p.piece.snapshot {
                        wanted.push((i, s.clone()));
                    }
                }
            }
            let opened: Vec<Seg> = wanted
                .into_par_iter()
                .map(|(piece, seg)| Ok(Seg { piece, open: seg.open()?, seg }))
                .collect::<Result<_>>()?;
            let (scalars, counts) = opened.into_iter().partition(|s| s.seg.part.is_scalars());
            Ok(Plan { scope, dict, pieces, scalars, counts, filter, cache })
        })
        .await
    }
}

/// Where one stretch of a series lives.
#[derive(Clone)]
pub(super) enum Src {
    /// Index into [`Plan::scalars`] and ordinal of the series there. Only a scan leaves rows in it that
    /// the snapshot hides.
    Seg(usize, u32),
    /// Rows already in memory: the live tail, or what an older snapshot sees of a segment.
    Live(Arc<Rows>),
}

/// One source of one writer, clipped to what the query may read.
#[derive(Clone)]
pub(super) struct Part {
    pub lo: i64,
    pub hi: i64,
    pub src: Src,
}

/// The parts of one writer inside one piece. Only these can hold the same step twice.
#[derive(Clone)]
pub(super) struct WriterParts {
    pub writer: i32,
    pub piece: usize,
    pub parts: Vec<Part>,
}

/// Everything known about one metric before reading it.
pub(super) struct Sources {
    pub metric: i32,
    pub clock: Clock,
    pub writers: Vec<WriterParts>,
    /// Extents of the data, clipped to the query, half-open.
    pub extent: Option<(i64, i64)>,
    /// The part that may have changed since `since_snapshot`.
    pub window: Range<i64>,
}

/// A stretch of one series and the cheapest exact way to read it.
pub(super) enum Span {
    Total { seg: usize, ordinal: u32 },
    Tiles { seg: usize, ordinal: u32, level: usize, lo: i64, hi: i64 },
    Rows { parts: Vec<(Src, Range<u64>)>, lo: i64, hi: i64, dedup: bool },
}

impl Span {
    /// Rows that have to be looked at to read it.
    pub fn located(&self) -> usize {
        let Self::Rows { parts, lo, hi, .. } = self else { return 0 };
        let of = |(src, rows): &(Src, Range<u64>)| match src {
            Src::Seg(..) => (rows.end - rows.start) as usize,
            Src::Live(r) => r.at.partition_point(|a| a < hi) - r.at.partition_point(|a| a < lo),
        };
        parts.iter().map(of).sum()
    }
}

/// Bytes behind a set of spans.
#[derive(Default)]
pub(super) struct Loaded {
    blocks: FxHashMap<usize, Block>,
    /// `(segment, metric, level, chunk) -> tiles`
    tiles: FxHashMap<(usize, i32, usize, i64), Arc<Tiles>>,
}

/// How many cells each path produced.
#[derive(Clone, Copy, Debug, Default)]
pub(super) struct Mix {
    band: usize,
    writer: usize,
    exact: usize,
    live: usize,
}

impl Mix {
    fn add(self, o: Self) -> Self {
        Self {
            band: self.band + o.band,
            writer: self.writer + o.writer,
            exact: self.exact + o.exact,
            live: self.live + o.live,
        }
    }
    /// The path that produced at least three quarters of the cells, else `mixed`.
    fn path(self) -> ReadPath {
        let all = self.band + self.writer + self.exact + self.live;
        let named = [
            (self.band, ReadPath::PyramidBand),
            (self.writer, ReadPath::PyramidWriter),
            (self.exact, ReadPath::ByteRangeExact),
            (self.live, ReadPath::LiveRing),
        ];
        if all == 0 {
            return ReadPath::default();
        }
        named.into_iter().find(|(n, _)| n * 4 >= all * 3).map_or(ReadPath::Mixed, |(_, p)| p)
    }
}

fn intersect(a: Option<Range<i64>>, b: Option<&Range<i64>>) -> Range<i64> {
    let a = a.unwrap_or(0..WHOLE);
    b.map_or(a.clone(), |b| a.start.max(b.start)..a.end.min(b.end))
}

/// Sorted, disjoint union.
fn union(mut v: Vec<(i64, i64)>) -> Vec<(i64, i64)> {
    v.retain(|r| r.0 < r.1);
    v.sort_unstable();
    let mut out: Vec<(i64, i64)> = vec![];
    for r in v {
        match out.last_mut() {
            Some(l) if r.0 <= l.1 => l.1 = l.1.max(r.1),
            _ => out.push(r),
        }
    }
    out
}

/// What is left of `base` without `holes`, which are sorted and disjoint.
fn subtract(base: (i64, i64), holes: &[(i64, i64)]) -> Vec<(i64, i64)> {
    let (mut at, end) = base;
    let mut out = vec![];
    for (lo, hi) in holes {
        if *hi <= at {
            continue;
        }
        if *lo >= end {
            break;
        }
        if *lo > at {
            out.push((at, *lo));
        }
        at = at.max(*hi);
    }
    if at < end {
        out.push((at, end));
    }
    out
}

impl Plan {
    pub(super) fn series(&self, seg: usize, ordinal: u32) -> &Series {
        &self.scalars[seg].open.index.series[ordinal as usize]
    }

    fn metric_of(&self, seg: usize, metric: i32) -> Option<&Metric> {
        self.scalars[seg].open.index.metric(metric)
    }

    /// Samples of `piece` the query may read, on the given clock.
    pub(super) fn clip(&self, piece: usize, clock: Clock) -> Range<i64> {
        let p = &self.pieces[piece].piece;
        match clock {
            Clock::Step => intersect(p.step_range.clone(), self.scope.step_range.as_ref()),
            Clock::WallTime => intersect(p.time_range_ms.clone(), self.scope.time_range_ms.as_ref()),
        }
    }

    pub(super) fn keeps(&self, writer: i32) -> bool {
        self.filter.as_ref().is_none_or(|f| f.binary_search(&writer).is_ok())
    }

    /// Metrics asked for, or all with scalar data, ascending.
    pub(super) fn metrics(&self) -> Result<Vec<i32>> {
        let mut ids: Vec<i32> = match &self.scope.metrics {
            Some(m) => {
                for id in m {
                    let def = &self.dict.by_id[id];
                    if def.spec.kind != MetricKind::Scalar {
                        return Err(Error::Invalid(format!("metric '{}' does not hold scalars", def.spec.name)));
                    }
                }
                m.iter().map(|m| m.0).collect()
            }
            None => {
                let mut ids: Vec<i32> =
                    self.scalars.iter().flat_map(|s| s.open.index.metrics.iter().map(|m| m.id)).collect();
                for p in &self.pieces {
                    for t in &p.view.tables {
                        let t = t.read();
                        ids.extend(t.scalars.keys().filter(|k| k.0 == p.piece.attempt.0).map(|k| k.1));
                    }
                }
                ids
            }
        };
        ids.sort_unstable();
        ids.dedup();
        Ok(ids)
    }

    /// Where a read of these metrics' rows finds them. `sealed` names the way segments are read.
    pub(super) fn origin(&self, metrics: &[i32], sealed: ReadPath) -> ReadPath {
        let clock = |m: i32| self.dict.by_id.get(&MetricId(m)).map_or(Clock::Step, |d| d.spec.clock);
        let segment = |s: &Seg, m: i32| {
            let (clip, index) = (self.clip(s.piece, clock(m)), &s.open.index);
            index
                .metric(m)
                .is_some_and(|m| index.series_of(m).iter().any(|x| x.first < clip.end && x.last >= clip.start))
        };
        let mut segments = self.scalars.iter().chain(&self.counts);
        let sealed = segments.any(|s| metrics.iter().any(|m| segment(s, *m))).then_some(sealed);
        let live = self.pieces.iter().enumerate().any(|(i, p)| {
            p.view.tables.iter().any(|t| {
                let t = t.read();
                metrics.iter().any(|m| {
                    let (key, clip) = ((p.piece.attempt.0, *m), self.clip(i, clock(*m)));
                    let scalars = || {
                        t.scalars.get(&key).is_some_and(|(_, w)| {
                            w.values().any(|s| !MemTable::read(s, clip.start, clip.end, p.piece.snapshot).is_empty())
                        })
                    };
                    let counts =
                        || t.counts.get(&key).is_some_and(|w| w.values().flatten().any(|r| clip.contains(&r.at)));
                    scalars() || counts()
                })
            })
        });
        match (sealed, live) {
            (Some(_), true) => ReadPath::Mixed,
            (None, true) => ReadPath::LiveRing,
            (sealed, false) => sealed.unwrap_or_default(),
        }
    }

    pub(super) fn sources(&self, metric: i32) -> Result<Sources> {
        self.look_up(metric, true)
    }

    /// The same without reading anything. Where the snapshot shows only some rows of a segment, they
    /// stay there until [`Plan::rows`] picks them out, which needs their versions.
    pub(super) fn unread(&self, metric: i32) -> Result<Sources> {
        self.look_up(metric, false)
    }

    fn look_up(&self, metric: i32, settle: bool) -> Result<Sources> {
        let clock = self.dict.by_id.get(&MetricId(metric)).map_or(Clock::Step, |m| m.spec.clock);
        let mut by_writer: FxHashMap<(usize, i32), Vec<Part>> = FxHashMap::default();
        let since = self.scope.since_snapshot;
        let (mut lo, mut hi) = (i64::MAX, i64::MIN);
        let mut changed: Option<(i64, i64)> = None;
        let mut widen = |a: i64, b: i64| {
            let c = changed.get_or_insert((a, b));
            *c = (c.0.min(a), c.1.max(b));
        };
        for (i, s) in self.scalars.iter().enumerate() {
            let (clip, writers) = (self.clip(s.piece, clock), &self.pieces[s.piece].writers);
            let Some(m) = s.open.index.metric(metric) else { continue };
            let snapshot = self.pieces[s.piece].piece.snapshot;
            let mut partial = vec![];
            for (k, series) in s.open.index.series_of(m).iter().enumerate() {
                let writer = writers.get(series.writer);
                let (a, b) = (series.first.max(clip.start), (series.last + 1).min(clip.end));
                if a >= b || !self.keeps(writer) {
                    continue;
                }
                if series.rev_max > snapshot && settle {
                    partial.push((writer, series, s.seg.locate(&s.open, series, clock, a, b)));
                    continue;
                }
                (lo, hi) = (lo.min(a), hi.max(b));
                if since.is_some_and(|since| series.rev_max > since) {
                    widen(a, b);
                }
                let src = Src::Seg(i, m.series.start + k as u32);
                by_writer.entry((s.piece, writer)).or_default().push(Part { lo: a, hi: b, src });
            }
            if partial.is_empty() {
                continue;
            }
            // This snapshot sees only some of these rows. Even the extent of the data depends on
            // which, so they are read and filtered here and then treated like live rows.
            let block = s.seg.read(&s.open, partial.iter().map(|p| p.2.clone()).collect(), Columns::ALL)?;
            for (writer, series, range) in partial {
                let mut rows = block.rows(series, clock, range)?;
                rows.retain(|r, i| r.rev[i] <= snapshot && clip.contains(&r.at[i]));
                let (Some(a), Some(b)) = (rows.at.first(), rows.at.last()) else { continue };
                let (a, b) = (*a, *b + 1);
                (lo, hi) = (lo.min(a), hi.max(b));
                if since.is_some() {
                    widen(a, b);
                }
                let part = Part { lo: a, hi: b, src: Src::Live(Arc::new(rows)) };
                by_writer.entry((s.piece, writer)).or_default().push(part);
            }
        }
        for (i, p) in self.pieces.iter().enumerate() {
            let clip = self.clip(i, clock);
            for t in &p.view.tables {
                // Held only while copying, and never across a rayon join: a stolen task waiting for
                // the same lock behind a writer would deadlock.
                let t = t.read();
                let Some((_, series)) = t.scalars.get(&(p.piece.attempt.0, metric)) else { continue };
                for (raw, s) in series {
                    let writer = p.writers.get(*raw);
                    if !self.keeps(writer) {
                        continue;
                    }
                    let rows = MemTable::read(s, clip.start, clip.end, p.piece.snapshot);
                    let (Some(a), Some(b)) = (rows.at.first(), rows.at.last()) else { continue };
                    let (a, b) = (*a, *b + 1);
                    (lo, hi) = (lo.min(a), hi.max(b));
                    if let Some(since) = since {
                        let new = || rows.at.iter().zip(&rows.rev).filter(|(_, rev)| **rev > since).map(|(a, _)| *a);
                        if let (Some(a), Some(b)) = (new().min(), new().max()) {
                            widen(a, b + 1);
                        }
                    }
                    let part = Part { lo: a, hi: b, src: Src::Live(Arc::new(rows)) };
                    by_writer.entry((i, writer)).or_default().push(part);
                }
            }
        }
        let mut writers: Vec<WriterParts> =
            by_writer.into_iter().map(|((piece, writer), parts)| WriterParts { writer, piece, parts }).collect();
        // Pieces are in time order, so each writer's regions come out ascending.
        writers.sort_unstable_by_key(|w| (w.writer, w.piece));
        let window = match (since, changed) {
            (None, _) => 0..WHOLE,
            (Some(_), Some((a, b))) => a..b,
            (Some(_), None) => 0..0,
        };
        Ok(Sources { metric, clock, writers, extent: (lo < hi).then_some((lo, hi)), window })
    }

    /// One bucket width per clock, from the requested range or else the extent of the data.
    fn widths(&self, all: &[Sources], max_buckets: u32) -> [i64; 2] {
        [Clock::Step, Clock::WallTime].map(|clock| {
            let asked = match clock {
                Clock::Step => &self.scope.step_range,
                Clock::WallTime => &self.scope.time_range_ms,
            };
            if let Some(r) = asked {
                return width_for(r.start, r.end - 1, max_buckets);
            }
            let extents = || all.iter().filter(|s| s.clock == clock).filter_map(|s| s.extent);
            match (extents().map(|e| e.0).min(), extents().map(|e| e.1).max()) {
                (Some(lo), Some(hi)) => width_for(lo, hi - 1, max_buckets),
                _ => 1,
            }
        })
    }

    /// Cuts one writer's data into regions and picks how to read each. `width` 0 asks for rows.
    pub(super) fn spans(&self, w: &WriterParts, windows: &[(i64, i64)], width: i64, out: &mut Vec<Span>) {
        let mut region = |lo: i64, hi: i64, parts: &[&Part]| {
            for (a, b) in windows {
                let (lo, hi) = (lo.max(*a), hi.min(*b));
                if lo >= hi {
                    continue;
                }
                match parts {
                    [Part { src: Src::Seg(seg, ordinal), .. }] if width > 0 => {
                        self.cover(*seg, *ordinal, lo, hi, width, out);
                    }
                    _ => out.push(self.raw(parts, lo, hi)),
                }
            }
        };
        if let [part] = &w.parts[..] {
            return region(part.lo, part.hi, &[part]);
        }
        let mut cuts: Vec<i64> = w.parts.iter().flat_map(|p| [p.lo, p.hi]).collect();
        cuts.sort_unstable();
        cuts.dedup();
        for c in cuts.windows(2) {
            let covering: Vec<&Part> = w.parts.iter().filter(|p| p.lo < c[1] && p.hi > c[0]).collect();
            if !covering.is_empty() {
                region(c[0], c[1], &covering);
            }
        }
    }

    fn raw(&self, parts: &[&Part], lo: i64, hi: i64) -> Span {
        let mut dedup = parts.len() > 1;
        let parts = parts
            .iter()
            .map(|p| match &p.src {
                Src::Seg(seg, ordinal) => {
                    let (s, x) = (self.series(*seg, *ordinal), &self.scalars[*seg]);
                    dedup |= s.superseded;
                    let clock = x.open.index.metric(s.metric).map_or(Clock::Step, |m| m.clock);
                    (p.src.clone(), x.seg.locate(&x.open, s, clock, lo, hi))
                }
                Src::Live(rows) => {
                    dedup |= rows.has_superseded();
                    (p.src.clone(), 0..0)
                }
            })
            .collect();
        Span::Rows { parts, lo, hi, dedup }
    }

    /// Covers `lo..hi` of a single series with the coarsest aligned tiles that divide `width`, and
    /// raw rows for whatever sticks out at either end.
    fn cover(&self, seg: usize, ordinal: u32, lo: i64, hi: i64, width: i64, out: &mut Vec<Span>) {
        let s = self.series(seg, ordinal);
        let part = || Part { lo, hi, src: Src::Seg(seg, ordinal) };
        if lo <= s.first && hi > s.last && floor_to(s.first, width) == floor_to(s.last, width) {
            return out.push(Span::Total { seg, ordinal });
        }
        let Some(m) = self.metric_of(seg, s.metric) else { return };
        let mut levels: Vec<usize> =
            (0..m.levels.len()).filter(|i| !m.levels[*i].band && m.levels[*i].width <= width).collect();
        levels.sort_unstable_by_key(|i| std::cmp::Reverse(m.levels[*i].width));
        let Some(top) = levels.first().map(|i| m.levels[*i].width) else {
            return out.push(self.raw(&[&part()], lo, hi));
        };
        // Nothing lies beyond the series' own ends, so its outer buckets are complete.
        let a = if lo <= s.first { floor_to(s.first, top) } else { lo };
        let b = if hi > s.last { floor_to(s.last, top) + top } else { hi };
        self.descend(&part(), m, &levels, a, b, out);
    }

    fn descend(&self, part: &Part, m: &Metric, levels: &[usize], lo: i64, hi: i64, out: &mut Vec<Span>) {
        if lo >= hi {
            return;
        }
        let Some((level, finer)) = levels.split_first() else {
            return out.push(self.raw(&[part], lo, hi));
        };
        let w = m.levels[*level].width;
        let (a, b) = (floor_to(lo + w - 1, w), floor_to(hi, w));
        if a >= b {
            return self.descend(part, m, finer, lo, hi, out);
        }
        self.descend(part, m, finer, lo, a, out);
        if let Src::Seg(seg, ordinal) = part.src {
            out.push(Span::Tiles { seg, ordinal, level: *level, lo: a, hi: b });
        }
        self.descend(part, m, finer, b, hi, out);
    }

    /// Fetches everything the spans need: one coalesced read per segment, tiles through the cache.
    pub(super) fn load<'a>(&self, spans: impl Iterator<Item = &'a Span>, context: bool) -> Result<Loaded> {
        let mut raw: FxHashMap<usize, (Vec<Range<u64>>, Columns)> = FxHashMap::default();
        let mut tiles: FxHashMap<(usize, i32, usize), Vec<i64>> = FxHashMap::default();
        for span in spans {
            match span {
                Span::Total { .. } => {}
                Span::Tiles { seg, ordinal, level, lo, hi } => {
                    let metric = self.series(*seg, *ordinal).metric;
                    let Some(l) = self.metric_of(*seg, metric).map(|m| &m.levels[*level]) else { continue };
                    let nos = tiles.entry((*seg, metric, *level)).or_default();
                    // Consecutive writers ask for the same chunks, so this stays short.
                    for c in l.within(*lo, *hi) {
                        if nos.last() != Some(&c.no) {
                            nos.push(c.no);
                        }
                    }
                }
                Span::Rows { parts, dedup, .. } => {
                    for (src, rows) in parts {
                        let Src::Seg(seg, ordinal) = src else { continue };
                        let s = self.series(*seg, *ordinal);
                        let clock = self.metric_of(*seg, s.metric).map_or(Clock::Step, |m| m.clock);
                        let mut c = if s.stride > 0 { Columns::default() } else { Columns::clock(clock) };
                        c.versions = *dedup;
                        if context {
                            c = Columns::ALL;
                        }
                        let entry = raw.entry(*seg).or_default();
                        entry.0.push(rows.clone());
                        entry.1 = entry.1.union(c);
                    }
                }
            }
        }
        let blocks = raw
            .into_par_iter()
            .map(|(seg, (ranges, columns))| {
                let s = &self.scalars[seg];
                Ok((seg, s.seg.read(&s.open, ranges, columns)?))
            })
            .collect::<Result<_>>()?;
        let tiles: Vec<Vec<_>> = tiles
            .into_par_iter()
            .map(|((seg, metric, level), mut nos)| {
                nos.sort_unstable();
                nos.dedup();
                self.chunks(seg, metric, level, &nos)
            })
            .collect::<Result<_>>()?;
        Ok(Loaded { blocks, tiles: tiles.into_iter().flatten().collect() })
    }

    /// Decoded chunks of a level by number; numbers without data are left out.
    #[allow(clippy::type_complexity)]
    pub(super) fn chunks(
        &self,
        seg: usize,
        metric: i32,
        level: usize,
        nos: &[i64],
    ) -> Result<Vec<((usize, i32, usize, i64), Arc<Tiles>)>> {
        let s = &self.scalars[seg];
        let Some(l) = s.open.index.metric(metric).map(|m| &m.levels[level]) else { return Ok(vec![]) };
        let picks: Vec<usize> = nos.iter().filter_map(|no| l.chunks.binary_search_by_key(no, |c| c.no).ok()).collect();
        let tiles = s.seg.tiles(&s.open, l, &picks, &self.cache)?;
        Ok(picks.iter().map(|i| (seg, metric, level, l.chunks[*i].no)).zip(tiles).collect())
    }

    /// The winning rows of a raw span.
    pub(super) fn rows(&self, span: &Span, loaded: &Loaded) -> Result<Rows> {
        let Span::Rows { parts, lo, hi, dedup } = span else { return Ok(Rows::default()) };
        let mut out = Rows::default();
        for (src, range) in parts {
            match src {
                Src::Seg(seg, ordinal) => {
                    if range.is_empty() {
                        continue;
                    }
                    let s = self.series(*seg, *ordinal);
                    let clock = self.metric_of(*seg, s.metric).map_or(Clock::Step, |m| m.clock);
                    let missing = || Error::Unavailable("rows were not loaded".into());
                    let mut rows = loaded.blocks.get(seg).ok_or_else(missing)?.rows(s, clock, range.clone())?;
                    let snapshot = self.pieces[self.scalars[*seg].piece].piece.snapshot;
                    if s.rev_max > snapshot {
                        rows.retain(|r, i| r.rev[i] <= snapshot);
                    }
                    if rows.at.first().is_some_and(|a| a < lo) || rows.at.last().is_some_and(|a| a >= hi) {
                        rows.retain(|r, i| r.at[i] >= *lo && r.at[i] < *hi);
                    }
                    if out.is_empty() { out = rows } else { out.append(&rows) }
                }
                Src::Live(rows) => {
                    let r = rows.at.partition_point(|a| a < lo)..rows.at.partition_point(|a| a < hi);
                    let part = Rows {
                        at: rows.at[r.clone()].to_vec(),
                        other: rows.other[r.clone()].to_vec(),
                        src: if rows.src.is_empty() { vec![] } else { rows.src[r.clone()].to_vec() },
                        seq: rows.seq[r.clone()].to_vec(),
                        rev: rows.rev[r.clone()].to_vec(),
                        val: rows.val[r].to_vec(),
                    };
                    if out.is_empty() { out = part } else { out.append(&part) }
                }
            }
        }
        if *dedup {
            out.sort();
            out.keep_winners();
        }
        Ok(out)
    }

    /// Folds a span into buckets of `width`.
    fn fold(&self, span: &Span, loaded: &Loaded, width: i64, out: &mut Cells) -> Result<Mix> {
        let before = out.len();
        let mut mix = Mix::default();
        match span {
            Span::Total { seg, ordinal } => {
                let s = self.series(*seg, *ordinal);
                push_cell(out, floor_to(s.first, width), &s.total);
                mix.writer = 1;
            }
            Span::Tiles { seg, ordinal, level, lo, hi } => {
                let metric = self.series(*seg, *ordinal).metric;
                let Some(l) = self.metric_of(*seg, metric).map(|m| &m.levels[*level]) else { return Ok(mix) };
                for c in l.within(*lo, *hi) {
                    if let Some(t) = loaded.tiles.get(&(*seg, metric, *level, c.no)) {
                        fold_into(out, cells_in(t.cells_of(*ordinal), *lo, *hi), width);
                    }
                }
                mix.writer = (out.len() - before).max(1);
            }
            Span::Rows { parts, lo, hi, dedup, .. } => {
                // A clean live tail is bucketed in place; everything else becomes rows first.
                if let ([(Src::Live(rows), _)], false) = (&parts[..], dedup) {
                    let r = rows.at.partition_point(|a| a < lo)..rows.at.partition_point(|a| a < hi);
                    push_rows(out, &rows.at[r.clone()], &rows.seq[r.clone()], &rows.val[r], width);
                } else {
                    let rows = self.rows(span, loaded)?;
                    push_rows(out, &rows.at, &rows.seq, &rows.val, width);
                }
                let n = (out.len() - before).max(1);
                if parts.iter().all(|(s, _)| matches!(s, Src::Live(_))) { mix.live = n } else { mix.exact = n }
            }
        }
        Ok(mix)
    }

    /// Per-writer cells over `windows`. With `split`, attempts stay separate.
    pub(super) fn writer_cells(
        &self,
        src: &Sources,
        windows: &[(i64, i64)],
        width: i64,
        split: bool,
    ) -> Result<(Vec<(i32, usize, Cells)>, Mix)> {
        let groups: Vec<&[WriterParts]> = if split {
            src.writers.chunks(1).collect()
        } else {
            src.writers.chunk_by(|a, b| a.writer == b.writer).collect()
        };
        let spans: Vec<Vec<Span>> = groups
            .par_iter()
            .map(|g| {
                let mut out = vec![];
                g.iter().for_each(|w| self.spans(w, windows, width, &mut out));
                out
            })
            .collect();
        let loaded = self.load(spans.iter().flatten(), false)?;
        let cells: Vec<(i32, usize, Cells, Mix)> = groups
            .par_iter()
            .zip(&spans)
            .map(|(g, spans)| {
                let (mut out, mut mix) = (vec![], Mix::default());
                for s in spans {
                    mix = mix.add(self.fold(s, &loaded, width, &mut out)?);
                }
                Ok((g[0].writer, g[0].piece, out, mix))
            })
            .collect::<Result<_>>()?;
        let mix = cells.iter().fold(Mix::default(), |m, c| m.add(c.3));
        Ok((cells.into_iter().filter(|c| !c.2.is_empty()).map(|c| (c.0, c.1, c.2)).collect(), mix))
    }

    /// The cross-writer band of one metric. `split` counts each attempt's writers as separate
    /// contributors.
    pub(super) fn band(&self, src: &Sources, width: i64, split: bool) -> Result<(Tiles, Mix)> {
        let bucket = |at: i64| floor_to(at, width);
        // Extents per segment and per live piece, as whole buckets.
        struct Touch {
            seg: Option<usize>,
            piece: usize,
            lo: i64,
            hi: i64,
        }
        let mut touches: Vec<Touch> = vec![];
        for w in &src.writers {
            for p in &w.parts {
                let seg = if let Src::Seg(i, _) = p.src { Some(i) } else { None };
                let (lo, hi) = (bucket(p.lo), bucket(p.hi - 1).saturating_add(width));
                match touches.iter_mut().find(|t| (t.seg, t.piece) == (seg, w.piece)) {
                    Some(t) => (t.lo, t.hi) = (t.lo.min(lo), t.hi.max(hi)),
                    None => touches.push(Touch { seg, piece: w.piece, lo, hi }),
                }
            }
        }
        let window = (bucket(src.window.start), bucket(src.window.end.max(1) - 1).saturating_add(width));
        let window = if src.window.is_empty() { (0, 0) } else { window };
        let mut out = Tiles::default();
        let mut mix = Mix::default();
        let mut owned: Vec<(i64, i64)> = vec![];
        for (i, t) in touches.iter().enumerate() {
            let Some(seg) = t.seg.filter(|_| self.filter.is_none()) else { continue };
            let p = &self.pieces[t.piece];
            let Some(m) = self.metric_of(seg, src.metric) else { continue };
            let level = m.levels.iter().position(|l| l.band && l.width == width);
            let Some(level) = level.filter(|_| m.rev_max <= p.piece.snapshot && p.writers.ordered) else { continue };
            let clip = self.clip(t.piece, src.clock);
            let mut holes: Vec<(i64, i64)> =
                touches.iter().enumerate().filter(|(j, _)| *j != i).map(|(_, o)| (o.lo, o.hi)).collect();
            // Buckets the piece or the requested range cuts through hold samples we must not show.
            if m.first < clip.start && bucket(clip.start) != clip.start {
                holes.push((bucket(clip.start), bucket(clip.start) + width));
            }
            if m.last >= clip.end && bucket(clip.end) != clip.end {
                holes.push((bucket(clip.end), bucket(clip.end) + width));
            }
            let ranges = subtract((t.lo.max(window.0), t.hi.min(window.1)), &union(holes));
            for (lo, hi) in ranges {
                let nos: Vec<i64> = m.levels[level].within(lo, hi).iter().map(|c| c.no).collect();
                for (_, tiles) in self.chunks(seg, src.metric, level, &nos)? {
                    let from = tiles.cells.partition_point(|c| c.0 < lo);
                    let to = tiles.cells.partition_point(|c| c.0 < hi);
                    out.cells.extend_from_slice(&tiles.cells[from..to]);
                    out.band.extend(
                        tiles.band[from..to]
                            .iter()
                            .map(|(median, writer)| (*median, if *writer < 0 { -1 } else { p.writers.get(*writer) })),
                    );
                    mix.band += (to - from) * m.series.len();
                }
                owned.push((lo, hi));
            }
        }
        let owned = union(owned);
        let touched = union(touches.iter().map(|t| (t.lo.max(window.0), t.hi.min(window.1))).collect());
        let refined: Vec<(i64, i64)> = touched.iter().flat_map(|t| subtract(*t, &owned)).collect();
        if !refined.is_empty() {
            let (cells, m) = self.writer_cells(src, &refined, width, split)?;
            mix = mix.add(m);
            let writers: Vec<i32> = cells.iter().map(|c| c.0).collect();
            let parts: Vec<&[(i64, Cell)]> = cells.iter().map(|c| &c.2[..]).collect();
            let origin = parts.iter().filter_map(|p| p.first()).map(|c| c.0).min().unwrap_or(0);
            let t = band(&writers, &parts, origin, width);
            out.cells.extend(t.cells);
            out.band.extend(t.band);
        }
        if !owned.is_empty() {
            // Precomputed and rebuilt buckets interleave; no bucket is in both.
            let mut order: Vec<usize> = (0..out.cells.len()).collect();
            order.sort_unstable_by_key(|i| out.cells[*i].0);
            out.cells = order.iter().map(|i| out.cells[*i]).collect();
            out.band = order.iter().map(|i| out.band[*i]).collect();
        }
        Ok((out, mix))
    }

    /// Splits sources per attempt when the view keeps attempts apart.
    fn grouped(&self, all: Vec<Sources>) -> Vec<(Option<i32>, Sources)> {
        if self.scope.view != ViewMode::AllAttempts {
            return all.into_iter().map(|s| (None, s)).collect();
        }
        let mut out = vec![];
        for s in all {
            let mut by_piece: Vec<Vec<WriterParts>> = self.pieces.iter().map(|_| vec![]).collect();
            s.writers.into_iter().for_each(|w| by_piece[w.piece].push(w));
            for (piece, writers) in by_piece.into_iter().enumerate().filter(|(_, w)| !w.is_empty()) {
                let window = s.window.clone();
                let part = Sources { metric: s.metric, clock: s.clock, writers, extent: s.extent, window };
                out.push((Some(self.pieces[piece].piece.attempt.0), part));
            }
        }
        out
    }

    fn all_sources(&self) -> Result<Vec<Sources>> {
        self.metrics()?.par_iter().map(|m| self.sources(*m)).collect()
    }

    /// Width to report: the step clock's unless only wall-time metrics were asked for.
    fn reported(widths: [i64; 2], all: &[Sources]) -> i64 {
        widths[usize::from(!all.is_empty() && all.iter().all(|s| s.clock == Clock::WallTime))]
    }

    /// Wall-time metrics have a bucket width of their own, in milliseconds. A delta reader needs it
    /// to notice that the buckets it holds are out of date.
    fn time_width(widths: [i64; 2], all: &[Sources]) -> Vec<(String, String)> {
        let any = all.iter().any(|s| s.clock == Clock::WallTime);
        any.then(|| ("time_width".to_owned(), widths[1].to_string())).into_iter().collect()
    }

    pub fn bands(&self, max_buckets: u32) -> Result<Answer> {
        let all = self.all_sources()?;
        let widths = self.widths(&all, max_buckets);
        let width = Self::reported(widths, &all);
        let metadata = Self::time_width(widths, &all);
        let split = self.scope.view == ViewMode::AllAttempts;
        let groups = self.grouped(all);
        let done: Vec<(Tiles, Mix)> =
            groups.par_iter().map(|(_, s)| self.band(s, widths[s.clock as usize], false)).collect::<Result<_>>()?;
        let mut b = Bands { attempt: split.then(Vec::new), ..Bands::default() };
        let mut mix = Mix::default();
        for ((attempt, s), (t, m)) in groups.iter().zip(&done) {
            mix = mix.add(*m);
            for ((bucket, c), (median, writer)) in t.cells.iter().zip(&t.band) {
                b.metric.push(s.metric);
                b.bucket.push(*bucket);
                b.min.push(c.min);
                b.max.push(c.max);
                b.median.push(*median);
                b.count.push(c.count);
                b.nan_count.push(c.nan);
                b.max_step.push(c.max_at);
                b.max_writer.push(*writer);
                if let (Some(out), Some(a)) = (&mut b.attempt, attempt) {
                    out.push(*a);
                }
            }
        }
        Ok(Answer { batch: b.into_batch(self.scope.precision)?, path: mix.path(), width, metadata })
    }

    pub fn chart(&self, max_buckets: u32) -> Result<Answer> {
        let all = self.all_sources()?;
        let widths = self.widths(&all, max_buckets);
        let width = Self::reported(widths, &all);
        let metadata = Self::time_width(widths, &all);
        let split = self.scope.view == ViewMode::AllAttempts;
        let groups = self.grouped(all);
        let done: Vec<_> = groups
            .par_iter()
            .map(|(_, s)| {
                let w = widths[s.clock as usize];
                let end = floor_to(s.window.end.max(1) - 1, w).saturating_add(w);
                let window = if s.window.is_empty() { vec![] } else { vec![(floor_to(s.window.start, w), end)] };
                self.writer_cells(s, &window, w, false)
            })
            .collect::<Result<_>>()?;
        let mut order: Vec<(i32, i32, usize, &Cells)> = vec![];
        let mut mix = Mix::default();
        for (g, (cells, m)) in done.iter().enumerate() {
            mix = mix.add(*m);
            order.extend(cells.iter().map(|(writer, _, cells)| (*writer, groups[g].1.metric, g, cells)));
        }
        order.sort_unstable_by_key(|o| (o.0, o.1, o.2));
        let mut c = Chart { attempt: split.then(Vec::new), ..Chart::default() };
        for (writer, metric, g, cells) in order {
            for (bucket, cell) in cells {
                c.metric.push(metric);
                c.bucket.push(*bucket);
                c.min.push(cell.min);
                c.max.push(cell.max);
                c.last.push(cell.last);
                c.last_step.push(cell.last_at);
                c.count.push(cell.count);
                c.nan_count.push(cell.nan);
                c.writer.push(writer);
                if let (Some(out), Some(a)) = (&mut c.attempt, groups[g].0) {
                    out.push(a);
                }
            }
        }
        Ok(Answer { batch: c.into_batch(self.scope.precision)?, path: mix.path(), width, metadata })
    }

    /// One band per layer. Under `all_attempts` every attempt's writers contribute separately.
    pub fn heatmap(&self, layers: &[Layer], max_buckets: u32) -> Result<Answer> {
        let mut layers = layers.to_vec();
        layers.sort_unstable_by_key(|l| (l.layer, l.metric));
        self.metrics()?;
        let all: Vec<Sources> = layers.par_iter().map(|l| self.sources(l.metric.0)).collect::<Result<_>>()?;
        let widths = self.widths(&all, max_buckets);
        let split = self.scope.view == ViewMode::AllAttempts;
        let done: Vec<(Tiles, Mix)> =
            all.par_iter().map(|s| self.band(s, widths[s.clock as usize], split)).collect::<Result<_>>()?;
        let mut h = Heatmap::default();
        let mut mix = Mix::default();
        for (l, (t, m)) in layers.iter().zip(&done) {
            mix = mix.add(*m);
            for ((bucket, c), (median, _)) in t.cells.iter().zip(&t.band) {
                h.layer.push(l.layer);
                h.bucket.push(*bucket);
                h.min.push(c.min);
                h.max.push(c.max);
                h.median.push(*median);
                h.count.push(c.count);
                h.nan_count.push(c.nan);
            }
        }
        let empty: Vec<i32> =
            layers.iter().zip(&done).filter(|(_, d)| d.0.cells.is_empty()).map(|(l, _)| l.layer).collect();
        let metadata = vec![("missing_layers".to_owned(), serde_json::to_string(&empty).unwrap_or_default())];
        Ok(Answer { batch: h.into_batch()?, path: mix.path(), width: Self::reported(widths, &all), metadata })
    }

    pub fn summary(&self) -> Result<Answer> {
        let all = self.all_sources()?;
        let done: Vec<_> = all
            .par_iter()
            .map(|s| {
                let window = if s.window.is_empty() { vec![] } else { vec![(0, WHOLE)] };
                self.writer_cells(s, &window, WHOLE, false)
            })
            .collect::<Result<_>>()?;
        let mut rows = vec![];
        let mut mix = Mix::default();
        for (s, (cells, m)) in all.iter().zip(&done) {
            mix = mix.add(*m);
            rows.extend(cells.iter().filter_map(|(w, _, c)| c.first().map(|c| (*w, s.metric, c.1))));
        }
        rows.sort_unstable_by_key(|r| (r.0, r.1));
        let mut out = SummaryRows::default();
        for (writer, metric, c) in rows {
            out.writer.push(writer);
            out.metric.push(metric);
            out.minimum.push(c.min);
            out.maximum.push(c.max);
            out.last.push(c.last);
            out.samples.push(c.count);
            out.nan_count.push(c.nan);
        }
        Ok(Answer { batch: out.into_batch()?, path: mix.path(), width: 1, metadata: vec![] })
    }

    /// What the counts of each metric stand for, by the schemas they were logged with.
    fn count_kinds(&self) -> Result<FxHashMap<i32, CountKind>> {
        let mut out: FxHashMap<i32, CountKind> = FxHashMap::default();
        let mut add = |metric: i32, kind: CountKind| {
            let known = out.entry(metric).or_insert(kind);
            if *known != kind {
                *known = CountKind::Mixed;
            }
        };
        let kind = |s: &SchemaOrPlacementSpec| match s {
            SchemaOrPlacementSpec::Routing { .. } => Some(CountKind::Routing),
            SchemaOrPlacementSpec::Histogram { .. } => Some(CountKind::Histogram),
            SchemaOrPlacementSpec::Placement { .. } => None,
        };
        let named = |graph: &RunGraph, id: u32| graph.schemas.get(&id).and_then(|s| kind(s));
        for s in &self.counts {
            let graph = &self.pieces[s.piece].graph;
            let mut kinds = graph.schemas.values().filter_map(|s| kind(s));
            // Most runs log nothing but routing, and then there is nothing to look up.
            match kinds.next().filter(|first| kinds.all(|k| k == *first)) {
                Some(only) => s.open.index.metrics.iter().for_each(|m| add(m.id, only)),
                None => {
                    for (metric, schema) in s.seg.schemas(&s.open)? {
                        named(graph, *schema).into_iter().for_each(|k| add(*metric, k));
                    }
                }
            }
        }
        for p in &self.pieces {
            for t in &p.view.tables {
                let t = t.read();
                for ((_, metric), writers) in t.counts.iter().filter(|(k, _)| k.0 == p.piece.attempt.0) {
                    let mut ids: Vec<u32> = writers.values().flatten().map(|r| r.schema_id).collect();
                    ids.dedup();
                    ids.iter().filter_map(|id| named(&p.graph, *id)).for_each(|k| add(*metric, k));
                }
            }
        }
        Ok(out)
    }

    /// Every metric with samples in the view, and how many.
    pub fn contents(&self) -> Result<Vec<MetricInfo>> {
        let kinds = self.count_kinds()?;
        let mut counted: Vec<i32> =
            self.counts.iter().flat_map(|s| s.open.index.metrics.iter().map(|m| m.id)).collect();
        for p in &self.pieces {
            for t in &p.view.tables {
                let t = t.read();
                counted.extend(t.counts.keys().filter(|k| k.0 == p.piece.attempt.0).map(|k| k.1));
            }
        }
        counted.sort_unstable();
        counted.dedup();
        let info = |id: i32, counts: bool| {
            let Some(def) = self.dict.by_id.get(&MetricId(id)) else { return Ok(None) };
            let all = match self.totals(id, counts) {
                Some(all) => all,
                None if counts => self.recount_vectors(id)?,
                None => self.recount_samples(id)?,
            };
            let (Some(first), Some(last)) = (all.iter().map(|t| t.1.first).min(), all.iter().map(|t| t.1.last).max())
            else {
                return Ok(None);
            };
            let mut writers: Vec<i32> = all.iter().map(|t| t.0.1).collect();
            writers.sort_unstable();
            writers.dedup();
            Ok(Some(MetricInfo {
                id: def.id,
                name: def.spec.name.clone(),
                kind: def.spec.kind,
                counts: kinds.get(&id).copied(),
                clock: def.spec.clock,
                unit: def.spec.unit.clone(),
                goal: def.spec.goal,
                writers: writers.len() as u32,
                samples: all.iter().map(|t| t.1.samples).sum(),
                nan_count: all.iter().map(|t| t.1.nan).sum(),
                first,
                last,
            }))
        };
        let scalars = self.metrics()?.into_par_iter().map(|id| info(id, false));
        let found = scalars.chain(counted.into_par_iter().map(|id| info(id, true)));
        let mut out: Vec<MetricInfo> = found.filter_map(Result::transpose).collect::<Result<_>>()?;
        out.sort_unstable_by(|a, b| a.name.cmp(&b.name));
        Ok(out)
    }

    /// What each writer logged in each piece, from indexes alone. `None` if a source is visible only
    /// in part, or if two of them may hold the same step.
    pub(super) fn totals(&self, metric: i32, counts: bool) -> Option<Vec<(Who, Tally)>> {
        let clock = self.dict.by_id.get(&MetricId(metric)).map_or(Clock::Step, |m| m.spec.clock);
        let mut all: Vec<(Who, Tally)> = vec![];
        for s in if counts { &self.counts } else { &self.scalars } {
            let Some(m) = s.open.index.metric(metric) else { continue };
            let (p, clip) = (&self.pieces[s.piece], self.clip(s.piece, clock));
            for x in s.open.index.series_of(m) {
                all.push(((s.piece, p.writers.get(x.writer)), Tally::of(x, &clip, p.piece.snapshot)?));
            }
        }
        for (i, p) in self.pieces.iter().enumerate() {
            let (clip, key) = (self.clip(i, clock), (p.piece.attempt.0, metric));
            for t in &p.view.tables {
                let t = t.read();
                for (writer, s) in t.scalars.get(&key).iter().filter(|_| !counts).flat_map(|(_, w)| w) {
                    all.push(((i, p.writers.get(*writer)), s.tally(&clip, p.piece.snapshot)?));
                }
                for (writer, rows) in t.counts.get(&key).iter().filter(|_| counts).flat_map(|w| *w) {
                    let shown = rows.iter().filter(|r| r.rev <= p.piece.snapshot && clip.contains(&r.at));
                    all.push(((i, p.writers.get(*writer)), Tally::rising(shown.map(|r| r.at))?));
                }
            }
        }
        all.retain(|t| t.1.samples > 0);
        all.sort_unstable_by_key(|(who, t)| (*who, t.first));
        all.windows(2).all(|w| w[0].0 != w[1].0 || w[0].1.last < w[1].1.first).then_some(all)
    }

    /// The same from the winning samples.
    fn recount_samples(&self, metric: i32) -> Result<Vec<(Who, Tally)>> {
        let src = self.sources(metric)?;
        let (cells, _) = self.writer_cells(&src, &[(0, WHOLE)], WHOLE, true)?;
        let tally = |(writer, piece, cells): (i32, usize, Cells)| {
            let cell = cells.first()?.1;
            let own = src.writers.iter().find(|w| (w.piece, w.writer) == (piece, writer))?;
            // A view that is described cuts off ends, never beginnings, so a part starts with a sample.
            let first = own.parts.iter().map(|p| p.lo).min()?;
            Some(((piece, writer), Tally { samples: cell.count, nan: cell.nan, first, last: cell.last_at }))
        };
        Ok(cells.into_iter().filter_map(tally).collect())
    }

    /// The same for count vectors, without reading the vectors.
    fn recount_vectors(&self, metric: i32) -> Result<Vec<(Who, Tally)>> {
        let mut steps: FxHashMap<Who, Vec<i64>> = FxHashMap::default();
        for s in &self.counts {
            let Some(m) = s.open.index.metric(metric) else { continue };
            let (p, clip) = (&self.pieces[s.piece], self.clip(s.piece, Clock::Step));
            for x in s.open.index.series_of(m) {
                let rows = s.seg.locate(&s.open, x, Clock::Step, clip.start, clip.end);
                let shown = s.seg.steps(&s.open, vec![rows], p.piece.snapshot)?;
                let own = steps.entry((s.piece, p.writers.get(x.writer))).or_default();
                own.extend(shown.into_iter().filter(|at| clip.contains(at)));
            }
        }
        for (i, p) in self.pieces.iter().enumerate() {
            let clip = self.clip(i, Clock::Step);
            for t in &p.view.tables {
                let t = t.read();
                for (writer, rows) in t.counts.get(&(p.piece.attempt.0, metric)).into_iter().flatten() {
                    let shown = rows.iter().filter(|r| r.rev <= p.piece.snapshot && clip.contains(&r.at));
                    steps.entry((i, p.writers.get(*writer))).or_default().extend(shown.map(|r| r.at));
                }
            }
        }
        let tally = |(who, mut at): (Who, Vec<i64>)| {
            at.sort_unstable();
            at.dedup();
            Some((who, Tally::rising(at.into_iter())?))
        };
        Ok(steps.into_iter().filter_map(tally).filter(|t| t.1.samples > 0).collect())
    }
}

/// A piece and the canonical id of a writer in it. Only within one can a step be logged twice.
pub(super) type Who = (usize, i32);

/// The distinct steps somebody logged.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) struct Tally {
    pub samples: i64,
    pub nan: i64,
    pub first: i64,
    pub last: i64,
}

impl Tally {
    pub const NONE: Self = Self { samples: 0, nan: 0, first: 0, last: 0 };

    /// The part of a sealed series that `clip` and `snapshot` show, if its index entry tells.
    fn of(s: &Series, clip: &Range<i64>, snapshot: i64) -> Option<Self> {
        if s.last < clip.start || s.first >= clip.end {
            return Some(Self::NONE);
        }
        if s.rev_max > snapshot {
            return None;
        }
        if clip.start <= s.first && s.last < clip.end {
            return Some(Self { samples: s.total.count, nan: s.total.nan, first: s.first, last: s.last });
        }
        if s.stride == 0 || s.total.nan > 0 {
            return None;
        }
        // With a constant stride, samples can be counted without looking.
        let from = ((clip.start - s.first).max(0) as u64).div_ceil(s.stride as u64) as i64;
        let to = (s.last.min(clip.end - 1) - s.first) / s.stride;
        let at = |i: i64| s.first + i * s.stride;
        Some(if from > to {
            Self::NONE
        } else {
            Self { samples: to - from + 1, nan: 0, first: at(from), last: at(to) }
        })
    }

    /// Steps in the order they were logged, if that is also their own.
    fn rising(mut steps: impl Iterator<Item = i64>) -> Option<Self> {
        let Some(first) = steps.next() else { return Some(Self::NONE) };
        let mut out = Self { samples: 1, nan: 0, first, last: first };
        for at in steps {
            if at <= out.last {
                return None;
            }
            (out.samples, out.last) = (out.samples + 1, at);
        }
        Some(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn interval_arithmetic() {
        assert_eq!(union(vec![(5, 9), (0, 2), (2, 3), (8, 12), (4, 4)]), [(0, 3), (5, 12)]);
        assert_eq!(subtract((0, 20), &[(-5, 1), (3, 5), (5, 6), (18, 30)]), [(1, 3), (6, 18)]);
        assert_eq!(subtract((0, 4), &[(0, 4)]), []);
        assert_eq!(subtract((0, 4), &[(9, 10)]), [(0, 4)]);
    }
}
