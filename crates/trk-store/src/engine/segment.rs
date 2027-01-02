//! Reads immutable segments through cached footers, page indexes and coalesced byte ranges.

use super::{
    io::{Fetched, SegmentIo},
    rows::Rows,
    sidecar::{self, Body, Index, Level, Series, Tiles},
    write::{self, SeriesSpec},
};
use crate::traits::SegmentPart;
use arrow_array::{
    Array, RecordBatch,
    cast::AsArray,
    types::{Float32Type, Float64Type, Int32Type, Int64Type},
};
use arrow_schema::DataType;
use bytes::Bytes;
use parking_lot::Mutex;
use parquet::{
    arrow::{
        ProjectionMask,
        arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReaderBuilder, RowSelection},
    },
    file::{metadata::PageIndexPolicy, page_index::column_index::ColumnIndexMetaData},
};
use rayon::prelude::*;
use std::{
    ops::Range,
    sync::{Arc, OnceLock},
};
use trk_core::{Clock, Error, NULL, Result};

/// Decoded pyramid chunks, shared by every segment and bounded by `TRK_CACHE_MIB`.
pub type TileCache = moka::sync::Cache<(Arc<str>, u64), Arc<Tiles>>;

pub struct Segment {
    pub part: SegmentPart,
    path: Arc<str>,
    io: Arc<dyn SegmentIo>,
    opened: Mutex<Option<Arc<Opened>>>,
    schemas: OnceLock<Vec<(i32, u32)>>,
}

/// The parts of a segment that stay in memory once it has been read.
pub struct Opened {
    pub index: Index,
    body: Body,
    meta: ArrowReaderMetadata,
    size: u64,
}

/// Columns a raw read needs. Rows of one unsuperseded, fully visible series need only the first
/// two, and a constant stride makes even the clock unnecessary.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Columns {
    pub step: bool,
    pub time: bool,
    /// `seq` and `revision`.
    pub versions: bool,
    pub source: bool,
}

impl Columns {
    pub const ALL: Self = Self { step: true, time: true, versions: true, source: true };
    pub fn clock(clock: Clock) -> Self {
        Self { step: clock == Clock::Step, time: clock == Clock::WallTime, ..Self::default() }
    }
    pub fn union(self, o: Self) -> Self {
        Self {
            step: self.step | o.step,
            time: self.time | o.time,
            versions: self.versions | o.versions,
            source: self.source | o.source,
        }
    }
}

/// One end of what an attempt logged.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum End {
    First,
    Last,
}

impl End {
    pub fn further(self, best: Option<i64>, at: i64) -> Option<i64> {
        Some(best.map_or(at, |b| if self == Self::First { b.min(at) } else { b.max(at) }))
    }
}

/// Column positions in the segment schema.
const STEP: usize = 2;
const TIME: usize = 3;
const SEQ: usize = 4;
const REV: usize = 5;
const VALUE: usize = 6;
const SOURCE: usize = 8;

/// Rows fetched by [`Segment::read`], addressable by their position in the segment.
#[derive(Default)]
pub struct Block {
    /// `(segment rows, position in the columns)`, ascending.
    spans: Vec<(Range<u64>, usize)>,
    step: Vec<i64>,
    time: Vec<i64>,
    src: Vec<i64>,
    seq: Vec<i64>,
    rev: Vec<i64>,
    val: Vec<f64>,
}

impl Block {
    /// Samples `rows` of `series`, with whatever columns were read.
    pub fn rows(&self, series: &Series, clock: Clock, rows: Range<u64>) -> Result<Rows> {
        let missing = || Error::Corrupt("rows were not fetched".into());
        if rows.is_empty() {
            return Ok(Rows::default());
        }
        let i = self.spans.partition_point(|s| s.0.start <= rows.start).checked_sub(1).ok_or_else(missing)?;
        let (span, at) = &self.spans[i];
        if rows.end > span.end {
            return Err(missing());
        }
        let from = at + (rows.start - span.start) as usize;
        let r = from..from + (rows.end - rows.start) as usize;
        let take = |v: &Vec<i64>| v.get(r.clone()).map(<[i64]>::to_vec).unwrap_or_default();
        let (at, other) = match clock {
            Clock::Step => (&self.step, &self.time),
            Clock::WallTime => (&self.time, &self.step),
        };
        let at = if series.stride > 0 {
            let first = series.first + (rows.start - series.start) as i64 * series.stride;
            (0..r.len() as i64).map(|i| first + i * series.stride).collect()
        } else {
            at.get(r.clone()).ok_or_else(missing)?.to_vec()
        };
        let val = self.val.get(r.clone()).ok_or_else(missing)?.to_vec();
        Ok(Rows { at, other: take(other), src: take(&self.src), seq: take(&self.seq), rev: take(&self.rev), val })
    }
}

/// Union of row ranges, sorted; near neighbours are joined because their pages are shared anyway.
fn coalesce(mut ranges: Vec<Range<u64>>) -> Vec<Range<u64>> {
    ranges.retain(|r| !r.is_empty());
    ranges.sort_unstable_by_key(|r| r.start);
    let mut out: Vec<Range<u64>> = vec![];
    for r in ranges {
        match out.last_mut() {
            Some(l) if r.start <= l.end + 256 => l.end = l.end.max(r.end),
            _ => out.push(r),
        }
    }
    out
}

/// Shared bounded pool for fallback pyramid rebuilds, avoiding per-segment OS thread-pool storms
/// when a caller holding `Segment::opened` must not join tasks on the main Rayon pool.
fn rebuild_pool() -> Result<&'static rayon::ThreadPool> {
    static POOL: OnceLock<std::result::Result<rayon::ThreadPool, String>> = OnceLock::new();
    let threads = std::thread::available_parallelism().map_or(2, |n| (n.get() / 4).clamp(2, 8));
    POOL.get_or_init(|| {
        rayon::ThreadPoolBuilder::new()
            .num_threads(threads)
            .thread_name(|i| format!("trk-rebuild-{i}"))
            .build()
            .map_err(|e| e.to_string())
    })
    .as_ref()
    .map_err(|e| Error::Unavailable(format!("no threads to rebuild a pyramid: {e}")))
}

/// Runs parallel work on threads of its own, for a caller that holds a lock.
fn apart<T: Send>(work: impl FnOnce() -> Result<T> + Send) -> Result<T> {
    let pool = rebuild_pool()?;
    // Entering a pool from a worker of another one would take up work as well. A plain thread sleeps.
    let done = std::thread::scope(|s| s.spawn(|| pool.install(work)).join());
    done.unwrap_or_else(|_| Err(Error::Corrupt("rebuilding a pyramid failed".into())))
}

impl Segment {
    pub fn new(part: SegmentPart, io: Arc<dyn SegmentIo>) -> Self {
        Self { path: part.path.as_str().into(), part, io, opened: Mutex::new(None), schemas: OnceLock::new() }
    }

    /// Footer, page index and series index, loaded once.
    ///
    /// Nothing below may join rayon tasks while the lock is held. A worker that waits for a join
    /// takes up other work, and if that opens the same segment, it waits for itself.
    pub fn open(&self) -> Result<Arc<Opened>> {
        let mut slot = self.opened.lock();
        if let Some(o) = &*slot {
            return Ok(o.clone());
        }
        let (size, meta) = load_meta(&*self.io, &self.path, self.part.bytes as u64)?;
        let from_sidecar = self.part.sidecar.as_ref().map(|path| {
            let len = self.io.size(path)?;
            if self.part.sidecar_bytes > 0 && len != self.part.sidecar_bytes as u64 {
                return Err(Error::Corrupt(format!(
                    "{path} is {len} bytes, the manifest says {}",
                    self.part.sidecar_bytes
                )));
            }
            let at = len.checked_sub(sidecar::FOOTER).ok_or_else(|| Error::Corrupt("sidecar is too short".into()))?;
            let foot = self.io.get_ranges(path, &[at..len])?;
            let (offset, n, crc) = sidecar::footer(&foot[0], size)?;
            if offset.checked_add(n).is_none_or(|end| end > at) {
                return Err(Error::Corrupt("sidecar footer is out of range".into()));
            }
            let blob = self.io.get_ranges(path, &[offset..offset + n])?;
            let index = sidecar::index(&blob[0], crc)?;
            if index.rows() != self.part.rows as u64 {
                return Err(Error::Corrupt("sidecar does not cover its segment".into()));
            }
            Ok((index, Body::File(path.clone())))
        });
        let (index, body) = match from_sidecar {
            Some(Ok(found)) => found,
            other => {
                if let Some(Err(e)) = other {
                    tracing::warn!("rebuilding the pyramid of {}: {e}", self.path);
                }
                let (index, tiles) = apart(|| self.rebuild(&meta, size))?;
                (index, Body::Memory(tiles))
            }
        };
        let opened = Arc::new(Opened { index, body, meta, size });
        *slot = Some(opened.clone());
        Ok(opened)
    }

    /// Index and sidecar body computed from the Parquet file alone.
    pub(crate) fn rebuilt(&self, o: &Opened) -> Result<(Index, Bytes)> {
        self.rebuild(&o.meta, o.size)
    }

    fn rebuild(&self, meta: &ArrowReaderMetadata, size: u64) -> Result<(Index, Bytes)> {
        if !self.part.is_scalars() {
            return super::counts::rebuild(&*self.io, &self.path, meta, size);
        }
        let batches = read_rows(&*self.io, &self.path, meta, size, &[0..self.part.rows as u64], |_| true)?;
        let mut series: Vec<(SeriesSpec, Rows)> = vec![];
        for b in &batches {
            let (metric, writer) = (ints(b, 0)?, ints(b, 1)?);
            let block = Block::from_batches(std::slice::from_ref(b))?;
            let mut i = 0;
            while i < metric.len() {
                let key = (metric[i], writer[i]);
                let n = (i..metric.len()).take_while(|j| (metric[*j], writer[*j]) == key).count();
                let r = i..i + n;
                let take = |v: &Vec<i64>| v.get(r.clone()).map(<[i64]>::to_vec).unwrap_or_default();
                let rows = Rows {
                    at: take(&block.step),
                    other: take(&block.time),
                    src: vec![],
                    seq: take(&block.seq),
                    rev: take(&block.rev),
                    val: block.val[r.clone()].to_vec(),
                };
                match series.last_mut() {
                    Some((s, old)) if (s.metric, s.writer) == key => old.append(&rows),
                    _ => series.push((SeriesSpec { metric: key.0, writer: key.1, clock: Clock::Step, rows: 0 }, rows)),
                }
                i += n;
            }
        }
        let wall: Vec<i32> = meta
            .metadata()
            .file_metadata()
            .key_value_metadata()
            .into_iter()
            .flatten()
            .filter(|kv| kv.key == write::WALL_TIME_KEY)
            .flat_map(|kv| kv.value.as_deref().unwrap_or("").split(','))
            .filter_map(|id| id.parse().ok())
            .collect();
        for (s, r) in series.iter_mut().filter(|(s, _)| wall.contains(&s.metric)) {
            s.clock = Clock::WallTime;
            std::mem::swap(&mut r.at, &mut r.other);
        }
        write::rebuild(series)
    }

    /// Rows of `s` that may fall in `lo..hi`. Exact with a constant stride, otherwise whole pages.
    pub fn locate(&self, o: &Opened, s: &Series, clock: Clock, lo: i64, hi: i64) -> Range<u64> {
        let all = s.row_range();
        if lo <= s.first && hi > s.last {
            return all;
        }
        if hi <= s.first || lo > s.last {
            return s.start..s.start;
        }
        if s.stride > 0 {
            let row = |at: i64| if at <= s.first { 0 } else { ((at - s.first) as u64).div_ceil(s.stride as u64) };
            return s.start + row(lo).min(s.rows)..s.start + row(hi).min(s.rows);
        }
        let column = if clock == Clock::Step { STEP } else { TIME };
        let (mut from, mut to) = (all.end, all.start);
        for (page, bounds) in o.pages(all.clone(), column) {
            // Pages shared with a neighbouring series have mixed bounds, so they always count.
            let inside = page.start >= all.start && page.end <= all.end;
            if !inside || bounds.is_none_or(|(min, max)| max >= lo && min < hi) {
                from = from.min(page.start.max(all.start));
                to = to.max(page.end.min(all.end));
            }
        }
        from.min(to)..to
    }

    /// First or last step logged by `snapshot`, for a segment that also holds newer rows. `None` when
    /// it does not lie beyond `best`, the one found elsewhere.
    pub fn edge(&self, snapshot: i64, end: End, best: Option<i64>) -> Result<Option<i64>> {
        let o = self.open()?;
        let clocked = o.index.metrics.iter().filter(|m| m.clock == Clock::Step);
        let series = clocked.flat_map(|m| o.index.series_of(m));
        let (whole, mut mixed): (Vec<&Series>, Vec<&Series>) = series.partition(|s| s.rev_max <= snapshot);
        let edge = |s: &Series| if end == End::First { s.first } else { s.last };
        let mut best = whole.into_iter().map(edge).fold(best, |best, at| end.further(best, at));
        mixed.sort_by_key(|s| if end == End::First { s.first } else { -s.last });
        // What the most promising series shows leaves little to read of the others.
        let (first, others) = mixed.split_at(mixed.len().min(1));
        for group in [first, others] {
            let beyond = |s: &&Series| {
                let (lo, hi) = match (best, end) {
                    (None, _) => (s.first, s.last + 1),
                    (Some(b), End::First) => (s.first, b),
                    (Some(b), End::Last) => (b + 1, s.last + 1),
                };
                if lo < hi { self.locate(&o, s, Clock::Step, lo, hi) } else { 0..0 }
            };
            let mut ranges: Vec<Range<u64>> = group.iter().map(beyond).filter(|r| !r.is_empty()).collect();
            ranges.sort_unstable_by_key(|r| r.start);
            best = self.steps(&o, ranges, snapshot)?.into_iter().fold(best, |best, at| end.further(best, at));
        }
        Ok(best)
    }

    /// Steps of the rows that `snapshot` shows, out of ascending ranges.
    pub fn steps(&self, o: &Opened, ranges: Vec<Range<u64>>, snapshot: i64) -> Result<Vec<i64>> {
        let (mut step, mut rev) = (vec![], vec![]);
        // Scalars and counts keep these two columns in the same place.
        for b in self.batches(o, ranges, |c| c == STEP || c == REV)? {
            extend_i64(&mut step, b.column(0))?;
            extend_i64(&mut rev, b.column(1))?;
        }
        Ok(step.into_iter().zip(rev).filter(|(_, rev)| *rev <= snapshot).map(|(at, _)| at).collect())
    }

    pub fn read(&self, o: &Opened, ranges: Vec<Range<u64>>, columns: Columns) -> Result<Block> {
        let ranges = coalesce(ranges);
        if ranges.is_empty() {
            return Ok(Block::default());
        }
        let keep = |c: usize| match c {
            VALUE => true,
            STEP => columns.step,
            TIME => columns.time,
            SEQ | REV => columns.versions,
            SOURCE => columns.source,
            _ => false,
        };
        let batches = read_rows(&*self.io, &self.path, &o.meta, o.size, &ranges, keep)?;
        let mut block = Block::from_batches(&batches)?;
        let mut at = 0;
        for r in ranges {
            let n = (r.end - r.start) as usize;
            block.spans.push((r, at));
            at += n;
        }
        Ok(block)
    }

    /// Cached decoded chunks. Misses are fetched together.
    pub fn tiles(&self, o: &Opened, level: &Level, picks: &[usize], cache: &TileCache) -> Result<Vec<Arc<Tiles>>> {
        let use_cache = cache.policy().max_capacity() != Some(0);
        let mut out: Vec<Option<Arc<Tiles>>> = picks
            .iter()
            .map(|i| use_cache.then(|| cache.get(&(self.path.clone(), level.chunks[*i].offset))).flatten())
            .collect();
        let missing: Vec<usize> = (0..picks.len()).filter(|i| out[*i].is_none()).collect();
        if !missing.is_empty() {
            let ranges: Vec<Range<u64>> = missing
                .iter()
                .map(|i| &level.chunks[picks[*i]])
                .map(|c| c.offset..c.offset.saturating_add(c.len))
                .collect();
            let blobs = self.body(o, &ranges)?;
            let decoded: Vec<Arc<Tiles>> = missing
                .par_iter()
                .zip(blobs)
                .map(|(i, blob)| {
                    let c = &level.chunks[picks[*i]];
                    if crate::wire::crc32c(0, &blob) != c.crc {
                        return Err(Error::Corrupt("a pyramid chunk is damaged".into()));
                    }
                    let tiles = Arc::new(Tiles::decode(&blob, level.width)?);
                    if use_cache {
                        cache.insert((self.path.clone(), c.offset), tiles.clone());
                    }
                    Ok(tiles)
                })
                .collect::<Result<_>>()?;
            for (i, t) in missing.into_iter().zip(decoded) {
                out[i] = Some(t);
            }
        }
        Ok(out.into_iter().flatten().collect())
    }

    /// Stored bytes at the given places of the sidecar.
    pub fn body(&self, o: &Opened, ranges: &[Range<u64>]) -> Result<Vec<Bytes>> {
        match &o.body {
            Body::File(path) => self.io.get_ranges(path, ranges),
            Body::Memory(b) => Ok(ranges.iter().map(|r| b.slice(r.start as usize..r.end as usize)).collect()),
        }
    }

    /// Rereads the whole file and compares it with the checksum in the manifest.
    pub fn intact(&self) -> Result<bool> {
        const STEP: u64 = 8 << 20;
        let size = self.io.size(&self.path)?;
        let mut crc = 0;
        for at in (0..size).step_by(STEP as usize) {
            crc = crate::wire::crc32c(crc, &self.io.get_ranges(&self.path, &[at..(at + STEP).min(size)])?[0]);
        }
        Ok(size == self.part.bytes as u64 && crc == self.part.crc32c)
    }

    pub fn path(&self) -> &str {
        &self.path
    }

    /// The schemas each metric of a count segment was logged with, as `(metric, schema)`. The index
    /// does not say, so the rows are asked, once.
    pub fn schemas(&self, o: &Opened) -> Result<&[(i32, u32)]> {
        if let Some(s) = self.schemas.get() {
            return Ok(s);
        }
        let mut found = vec![];
        let (metric, schema) = (0, 6);
        for b in self.batches(o, vec![0..self.part.rows as u64], |c| c == metric || c == schema)? {
            found.extend(ints(&b, 0)?.iter().copied().zip(ints(&b, 1)?.iter().map(|s| *s as u32)));
            found.sort_unstable();
            found.dedup();
        }
        Ok(self.schemas.get_or_init(|| found))
    }

    /// Batches of whole rows, for the fixed-count reader.
    pub fn batches(
        &self,
        o: &Opened,
        ranges: Vec<Range<u64>>,
        keep: impl Fn(usize) -> bool,
    ) -> Result<Vec<RecordBatch>> {
        read_rows(&*self.io, &self.path, &o.meta, o.size, &ranges, keep)
    }
}

impl Opened {
    pub fn has_source_steps(&self) -> bool {
        self.meta.schema().fields().len() > SOURCE
    }

    /// True when the segment opened from its on-disk `.trkp` sidecar rather than rebuilding.
    pub fn uses_sidecar_file(&self) -> bool {
        matches!(self.body, Body::File(_))
    }

    /// Pages of an `i64` column that hold any of `rows`, with their value bounds.
    fn pages(&self, rows: Range<u64>, column: usize) -> Vec<(Range<u64>, Option<(i64, i64)>)> {
        let meta = self.meta.metadata();
        let mut out = vec![];
        let mut start = 0;
        for (g, group) in meta.row_groups().iter().enumerate() {
            let end = start + group.num_rows() as u64;
            if end > rows.start && start < rows.end {
                let index = meta.page_index_for_row_group(g);
                let Some(offsets) = index.offset_index(column) else {
                    out.push((start.max(rows.start)..end.min(rows.end), None));
                    start = end;
                    continue;
                };
                let locations = offsets.page_locations();
                let first = |i: usize| locations.get(i).map_or(end, |l| start + l.first_row_index as u64);
                let from =
                    locations.partition_point(|l| start + l.first_row_index as u64 <= rows.start).saturating_sub(1);
                for i in (from..locations.len()).take_while(|i| first(*i) < rows.end) {
                    let bounds = match index.column_index(column) {
                        Some(ColumnIndexMetaData::INT64(c)) if !c.is_null_page(i) && c.null_count(i) == Some(0) => {
                            c.min_value(i).copied().zip(c.max_value(i).copied())
                        }
                        _ => None,
                    };
                    out.push((first(i)..first(i + 1), bounds));
                }
            }
            start = end;
        }
        out
    }
}

pub(crate) fn load_meta(io: &dyn SegmentIo, path: &str, hint: u64) -> Result<(u64, ArrowReaderMetadata)> {
    let size = io.size(path)?;
    if hint > 0 && size != hint {
        return Err(Error::Corrupt(format!("{path} is {size} bytes, the manifest says {hint}")));
    }
    // The page index and footer sit at the end. Keep the initial probe within the block cache
    // threshold (`<= 4 MiB`), then widen if a large segment needs more.
    let mut tail = (size / 64).clamp(64 << 10, 4 << 20).min(size);
    loop {
        let from = size - tail;
        let blob = io.get_ranges(path, &[from..size])?.pop().unwrap_or_default();
        let fetched = Fetched { len: size, blocks: Arc::new(vec![(from, blob)]) };
        let options = ArrowReaderOptions::new().with_page_index_policy(PageIndexPolicy::Required);
        match ArrowReaderMetadata::load(&fetched, options) {
            Ok(meta) => return Ok((size, meta)),
            Err(parquet::errors::ParquetError::EOF(_)) if tail < size => tail = (tail * 8).min(size),
            Err(e) => return Err(io_err_corrupt(path, e)),
        }
    }
}

fn io_err_corrupt(path: &str, e: impl std::fmt::Display) -> Error {
    tracing::error!("segment {path}: {e}");
    Error::Corrupt(format!("segment {path} cannot be decoded"))
}

/// Reads sorted, disjoint row ranges. Each row group is fetched and decoded on its own thread.
pub(crate) fn read_rows(
    io: &dyn SegmentIo,
    path: &str,
    meta: &ArrowReaderMetadata,
    size: u64,
    ranges: &[Range<u64>],
    keep: impl Fn(usize) -> bool,
) -> Result<Vec<RecordBatch>> {
    let file = meta.metadata();
    let leaves: Vec<usize> = (0..file.file_metadata().schema_descr().num_columns()).filter(|c| keep(*c)).collect();
    let mask = ProjectionMask::leaves(file.file_metadata().schema_descr(), leaves.iter().copied());
    // (row group, its rows, wanted rows relative to it)
    let mut work: Vec<(usize, usize, Vec<Range<usize>>)> = vec![];
    let (mut start, mut next) = (0, 0);
    for (g, group) in file.row_groups().iter().enumerate() {
        let end = start + group.num_rows() as u64;
        while next < ranges.len() && ranges[next].end <= start {
            next += 1;
        }
        let wanted: Vec<Range<usize>> = ranges[next..]
            .iter()
            .take_while(|r| r.start < end)
            .map(|r| (r.start.max(start) - start) as usize..(r.end.min(end) - start) as usize)
            .collect();
        if !wanted.is_empty() {
            work.push((g, (end - start) as usize, wanted));
        }
        start = end;
    }
    let decode = |(g, rows, wanted): (usize, usize, Vec<Range<usize>>)| -> Result<Vec<RecordBatch>> {
        let group = file.row_group(g);
        let pages = file.page_index_for_row_group(g);
        let mut bytes = vec![];
        for c in &leaves {
            let (at, len) = group.column(*c).byte_range();
            let Some(index) = pages.offset_index(*c) else {
                bytes.push(at..at + len);
                continue;
            };
            let l = index.page_locations();
            // A dictionary, which every page of its column needs, comes before the first of them.
            if let Some(first) = l.first().map(|p| p.offset as u64).filter(|first| *first > at) {
                bytes.push(at..first);
            }
            let mut w = 0;
            for i in 0..l.len() {
                let from = l[i].first_row_index as usize;
                let to = l.get(i + 1).map_or(rows, |n| n.first_row_index as usize);
                while w < wanted.len() && wanted[w].end <= from {
                    w += 1;
                }
                if wanted.get(w).is_some_and(|r| r.start < to) {
                    let at = l[i].offset as u64;
                    bytes.push(at..at + l[i].compressed_page_size as u64);
                }
            }
        }
        let mut blocks: Vec<(u64, Bytes)> = bytes.iter().map(|r| r.start).zip(io.get_ranges(path, &bytes)?).collect();
        blocks.sort_by_key(|b| b.0);
        let n = wanted.iter().map(|r| r.len()).sum();
        let selection = RowSelection::from_consecutive_ranges(wanted.into_iter(), rows);
        let input = Fetched { len: size, blocks: Arc::new(blocks) };
        let reader = ParquetRecordBatchReaderBuilder::new_with_metadata(input, meta.clone())
            .with_projection(mask.clone())
            .with_row_groups(vec![g])
            .with_row_selection(selection)
            .with_batch_size(n)
            .build()
            .map_err(|e| io_err_corrupt(path, e))?;
        let out: Vec<RecordBatch> = reader.collect::<Result<_, _>>().map_err(|e| io_err_corrupt(path, e))?;
        if out.iter().map(RecordBatch::num_rows).sum::<usize>() != n {
            return Err(Error::Corrupt(format!("segment {path} returned too few rows")));
        }
        Ok(out)
    };
    let parts: Vec<Vec<RecordBatch>> = work.into_par_iter().map(decode).collect::<Result<_>>()?;
    Ok(parts.into_iter().flatten().collect())
}

fn ints(b: &RecordBatch, column: usize) -> Result<&[i32]> {
    let c = b.columns().get(column).and_then(|c| c.as_primitive_opt::<Int32Type>());
    c.map(|c| &c.values()[..]).ok_or_else(|| Error::Corrupt("segment has an unexpected schema".into()))
}

/// Appends an `i64` column, spelling nulls as [`NULL`].
pub(super) fn extend_i64(out: &mut Vec<i64>, c: &dyn Array) -> Result<()> {
    let c =
        c.as_primitive_opt::<Int64Type>().ok_or_else(|| Error::Corrupt("segment has an unexpected schema".into()))?;
    if c.null_count() == 0 {
        out.extend_from_slice(c.values());
    } else {
        out.extend(c.iter().map(|v| v.unwrap_or(NULL)));
    }
    Ok(())
}

impl Block {
    fn from_batches(batches: &[RecordBatch]) -> Result<Self> {
        let n = batches.iter().map(RecordBatch::num_rows).sum();
        let mut out = Self { val: Vec::with_capacity(n), ..Self::default() };
        for b in batches {
            for (field, c) in b.schema().fields().iter().zip(b.columns()) {
                match field.name().as_str() {
                    "step" => extend_i64(&mut out.step, c)?,
                    "time_ms" => extend_i64(&mut out.time, c)?,
                    "source_step" => extend_i64(&mut out.src, c)?,
                    "seq" => extend_i64(&mut out.seq, c)?,
                    "revision" => extend_i64(&mut out.rev, c)?,
                    "value" => match c.data_type() {
                        DataType::Float32 => {
                            let c = c.as_primitive::<Float32Type>();
                            out.val.extend(c.iter().map(|v| v.map_or(f64::NAN, f64::from)));
                        }
                        DataType::Float64 => {
                            let c = c.as_primitive::<Float64Type>();
                            out.val.extend(c.iter().map(|v| v.unwrap_or(f64::NAN)));
                        }
                        _ => return Err(Error::Corrupt("segment has an unexpected schema".into())),
                    },
                    _ => {}
                }
            }
        }
        Ok(out)
    }
}
