//! The live tail: rows that are durable in the WAL but not in a segment yet.

use super::{
    counts::{CountRow, CountSource},
    query::Tally,
    rows::Rows,
    write::{SeriesSource, SeriesSpec},
};
use bytes::Bytes;
use rayon::prelude::*;
use rustc_hash::FxHashMap;
use std::{collections::BTreeMap, ops::Range};
use trk_core::{Clock, Counts, FixedCountsBatch, NULL, Result, ScalarColumns, float::fits_f32};

/// Memory one scalar row takes.
const ROW_BYTES: usize = 48;

/// One series. Rows stay in arrival order and are sorted on read only if they need it.
pub struct LiveSeries {
    pub rows: Rows,
    /// `(at, seq)` never went backwards.
    sorted: bool,
    /// Every sample came at a later step than the one before, so none replaced another.
    rising: bool,
    pub first: i64,
    pub last: i64,
    pub nans: i64,
}

impl LiveSeries {
    /// `(at, seq, value)` of the sample at the highest step in `clip`; the highest `seq` if it was
    /// corrected.
    pub fn latest(&self, clip: Range<i64>) -> Option<(i64, i64, f64)> {
        let r = &self.rows;
        let i = if self.sorted {
            r.at.partition_point(|at| *at < clip.end).checked_sub(1).filter(|i| r.at[*i] >= clip.start)?
        } else {
            (0..r.len()).filter(|i| clip.contains(&r.at[*i])).max_by_key(|i| (r.at[*i], r.seq[*i], *i))?
        };
        Some((r.at[i], r.seq[i], r.val[i]))
    }

    /// The part that `clip` and `snapshot` show, unless telling takes a sort.
    pub(super) fn tally(&self, clip: &Range<i64>, snapshot: i64) -> Option<Tally> {
        let r = &self.rows;
        if !self.rising {
            return None;
        }
        // Rows are in arrival order, so the visible ones come first.
        let at = &r.at[..r.rev.partition_point(|rev| *rev <= snapshot)];
        let (from, to) = (at.partition_point(|a| *a < clip.start), at.partition_point(|a| *a < clip.end));
        let (Some(first), Some(last)) = (at[..to].get(from), at[..to].last()) else { return Some(Tally::NONE) };
        let nan =
            if to - from == r.len() { self.nans } else { r.val[from..to].iter().filter(|v| v.is_nan()).count() as i64 };
        Some(Tally { samples: (to - from) as i64, nan, first: *first, last: *last })
    }
}

#[derive(Default)]
pub struct MemTable {
    /// `(attempt, metric) -> clock, writer -> samples`
    pub scalars: FxHashMap<(i32, i32), (Clock, BTreeMap<i32, LiveSeries>)>,
    pub counts: FxHashMap<(i32, i32), BTreeMap<i32, Vec<CountRow>>>,
    pub bytes: usize,
    pub rows: u64,
    /// When the oldest revision arrived. It may have brought no rows. 0 if there is none.
    pub since_ms: i64,
}

impl MemTable {
    pub fn is_empty(&self) -> bool {
        self.rows == 0
    }

    /// A revision arrived that has to be sealed.
    pub fn pending(&mut self, received_ms: i64) {
        if self.since_ms == 0 {
            self.since_ms = received_ms;
        }
    }

    /// Adds one batch; returns the bytes it occupies.
    #[allow(clippy::too_many_arguments)]
    pub fn insert(
        &mut self,
        attempt: i32,
        writer: i32,
        seq: i64,
        rev: i64,
        scalars: &ScalarColumns,
        counts: &FixedCountsBatch,
        clock: impl Fn(i32) -> Clock,
    ) -> usize {
        let before = self.bytes;
        let n = scalars.len();
        let mut i = 0;
        while i < n {
            let metric = scalars.metric[i];
            let end = i + scalars.metric[i..].iter().take_while(|m| **m == metric).count();
            let (clock, writers) =
                self.scalars.entry((attempt, metric)).or_insert_with(|| (clock(metric), BTreeMap::new()));
            let s = writers.entry(writer).or_insert_with(|| LiveSeries {
                rows: Rows::default(),
                sorted: true,
                rising: true,
                first: i64::MAX,
                last: i64::MIN,
                nans: 0,
            });
            let (at, other) = match clock {
                Clock::Step => (&scalars.step, &scalars.time_ms),
                Clock::WallTime => (&scalars.time_ms, &scalars.step),
            };
            for k in i..end {
                (s.first, s.last) = (s.first.min(at[k]), s.last.max(at[k]));
                s.nans += i64::from(scalars.value[k].is_nan());
                let r = &mut s.rows;
                if let (Some(a), Some(q)) = (r.at.last(), r.seq.last()) {
                    s.sorted &= (*a, *q) <= (at[k], seq);
                    s.rising &= *a < at[k];
                }
                if scalars.source_step[k] != NULL || !r.src.is_empty() {
                    r.src.resize(r.at.len(), NULL);
                    r.src.push(scalars.source_step[k]);
                }
                r.at.push(at[k]);
                r.other.push(other[k]);
                r.seq.push(seq);
                r.rev.push(rev);
                r.val.push(scalars.value[k]);
            }
            i = end;
        }
        self.bytes += n * ROW_BYTES;
        self.rows += n as u64;
        for s in &counts.series {
            let width = s.width as usize;
            let (data, size) = match &s.counts {
                Counts::U32(v) => (v.iter().flat_map(|c| c.to_le_bytes()).collect::<Bytes>(), width * 4),
                Counts::U64(v) => (v.iter().flat_map(|c| c.to_le_bytes()).collect::<Bytes>(), width * 8),
            };
            let list = self.counts.entry((attempt, s.metric)).or_default().entry(writer).or_default();
            for (i, step) in s.steps.iter().enumerate() {
                let row = CountRow {
                    at: *step,
                    time_ms: s.times_ms[i],
                    seq,
                    rev,
                    schema_id: s.schema_id,
                    placement_id: s.placement_id,
                    width: s.width,
                    data: data.slice(i * size..(i + 1) * size),
                };
                self.bytes += row.weight();
                list.push(row);
            }
            self.rows += s.steps.len() as u64;
        }
        self.bytes - before
    }

    /// Samples of one series inside `lo..hi` that a reader at `snapshot` may see, sorted.
    pub fn read(s: &LiveSeries, lo: i64, hi: i64, snapshot: i64) -> Rows {
        if lo >= hi {
            return Rows::default();
        }
        let r = &s.rows;
        let range =
            if s.sorted { r.at.partition_point(|a| *a < lo)..r.at.partition_point(|a| *a < hi) } else { 0..r.len() };
        let src = if r.src.is_empty() { vec![] } else { r.src[range.clone()].to_vec() };
        let mut out = Rows {
            at: r.at[range.clone()].to_vec(),
            other: r.other[range.clone()].to_vec(),
            src,
            seq: r.seq[range.clone()].to_vec(),
            rev: r.rev[range.clone()].to_vec(),
            val: r.val[range].to_vec(),
        };
        out.retain(|r, i| r.rev[i] <= snapshot && r.at[i] >= lo && r.at[i] < hi);
        if !s.sorted {
            out.sort();
        }
        out
    }

    /// Smallest and largest step an attempt had logged here by `snapshot`.
    pub fn steps(&self, attempt: i32, snapshot: i64) -> Option<[i64; 2]> {
        let mut out: Option<[i64; 2]> = None;
        let mut widen = |lo: i64, hi: i64| out = Some(out.map_or([lo, hi], |[a, b]| [a.min(lo), b.max(hi)]));
        let scalars = self.scalars.iter().filter(|((a, _), (clock, _))| *a == attempt && *clock == Clock::Step);
        for s in scalars.flat_map(|(_, (_, writers))| writers.values()) {
            // Rows are in arrival order, so the visible ones come first.
            let n = s.rows.rev.partition_point(|rev| *rev <= snapshot);
            if n == s.rows.len() {
                widen(s.first, s.last);
            } else {
                s.rows.at[..n].iter().for_each(|at| widen(*at, *at));
            }
        }
        let counts = self.counts.iter().filter(|((a, _), _)| *a == attempt).flat_map(|(_, writers)| writers.values());
        for r in counts.flat_map(|rows| rows.iter().take_while(|r| r.rev <= snapshot)) {
            widen(r.at, r.at);
        }
        out
    }

    pub fn attempts(&self) -> Vec<i32> {
        let mut ids: Vec<i32> = self.scalars.keys().chain(self.counts.keys()).map(|k| k.0).collect();
        ids.sort_unstable();
        ids.dedup();
        ids
    }

    /// Returns how many bytes that frees.
    pub fn remove_attempt(&mut self, attempt: i32) -> usize {
        let before = self.bytes;
        self.scalars.retain(|k, _| k.0 != attempt);
        self.counts.retain(|k, _| k.0 != attempt);
        let scalars = self.scalars.values().flat_map(|(_, w)| w.values()).map(|s| s.rows.len()).sum::<usize>();
        let counts = || self.counts.values().flat_map(|w| w.values()).flatten();
        self.bytes = scalars * ROW_BYTES + counts().map(CountRow::weight).sum::<usize>();
        self.rows = (scalars + counts().count()) as u64;
        before - self.bytes
    }
}

/// The scalar rows of one attempt, as a segment source.
pub struct LiveScalars<'a> {
    specs: Vec<SeriesSpec>,
    series: Vec<&'a LiveSeries>,
    single: bool,
    source_steps: bool,
}

impl<'a> LiveScalars<'a> {
    pub fn new(table: &'a MemTable, attempt: i32) -> Self {
        let mut all: Vec<(SeriesSpec, &LiveSeries)> = vec![];
        for ((a, metric), (clock, writers)) in &table.scalars {
            if *a == attempt {
                all.extend(writers.iter().map(|(writer, s)| {
                    (SeriesSpec { metric: *metric, writer: *writer, clock: *clock, rows: s.rows.len() }, s)
                }));
            }
        }
        all.sort_by_key(|(s, _)| (s.metric, s.writer));
        let (specs, series): (Vec<_>, Vec<&LiveSeries>) = all.into_iter().unzip();
        let single = series.iter().all(|s| s.rows.val.iter().all(|v| fits_f32(*v)));
        let source_steps = series.iter().any(|s| !s.rows.src.is_empty());
        Self { specs, series, single, source_steps }
    }
    pub fn is_empty(&self) -> bool {
        self.specs.is_empty()
    }
}

impl SeriesSource for LiveScalars<'_> {
    fn specs(&self) -> &[SeriesSpec] {
        &self.specs
    }
    fn load(&self, range: Range<usize>) -> Result<Vec<Rows>> {
        let sorted = |s: &&LiveSeries| {
            let mut rows = s.rows.clone();
            rows.sort();
            rows
        };
        Ok(self.series[range].par_iter().map(sorted).collect())
    }
    fn single(&self) -> bool {
        self.single
    }
    fn has_source_steps(&self) -> bool {
        self.source_steps
    }
}

pub struct LiveCounts<'a> {
    specs: Vec<(i32, i32, usize)>,
    series: Vec<&'a Vec<CountRow>>,
}

impl<'a> LiveCounts<'a> {
    pub fn new(table: &'a MemTable, attempt: i32) -> Self {
        let mut all = vec![];
        for ((a, metric), writers) in &table.counts {
            if *a == attempt {
                let bytes = |rows: &Vec<CountRow>| rows.iter().map(CountRow::weight).sum();
                all.extend(writers.iter().map(|(writer, rows)| ((*metric, *writer, bytes(rows)), rows)));
            }
        }
        all.sort_by_key(|(s, _)| (s.0, s.1));
        let (specs, series) = all.into_iter().unzip();
        Self { specs, series }
    }
    pub fn is_empty(&self) -> bool {
        self.specs.is_empty()
    }
}

impl CountSource for LiveCounts<'_> {
    fn specs(&self) -> &[(i32, i32, usize)] {
        &self.specs
    }
    fn load(&self, range: Range<usize>) -> Result<Vec<Vec<CountRow>>> {
        let sorted = |rows: &&Vec<CountRow>| {
            let mut rows = (*rows).clone();
            rows.sort_by_key(|r| (r.at, r.seq));
            rows
        };
        Ok(self.series[range].iter().map(sorted).collect())
    }
}
