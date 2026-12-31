//! `find`: winning samples that pass a test, first `limit` in `metric, step, writer` order.
//!
//! Tiles only rule stretches out. Every reported hit comes from raw rows that were deduplicated
//! **before** the test, so a corrected value can never resurface.

use super::{
    query::{Loaded, Part, Plan, Sources, Span, Src, WriterParts},
    rows::Cell,
    sidecar::chunk_span,
};
use crate::traits::{Answer, ReadPath};
use rayon::prelude::*;
use trk_core::{
    Clock, Error, Result, ViewMode,
    api::{Spike, Test},
    bucket::floor_to,
    schema::Find,
};

/// Rows examined at a time. Long scans walk forward in steps and stop at the limit.
const BUDGET: i64 = 4 << 20;
/// Bucket width of the spike baseline.
const SPIKE_WIDTH: i64 = 256;

struct Hit {
    at: i64,
    writer: i32,
    attempt: i32,
    value: f64,
}

/// What a sample must satisfy. Spike thresholds vary by bucket and are sorted by it.
enum Need {
    Nan,
    Above(f64),
    Below(f64),
    Spikes { over: Vec<(i64, f64)>, nan: bool },
}

impl Need {
    fn hit(&self, at: i64, v: f64) -> bool {
        match self {
            Self::Nan => v.is_nan(),
            Self::Above(t) => v > *t,
            Self::Below(t) => v < *t,
            Self::Spikes { over, nan } => {
                if v.is_nan() {
                    return *nan;
                }
                let bucket = floor_to(at, SPIKE_WIDTH);
                over.binary_search_by_key(&bucket, |o| o.0).is_ok_and(|i| v > over[i].1)
            }
        }
    }

    /// Whether a bucket `at..at + width` with this aggregate may contain a hit.
    fn may(&self, at: i64, width: i64, c: &Cell) -> bool {
        match self {
            Self::Nan => c.nan > 0,
            Self::Above(t) => c.max > *t,
            Self::Below(t) => c.min < *t,
            Self::Spikes { over, nan } => {
                let from = over.partition_point(|o| o.0.saturating_add(SPIKE_WIDTH) <= at);
                (*nan && c.nan > 0)
                    || over[from..].iter().take_while(|o| o.0 < at.saturating_add(width)).any(|o| c.max > o.1)
            }
        }
    }
}

impl Plan {
    pub fn find(&self, test: Test, limit: usize) -> Result<Answer> {
        let mut out = Find::default();
        let metrics = self.metrics()?;
        for batch in metrics.chunks(32) {
            let hits: Vec<(i32, Vec<Hit>)> = batch
                .par_iter()
                .map(|m| Ok((*m, self.find_in(&self.sources(*m)?, test, limit - out.metric.len())?)))
                .collect::<Result<_>>()?;
            for (metric, hits) in hits {
                for h in hits.into_iter().take(limit - out.metric.len()) {
                    out.metric.push(metric);
                    out.step.push(h.at);
                    out.writer.push(h.writer);
                    out.attempt.push(h.attempt);
                    out.value.push(h.value);
                }
            }
            if out.metric.len() >= limit {
                break;
            }
        }
        let path = self.origin(&metrics, ReadPath::ByteRangeExact);
        Ok(Answer { batch: out.into_batch()?, path, width: 1, metadata: vec![] })
    }

    fn find_in(&self, src: &Sources, test: Test, limit: usize) -> Result<Vec<Hit>> {
        let Some((lo, hi)) = src.extent else { return Ok(vec![]) };
        let need = match test {
            Test::Nan => Need::Nan,
            Test::Above { value } => Need::Above(value),
            Test::Below { value } => Need::Below(value),
            Test::Spike(s) => Need::Spikes { over: self.spikes(src, s)?, nan: false },
            Test::Anomaly(s) => Need::Spikes { over: self.spikes(src, s)?, nan: true },
        };
        if matches!(&need, Need::Spikes { over, nan: false } if over.is_empty()) {
            return Ok(vec![]);
        }
        let (lo, hi) = (lo.max(src.window.start), hi.min(src.window.end));
        // Candidate stretches per writer, narrowed with totals and tiles.
        let candidates: Vec<(&WriterParts, Vec<(i64, i64)>)> = src
            .writers
            .par_iter()
            .map(|w| {
                let mut found = vec![];
                for (part, alone) in alone(&w.parts) {
                    match &part.src {
                        Src::Seg(seg, ordinal) if alone => {
                            self.narrow(*seg, *ordinal, part.lo.max(lo), part.hi.min(hi), &need, &mut found)?;
                        }
                        _ => found.push((part.lo.max(lo), part.hi.min(hi))),
                    }
                }
                Ok((w, disjoint(found)))
            })
            .collect::<Result<_>>()?;
        let mut hits = vec![];
        self.sweep(&candidates, lo, hi, &need, limit, &mut hits)?;
        hits.truncate(limit);
        Ok(hits)
    }

    /// Reads candidates in step order, halving the range until a piece fits the row budget.
    fn sweep(
        &self,
        candidates: &[(&WriterParts, Vec<(i64, i64)>)],
        lo: i64,
        hi: i64,
        need: &Need,
        limit: usize,
        hits: &mut Vec<Hit>,
    ) -> Result<()> {
        if lo >= hi || hits.len() >= limit {
            return Ok(());
        }
        let spans: Vec<(i32, i32, Vec<Span>)> = candidates
            .par_iter()
            .map(|(w, ranges)| {
                let from = ranges.partition_point(|r| r.1 <= lo);
                let windows: Vec<(i64, i64)> =
                    ranges[from..].iter().take_while(|r| r.0 < hi).map(|r| (r.0.max(lo), r.1.min(hi))).collect();
                let mut out = vec![];
                if !windows.is_empty() {
                    self.spans(w, &windows, 0, &mut out);
                }
                (w.writer, self.pieces[w.piece].piece.attempt.0, out)
            })
            .collect();
        let rows = |s: &Span| match s {
            Span::Rows { parts, lo, hi, .. } => {
                let of = |p: &(Src, std::ops::Range<u64>)| match &p.0 {
                    Src::Seg(..) => (p.1.end - p.1.start) as i64,
                    Src::Live(r) => (r.at.partition_point(|a| a < hi) - r.at.partition_point(|a| a < lo)) as i64,
                };
                parts.iter().map(of).sum()
            }
            _ => 0,
        };
        let total: i64 = spans.iter().flat_map(|s| &s.2).map(rows).sum();
        if total > BUDGET && hi - lo > 1 {
            let mid = lo + (hi - lo) / 2;
            self.sweep(candidates, lo, mid, need, limit, hits)?;
            return self.sweep(candidates, mid, hi, need, limit, hits);
        }
        let loaded: Loaded = self.load(spans.iter().flat_map(|s| &s.2), false)?;
        let mut found: Vec<Hit> = spans
            .par_iter()
            .map(|(writer, attempt, spans)| {
                let mut out = vec![];
                for s in spans {
                    let r = self.rows(s, &loaded)?;
                    out.extend((0..r.len()).filter(|i| need.hit(r.at[*i], r.val[*i])).map(|i| Hit {
                        at: r.at[i],
                        writer: *writer,
                        attempt: *attempt,
                        value: r.val[i],
                    }));
                }
                Ok(out)
            })
            .collect::<Result<Vec<_>>>()?
            .into_iter()
            .flatten()
            .collect();
        found.sort_unstable_by_key(|h| (h.at, h.writer, h.attempt));
        hits.extend(found);
        Ok(())
    }

    /// Walks a series' tiles from coarse to fine, keeping only buckets that may hold a hit.
    fn narrow(&self, seg: usize, ordinal: u32, lo: i64, hi: i64, need: &Need, out: &mut Vec<(i64, i64)>) -> Result<()> {
        let s = self.series(seg, ordinal);
        let span = s.last.saturating_sub(s.first).saturating_add(1);
        if lo >= hi || !need.may(s.first, span, &s.total) {
            return Ok(());
        }
        let mut ranges = vec![(lo, hi)];
        let Some(m) = self.scalars[seg].open.index.metric(s.metric) else { return Ok(()) };
        let mut levels: Vec<usize> = (0..m.levels.len()).filter(|i| !m.levels[*i].band).collect();
        levels.sort_unstable_by_key(|i| std::cmp::Reverse(m.levels[*i].width));
        for level in levels {
            let width = m.levels[level].width;
            let per_chunk = chunk_span(width, false);
            let mut nos: Vec<i64> =
                ranges.iter().flat_map(|(a, b)| a.div_euclid(per_chunk)..=(b - 1).div_euclid(per_chunk)).collect();
            nos.dedup();
            let mut kept: Vec<(i64, i64)> = vec![];
            for ((_, _, _, no), tiles) in self.chunks(seg, s.metric, level, &nos)? {
                let cells = tiles.cells_of(ordinal);
                let start = no * per_chunk;
                let from = ranges.partition_point(|r| r.1 <= start);
                for (a, b) in ranges[from..].iter().take_while(|r| r.0 < start + per_chunk) {
                    let i = cells.partition_point(|c| c.0 + width <= *a);
                    for (bucket, c) in cells[i..].iter().take_while(|c| c.0 < *b) {
                        if need.may(*bucket, width, c) {
                            let (x, y) = ((*bucket).max(*a), (bucket + width).min(*b));
                            match kept.last_mut() {
                                Some(l) if l.1 >= x => l.1 = l.1.max(y),
                                _ => kept.push((x, y)),
                            }
                        }
                    }
                }
            }
            ranges = kept;
            if ranges.is_empty() {
                return Ok(());
            }
        }
        out.extend(ranges);
        Ok(())
    }

    /// Thresholds of the buckets whose maximum breaks out of its neighbourhood.
    fn spikes(&self, src: &Sources, s: Spike) -> Result<Vec<(i64, f64)>> {
        if !(s.ratio.is_finite() && s.spread.is_finite()) {
            return Err(Error::invalid("spike ratio and spread must be finite"));
        }
        if src.clock != Clock::Step {
            return Ok(vec![]);
        }
        // The baseline looks at whole neighbourhoods, even when only a window changed.
        let whole = Sources {
            metric: src.metric,
            clock: src.clock,
            writers: src
                .writers
                .iter()
                .map(|w| WriterParts { writer: w.writer, piece: w.piece, parts: w.parts.clone() })
                .collect(),
            extent: src.extent,
            window: 0..super::query::WHOLE,
        };
        let split = self.scope.view == ViewMode::AllAttempts;
        let (t, _) = self.band(&whole, SPIKE_WIDTH, split)?;
        // Buckets that hold a number at all.
        let b: Vec<(i64, &Cell, f64)> = t
            .cells
            .iter()
            .zip(&t.band)
            .filter(|((_, c), _)| c.count > c.nan)
            .map(|((bucket, c), (median, _))| (*bucket, c, *median))
            .collect();
        let mut out = vec![];
        for i in 1..b.len() {
            let sides = [b.get(i - 1), b.get(i + 1)];
            let near = || sides.iter().flatten();
            let baseline = near().map(|n| n.2).filter(|m| !m.is_nan()).fold(f64::NAN, f64::max);
            let range = near().map(|n| n.1.max - n.1.min).fold(0.0, f64::max);
            let threshold = (s.ratio * baseline.abs()).max(baseline + s.spread * range);
            if b[i].1.max > threshold {
                out.push((b[i].0, threshold));
            }
        }
        Ok(out)
    }
}

/// Sorted, non-overlapping stretches with the same coverage, so that no row is examined twice.
fn disjoint(mut ranges: Vec<(i64, i64)>) -> Vec<(i64, i64)> {
    ranges.retain(|r| r.0 < r.1);
    ranges.sort_unstable();
    ranges.dedup_by(|b, a| {
        let joined = b.0 <= a.1;
        if joined {
            a.1 = a.1.max(b.1);
        }
        joined
    });
    ranges
}

/// Pairs each part with whether no other part overlaps it.
fn alone(parts: &[Part]) -> impl Iterator<Item = (&Part, bool)> {
    parts.iter().enumerate().map(|(i, p)| {
        let overlaps = parts.iter().enumerate().any(|(j, o)| j != i && o.lo < p.hi && o.hi > p.lo);
        (p, !overlaps)
    })
}
