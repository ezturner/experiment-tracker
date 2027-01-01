//! `find`: winning samples that pass a test, first `limit` in `metric, step, writer` order.
//!
//! Tiles only rule stretches out. Every reported hit comes from raw rows that were deduplicated
//! **before** the test, so a corrected value can never resurface. [`Plan::tally`] counts the same
//! hits without a limit.

use super::{
    query::{Loaded, Part, Plan, Sources, Span, Src, WHOLE, WriterParts},
    rows::Cell,
    sidecar::chunk_span,
};
use crate::traits::{Answer, ReadPath, Spot, Tally};
use rayon::prelude::*;
use std::ops::Range;
use trk_core::{
    Clock, Error, Result,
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

/// Thresholds of the buckets that may hold a spike, sorted by bucket.
type Bars = Vec<(i64, f64)>;

/// What a sample must satisfy. Spike thresholds vary by bucket.
enum Need {
    Nan,
    Above(f64),
    Below(f64),
    Spikes {
        /// Steps `over` applies to. Samples elsewhere were abandoned and face `aside`.
        kept: Range<i64>,
        over: Bars,
        aside: Bars,
        nan: bool,
    },
}

impl Need {
    /// Nothing can satisfy it.
    fn never(&self) -> bool {
        matches!(self, Self::Spikes { over, aside, nan: false, .. } if over.is_empty() && aside.is_empty())
    }

    fn hit(&self, at: i64, v: f64) -> bool {
        match self {
            Self::Nan => v.is_nan(),
            Self::Above(t) => v > *t,
            Self::Below(t) => v < *t,
            Self::Spikes { kept, over, aside, nan } => {
                if v.is_nan() {
                    return *nan;
                }
                let bars = if kept.contains(&at) { over } else { aside };
                let bucket = floor_to(at, SPIKE_WIDTH);
                bars.binary_search_by_key(&bucket, |o| o.0).is_ok_and(|i| v > bars[i].1)
            }
        }
    }

    /// Whether a bucket `at..at + width` with this aggregate may contain a hit.
    fn may(&self, at: i64, width: i64, c: &Cell) -> bool {
        match self {
            Self::Nan => c.nan > 0,
            Self::Above(t) => c.max > *t,
            Self::Below(t) => c.min < *t,
            Self::Spikes { over, aside, nan, .. } => {
                let passes = |bars: &Bars| {
                    let from = bars.partition_point(|o| o.0.saturating_add(SPIKE_WIDTH) <= at);
                    bars[from..].iter().take_while(|o| o.0 < at.saturating_add(width)).any(|o| c.max > o.1)
                };
                (*nan && c.nan > 0) || passes(over) || passes(aside)
            }
        }
    }
}

/// Samples of one writer in one attempt, where they may be, and what they must satisfy.
struct Candidate<'a> {
    from: &'a WriterParts,
    ranges: Vec<(i64, i64)>,
    need: &'a Need,
}

impl Plan {
    /// `lineage` is the same query over what the `lineage` view shows. Views that keep abandoned
    /// attempts need it to judge spikes.
    pub fn find(&self, test: Test, limit: usize, lineage: Option<&Plan>) -> Result<Answer> {
        let mut out = Find::default();
        let metrics = self.metrics()?;
        for batch in metrics.chunks(32) {
            let hits: Vec<(i32, Vec<Hit>)> = batch
                .par_iter()
                .map(|m| Ok((*m, self.find_in(*m, test, limit - out.metric.len(), lineage)?)))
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

    /// Counts every spike and NaN. Nothing is kept of them, so there is no limit to reach.
    pub fn tally(&self, spike: Spike) -> Result<Tally> {
        let each: Vec<Tally> = self.metrics()?.par_iter().map(|m| self.tally_in(*m, spike)).collect::<Result<_>>()?;
        let mut out = Tally::default();
        for t in each {
            (out.nans, out.spikes) = (out.nans + t.nans, out.spikes + t.spikes);
            out.nan_attempts.extend(t.nan_attempts);
            out.first_nan = [out.first_nan, t.first_nan].into_iter().flatten().min_by_key(|s| s.step);
            out.top = [out.top, t.top].into_iter().flatten().max_by(|a, b| a.value.total_cmp(&b.value));
        }
        out.nan_attempts.sort_unstable();
        out.nan_attempts.dedup();
        Ok(out)
    }

    fn tally_in(&self, metric: i32, spike: Spike) -> Result<Tally> {
        let src = self.sources(metric)?;
        let mut out = Tally::default();
        // Totals and tiles know how many NaNs there are, so a run full of them costs no more.
        for (_, piece, cells) in self.writer_cells(&src, &[(0, WHOLE)], WHOLE, true)?.0 {
            let nans: i64 = cells.iter().map(|c| c.1.nan).sum();
            if nans > 0 {
                out.nans += nans as u64;
                out.nan_attempts.push(self.pieces[piece].piece.attempt.0);
            }
        }
        let spot = |h: Hit| Spot { metric, step: h.at, writer: h.writer, attempt: h.attempt, value: h.value };
        if out.nans > 0 {
            out.first_nan = self.find_in(metric, Test::Nan, 1, None)?.pop().map(spot);
        }
        self.visit(&src, Test::Spike(spike), None, &mut |hits| {
            out.spikes += hits.len() as u64;
            let found = hits.into_iter().map(spot);
            out.top = out.top.into_iter().chain(found).max_by(|a, b| a.value.total_cmp(&b.value));
            true
        })?;
        Ok(out)
    }

    fn find_in(&self, metric: i32, test: Test, limit: usize, lineage: Option<&Plan>) -> Result<Vec<Hit>> {
        let mut hits = vec![];
        self.visit(&self.sources(metric)?, test, lineage, &mut |found| {
            hits.extend(found);
            hits.len() < limit
        })?;
        hits.truncate(limit);
        Ok(hits)
    }

    /// Hands the hits of one metric to `take`, a stretch of steps at a time, until it has enough.
    fn visit(
        &self,
        src: &Sources,
        test: Test,
        lineage: Option<&Plan>,
        take: &mut impl FnMut(Vec<Hit>) -> bool,
    ) -> Result<()> {
        let Some((lo, hi)) = src.extent else { return Ok(()) };
        // One per piece where attempts are judged apart, else one for all.
        let needs: Vec<Need> = match test {
            Test::Nan => vec![Need::Nan],
            Test::Above { value } => vec![Need::Above(value)],
            Test::Below { value } => vec![Need::Below(value)],
            Test::Spike(s) => self.bars(src, s, false, lineage)?,
            Test::Anomaly(s) => self.bars(src, s, true, lineage)?,
        };
        let need = |w: &WriterParts| &needs[w.piece.min(needs.len() - 1)];
        let (lo, hi) = (lo.max(src.window.start), hi.min(src.window.end));
        // Candidate stretches per writer, narrowed with totals and tiles.
        let candidates: Vec<Candidate<'_>> = src
            .writers
            .par_iter()
            .filter(|w| !need(w).never())
            .map(|from| {
                let (need, mut found) = (need(from), vec![]);
                for (part, alone) in alone(&from.parts) {
                    match &part.src {
                        Src::Seg(seg, ordinal) if alone => {
                            self.narrow(*seg, *ordinal, part.lo.max(lo), part.hi.min(hi), need, &mut found)?;
                        }
                        _ => found.push((part.lo.max(lo), part.hi.min(hi))),
                    }
                }
                Ok(Candidate { from, ranges: disjoint(found), need })
            })
            .collect::<Result<_>>()?;
        self.sweep(&candidates, lo, hi, take).map(drop)
    }

    /// Reads candidates in step order, halving the range until a piece fits the row budget. `false`
    /// once `take` has enough.
    fn sweep(
        &self,
        candidates: &[Candidate<'_>],
        lo: i64,
        hi: i64,
        take: &mut impl FnMut(Vec<Hit>) -> bool,
    ) -> Result<bool> {
        if lo >= hi {
            return Ok(true);
        }
        let spans: Vec<(&Candidate<'_>, Vec<Span>)> = candidates
            .par_iter()
            .map(|c| {
                let ranges = &c.ranges;
                let from = ranges.partition_point(|r| r.1 <= lo);
                let windows: Vec<(i64, i64)> =
                    ranges[from..].iter().take_while(|r| r.0 < hi).map(|r| (r.0.max(lo), r.1.min(hi))).collect();
                let mut out = vec![];
                if !windows.is_empty() {
                    self.spans(c.from, &windows, 0, &mut out);
                }
                (c, out)
            })
            .collect();
        let rows = |s: &Span| match s {
            Span::Rows { parts, lo, hi, .. } => {
                let of = |p: &(Src, Range<u64>)| match &p.0 {
                    Src::Seg(..) => (p.1.end - p.1.start) as i64,
                    Src::Live(r) => (r.at.partition_point(|a| a < hi) - r.at.partition_point(|a| a < lo)) as i64,
                };
                parts.iter().map(of).sum()
            }
            _ => 0,
        };
        let total: i64 = spans.iter().flat_map(|s| &s.1).map(rows).sum();
        if total > BUDGET && hi - lo > 1 {
            let mid = lo + (hi - lo) / 2;
            return Ok(self.sweep(candidates, lo, mid, take)? && self.sweep(candidates, mid, hi, take)?);
        }
        let loaded: Loaded = self.load(spans.iter().flat_map(|s| &s.1), false)?;
        let mut found: Vec<Hit> = spans
            .par_iter()
            .map(|(c, spans)| {
                let (writer, attempt) = (c.from.writer, self.pieces[c.from.piece].piece.attempt.0);
                let mut out = vec![];
                for s in spans {
                    let r = self.rows(s, &loaded)?;
                    out.extend((0..r.len()).filter(|i| c.need.hit(r.at[*i], r.val[*i])).map(|i| Hit {
                        at: r.at[i],
                        writer,
                        attempt,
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
        Ok(take(found))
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

    /// Spike thresholds, one [`Need`] per piece if there is a `lineage` to compare with.
    ///
    /// What `lineage` shows keeps the thresholds it has there: an attempt that diverged after a
    /// rewind says nothing about what was normal, and must not hide a spike next to it. The steps
    /// that were abandoned are compared with the rest of their own attempt.
    fn bars(&self, src: &Sources, s: Spike, nan: bool, lineage: Option<&Plan>) -> Result<Vec<Need>> {
        let Some(lineage) = lineage else {
            return Ok(vec![Need::Spikes { kept: 0..WHOLE, over: self.spikes(src, s)?, aside: vec![], nan }]);
        };
        let over = lineage.spikes(&lineage.sources(src.metric)?, s)?;
        let need = |piece: usize| {
            let p = &self.pieces[piece].piece;
            let kept = lineage.pieces.iter().find(|k| k.piece.attempt == p.attempt);
            let kept = kept.and_then(|k| k.piece.step_range.clone()).unwrap_or(0..0);
            let writers: Vec<WriterParts> = src.writers.iter().filter(|w| w.piece == piece).cloned().collect();
            let ends = || writers.iter().flat_map(|w| &w.parts);
            let (from, to) = (ends().map(|p| p.lo).min().unwrap_or(0), ends().map(|p| p.hi).max().unwrap_or(0));
            let aside = if kept.start <= from && to <= kept.end {
                vec![]
            } else {
                let own = Sources { writers, extent: Some((from, to)), window: 0..WHOLE, ..*src };
                self.spikes(&own, s)?
            };
            Ok(Need::Spikes { kept, over: over.clone(), aside, nan })
        };
        (0..self.pieces.len()).into_par_iter().map(need).collect()
    }

    /// Thresholds of the buckets whose maximum breaks out of its neighbourhood.
    fn spikes(&self, src: &Sources, s: Spike) -> Result<Bars> {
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
            writers: src.writers.clone(),
            extent: src.extent,
            window: 0..WHOLE,
        };
        let (t, _) = self.band(&whole, SPIKE_WIDTH, false)?;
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
