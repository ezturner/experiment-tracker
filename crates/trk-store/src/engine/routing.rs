//! Exact MoE routing totals from cumulative sums plus the raw vectors at either end.

use super::{
    counts::{self, CountRow, keep_winners},
    query::Plan,
    sidecar::{Blocks, Series},
};
use crate::traits::{Answer, Layer, ReadPath};
use rayon::prelude::*;
use rustc_hash::FxHashMap;
use std::ops::Range;
use trk_core::{
    Clock, Error, MetricKind, Result, SchemaOrPlacementSpec, ViewMode, bucket::floor_to, schema::RoutingSum,
};

/// Totals by `(piece, placement)`, still in physical order.
type Sums = FxHashMap<(usize, u32), Vec<u64>>;

/// `(first step in the window, piece, placement)` of every stretch with one placement.
type Spans = Vec<(i64, usize, u32)>;

/// One source of one writer, clipped.
struct Source {
    lo: i64,
    hi: i64,
    from: From,
}
enum From {
    Seg(usize, u32),
    Live(Vec<CountRow>),
}

/// The steps one writer contributed.
#[derive(Clone, PartialEq)]
enum Steps {
    Regular { first: i64, stride: i64, n: i64 },
    List(Vec<i64>),
}

fn add(sums: &mut Sums, key: (usize, u32), values: &[u64], sign: bool) {
    let sum = sums.entry(key).or_default();
    if sum.len() < values.len() {
        sum.resize(values.len(), 0);
    }
    for (s, v) in sum.iter_mut().zip(values) {
        // Prefix differences wrap back into range once both ends are in.
        *s = if sign { s.wrapping_add(*v) } else { s.wrapping_sub(*v) };
    }
}

impl Plan {
    pub fn routing_sum(&self, layers: &[Layer]) -> Result<Answer> {
        for m in self.scope.metrics.iter().flatten() {
            let def = &self.dict.by_id[m];
            if def.spec.kind != MetricKind::FixedCounts {
                return Err(Error::Invalid(format!("metric '{}' does not hold counts", def.spec.name)));
            }
        }
        let mut layers = layers.to_vec();
        layers.sort_unstable_by_key(|l| (l.layer, l.metric));
        let done: Vec<(Sums, Spans, i64)> =
            layers.par_iter().map(|l| self.layer_sum(l.metric.0)).collect::<Result<_>>()?;
        let mut out = RoutingSum::default();
        let mut missing = vec![];
        let mut epochs: Vec<(i64, u32)> = vec![];
        let mut spans: Vec<(i64, i64, u32)> = vec![];
        for (l, (sums, placed, steps)) in layers.iter().zip(done) {
            if steps == 0 {
                missing.push(l.layer);
                continue;
            }
            spans.extend(placed.into_iter().map(|(at, piece, id)| (at, self.pieces[piece].graph.run.0, id)));
            let mut total: Vec<u64> = vec![];
            for ((piece, placement), physical) in sums {
                let graph = &self.pieces[piece].graph;
                epochs.push((graph.run.0, placement));
                total.resize(total.len().max(physical.len()), 0);
                if placement == 0 {
                    total.iter_mut().zip(&physical).for_each(|(t, v)| *t = t.wrapping_add(*v));
                    continue;
                }
                let Some(SchemaOrPlacementSpec::Placement { logical }) = graph.schemas.get(&placement).map(|s| &**s)
                else {
                    return Err(Error::Corrupt(format!("placement {placement} is missing from the catalog")));
                };
                if logical.len() != physical.len() {
                    return Err(Error::Corrupt(format!("placement {placement} has the wrong size")));
                }
                for (slot, v) in logical.iter().zip(&physical) {
                    let t = &mut total[*slot as usize];
                    *t = t.wrapping_add(*v);
                }
            }
            for (expert, count) in total.into_iter().enumerate() {
                out.layer.push(l.layer);
                out.expert.push(expert as i32);
                out.count.push(count);
                out.observed_steps.push(steps);
            }
        }
        epochs.sort_unstable();
        epochs.dedup();
        spans.sort_unstable();
        spans.dedup_by_key(|s| (s.1, s.2));
        let text = |v: serde_json::Value| v.to_string();
        let metadata = vec![
            ("missing_layers".to_owned(), text(serde_json::json!(missing))),
            ("placement_epochs".to_owned(), text(serde_json::json!(epochs))),
            // `[first step, run, placement]` in step order: where the epoch boundaries lie.
            ("placement_spans".to_owned(), text(serde_json::json!(spans))),
        ];
        let metrics: Vec<i32> = layers.iter().map(|l| l.metric.0).collect();
        let path = self.origin(&metrics, ReadPath::PyramidWriter);
        Ok(Answer { batch: out.into_batch()?, path, width: 1, metadata })
    }

    /// Streams raw deduplicated `FixedCounts` series across all `FixedCounts` metrics in `scope`
    /// (preserving `schema_id`, `placement_id`, `width`, `steps`, `times_ms`, and physical counts).
    pub fn scan_fixed_counts(&self) -> Result<Vec<(trk_core::WriterId, trk_core::FixedCountsSeries)>> {
        let mut fc_metrics: Vec<i32> = match &self.scope.metrics {
            Some(ms) => ms
                .iter()
                .filter(|m| self.dict.by_id.get(m).is_some_and(|d| d.spec.kind == MetricKind::FixedCounts))
                .map(|m| m.0)
                .collect(),
            None => {
                self.dict.by_id.values().filter(|d| d.spec.kind == MetricKind::FixedCounts).map(|d| d.id.0).collect()
            }
        };
        fc_metrics.sort_unstable();
        fc_metrics.dedup();

        let mut out = vec![];
        for metric in fc_metrics {
            let mut by_writer: FxHashMap<(usize, i32), Vec<CountRow>> = FxHashMap::default();
            for s in &self.counts {
                let clip = self.clip(s.piece, Clock::Step);
                let Some(m) = s.open.index.metric(metric) else { continue };
                let snap = self.pieces[s.piece].piece.snapshot;
                for (k, x) in s.open.index.series_of(m).iter().enumerate() {
                    let writer = self.pieces[s.piece].writers.get(x.writer);
                    let (lo, hi) = (x.first.max(clip.start), (x.last + 1).min(clip.end));
                    if lo < hi && self.keeps(writer) {
                        let ordinal = m.series.start + k as u32;
                        let mut rows = self.count_rows(
                            self.counts.iter().position(|c| std::ptr::eq(c, s)).unwrap(),
                            ordinal,
                            &[(lo, hi)],
                        )?;
                        let since = self.scope.since_snapshot;
                        rows.retain(|r| r.rev <= snap && since.is_none_or(|s| r.rev > s));
                        by_writer.entry((s.piece, writer)).or_default().extend(rows);
                    }
                }
            }
            for (i, p) in self.pieces.iter().enumerate() {
                let clip = self.clip(i, Clock::Step);
                for t in &p.view.tables {
                    let t = t.read();
                    let Some(writers) = t.counts.get(&(p.piece.attempt.0, metric)) else { continue };
                    for (raw, rows) in writers {
                        let writer = p.writers.get(*raw);
                        if !self.keeps(writer) {
                            continue;
                        }
                        let since = self.scope.since_snapshot;
                        let kept = rows
                            .iter()
                            .filter(|r| {
                                r.rev <= p.piece.snapshot && since.is_none_or(|s| r.rev > s) && clip.contains(&r.at)
                            })
                            .cloned();
                        by_writer.entry((i, writer)).or_default().extend(kept);
                    }
                }
            }
            for ((_piece, writer), mut rows) in by_writer {
                if rows.is_empty() {
                    continue;
                }
                rows.sort_by_key(|r| (r.at, r.seq));
                keep_winners(&mut rows);
                // Group consecutive rows sharing (schema_id, placement_id, width) into FixedCountsSeries.
                let mut grouped: std::collections::BTreeMap<(u32, u32, u32), Vec<CountRow>> =
                    std::collections::BTreeMap::new();
                for r in rows {
                    grouped.entry((r.schema_id, r.placement_id, r.width)).or_default().push(r);
                }
                for ((schema_id, placement_id, width), group) in grouped {
                    let mut steps = Vec::with_capacity(group.len());
                    let mut times_ms = Vec::with_capacity(group.len());
                    let mut flat: Vec<u64> = Vec::with_capacity(group.len() * width as usize);
                    for r in group {
                        let n = r.width as usize;
                        let mut vals = vec![0u64; n];
                        r.add_to(&mut vals)?;
                        steps.push(r.at);
                        times_ms.push(r.time_ms);
                        flat.extend_from_slice(&vals);
                    }
                    out.push((
                        trk_core::WriterId(writer),
                        trk_core::FixedCountsSeries {
                            metric,
                            schema_id,
                            placement_id,
                            width,
                            steps,
                            times_ms,
                            counts: trk_core::Counts::U64(flat),
                        },
                    ));
                }
            }
        }
        Ok(out)
    }

    fn layer_sum(&self, metric: i32) -> Result<(Sums, Spans, i64)> {
        let mut by_writer: FxHashMap<(usize, i32), Vec<Source>> = FxHashMap::default();
        for (i, s) in self.counts.iter().enumerate() {
            let clip = self.clip(s.piece, Clock::Step);
            let Some(m) = s.open.index.metric(metric) else { continue };
            for (k, x) in s.open.index.series_of(m).iter().enumerate() {
                let writer = self.pieces[s.piece].writers.get(x.writer);
                let (lo, hi) = (x.first.max(clip.start), (x.last + 1).min(clip.end));
                if lo < hi && self.keeps(writer) {
                    let from = From::Seg(i, m.series.start + k as u32);
                    by_writer.entry((s.piece, writer)).or_default().push(Source { lo, hi, from });
                }
            }
        }
        for (i, p) in self.pieces.iter().enumerate() {
            let clip = self.clip(i, Clock::Step);
            for t in &p.view.tables {
                let t = t.read();
                let Some(writers) = t.counts.get(&(p.piece.attempt.0, metric)) else { continue };
                for (raw, rows) in writers {
                    let writer = p.writers.get(*raw);
                    let mut rows: Vec<CountRow> = rows
                        .iter()
                        .filter(|r| r.rev <= p.piece.snapshot && clip.contains(&r.at) && self.keeps(writer))
                        .cloned()
                        .collect();
                    rows.sort_by_key(|r| (r.at, r.seq));
                    if let (Some(a), Some(b)) = (rows.first(), rows.last()) {
                        let (lo, hi) = (a.at, b.at + 1);
                        by_writer.entry((i, writer)).or_default().push(Source { lo, hi, from: From::Live(rows) });
                    }
                }
            }
        }
        let mut sums = Sums::default();
        let mut spans = Spans::default();
        // A writer's steps, keyed so that a rank split over two pieces is one contributor each time.
        let mut steps: Vec<Vec<Steps>> = vec![];
        // Attempts shown side by side may repeat a step; the pieces of a stitched history never do.
        let several = match self.scope.view {
            ViewMode::AllAttempts => by_writer.len() > 1,
            _ => by_writer.keys().map(|k| k.1).collect::<rustc_hash::FxHashSet<_>>().len() > 1,
        };
        for ((piece, _), sources) in &by_writer {
            let mut own = vec![];
            let mut cuts: Vec<i64> = sources.iter().flat_map(|s| [s.lo, s.hi]).collect();
            cuts.sort_unstable();
            cuts.dedup();
            for c in cuts.windows(2) {
                let covering: Vec<&Source> = sources.iter().filter(|s| s.lo < c[1] && s.hi > c[0]).collect();
                if !covering.is_empty() {
                    self.region_sum(*piece, &covering, c[0], c[1], several, &mut sums, &mut spans, &mut own)?;
                }
            }
            steps.push(own);
        }
        Ok((sums, spans, observed(steps, several)))
    }

    /// Adds every winning vector with a step in `lo..hi`.
    #[allow(clippy::too_many_arguments)]
    fn region_sum(
        &self,
        piece: usize,
        sources: &[&Source],
        lo: i64,
        hi: i64,
        several: bool,
        sums: &mut Sums,
        spans: &mut Spans,
        steps: &mut Vec<Steps>,
    ) -> Result<()> {
        let snapshot = self.pieces[piece].piece.snapshot;
        if let [Source { from: From::Seg(seg, ordinal), .. }] = sources {
            let x = &self.counts[*seg].open.index.series[*ordinal as usize];
            if x.rev_max <= snapshot {
                return self.prefix_sum(piece, *seg, *ordinal, x, lo, hi, several, sums, spans, steps);
            }
        }
        let mut rows = vec![];
        for s in sources {
            match &s.from {
                From::Live(r) => rows.extend(r.iter().filter(|r| (lo..hi).contains(&r.at)).cloned()),
                From::Seg(seg, ordinal) => rows.extend(self.count_rows(*seg, *ordinal, &[(lo, hi)])?),
            }
        }
        rows.retain(|r| r.rev <= snapshot);
        keep_winners(&mut rows);
        self.add_rows(piece, &rows, sums, spans)?;
        steps.push(Steps::List(rows.iter().map(|r| r.at).collect()));
        Ok(())
    }

    fn add_rows(&self, piece: usize, rows: &[CountRow], sums: &mut Sums, spans: &mut Spans) -> Result<()> {
        let mut last = None;
        for r in rows {
            if last.replace(r.placement_id) != Some(r.placement_id) {
                spans.push((r.at, piece, r.placement_id));
            }
            let sum = sums.entry((piece, r.placement_id)).or_default();
            if sum.len() < r.width as usize {
                sum.resize(r.width as usize, 0);
            }
            r.add_to(sum)?;
        }
        Ok(())
    }

    fn count_rows(&self, seg: usize, ordinal: u32, ranges: &[(i64, i64)]) -> Result<Vec<CountRow>> {
        let s = &self.counts[seg];
        let x = &s.open.index.series[ordinal as usize];
        let rows: Vec<Range<u64>> = ranges.iter().map(|(a, b)| s.seg.locate(&s.open, x, Clock::Step, *a, *b)).collect();
        let mut out = vec![];
        for ((a, b), rows) in ranges.iter().zip(counts::read(&s.seg, &s.open, &rows)?) {
            out.extend(rows.into_iter().filter(|r| r.at >= *a && r.at < *b));
        }
        Ok(out)
    }

    #[allow(clippy::too_many_arguments)]
    fn prefix_sum(
        &self,
        piece: usize,
        seg: usize,
        ordinal: u32,
        x: &Series,
        lo: i64,
        hi: i64,
        several: bool,
        sums: &mut Sums,
        spans: &mut Spans,
        steps: &mut Vec<Steps>,
    ) -> Result<()> {
        let s = &self.counts[seg];
        let stretches: Vec<&Blocks> = s.open.index.blocks.iter().filter(|b| b.series == ordinal).collect();
        let mut raw: Vec<(i64, i64)> = vec![];
        // (stretch, entry, add or subtract)
        let mut wanted: Vec<(&Blocks, u32, bool)> = vec![];
        for b in stretches {
            let (from, to) = (lo.max(b.first), hi.min(b.last + 1));
            if from >= to {
                continue;
            }
            spans.push((from, piece, b.placement_id));
            // Block-aligned interior. The stretch's own ends need no alignment.
            let a = if from <= b.first { b.first } else { floor_to(from + b.block - 1, b.block) };
            let z = if to > b.last { b.last + 1 } else { floor_to(to, b.block) };
            if a >= z {
                raw.push((from, to));
                continue;
            }
            raw.extend([(from, a), (z, to)].into_iter().filter(|r| r.0 < r.1));
            let entry = |at: i64| ((at - b.from) / b.block) as u32;
            wanted.push((b, if z > b.last { b.boundaries } else { entry(z) }, true));
            if a > b.first && a >= b.from {
                wanted.push((b, entry(a), false));
            }
        }
        let places: Vec<(&Blocks, u32)> = wanted.iter().map(|w| (w.0, w.1)).collect();
        let mut n = 0i64;
        for ((b, _, plus), (sum, samples)) in wanted.iter().zip(counts::read_sums(&s.seg, &s.open, &places)?) {
            add(sums, (piece, b.placement_id), &sum, *plus);
            n += if *plus { samples as i64 } else { -(samples as i64) };
        }
        let mut rows = if raw.is_empty() { vec![] } else { self.count_rows(seg, ordinal, &raw)? };
        keep_winners(&mut rows);
        self.add_rows(piece, &rows, sums, spans)?;
        n += rows.len() as i64;
        steps.push(if x.stride > 0 {
            let at = |v: i64| (v - x.first + x.stride - 1).div_euclid(x.stride).max(0);
            Steps::Regular { first: x.first + at(lo) * x.stride, stride: x.stride, n }
        } else if several {
            let mut at: Vec<i64> = self.count_rows(seg, ordinal, &[(lo, hi)])?.iter().map(|r| r.at).collect();
            at.dedup();
            Steps::List(at)
        } else {
            // One writer: only the number of samples matters.
            Steps::Regular { first: lo, stride: 0, n }
        });
        Ok(())
    }
}

/// Distinct steps across writers. Regions of one writer never share a step.
fn observed(steps: Vec<Vec<Steps>>, several: bool) -> i64 {
    let count = |s: &Steps| match s {
        Steps::Regular { n, .. } => *n,
        Steps::List(v) => v.len() as i64,
    };
    if !several {
        return steps.iter().flatten().map(count).sum();
    }
    if steps.windows(2).all(|w| w[0] == w[1]) {
        return steps.first().map_or(0, |s| s.iter().map(count).sum());
    }
    let mut all: Vec<i64> = vec![];
    for s in steps.iter().flatten() {
        match s {
            Steps::Regular { first, stride, n } => all.extend((0..*n).map(|i| first + i * stride)),
            Steps::List(v) => all.extend(v),
        }
    }
    all.sort_unstable();
    all.dedup();
    all.len() as i64
}
