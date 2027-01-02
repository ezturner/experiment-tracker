//! Merges sealed segments into fewer, larger ones and drops replaced samples.

use super::{
    Engine, Hot,
    counts::{self, CountRow, CountSource},
    io::StagedFile,
    publish,
    rows::Rows,
    segment::{Columns, Opened, Segment},
    segment_path, sync_parts,
    write::{self, SeriesSource, SeriesSpec},
};
use crate::{blocking, traits::*};
use rayon::prelude::*;
use std::{
    collections::BTreeMap,
    ops::Range,
    sync::{
        Arc,
        atomic::Ordering::{Acquire, Relaxed},
    },
};
use trk_core::{Error, GlobalAttemptId, Result, RunId};

/// Several segments of one attempt read as one. Inputs are ordered by age.
struct Merge {
    parts: Vec<(Arc<Segment>, Arc<Opened>)>,
    specs: Vec<SeriesSpec>,
    /// `(part, series ordinal)` behind each output series.
    inputs: Vec<Vec<(usize, u32)>>,
    count_specs: Vec<(i32, i32, usize)>,
}

impl Merge {
    fn new(segments: &[Arc<Segment>]) -> Result<Self> {
        let parts: Vec<(Arc<Segment>, Arc<Opened>)> =
            segments.par_iter().map(|s| Ok((s.clone(), s.open()?))).collect::<Result<_>>()?;
        let mut all: BTreeMap<(i32, i32), (SeriesSpec, Vec<(usize, u32)>)> = BTreeMap::new();
        let mut width = 0;
        for (i, (_, o)) in parts.iter().enumerate() {
            width = o.index.blocks.iter().map(|b| b.width as usize * 8).fold(width, usize::max);
            for m in &o.index.metrics {
                for k in m.series.clone() {
                    let s = &o.index.series[k as usize];
                    let spec = SeriesSpec { metric: s.metric, writer: s.writer, clock: m.clock, rows: 0 };
                    let e = all.entry((s.metric, s.writer)).or_insert((spec, vec![]));
                    e.0.rows += s.rows as usize;
                    e.1.push((i, k));
                }
            }
        }
        let (specs, inputs): (Vec<SeriesSpec>, Vec<_>) = all.into_values().unzip();
        let count_specs = specs.iter().map(|s| (s.metric, s.writer, s.rows * (width + 64))).collect();
        Ok(Self { parts, specs, inputs, count_specs })
    }

    /// Rows each part contributes to a range of output series, as one contiguous span per part.
    fn ranges(&self, range: &Range<usize>) -> Vec<(usize, Range<u64>)> {
        let mut spans: BTreeMap<usize, Range<u64>> = BTreeMap::new();
        for (part, k) in self.inputs[range.clone()].iter().flatten() {
            let r = self.parts[*part].1.index.series[*k as usize].row_range();
            let s = spans.entry(*part).or_insert(r.clone());
            *s = s.start.min(r.start)..s.end.max(r.end);
        }
        spans.into_iter().collect()
    }
}

impl SeriesSource for Merge {
    fn specs(&self) -> &[SeriesSpec] {
        &self.specs
    }
    fn load(&self, range: Range<usize>) -> Result<Vec<Rows>> {
        let blocks: BTreeMap<usize, _> = self
            .ranges(&range)
            .into_par_iter()
            .map(|(i, r)| Ok((i, self.parts[i].0.read(&self.parts[i].1, vec![r], Columns::ALL)?)))
            .collect::<Result<_>>()?;
        range
            .into_par_iter()
            .map(|i| {
                let mut out = Rows::default();
                for (part, k) in &self.inputs[i] {
                    let s = &self.parts[*part].1.index.series[*k as usize];
                    let rows = blocks[part].rows(s, self.specs[i].clock, s.row_range())?;
                    if out.is_empty() { out = rows } else { out.append(&rows) }
                }
                if out.src.iter().all(|s| *s == trk_core::NULL) {
                    out.src.clear();
                }
                out.sort();
                Ok(out)
            })
            .collect()
    }
    fn single(&self) -> bool {
        self.parts.iter().all(|p| p.0.part.single)
    }
    fn has_source_steps(&self) -> bool {
        self.parts.iter().any(|p| p.1.has_source_steps())
    }
}

impl CountSource for Merge {
    fn specs(&self) -> &[(i32, i32, usize)] {
        &self.count_specs
    }
    fn load(&self, range: Range<usize>) -> Result<Vec<Vec<CountRow>>> {
        let mut out: Vec<Vec<CountRow>> = range.clone().map(|_| vec![]).collect();
        for (part, (seg, o)) in self.parts.iter().enumerate() {
            let mut wanted = vec![];
            for i in range.clone() {
                wanted.extend(self.inputs[i].iter().filter(|(p, _)| *p == part).map(|(_, k)| (i, *k)));
            }
            let rows: Vec<Range<u64>> = wanted.iter().map(|(_, k)| o.index.series[*k as usize].row_range()).collect();
            for ((i, _), rows) in wanted.iter().zip(counts::read(seg, o, &rows)?) {
                out[i - range.start].extend(rows);
            }
        }
        out.par_iter_mut().for_each(|rows| rows.sort_by_key(|r| (r.at, r.seq)));
        Ok(out)
    }
}

/// Segments that may merge. A fork reads its parent at a pinned revision forever, so inputs never
/// straddle a pin: whatever a pin could see stays apart from what came later.
fn interval(pins: &[i64], s: &SegmentPart) -> Option<usize> {
    let of = |rev: i64| pins.partition_point(|p| *p < rev);
    (of(s.rev_lo) == of(s.rev_hi)).then(|| of(s.rev_lo))
}

impl Engine {
    /// Merges each attempt's segments once there are `min_parts` of a kind. Below 3 it merges
    /// everything into a final archive.
    pub(super) async fn compact_run(&self, run: RunId, min_parts: usize) -> Result<usize> {
        let hot = self.own(run).await?;
        let _guard = hot.maintenance.lock().await;
        let mut merged = 0;
        loop {
            let pins = self.pins(run).await?;
            match self.merge(&hot, &pins, min_parts, &mut merged).await {
                // A fork was made while the segments were being merged. Choose them again around its pin.
                Err(Error::Conflict(_)) if self.pins(run).await? != pins => {}
                done => return done.map(|()| merged),
            }
        }
    }

    async fn pins(&self, run: RunId) -> Result<Vec<i64>> {
        let mut pins = self.runs.fork_pins(run).await?;
        pins.sort_unstable();
        Ok(pins)
    }

    /// The caller holds the maintenance lock.
    async fn merge(&self, hot: &Arc<Hot>, pins: &[i64], min_parts: usize, merged: &mut usize) -> Result<()> {
        let run = hot.run;
        let epoch = self.hot_epoch(hot)?;
        let archive = min_parts < 3;
        // Background compaction (`min_parts >= 3`) honors `snapshot_retention` (default 1 hour)
        // so recently pinned historical snapshots are not prematurely expired; explicit archive
        // compaction (`min_parts < 3`) merges immediately.
        let cutoff = crate::now_ms() - self.options.snapshot_retention.as_millis() as i64;
        let mut groups: BTreeMap<(i32, bool, usize, i16), Vec<Arc<Segment>>> = BTreeMap::new();
        let (segments, covered) = {
            let s = hot.state.read();
            (s.segments.clone(), s.covered)
        };
        for s in segments.iter() {
            if !archive && s.part.created_at > cutoff {
                continue;
            }
            if let Some(i) = interval(pins, &s.part) {
                let level = if archive { 0 } else { s.part.level };
                groups.entry((s.part.attempt.0, s.part.is_scalars(), i, level)).or_default().push(s.clone());
            }
        }
        for ((attempt, is_scalars, _, _), mut inputs) in groups {
            if inputs.len() < min_parts.max(2) {
                continue;
            }
            inputs.sort_by_key(|s| s.part.rev_lo);
            let level = if archive { 2 } else { (inputs[0].part.level + 1).min(2) };
            let kind = if is_scalars { PartKind::Scalars } else { PartKind::FixedCounts };
            let name = if is_scalars { "scalars" } else { "counts" };
            let path = segment_path(run, attempt, level, covered, self.serial.fetch_add(1, Relaxed), name);
            let (io, taken) = (self.io.clone(), inputs.clone());
            let part = blocking(move || {
                let merge = Merge::new(&taken)?;
                let staged = StagedFile::new(io.staging(&path)?);
                let single = is_scalars && merge.single();
                let w = if is_scalars {
                    write::write_scalars(staged.path(), &merge, true)?
                } else {
                    counts::write_counts(staged.path(), &merge, true)?
                };
                let part = publish(&*io, staged.path(), path, run, attempt, kind, level, single, w)?;
                staged.published();
                sync_parts(&*io, std::slice::from_ref(&part))?;
                Ok(part)
            })
            .await?;
            // Guard against committing a compaction built under an earlier lease epoch both locally
            // and atomically inside the catalog transaction via `fence`.
            let done = if self.node.is_some() && (self.lease_epoch(run) != epoch || hot.stale.load(Acquire)) {
                Err(Error::Conflict(crate::cluster::FENCED.into()))
            } else {
                let before: i64 = inputs.iter().map(|s| s.part.rows).sum();
                // Dropping replaced samples changes what snapshots at or below the retired inputs'
                // newest revision would read; snapshots strictly newer than all retired inputs are
                // unaffected.
                let floor =
                    if part.rows < before { inputs.iter().map(|s| s.part.rev_hi).max().unwrap_or(0) } else { 0 };
                let retire: Vec<String> = inputs.iter().map(|s| s.part.path.clone()).collect();
                let swap = CompactionSwap {
                    add: vec![part.clone()],
                    retire,
                    snapshot_floor: floor,
                    fence: self.seal_fence(epoch),
                };
                self.runs.commit_compaction(run, &swap).await.map(|()| (swap, floor))
            };
            if let Err(Error::Conflict(_)) = &done {
                // Refused, so nothing will ever name the new file.
                let (io, files) = (self.io.clone(), [Some(part.path.clone()), part.sidecar.clone()]);
                let _ = blocking(move || io.remove(&files.into_iter().flatten().collect::<Vec<_>>())).await;
            }
            let (swap, floor) = self.lost_for(hot, epoch, done)?;
            self.changed(hot).await;
            let mut s = hot.state.write();
            let mut list: Vec<Arc<Segment>> =
                s.segments.iter().filter(|x| !swap.retire.contains(&x.part.path)).cloned().collect();
            list.push(Arc::new(Segment::new(part, self.io.clone())));
            s.segments = Arc::new(list);
            s.floor = s.floor.max(floor);
            drop(s);
            self.compactions.fetch_add(1, Relaxed);
            *merged += 1;
        }
        Ok(())
    }

    /// Segments per attempt and kind that a background pass would look at.
    pub fn needs_compaction(&self, min_parts: usize) -> Vec<RunId> {
        let hot: Vec<_> = self.hot.read().values().filter(|h| self.mine(h.run)).cloned().collect();
        let cutoff = crate::now_ms() - self.options.snapshot_retention.as_millis() as i64;
        let mut out = vec![];
        for h in hot {
            let mut n: BTreeMap<(GlobalAttemptId, bool, i16), usize> = BTreeMap::new();
            for s in h.state.read().segments.iter() {
                if min_parts >= 3 && s.part.created_at > cutoff {
                    continue;
                }
                *n.entry((s.part.attempt, s.part.is_scalars(), s.part.level)).or_default() += 1;
            }
            if n.iter().any(|(k, n)| *n >= min_parts && k.2 < 2) {
                out.push(h.run);
            }
        }
        out
    }
}
