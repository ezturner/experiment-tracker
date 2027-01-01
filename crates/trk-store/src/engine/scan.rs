//! Raw rows as a stream of Arrow batches, deduplicated and masked like every other read.
//!
//! How many rows a stretch of steps holds is only known once it has been read: samples may lie far
//! apart, replace each other, or be newer than the snapshot. So a scan reads a bounded number at a
//! time and its budget is charged with the rows that come out, which are the same live and sealed.

use super::{
    Engine,
    query::{Plan, Sources, Span, WriterParts},
    write::PAGE,
};
use crate::{blocking, traits::ColumnarScanRequest};
use arrow_array::RecordBatch;
use futures::{StreamExt, stream::BoxStream};
use rayon::prelude::*;
use std::{sync::Arc, time::Instant};
use trk_core::{Clock, Error, Result, schema::Scan};

const BATCH_ROWS: usize = 512 << 10;
/// A full output row; the projection only makes it smaller.
const ROW_BYTES: usize = 65;

/// One output series: a writer's samples of one metric, per piece.
struct Group {
    writer: i32,
    metric: i32,
    clock: Clock,
    parts: Vec<WriterParts>,
}

/// A stretch of a [`Group`] on its own clock.
type Stretch = (usize, i64, i64);

/// A stretch that is small enough to read.
struct Item<'a> {
    group: &'a Group,
    /// `(attempt, spans)` in step order.
    spans: Vec<(i32, Vec<Span>)>,
}

/// A scan between two batches.
struct Progress {
    groups: Vec<Group>,
    /// What is left, the next one last.
    todo: Vec<Stretch>,
    /// Rows that came out so far, and how many may.
    rows: usize,
    most: usize,
}

impl Progress {
    fn charge(&mut self, rows: usize) -> Result<()> {
        self.rows += rows;
        if self.rows > self.most {
            let most = self.most;
            return Err(Error::TooLarge(format!("the scan covers over {most} rows; narrow the range or the metrics")));
        }
        Ok(())
    }
}

impl Engine {
    pub(super) fn scan_stream(&self, req: ColumnarScanRequest) -> BoxStream<'_, Result<RecordBatch>> {
        let deadline = Instant::now() + req.deadline;
        let start = async move {
            let plan = Arc::new(self.plan(&req.scope).await?);
            let (p, most) = (plan.clone(), req.memory_budget_bytes / ROW_BYTES);
            let scan = blocking(move || p.scan_start(most)).await?;
            let names: Vec<&'static str> = req.projection.iter().map(|c| c.name()).collect();
            Ok((plan, scan, names))
        };
        futures::stream::once(start)
            .flat_map(move |ready| match ready {
                Err(e) => futures::stream::once(async move { Err(e) }).boxed(),
                Ok((plan, scan, names)) => futures::stream::unfold(Some((scan, true)), move |state| {
                    let (plan, names) = (plan.clone(), names.clone());
                    async move {
                        // An empty scan still is one batch, which carries the columns.
                        let (mut scan, _) = state.filter(|(scan, first)| *first || !scan.todo.is_empty())?;
                        if Instant::now() > deadline {
                            return Some((Err(Error::Busy("the scan ran past its deadline".into())), None));
                        }
                        let step = blocking(move || Ok((plan.scan_batch(&mut scan, &names)?, scan))).await;
                        Some(match step {
                            Ok((batch, scan)) => (Ok(batch), Some((scan, false))),
                            Err(e) => (Err(e), None),
                        })
                    }
                })
                .boxed(),
            })
            .boxed()
    }
}

impl Plan {
    fn scan_start(&self, most: usize) -> Result<Progress> {
        let mut out = Progress { groups: vec![], todo: vec![], rows: 0, most };
        // Indexes often know that there is too much before anything is read.
        if self.scope.since_snapshot.is_none() {
            let known = self.metrics()?.into_par_iter().filter_map(|m| self.totals(m, false)).flatten();
            let rows = known.filter(|(who, _)| self.keeps(who.1)).map(|(_, t)| t.samples as usize).sum();
            out.charge(rows)?;
            out.rows = 0;
        }
        let sources: Vec<Sources> = self.metrics()?.par_iter().map(|m| self.unread(*m)).collect::<Result<_>>()?;
        let mut all: Vec<(Group, i64, i64)> = vec![];
        for s in &sources {
            for parts in s.writers.chunk_by(|a, b| a.writer == b.writer) {
                let ends = || parts.iter().flat_map(|w| &w.parts);
                let lo = ends().map(|p| p.lo).min().unwrap_or(0).max(s.window.start);
                let hi = ends().map(|p| p.hi).max().unwrap_or(0).min(s.window.end);
                let (writer, parts) = (parts[0].writer, parts.to_vec());
                all.push((Group { writer, metric: s.metric, clock: s.clock, parts }, lo, hi));
            }
        }
        all.sort_by_key(|(g, ..)| (g.writer, g.metric));
        out.todo = all.iter().enumerate().rev().map(|(i, (_, lo, hi))| (i, *lo, *hi)).collect();
        out.groups = all.into_iter().map(|(g, ..)| g).collect();
        Ok(out)
    }

    /// The next rows of a scan. Empty only if there are none left.
    fn scan_batch(&self, scan: &mut Progress, names: &[&str]) -> Result<RecordBatch> {
        // Pages are read whole, so less than a few would only split them.
        let most = scan.most.clamp(4 * PAGE, BATCH_ROWS);
        let out = loop {
            let (mut items, mut rows) = (vec![], 0);
            while let Some((i, lo, hi)) = scan.todo.pop() {
                let item = self.item(&scan.groups[i], lo, hi);
                let n: usize = item.spans.iter().flat_map(|s| &s.1).map(Span::located).sum();
                if n > most && hi - lo > most as i64 {
                    let mid = lo + (hi - lo) / 2;
                    scan.todo.extend([(i, mid, hi), (i, lo, mid)]);
                } else if rows > 0 && rows + n > most {
                    scan.todo.push((i, lo, hi));
                    break;
                } else if n > 0 {
                    rows += n;
                    items.push(item);
                }
            }
            let out = self.read_items(&items)?;
            drop(items);
            scan.charge(out.step.len())?;
            if !out.step.is_empty() || scan.todo.is_empty() {
                break out;
            }
        };
        let batch = out.into_batch()?;
        let index: Vec<usize> = names.iter().filter_map(|n| batch.schema().index_of(n).ok()).collect();
        Ok(batch.project(&index)?)
    }

    fn item<'a>(&self, group: &'a Group, lo: i64, hi: i64) -> Item<'a> {
        let spans = |w: &WriterParts| {
            let mut spans = vec![];
            self.spans(w, &[(lo, hi)], 0, &mut spans);
            (self.pieces[w.piece].piece.attempt.0, spans)
        };
        Item { group, spans: group.parts.iter().map(spans).filter(|s| !s.1.is_empty()).collect() }
    }

    fn read_items(&self, items: &[Item<'_>]) -> Result<Scan> {
        let loaded = self.load(items.iter().flat_map(|i| i.spans.iter().flat_map(|s| &s.1)), true)?;
        let parts: Vec<Scan> = items
            .par_iter()
            .map(|item| {
                let mut out = Scan::default();
                for (attempt, spans) in &item.spans {
                    for span in spans {
                        let r = self.rows(span, &loaded)?;
                        let n = r.len();
                        out.source_step.extend((0..n).map(|i| r.src(i)));
                        let (step, time) = match item.group.clock {
                            Clock::Step => (r.at, r.other),
                            Clock::WallTime => (r.other, r.at),
                        };
                        out.step.extend(step);
                        out.time_ms.extend(time);
                        out.value.extend(r.val);
                        out.seq.extend(r.seq);
                        out.revision.extend(r.rev);
                        out.writer.extend(std::iter::repeat_n(item.group.writer, n));
                        out.metric.extend(std::iter::repeat_n(item.group.metric, n));
                        out.attempt.extend(std::iter::repeat_n(*attempt, n));
                    }
                }
                Ok(if item.spans.len() > 1 { by_clock(out, item.group.clock) } else { out })
            })
            .collect::<Result<_>>()?;
        let mut all = Scan::default();
        for p in parts {
            all.writer.extend(p.writer);
            all.metric.extend(p.metric);
            all.step.extend(p.step);
            all.value.extend(p.value);
            all.time_ms.extend(p.time_ms);
            all.source_step.extend(p.source_step);
            all.attempt.extend(p.attempt);
            all.seq.extend(p.seq);
            all.revision.extend(p.revision);
        }
        Ok(all)
    }
}

/// Attempts kept apart by `all_attempts` may overlap; interleave them by step.
fn by_clock(s: Scan, clock: Clock) -> Scan {
    let key = if clock == Clock::Step { &s.step } else { &s.time_ms };
    if key.windows(2).all(|w| w[0] <= w[1]) {
        return s;
    }
    let mut order: Vec<usize> = (0..key.len()).collect();
    order.sort_by_key(|i| key[*i]);
    fn take<T: Copy>(v: &[T], order: &[usize]) -> Vec<T> {
        order.iter().map(|i| v[*i]).collect()
    }
    Scan {
        writer: take(&s.writer, &order),
        metric: take(&s.metric, &order),
        step: take(&s.step, &order),
        value: take(&s.value, &order),
        time_ms: take(&s.time_ms, &order),
        source_step: take(&s.source_step, &order),
        attempt: take(&s.attempt, &order),
        seq: take(&s.seq, &order),
        revision: take(&s.revision, &order),
    }
}
