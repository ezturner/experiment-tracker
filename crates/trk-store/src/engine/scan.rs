//! Raw rows as a stream of Arrow batches, deduplicated and masked like every other read.

use super::{
    Engine,
    query::{Plan, Sources, Span, WHOLE},
};
use crate::{blocking, traits::ColumnarScanRequest};
use arrow_array::RecordBatch;
use futures::{StreamExt, stream::BoxStream};
use rayon::prelude::*;
use std::{sync::Arc, time::Instant};
use trk_core::{Clock, Error, Result, schema::Scan};

const BATCH_ROWS: usize = 512 << 10;

/// One output series: a writer's samples of one metric.
struct Item {
    writer: i32,
    metric: i32,
    clock: Clock,
    /// `(attempt, spans)` in step order.
    spans: Vec<(i32, Vec<Span>)>,
    rows: usize,
}

impl Engine {
    pub(super) fn scan_stream(&self, req: ColumnarScanRequest) -> BoxStream<'_, Result<RecordBatch>> {
        let deadline = Instant::now() + req.deadline;
        let start = async move {
            let plan = Arc::new(self.plan(&req.scope).await?);
            let p = plan.clone();
            let items = blocking(move || p.scan_items()).await?;
            let rows: usize = items.iter().map(|i| i.rows).sum();
            // 65 bytes is a full output row; the projection only makes it smaller.
            if rows.saturating_mul(65) > req.memory_budget_bytes {
                return Err(Error::TooLarge(format!("the scan covers {rows} rows; narrow the range or the metrics")));
            }
            let names: Vec<&'static str> = req.projection.iter().map(|c| c.name()).collect();
            Ok((plan, Arc::new(items), names))
        };
        futures::stream::once(start)
            .flat_map(move |ready| match ready {
                Err(e) => futures::stream::once(async move { Err(e) }).boxed(),
                Ok((plan, items, names)) => futures::stream::unfold(Some(0), move |at| {
                    let (plan, items, names) = (plan.clone(), items.clone(), names.clone());
                    async move {
                        let from = at.filter(|at| *at < items.len() || (*at == 0 && items.is_empty()))?;
                        if Instant::now() > deadline {
                            return Some((Err(Error::Busy("the scan ran past its deadline".into())), None));
                        }
                        let (mut to, mut rows) = (from, 0);
                        while to < items.len() && (to == from || rows + items[to].rows <= BATCH_ROWS) {
                            rows += items[to].rows;
                            to += 1;
                        }
                        let batch = blocking(move || plan.scan_batch(&items[from..to], &names)).await;
                        let next = batch.is_ok().then_some(to.max(from + 1));
                        Some((batch, next))
                    }
                })
                .boxed(),
            })
            .boxed()
    }
}

impl Plan {
    fn scan_items(&self) -> Result<Vec<Item>> {
        let sources: Vec<Sources> = self.metrics()?.par_iter().map(|m| self.sources(*m)).collect::<Result<_>>()?;
        let mut items: Vec<Item> = vec![];
        for s in &sources {
            for w in &s.writers {
                let mut spans = vec![];
                self.spans(w, &[(s.window.start, s.window.end.min(WHOLE))], 0, &mut spans);
                let rows: usize = w.parts.iter().map(|p| self.estimate(p)).sum();
                let part = (self.pieces[w.piece].piece.attempt.0, spans);
                match items.last_mut() {
                    Some(i) if (i.writer, i.metric) == (w.writer, s.metric) => {
                        i.spans.push(part);
                        i.rows += rows;
                    }
                    _ => {
                        items.push(Item { writer: w.writer, metric: s.metric, clock: s.clock, spans: vec![part], rows })
                    }
                }
            }
        }
        items.sort_by_key(|i| (i.writer, i.metric));
        Ok(items)
    }

    fn estimate(&self, p: &super::query::Part) -> usize {
        match &p.src {
            super::query::Src::Live(r) => r.len(),
            super::query::Src::Seg(seg, ordinal) => {
                let s = self.series(*seg, *ordinal);
                let share = (p.hi - p.lo) as f64 / (s.last - s.first + 1) as f64;
                (s.rows as f64 * share).ceil() as usize
            }
        }
    }

    fn scan_batch(&self, items: &[Item], names: &[&str]) -> Result<RecordBatch> {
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
                        let (step, time) = match item.clock {
                            Clock::Step => (r.at, r.other),
                            Clock::WallTime => (r.other, r.at),
                        };
                        out.step.extend(step);
                        out.time_ms.extend(time);
                        out.value.extend(r.val);
                        out.seq.extend(r.seq);
                        out.revision.extend(r.rev);
                        out.writer.extend(std::iter::repeat_n(item.writer, n));
                        out.metric.extend(std::iter::repeat_n(item.metric, n));
                        out.attempt.extend(std::iter::repeat_n(*attempt, n));
                    }
                }
                Ok(if item.spans.len() > 1 { by_clock(out, item.clock) } else { out })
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
        let batch = all.into_batch()?;
        let index: Vec<usize> = names.iter().filter_map(|n| batch.schema().index_of(n).ok()).collect();
        Ok(batch.project(&index)?)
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
