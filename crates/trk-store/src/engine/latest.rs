//! The newest value of every metric, as the runs table shows it.
//!
//! The rule is that of `latest_sample`: the highest step of what `lineage` shows, then the lowest
//! writer, and a writer's own samples at one step are settled by `seq`. The live tail cannot tell
//! alone, since what it holds may be older than what is sealed. So a run in memory remembers its
//! winners and only the tail competes with them. History is read once after a run is loaded, and again
//! when a restart, a fork or a deletion changes which of it counts.

use super::{
    Engine, Hot, View,
    query::{Plan, WHOLE},
};
use crate::{
    blocking,
    lineage::Lineage,
    traits::{LiveSummary, QueryScope, SealCommit},
};
use rayon::prelude::*;
use rustc_hash::FxHashMap;
use std::sync::{
    Arc,
    atomic::Ordering::{Acquire, Relaxed},
};
use trk_core::{Clock, MetricId, PieceV4, Result, ViewMode};

#[derive(Clone, Copy, Debug)]
pub(super) struct Newest {
    at: i64,
    writer: i32,
    seq: i64,
    value: f64,
}

impl Newest {
    fn or_newer(self, o: Self) -> Self {
        if (o.at, -o.writer, o.seq) >= (self.at, -self.writer, self.seq) { o } else { self }
    }
}

#[derive(Default)]
pub(super) struct Latest {
    /// What `lineage` showed when history was read.
    shown: Vec<PieceV4>,
    /// Every metric the run has logged; `None` if all of it is hidden.
    newest: FxHashMap<i32, Option<Newest>>,
}

impl Engine {
    /// What the runs table should say about a run now. `all` names every metric and not only those
    /// that may have changed since the last time, for a caller who cannot be sure that this arrives.
    pub(super) async fn live_summary(&self, hot: &Arc<Hot>, all: bool) -> LiveSummary {
        // Capture lease epoch alongside `view` before awaiting `hot.latest`, requiring `hot` to be
        // immutably bound to the currently held epoch and not stale.
        let epoch = if self.node.is_some() {
            let held = self.lease_epoch(hot.run);
            (hot.lease_epoch > 0 && held == Some(hot.lease_epoch) && !hot.stale.load(Acquire))
                .then_some(hot.lease_epoch)
        } else {
            None
        };
        let view = hot.view();
        let mut out = LiveSummary {
            last_step: hot.watermarks().visible_step,
            last_visible_ms: view.tables.iter().any(|t| !t.read().is_empty()).then(crate::now_ms),
            ..LiveSummary::default()
        };
        let mut latest = hot.latest.lock().await;
        if let Err(e) = self.newest(hot, epoch, view, &mut latest, &mut out, all).await {
            // Sealing goes on without it. The next attempt reads history again, and with it whatever
            // has left the tail in the meantime.
            tracing::warn!("could not tell the newest values of run {}: {e}", hot.run);
            *latest = Latest::default();
            hot.dirty.store(true, Relaxed);
        }
        out
    }

    async fn newest(
        &self,
        hot: &Arc<Hot>,
        epoch: Option<i64>,
        view: View,
        latest: &mut Latest,
        out: &mut LiveSummary,
        all: bool,
    ) -> Result<()> {
        let lineage = Lineage::at(&*self.runs, self, hot.run, view.head).await?;
        let scope = lineage.scope(ViewMode::Lineage)?;
        let mut shown = scope.pieces.clone();
        shown.iter_mut().for_each(|p| p.snapshot = 0);
        let dict = self.runs.metrics(scope.project).await?;
        let same = latest.shown == shown;
        let changed: Vec<i32> = if same {
            let tail = view.newest(&shown);
            for (metric, new) in &tail {
                let known = latest.newest.entry(*metric).or_default();
                *known = Some(known.map_or(*new, |old| old.or_newer(*new)));
            }
            tail.into_keys().collect()
        } else {
            let logged = blocking(move || view.scalars()).await?;
            let metrics = Some(logged.iter().map(|m| MetricId(*m)).collect());
            let plan = self.plan(&QueryScope { metrics, ..scope }).await?;
            let found = blocking(move || plan.newest()).await?;
            let newest = logged.iter().map(|m| (*m, found.get(m).copied())).collect();
            *latest = Latest { shown, newest };
            logged
        };
        // Another node may miss what it was told before this, so it is told everything each time.
        let told = if all || self.node.is_some() { latest.newest.keys().copied().collect() } else { changed };
        for metric in told {
            let Some(name) = dict.by_id.get(&MetricId(metric)).map(|d| d.spec.name.clone()) else { continue };
            match latest.newest.get(&metric).copied().flatten() {
                Some(n) => out.latest.push((name, n.value)),
                None => out.gone.push(name),
            }
        }
        let holds = self.node.is_none() || (epoch.is_some() && !hot.stale.load(Acquire));
        if !same && holds && out.last_visible_ms.is_none() && !(out.latest.is_empty() && out.gone.is_empty()) {
            // The tail is empty, so no seal is coming that would also record this.
            let seal =
                SealCommit { run: hot.run, live: out.clone(), fence: self.seal_fence(epoch), ..SealCommit::default() };
            self.lost_for(hot, epoch, self.runs.commit_seal(&seal).await)?;
        }
        Ok(())
    }

    /// An attempt came or went, which can change the newest values without a new sample.
    pub(crate) fn lineage_changed(&self, run: trk_core::RunId) {
        if let Some(hot) = self.hot.read().get(&run) {
            hot.dirty.store(true, Relaxed);
        }
    }
}

impl View {
    /// Every scalar metric the run itself has logged.
    fn scalars(&self) -> Result<Vec<i32>> {
        let sealed = self.segments.par_iter().filter(|s| s.part.is_scalars());
        let sealed = sealed.map(|s| Ok(s.open()?.index.metrics.iter().map(|m| m.id).collect::<Vec<i32>>()));
        let mut ids = sealed.collect::<Result<Vec<_>>>()?.concat();
        self.tables.iter().for_each(|t| ids.extend(t.read().scalars.keys().map(|k| k.1)));
        ids.sort_unstable();
        ids.dedup();
        Ok(ids)
    }

    /// The newest sample of each metric in the live tail, out of what the pieces show.
    fn newest(&self, pieces: &[PieceV4]) -> FxHashMap<i32, Newest> {
        let pieces: FxHashMap<i32, &PieceV4> = pieces.iter().map(|p| (p.attempt.0, p)).collect();
        let mut out: FxHashMap<i32, Newest> = FxHashMap::default();
        for t in &self.tables {
            for ((attempt, metric), (clock, writers)) in &t.read().scalars {
                let Some(p) = pieces.get(attempt) else { continue };
                let clip = if *clock == Clock::Step { &p.step_range } else { &p.time_range_ms };
                for (writer, s) in writers {
                    let Some((at, seq, value)) = s.latest(clip.clone().unwrap_or(0..WHOLE)) else { continue };
                    let new = Newest { at, writer: *writer, seq, value };
                    out.entry(*metric).and_modify(|old| *old = old.or_newer(new)).or_insert(new);
                }
            }
        }
        out
    }
}

impl Plan {
    /// The newest sample of each metric asked for, where the view shows any.
    fn newest(&self) -> Result<FxHashMap<i32, Newest>> {
        let of = |metric: i32| {
            let (cells, _) = self.writer_cells(&self.sources(metric)?, &[(0, WHOLE)], WHOLE, false)?;
            let last = cells.iter().filter_map(|(writer, _, cells)| {
                let c = &cells.last()?.1;
                Some(Newest { at: c.last_at, writer: *writer, seq: c.last_seq, value: c.last })
            });
            Ok(last.reduce(Newest::or_newer).map(|n| (metric, n)))
        };
        self.metrics()?.into_par_iter().map(of).filter_map(Result::transpose).collect()
    }
}
