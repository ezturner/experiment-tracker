//! Turns forks, restarts and rewinds into the disjoint pieces a query reads.

use crate::{
    catalog::RunGraph,
    traits::{MetricStoreV4, QueryScope, RunStoreV4},
};
use std::{
    collections::{BTreeMap, HashMap},
    ops::Range,
    sync::Arc,
};
use trk_core::{AttemptRecord, Error, GlobalAttemptId, PieceV4, Result, RunId, ViewMode, schema::PrecisionMode};

/// A run on the path from the oldest ancestor to the queried run.
pub struct Link {
    pub graph: Arc<RunGraph>,
    /// Own snapshot for the queried run, `pinned_snapshot` for ancestors.
    pub snapshot: i64,
    /// Exclusive end of what the queried run inherits: the lowest `fork_step + 1` on the way to it.
    pub end: Option<i64>,
    /// First step that each attempt without a resume step had logged by `snapshot`, parallel to
    /// `graph.attempts`.
    pub first_steps: Vec<Option<i64>>,
}

pub struct Lineage {
    /// Oldest ancestor first. Never empty.
    pub links: Vec<Link>,
}

const END: i64 = i64::MAX;

impl Link {
    async fn at(metrics: &dyn MetricStoreV4, graph: Arc<RunGraph>, snapshot: i64, end: Option<i64>) -> Result<Self> {
        let mut first_steps = Vec::with_capacity(graph.attempts.len());
        for (i, a) in graph.attempts.iter().enumerate() {
            let asked = i > 0 && a.resume_step.is_none() && a.created_rev <= snapshot && !a.deleted;
            first_steps.push(if asked { metrics.first_step(graph.run, a.id, snapshot).await? } else { None });
        }
        Ok(Self { graph, snapshot, end, first_steps })
    }

    fn base(&self) -> i64 {
        self.graph.parent.map_or(0, |p| p.parent_end())
    }

    /// Attempts this link's snapshot can see, oldest first, with the step each starts at.
    fn visible(&self) -> impl DoubleEndedIterator<Item = (&AttemptRecord, Option<i64>)> {
        let base = self.base();
        self.graph.attempts.iter().zip(&self.first_steps).enumerate().filter_map(move |(i, (a, first))| {
            // A declared resume step hides the older suffix before the first new sample arrives.
            let start = match (a.resume_step, i) {
                (Some(step), _) => Some(step.max(base)),
                (None, 0) => Some(base),
                (None, _) => first.map(|f| f.max(base)),
            };
            (a.created_rev <= self.snapshot && !a.deleted).then_some((a, start))
        })
    }
}

impl Lineage {
    /// The ancestry of `run` as of `snapshot` of the run itself.
    pub async fn at(runs: &dyn RunStoreV4, metrics: &dyn MetricStoreV4, run: RunId, snapshot: i64) -> Result<Self> {
        let mut links = vec![];
        let (mut next, mut end) = (Some((run, snapshot)), None);
        while let Some((run, snapshot)) = next {
            let graph = runs.graph(run).await?;
            let parent = graph.parent;
            links.push(Link::at(metrics, graph, snapshot, end).await?);
            // A fork below its parent's own fork point inherits only up to itself.
            end = parent.map(|p| end.map_or(p.parent_end(), |e: i64| e.min(p.parent_end())));
            next = parent.map(|p| (p.parent_run, p.pinned_snapshot));
            if links.len() > 1000 {
                return Err(Error::Corrupt("the fork chain never ends".into()));
            }
        }
        links.reverse();
        Ok(Self { links })
    }

    /// The queried run alone, as it was at `snapshot`.
    pub async fn before(&self, metrics: &dyn MetricStoreV4, snapshot: i64) -> Result<Link> {
        Link::at(metrics, self.own().graph.clone(), snapshot, None).await
    }

    fn own(&self) -> &Link {
        // `links` is built from the queried run outwards, so the last one always exists.
        &self.links[self.links.len() - 1]
    }

    /// Changes whenever a rewind, fork or deletion changes which samples `lineage` shows.
    pub fn epoch(&self) -> i64 {
        let attempts = |l: &Link| -> i64 {
            let seen = l.graph.attempts.iter().zip(&l.first_steps).filter(|(a, _)| a.created_rev <= l.snapshot);
            // Goes up when an attempt appears, when it takes over without a resume step, and when it
            // is deleted.
            seen.map(|(a, first)| if a.deleted { 3 } else { 1 + i64::from(first.is_some()) }).sum()
        };
        self.links.iter().map(attempts).sum()
    }

    /// First step that changed meaning since `before`, because an attempt took over from there.
    pub fn truncate_from(&self, before: &Link) -> Option<i64> {
        let known: Vec<_> = before.visible().map(|(a, start)| (a.id, start)).collect();
        let moved = self.own().visible().filter(|(a, start)| !known.contains(&(a.id, *start)));
        moved.filter_map(|(_, start)| start).min()
    }

    /// Writers the queried run knows by another id than the one they logged under. The closest run
    /// that registered a rank names it, so registering one in a fork renames what the fork inherited.
    pub fn renamed(&self) -> BTreeMap<i32, i32> {
        let mut names: HashMap<u64, i32> = HashMap::new();
        let writers = self.links.iter().rev().flat_map(|l| &l.graph.writers);
        let known = writers.map(|w| (w.id.0, *names.entry(w.logical_slot).or_insert(w.id.0)));
        known.filter(|(raw, id)| raw != id).collect()
    }

    /// A read of everything the view shows, for a query to narrow down.
    pub fn scope(&self, view: ViewMode) -> Result<QueryScope> {
        let own = self.own();
        Ok(QueryScope {
            project: own.graph.project,
            run: own.graph.run,
            snapshot: own.snapshot,
            view,
            pieces: self.pieces(view)?,
            lineage: self.pieces(ViewMode::Lineage)?,
            renamed: Arc::new(self.renamed()),
            metrics: None,
            writers: None,
            step_range: None,
            time_range_ms: None,
            since_snapshot: None,
            precision: PrecisionMode::Exact,
        })
    }

    pub fn latest_attempt(&self) -> Option<GlobalAttemptId> {
        self.links.iter().rev().find_map(|l| l.visible().next_back()).map(|(a, _)| a.id)
    }

    /// When the run after link `i` started: its ancestors' wall-clock metrics end there.
    fn handover(&self, i: usize) -> i64 {
        self.links[i + 1..].iter().find_map(|l| l.visible().next()).map_or(END, |(a, _)| a.started_at)
    }

    pub fn pieces(&self, view: ViewMode) -> Result<Vec<PieceV4>> {
        let mut out = vec![];
        let piece = |l: &Link, a: &AttemptRecord, step_range, time_range_ms| PieceV4 {
            run: l.graph.run,
            attempt: a.id,
            snapshot: l.snapshot,
            step_range,
            time_range_ms,
        };
        match view {
            ViewMode::Execution(id) => {
                for l in &self.links {
                    if let Some((a, _)) = l.visible().find(|(a, _)| a.id == id) {
                        return Ok(vec![piece(l, a, None, None)]);
                    }
                }
                Err(Error::NotFound(format!("attempt {id} is not part of this run")))
            }
            ViewMode::AllAttempts => {
                for (i, l) in self.links.iter().enumerate() {
                    let steps = l.end.map(|end| 0..end);
                    let times = l.end.map(|_| 0..self.handover(i));
                    out.extend(l.visible().map(|(a, _)| piece(l, a, steps.clone(), times.clone())));
                }
                Ok(out)
            }
            ViewMode::Lineage => {
                for (i, l) in self.links.iter().enumerate() {
                    let mut own = vec![];
                    // Newest first: each attempt owns what no later attempt restarted.
                    let mut cut = l.end.unwrap_or(END);
                    let mut until = self.handover(i);
                    let count = l.visible().count();
                    for (k, (a, start)) in l.visible().rev().enumerate() {
                        let steps: Range<i64> = match start {
                            Some(start) => start.min(cut)..cut,
                            None => 0..0,
                        };
                        let from = if k + 1 == count { 0 } else { a.started_at.min(until) };
                        let times = from..until;
                        cut = start.map_or(cut, |s| s.min(cut));
                        until = from;
                        if !steps.is_empty() || !times.is_empty() {
                            own.push(piece(l, a, Some(steps), Some(times)));
                        }
                    }
                    own.reverse();
                    out.extend(own);
                }
                Ok(out)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use trk_core::{HistoryParent, RunId};

    fn link(
        run: i64,
        parent: Option<(i64, i64)>,
        snapshot: i64,
        attempts: &[(i32, i64, Option<i64>, Option<i64>)],
    ) -> Link {
        let graph = RunGraph {
            run: RunId(run),
            parent: parent.map(|(p, step)| HistoryParent { parent_run: RunId(p), fork_step: step, pinned_snapshot: 0 }),
            attempts: attempts
                .iter()
                .enumerate()
                .map(|(i, (id, rev, resume, _))| AttemptRecord {
                    id: GlobalAttemptId(*id),
                    run: RunId(run),
                    number: i as i32 + 1,
                    created_rev: *rev,
                    resume_step: *resume,
                    started_at: i64::from(*id) * 1000,
                    ..AttemptRecord::default()
                })
                .collect(),
            ..RunGraph::default()
        };
        let first_steps = attempts.iter().enumerate().map(|(i, a)| a.3.filter(|_| i > 0 && a.2.is_none())).collect();
        Link { graph: Arc::new(graph), snapshot, end: None, first_steps }
    }

    fn steps(pieces: &[PieceV4]) -> Vec<(i32, i64, i64)> {
        pieces
            .iter()
            .filter_map(|p| p.step_range.as_ref().map(|r| (p.attempt.0, r.start, r.end)))
            .filter(|r| r.1 < r.2)
            .collect()
    }

    /// The hero run: a rewind at 352,321 on the parent, then a fork inclusive of 390,250.
    fn hero() -> Lineage {
        let mut parent = link(
            1,
            None,
            50,
            &[(1, 1, None, Some(0)), (4, 9, Some(310_016), Some(310_016)), (5, 20, Some(352_321), None)],
        );
        parent.end = Some(390_251);
        let child = link(2, Some((1, 390_250)), 9, &[(6, 1, Some(390_251), Some(390_251))]);
        Lineage { links: vec![parent, child] }
    }

    #[test]
    fn lineage_masks_abandoned_steps_and_stitches_forks() {
        let l = hero();
        let p = l.pieces(ViewMode::Lineage).unwrap();
        let want = [(1, 0, 310_016), (4, 310_016, 352_321), (5, 352_321, 390_251), (6, 390_251, END)];
        assert_eq!(steps(&p), want);
        assert_eq!(p.iter().map(|p| p.snapshot).collect::<Vec<_>>(), [50, 50, 50, 9]);
        let times: Vec<_> = p.iter().filter_map(|p| p.time_range_ms.clone()).collect();
        assert_eq!(times, [0..4000, 4000..5000, 5000..6000, 0..END]);
        assert_eq!((l.epoch(), l.latest_attempt()), (4, Some(GlobalAttemptId(6))));
    }

    #[test]
    fn other_views_do_not_mask() {
        let l = hero();
        let all = l.pieces(ViewMode::AllAttempts).unwrap();
        assert_eq!(all.len(), 4);
        assert_eq!(all[1].step_range, Some(0..390_251));
        assert_eq!(all[3].step_range, None);
        let one = l.pieces(ViewMode::Execution(GlobalAttemptId(4))).unwrap();
        assert_eq!((one.len(), one[0].step_range.clone()), (1, None));
        assert!(l.pieces(ViewMode::Execution(GlobalAttemptId(99))).is_err());
    }

    #[test]
    fn an_old_snapshot_keeps_the_old_lineage() {
        let attempts = [(1, 1, None, Some(0)), (2, 10, Some(500), Some(500))];
        let new = Lineage { links: vec![link(1, None, 10, &attempts)] };
        let old = Lineage { links: vec![link(1, None, 9, &attempts)] };
        assert_eq!(steps(&new.pieces(ViewMode::Lineage).unwrap()), [(1, 0, 500), (2, 500, END)]);
        assert_eq!(steps(&old.pieces(ViewMode::Lineage).unwrap()), [(1, 0, END)]);
        assert_eq!([&old, &new].map(|l| new.truncate_from(l.own())), [Some(500), None]);
        assert!(new.epoch() > old.epoch());
    }

    #[test]
    fn an_attempt_without_a_resume_step_takes_over_with_its_first_sample() {
        // Before it logged anything, at its first sample, and after an earlier one arrived late.
        let at = |first| Lineage { links: vec![link(1, None, 10, &[(1, 1, None, None), (2, 2, None, first)])] };
        let [silent, started, moved] = [None, Some(50), Some(40)].map(at);
        assert_eq!(steps(&silent.pieces(ViewMode::Lineage).unwrap()), [(1, 0, END)]);
        assert_eq!(steps(&started.pieces(ViewMode::Lineage).unwrap()), [(1, 0, 50), (2, 50, END)]);
        // Both attempts existed all along, so their creation alone says nothing about the boundary.
        assert_eq!(started.truncate_from(silent.own()), Some(50));
        assert_eq!(moved.truncate_from(started.own()), Some(40));
        assert_eq!(moved.truncate_from(moved.own()), None);
        let mut gone = at(None);
        Arc::get_mut(&mut gone.links[0].graph).unwrap().attempts[1].deleted = true;
        assert!(silent.epoch() < started.epoch() && started.epoch() < gone.epoch());
    }
}
