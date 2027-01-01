//! Loads the runs that Screen 4 compares, each with slots of its own.

use super::{HEARTBEAT, Key, Memo, Pace, REFRESH, Session, Slot, WINDOW_BUCKETS, window};
use crate::{
    anomaly,
    axis::Viewport,
    compare::{self, Axis, Delta, Diff, Panel},
    panels::Strip,
    scene::Scene,
};
use std::sync::Arc;
use trk_core::{
    RunState,
    api::{QueryKind, RunDetail, Spike, Test},
};
use trk_viz_data::{
    Answer, Ask, Failure, Meta,
    series::{Bands, Hit},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Part {
    Run,
    Hits,
    /// The whole run, from shortly before the fork on, and the view.
    Whole,
    Near,
    Window,
}

#[derive(Default)]
struct Side {
    name: String,
    run: Slot<RunDetail>,
    hits: Slot<Vec<Hit>>,
    whole: Slot<Bands>,
    near: Slot<Bands>,
    window: Slot<Bands>,
    round: u64,
    polled: f64,
    dirty: bool,
    force_refresh: bool,
    strips: Memo<Arc<Strip>>,
}

/// What follows from the runs alone, whatever part of them is on screen.
#[derive(Debug)]
pub struct Versus {
    pub runs: Vec<Arc<RunDetail>>,
    pub panels: Vec<Panel>,
    pub diff: Diff,
    /// Last step each run has in common with the baseline.
    pub forks: Vec<Option<i64>>,
}

#[derive(Default)]
pub struct Sides {
    all: Vec<Side>,
    versus: Memo<Arc<Versus>>,
    deltas: Memo<Arc<Delta>>,
    parts: Memo<Option<i64>>,
}

const KINDS: [Part; 3] = [Part::Window, Part::Near, Part::Whole];

impl Side {
    fn is_busy(&self) -> bool {
        self.run.sent.is_some()
            || self.hits.sent.is_some()
            || self.whole.sent.is_some()
            || self.near.sent.is_some()
            || self.window.sent.is_some()
    }

    fn bands(&self, part: Part) -> &Slot<Bands> {
        match part {
            Part::Near => &self.near,
            Part::Window => &self.window,
            _ => &self.whole,
        }
    }

    fn strip(&mut self, part: Part, metric: i32) -> Option<Arc<Strip>> {
        let bands = match part {
            Part::Near => &self.near,
            Part::Window => &self.window,
            _ => &self.whole,
        };
        let bands = bands.have.as_ref()?;
        let hits: &[Hit] = self.hits.value().map_or(&[], |h| h);
        let d = self.run.value()?;
        let make = || Arc::new(Strip::build(&bands.value, metric, hits, |a| anomaly::abandoned_from(d, a)));
        let slot = (metric as u64) << 2 | part as u64 & 3;
        Some(self.strips.get(slot, &[bands.version, self.hits.version()], make))
    }

    /// The finest curve that covers `v`.
    fn best(&mut self, metric: i32, v: Viewport) -> Option<Arc<Strip>> {
        let last = crate::scene::last_step(self.run.value()?) + 1;
        let covers = |s: &Slot<Bands>| {
            let h = s.have.as_ref()?;
            let [a, b] = h.key.range.unwrap_or([0, i64::MAX]);
            let whole = a as f64 <= v.start.max(0.0) && b as f64 >= v.end.min(last as f64);
            whole.then_some(h.value.width)
        };
        let fits = KINDS.into_iter().filter_map(|p| Some((covers(self.bands(p))?, p)));
        // Until any of them does, the whole run stands in.
        let part = fits.min_by_key(|f| f.0).map_or(Part::Whole, |f| f.1);
        self.strip(part, metric)
    }
}

impl Sides {
    pub fn base(&self) -> Option<&Arc<RunDetail>> {
        self.all.first()?.run.value()
    }
    fn details(&self) -> Option<Vec<Arc<RunDetail>>> {
        let all: Option<Vec<_>> = self.all.iter().map(|s| s.run.value().cloned()).collect();
        all.filter(|a| a.len() >= 2)
    }

    /// Keeps what is loaded of the runs that stay, in their new order.
    fn arrange(&mut self, names: &[String]) {
        if self.all.iter().map(|s| &s.name).eq(names) {
            return;
        }
        let mut old = std::mem::take(&mut self.all);
        self.all = names
            .iter()
            .map(|n| match old.iter().position(|s| s.name == *n) {
                Some(i) => old.swap_remove(i),
                None => Side { name: n.clone(), ..Side::default() },
            })
            .collect();
    }

    pub fn receive(&mut self, part: Part, seq: u64, meta: Meta, answer: Result<Answer, Failure>, now: f64) {
        macro_rules! file {
            ($slot:ident, $kind:ident $(, $open:tt)?) => {{
                // A run that is no longer compared has taken its slots with it.
                let of = |s: &&mut Side| s.$slot.sent.as_ref().is_some_and(|q| q.0 == seq);
                if let Some(side) = self.all.iter_mut().find(of) {
                    let answer = answer.map(|a| match a {
                        Answer::$kind(v) => $($open)? v,
                        other => unreachable!("asked for {part:?}, got {other:?}"),
                    });
                    side.$slot.receive(seq, meta, answer, now);
                }
            }};
        }
        match part {
            Part::Run => file!(run, Run, *),
            Part::Hits => file!(hits, Hits),
            Part::Whole => file!(whole, Bands),
            Part::Near => file!(near, Bands),
            Part::Window => file!(window, Bands),
        }
    }

    pub fn retry(&mut self) {
        for s in &mut self.all {
            (s.run.failed, s.hits.failed, s.whole.failed, s.near.failed, s.window.failed) =
                (None, None, None, None, None);
        }
    }

    pub fn on_tick(&mut self, tick: &trk_core::watch::RunTick) {
        if let Some(side) = self.all.iter_mut().find(|s| s.name == tick.run)
            && let Some(d) = side.run.value()
        {
            let state_changed = d.run.state != tick.state || tick.deleted;
            if tick.snapshot > d.snapshot || tick.dirty.detail || state_changed {
                side.dirty = true;
                if state_changed {
                    side.force_refresh = true;
                }
            }
        }
    }
    pub fn failure(&self) -> Option<(&Failure, f64)> {
        self.all.iter().find_map(|s| {
            let bands = [&s.whole, &s.near, &s.window].into_iter().find_map(|b| b.failed.as_ref().map(|f| (&f.1, f.2)));
            let run = s.run.failed.as_ref().map(|f| (&f.1, f.2));
            run.or(s.hits.failed.as_ref().map(|f| (&f.1, f.2))).or(bands)
        })
    }
    /// Whether every run has curves and spikes to show.
    pub fn is_complete(&self) -> bool {
        self.all.len() >= 2
            && self.all.iter().all(|s| s.run.have.is_some() && s.hits.have.is_some() && s.whole.have.is_some())
    }
    pub fn is_loading(&self) -> bool {
        self.all.iter().any(|s| {
            let bands = [&s.whole, &s.near, &s.window].into_iter().any(|b| b.sent.is_some());
            bands || s.run.sent.is_some() || s.hits.sent.is_some()
        })
    }
}

impl Session {
    pub(super) fn ask_sides(&mut self, scene: &mut Scene, now: f64, wake: &mut f64) {
        if scene.compare.runs.len() < 2
            && let Some(table) = self.runs.value()
        {
            // One run that a link or click named stays, and gets company.
            let mut names = scene.compare.runs.clone();
            let own = names.first().cloned().or(scene.run.clone());
            let pair = match names.is_empty() {
                true => compare::default_pair(table, own.as_deref()),
                false => compare::partner(table, &names[0]).into_iter().collect(),
            };
            names.extend(pair);
            scene.compare.runs = names;
        }
        let Some(project) = scene.project.clone() else { return };
        self.sides.arrange(&scene.compare.runs);
        for i in 0..self.sides.all.len() {
            self.ask_side(i, &project, now, wake);
        }
        let Some(v) = self.versus() else { return };
        let axis = Axis::new(scene.compare.align, &v.runs);
        let view = scene.compare.viewport(&axis);
        // The same steps and as many buckets of every run, so that buckets coincide.
        let near = v.forks.iter().flatten().min().map(|f| {
            let last = v.runs.iter().map(|d| crate::scene::last_step(d)).max().unwrap_or(0);
            [(f - compare::BEFORE).max(0), (last + 1).max(f + 1)]
        });
        for i in 0..self.sides.all.len() {
            let mut metrics: Vec<i32> = v.panels.iter().filter_map(|p| p.metrics[i]).collect();
            metrics.dedup();
            if metrics.is_empty() {
                continue;
            }
            let snapshot = Some(v.runs[i].snapshot);
            let run = v.runs[i].run.name.clone();
            let base = Key { project: project.clone(), run, snapshot, metrics, ..Key::default() };
            let side = &mut self.sides.all[i];
            if side.hits.due(&base, Pace::Now, now, wake) {
                self.seq += 1;
                side.hits.send(self.seq, base.clone(), now);
                // Only of the metrics on screen: a scan of all thousands takes half a second when cold.
                let mut q = self.query(QueryKind::Find, &base);
                q.test = Some(Test::Anomaly(Spike::default()));
                q.limit = Some(anomaly::LIMIT);
                self.send(
                    Part::Hits,
                    Ask::Query { project: project.clone(), run: base.run.clone(), query: Box::new(q) },
                );
            }
            let mut asks = vec![(Part::Whole, base.clone(), Pace::Now)];
            if let Some(range) = near {
                asks.push((Part::Near, Key { range: Some(range), ..base.clone() }, Pace::Now));
            }
            let own = axis.own(i, view);
            let side = &self.sides.all[i];
            let covered = |r: Option<[i64; 2]>| r.is_none_or(|[a, b]| a as f64 <= own.start && b as f64 >= own.end);
            let at_hand = [&side.whole, &side.near].into_iter().filter_map(|s| s.have.as_ref());
            let width = at_hand.filter(|h| covered(h.key.range)).map(|h| h.value.width).min();
            if width.is_some_and(|w| w > 1 && w as f64 > own.span() / 1024.0) {
                let held = side.window.have.as_ref().map(|h| (h.key.range, h.value.width));
                let full = axis.own(i, axis.full);
                let range = Some(window(own, full, held));
                asks.push((Part::Window, Key { range, ..base }, Pace::Settle));
            }
            for (part, key, pace) in asks {
                let side = &mut self.sides.all[i];
                let slot = match part {
                    Part::Near => &mut side.near,
                    Part::Window => &mut side.window,
                    _ => &mut side.whole,
                };
                if slot.due(&key, pace, now, wake) {
                    self.seq += 1;
                    slot.send(self.seq, key.clone(), now);
                    let mut q = self.query(QueryKind::Bands, &key);
                    q.max_buckets = if part == Part::Whole { super::BUCKETS } else { WINDOW_BUCKETS };
                    self.send(part, Ask::Query { project: key.project, run: key.run, query: Box::new(q) });
                }
            }
        }
    }

    fn send(&self, part: Part, ask: Ask) {
        self.client.ask((super::Part::Side(part), self.seq), ask);
    }

    fn ask_side(&mut self, i: usize, project: &str, now: f64, wake: &mut f64) {
        let side = &mut self.sides.all[i];
        let busy = side.is_busy();
        if side.dirty && !busy {
            let due = side.polled + REFRESH;
            if side.force_refresh || now >= due {
                side.dirty = false;
                side.force_refresh = false;
                side.round += 1;
                side.polled = now;
            } else {
                *wake = wake.min((due - now).max(0.0));
            }
        } else {
            let running = side.run.value().is_some_and(|d| d.run.state == RunState::Running);
            if running && !busy {
                if now >= side.polled + HEARTBEAT {
                    side.round += 1;
                    side.polled = now;
                }
                *wake = wake.min((side.polled + HEARTBEAT - now).max(0.0));
            }
        }
        let key = Key { project: project.into(), run: side.name.clone(), refresh: side.round, ..Key::default() };
        if side.run.due(&key, Pace::Now, now, wake) {
            self.seq += 1;
            side.polled = now;
            side.dirty = false;
            side.force_refresh = false;
            side.run.send(self.seq, key.clone(), now);
            self.send(Part::Run, Ask::Run { project: key.project, run: key.run });
        }
    }

    // --------------------------------------------------------------------------------- reading

    /// The runs being compared, once all of them are here.
    pub fn versus(&mut self) -> Option<Arc<Versus>> {
        let runs = self.sides.details()?;
        let versions: Vec<u64> = self.sides.all.iter().map(|s| s.run.version()).collect();
        let make = || {
            let forks = runs.iter().map(|d| compare::common_fork(&runs[0], d)).collect();
            let (panels, diff) = (compare::overview(&runs), compare::diff(&runs));
            Arc::new(Versus { panels, diff, forks, runs })
        };
        Some(self.sides.versus.get(0, &versions, make))
    }
    pub fn side_hits(&self, side: usize) -> &[Hit] {
        self.sides.all.get(side).and_then(|s| s.hits.value()).map_or(&[], |h| h)
    }
    /// One run's curve of a panel, for the part of the axis on screen.
    pub fn side_strip(&mut self, axis: &Axis, side: usize, p: &Panel, v: Viewport) -> Option<Arc<Strip>> {
        let metric = (*p.metrics.get(side)?)?;
        self.sides.all.get_mut(side)?.best(metric, axis.own(side, v))
    }
    /// `side` minus the baseline, from the curves on screen.
    pub fn side_delta(&mut self, axis: &Axis, side: usize, p: &Panel, v: Viewport) -> Option<Arc<Delta>> {
        let (a, b) = (self.side_strip(axis, 0, p, v)?, self.side_strip(axis, side, p, v)?);
        // The curves are kept as long as nothing about them changes, so their addresses tell.
        let inputs = [Arc::as_ptr(&a) as u64, Arc::as_ptr(&b) as u64, axis.own_step(side, 1e6).to_bits()];
        let slot = (p.metrics[0]? as u64) << 8 | side as u64;
        let make = || Arc::new(Delta::new(&a, &b, axis.own_step(side, 1.0)));
        Some(self.sides.deltas.get(slot, &inputs, make))
    }
    /// The step where `side` leaves the baseline for good. The same whatever part is on screen.
    pub fn divergence(&mut self, v: &Versus, side: usize, p: &Panel) -> Option<i64> {
        let fork = (*v.forks.get(side)?)?;
        let (a, b) = ((*p.metrics.first()?)?, (*p.metrics.get(side)?)?);
        let versions: Vec<u64> = [0, side].iter().map(|s| self.sides.all[*s].near.version()).collect();
        let strips = [(0, a), (side, b)].map(|(s, m)| self.sides.all[s].strip(Part::Near, m));
        let [Some(a), Some(b)] = strips else { return None };
        // Around a fork that is not this one's, or in different buckets, they say nothing.
        if a.width != b.width {
            return None;
        }
        let slot = (p.metrics[0]? as u64) << 8 | side as u64;
        self.sides.parts.get(slot, &versions, || compare::divergence(&a, &b, fork))
    }
}

#[cfg(test)]
mod tests {
    use super::super::tests::{drive, seeded};
    use super::*;
    use crate::{Link, link::Align};
    use std::time::Instant;
    use trk_viz_data::Client;

    const PAIR: [&str; 2] = compare::FAVORITES;

    #[test]
    fn the_favorites_are_compared_from_their_fork_on() {
        let mut s = Session::new(Client::open(seeded(), || ()).unwrap());
        let mut scene = Scene::open(Link::parse("screen=compare"));
        let start = Instant::now();
        let ready = |s: &mut Session, scene: &Scene| {
            let Some(v) = s.versus() else { return false };
            let axis = Axis::new(scene.compare.align, &v.runs);
            let view = scene.compare.viewport(&axis);
            v.panels.iter().all(|p| (0..2).all(|i| s.side_strip(&axis, i, p, view).is_some_and(|s| s.width <= 4)))
        };
        drive(&mut s, &mut scene, start, ready);
        assert_eq!(scene.compare.runs, PAIR);
        let v = s.versus().unwrap();
        let axis = Axis::new(Align::Fork, &v.runs);
        let fork = axis.fork.unwrap();
        assert_eq!(v.runs[1].parent.as_ref().unwrap().link.fork_step, fork);
        let view = scene.compare.viewport(&axis);
        assert_eq!((view.start, view.end), ((fork - 1500) as f64, (crate::scene::last_step(&v.runs[1]) + 1) as f64));

        // The configuration: four keys, of some three hundred.
        let changed: Vec<&str> = v.diff.changed.iter().map(|i| v.diff.rows[*i].key.as_str()).collect();
        assert_eq!(changed, ["optim.learning_rate", "history_parent", "checkpoint_inputs", "git_sha"]);
        assert!((250..400).contains(&v.diff.rows.len()), "{}", v.diff.rows.len());

        for p in &v.panels {
            let d = s.side_delta(&axis, 1, p, view).unwrap();
            let before: Vec<_> = d.points.iter().filter(|x| x.0 <= fork as f64).collect();
            assert!(!before.is_empty() && before.iter().all(|x| x.1 == 0.0), "{}: one history up to the fork", p.name);
        }
        let at = |s: &mut Session, name: &str| {
            let p = v.panels.iter().find(|p| p.name == name).unwrap();
            s.divergence(&v, 1, p).map(|x| x - fork)
        };
        assert_eq!(at(&mut s, "optim/learning_rate"), Some(1), "a setting changes at once");
        assert_eq!((at(&mut s, "throughput/mfu"), at(&mut s, "moe/drop_fraction")), (None, None));

        // The marker stays where it is while the view moves.
        let loss = v.panels.iter().find(|p| p.name == "train/loss").unwrap();
        let before = s.divergence(&v, 1, loss);
        scene.compare.zoom_to(Viewport::new(10_000.0, 10_400.0), &axis);
        drive(&mut s, &mut scene, start, |s, scene| {
            let view = scene.compare.viewport(&axis);
            s.side_strip(&axis, 0, loss, view).is_some_and(|s| s.width == 1)
        });
        assert_eq!(s.divergence(&v, 1, loss), before);

        // Swapping the runs keeps what is loaded and turns the difference around.
        scene.compare.reset_zoom();
        let last = |d: &Delta| d.points.last().unwrap().1;
        let old = last(&s.side_delta(&axis, 1, loss, view).unwrap());
        scene.compare.promote(1);
        s.update(&mut scene, start.elapsed().as_secs_f64());
        let v = s.versus().unwrap();
        assert_eq!(v.runs[0].run.name, PAIR[1]);
        let loss = v.panels.iter().find(|p| p.name == "train/loss").unwrap();
        assert!((last(&s.side_delta(&axis, 1, loss, view).unwrap()) + old).abs() < 1e-9);
    }

    #[test]
    fn a_missing_run_is_named_and_the_others_can_go_on() {
        let mut s = Session::new(Client::open(seeded(), || ()).unwrap());
        let mut scene = Scene::open(Link::parse("runs=marin-535b-hero,nope,marin-535b-moe-rebal"));
        let start = Instant::now();
        while s.problem(0.0).is_none() {
            s.update(&mut scene, start.elapsed().as_secs_f64());
            assert!(start.elapsed().as_secs() < 60);
            std::thread::sleep(std::time::Duration::from_millis(2));
        }
        let p = s.problem(0.0).unwrap();
        assert!(p.failure.status == 404 && p.failure.message.contains("nope"), "{p:?}");
        scene.compare.remove(1);
        drive(&mut s, &mut scene, start, |s, _| s.versus().is_some());
        let v = s.versus().unwrap();
        assert_eq!((v.runs.len(), v.forks[1]), (2, None), "strangers");
        assert_eq!(Axis::new(Align::Fork, &v.runs).align, Align::Step);
    }

    #[test]
    fn a_ledger_and_a_query_describe_the_run_on_screen() {
        let mut s = Session::new(Client::open(seeded(), || ()).unwrap());
        let mut scene = Scene::open(Link::parse("run=marin-535b-hero&ledger=1&sql=1&sql_preset=2"));
        let start = Instant::now();
        drive(&mut s, &mut scene, start, |s, _| s.health().unwrap().is_some() && s.sql().is_some());
        let h = s.health().unwrap().unwrap();
        assert_eq!((h.nans.count, h.spikes.count, h.live), (14, 3, true));
        let (rows, meta) = s.sql().unwrap().unwrap();
        assert!(rows.batch.num_rows() > 0 && meta.snapshot == Some(h.snapshot) && meta.server_us.is_some());

        // Nothing runs again by itself, and a mistake is reported beside the text.
        assert!(!scene.sql.ask);
        scene.sql.text = "DROP TABLE runs".into();
        s.update(&mut scene, start.elapsed().as_secs_f64());
        assert!(!s.sql_running());
        scene.sql.ask = true;
        while !matches!(s.sql(), Some(Err(_))) {
            s.update(&mut scene, start.elapsed().as_secs_f64());
            assert!(start.elapsed().as_secs() < 60);
            std::thread::sleep(std::time::Duration::from_millis(2));
        }
        assert_eq!((s.sql().unwrap().unwrap_err().status, s.problem(0.0)), (403, None));
        assert_eq!(scene.sql.text, "DROP TABLE runs");
    }

    #[test]
    fn health_loads_on_curves_even_when_ledger_is_closed() {
        let mut s = Session::new(Client::open(seeded(), || ()).unwrap());
        let mut scene = Scene::open(Link::parse("run=marin-535b-hero"));
        assert!(!scene.ledger);
        let start = Instant::now();
        drive(&mut s, &mut scene, start, |s, _| s.health().unwrap().is_some());
        let h = s.health().unwrap().unwrap();
        assert_eq!((h.nans.count, h.spikes.count), (14, 3));
    }
}
