//! Loads runs, eval bands, and selected-benchmark progression curves for Screen 7 (`7:Evals`).

use super::{BUCKETS, HEARTBEAT, Key, Memo, Pace, Session, Slot};
use crate::{
    anomaly,
    compare::{Axis, Delta},
    evals::{self, EvalMatrix, RunRef},
    panels::Strip,
    scene::Scene,
};
use std::{
    collections::hash_map::DefaultHasher,
    hash::{Hash, Hasher},
    sync::Arc,
};
use trk_core::{
    RunState,
    api::{QueryKind, RunDetail},
};
use trk_viz_data::{Answer, Ask, Failure, Meta, series::Bands};

/// Buckets fetched for the overview eval matrix across all eval benchmarks.
const EVAL_BUCKETS: u32 = 256;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Part {
    Run,
    Bands,
    Focus,
}

#[derive(Default)]
struct EvalSide {
    name: String,
    run: Slot<RunDetail>,
    bands: Slot<Bands>,
    focus: Slot<Bands>,
    round: u64,
    polled: f64,
    strips: Memo<Arc<Strip>>,
}

impl EvalSide {
    fn metric_id(&self, name: &str) -> Option<i32> {
        self.run.value()?.metrics.iter().find(|m| m.name == name).map(|m| m.id.0)
    }

    fn focus_strip(&mut self, metric_name: &str) -> Option<Arc<Strip>> {
        let id = self.metric_id(metric_name)?;
        let d = self.run.value()?.clone();
        // Prefer the 2048-bucket focus curve when loaded for this metric; fall back to matrix bands.
        let use_focus = self.focus.have.as_ref().is_some_and(|h| h.key.metrics.first() == Some(&id));
        let (bands, ver, tag) = if use_focus {
            let h = self.focus.have.as_ref()?;
            (&h.value, h.version, 1u64)
        } else {
            let h = self.bands.have.as_ref()?;
            (&h.value, h.version, 0u64)
        };
        let slot = (id as u64) << 1 | tag;
        let make = || Arc::new(Strip::build(bands, id, &[], |a| anomaly::abandoned_from(&d, a)));
        Some(self.strips.get(slot, &[ver], make))
    }
}

#[derive(Default)]
pub(super) struct Evals {
    /// One slot per distinct run name referenced by `scene.evals.runs`.
    sides: Vec<EvalSide>,
    matrix: Memo<Arc<EvalMatrix>>,
    deltas: Memo<Arc<Delta>>,
}

impl Evals {
    pub fn base(&self, runs: &[RunRef]) -> Option<&Arc<RunDetail>> {
        let name = runs.first()?.name.as_str();
        self.sides.iter().find(|s| s.name == name)?.run.value()
    }

    fn arrange(&mut self, runs: &[RunRef]) {
        let mut names: Vec<&str> = Vec::with_capacity(runs.len());
        for r in runs {
            if !names.contains(&r.name.as_str()) {
                names.push(&r.name);
            }
        }
        if self.sides.iter().map(|s| s.name.as_str()).eq(names.iter().copied()) {
            return;
        }
        let mut old = std::mem::take(&mut self.sides);
        self.sides = names
            .into_iter()
            .map(|n| match old.iter().position(|s| s.name == n) {
                Some(i) => old.swap_remove(i),
                None => EvalSide { name: n.to_owned(), ..EvalSide::default() },
            })
            .collect();
    }

    fn side(&self, name: &str) -> Option<&EvalSide> {
        self.sides.iter().find(|s| s.name == name)
    }

    fn side_mut(&mut self, name: &str) -> Option<&mut EvalSide> {
        self.sides.iter_mut().find(|s| s.name == name)
    }

    pub fn receive(&mut self, part: Part, seq: u64, meta: Meta, answer: Result<Answer, Failure>, now: f64) {
        macro_rules! file {
            ($slot:ident, $kind:ident $(, $open:tt)?) => {{
                let of = |s: &&mut EvalSide| s.$slot.sent.as_ref().is_some_and(|q| q.0 == seq);
                if let Some(side) = self.sides.iter_mut().find(of) {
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
            Part::Bands => file!(bands, Bands),
            Part::Focus => file!(focus, Bands),
        }
    }

    pub fn retry(&mut self) {
        for s in &mut self.sides {
            (s.run.failed, s.bands.failed, s.focus.failed) = (None, None, None);
        }
    }

    pub fn failure(&self) -> Option<(&Failure, f64)> {
        self.sides.iter().find_map(|s| {
            s.run.failed.as_ref().or(s.bands.failed.as_ref()).or(s.focus.failed.as_ref()).map(|f| (&f.1, f.2))
        })
    }

    pub fn is_complete(&self, runs: &[RunRef]) -> bool {
        !runs.is_empty()
            && runs.iter().all(|r| self.side(&r.name).is_some_and(|s| s.run.have.is_some() && s.bands.have.is_some()))
    }

    pub fn is_loading(&self) -> bool {
        self.sides.iter().any(|s| s.run.sent.is_some() || s.bands.sent.is_some() || s.focus.sent.is_some())
    }
}

impl Session {
    pub(super) fn ask_evals(&mut self, scene: &mut Scene, now: f64, wake: &mut f64) {
        if scene.evals.runs.is_empty()
            && let Some(table) = self.runs.value()
        {
            scene.evals.runs = evals::default_runs(table, scene.run.as_deref());
            scene.evals.normalize_base();
        }
        let Some(project) = scene.project.clone() else { return };
        // Fetch table list so Screen 7 knows if rollout tables exist for `[Inspect Failed Rollouts →]`.
        self.ask_table_list(&project, now, wake);

        self.evals.arrange(&scene.evals.runs);
        for i in 0..self.evals.sides.len() {
            self.ask_eval_run(i, &project, now, wake);
        }
        for i in 0..self.evals.sides.len() {
            self.ask_eval_bands(i, &project, now, wake);
        }

        // Default the selected benchmark once the matrix has rows.
        if let Some(m) = self.eval_matrix(scene) {
            let valid = scene.evals.selected.as_deref().is_some_and(|sel| m.rows.iter().any(|r| r.metric == sel));
            if !valid {
                let pick = m
                    .visible_rows(scene.evals.group, scene.evals.sort)
                    .first()
                    .and_then(|&idx| m.rows.get(idx))
                    .or_else(|| m.rows.first())
                    .map(|r| r.metric.clone());
                scene.evals.selected = pick;
            }
        }

        if scene.evals.drawer
            && let Some(bench) = scene.evals.selected.clone()
        {
            for i in 0..self.evals.sides.len() {
                self.ask_eval_focus(i, &project, &bench, now, wake);
            }
        }
    }

    fn send_eval(&self, part: Part, ask: Ask) {
        self.client.ask((super::Part::Eval(part), self.seq), ask);
    }

    fn ask_eval_run(&mut self, i: usize, project: &str, now: f64, wake: &mut f64) {
        let side = &mut self.evals.sides[i];
        let running = side.run.value().is_some_and(|d| d.run.state == RunState::Running);
        if running && side.run.sent.is_none() {
            if now >= side.polled + HEARTBEAT {
                side.round += 1;
                side.polled = now;
            }
            *wake = wake.min((side.polled + HEARTBEAT - now).max(0.0));
        }
        let key = Key { project: project.into(), run: side.name.clone(), refresh: side.round, ..Key::default() };
        if side.run.due(&key, Pace::Now, now, wake) {
            self.seq += 1;
            side.polled = now;
            side.run.send(self.seq, key.clone(), now);
            self.send_eval(Part::Run, Ask::Run { project: key.project, run: key.run });
        }
    }

    fn ask_eval_bands(&mut self, i: usize, project: &str, now: f64, wake: &mut f64) {
        let Some(d) = self.evals.sides[i].run.value().cloned() else { return };
        let metrics = evals::eval_metric_ids(&d);
        if metrics.is_empty() {
            return;
        }
        let key = Key {
            project: project.into(),
            run: d.run.name.clone(),
            snapshot: Some(d.snapshot),
            metrics,
            ..Key::default()
        };
        let side = &mut self.evals.sides[i];
        if side.bands.due(&key, Pace::Now, now, wake) {
            self.seq += 1;
            side.bands.send(self.seq, key.clone(), now);
            let mut q = self.query(QueryKind::Bands, &key);
            q.max_buckets = EVAL_BUCKETS;
            self.send_eval(Part::Bands, Ask::Query { project: key.project, run: key.run, query: Box::new(q) });
        }
    }

    fn ask_eval_focus(&mut self, i: usize, project: &str, bench: &str, now: f64, wake: &mut f64) {
        let Some(d) = self.evals.sides[i].run.value().cloned() else { return };
        let Some(id) = d.metrics.iter().find(|m| m.name == bench).map(|m| m.id.0) else { return };
        let key = Key {
            project: project.into(),
            run: d.run.name.clone(),
            snapshot: Some(d.snapshot),
            metrics: vec![id],
            ..Key::default()
        };
        let side = &mut self.evals.sides[i];
        if side.focus.due(&key, Pace::Now, now, wake) {
            self.seq += 1;
            side.focus.send(self.seq, key.clone(), now);
            let mut q = self.query(QueryKind::Bands, &key);
            q.max_buckets = BUCKETS;
            self.send_eval(Part::Focus, Ask::Query { project: key.project, run: key.run, query: Box::new(q) });
        }
    }

    // --------------------------------------------------------------------------------- reading

    /// Loaded `RunDetail` for each column in `scene.evals.runs`, once all are present.
    pub fn eval_runs(&self, scene: &Scene) -> Option<Vec<Arc<RunDetail>>> {
        if scene.evals.runs.is_empty() {
            return None;
        }
        scene.evals.runs.iter().map(|r| self.evals.side(&r.name)?.run.value().cloned()).collect()
    }

    /// Memoized [`EvalMatrix`] for `scene.evals.runs`.
    pub fn eval_matrix(&mut self, scene: &Scene) -> Option<Arc<EvalMatrix>> {
        let runs = self.eval_runs(scene)?;
        let mut inputs = Vec::with_capacity(runs.len() * 3);
        let mut at_steps = Vec::with_capacity(runs.len());
        let mut bands = Vec::with_capacity(runs.len());
        for r in &scene.evals.runs {
            let side = self.evals.side(&r.name)?;
            inputs.push(side.run.version());
            inputs.push(side.bands.version());
            let mut h = DefaultHasher::new();
            r.hash(&mut h);
            inputs.push(h.finish());
            at_steps.push(r.at_step);
            bands.push(side.bands.value().cloned());
        }
        let make = || Arc::new(EvalMatrix::build(&runs, &at_steps, &bands));
        Some(self.evals.matrix.get(0, &inputs, make))
    }

    /// Progression curve for column `col` on `metric_name` (2048 buckets once Focus loads, 256 until then).
    pub fn eval_focus_strip(&mut self, scene: &Scene, col: usize, metric_name: &str) -> Option<Arc<Strip>> {
        let name = scene.evals.runs.get(col)?.name.clone();
        self.evals.side_mut(&name)?.focus_strip(metric_name)
    }

    /// Difference curve `col - baseline` for the selected benchmark in the progression drawer.
    pub fn eval_focus_delta(
        &mut self,
        scene: &Scene,
        axis: &Axis,
        col: usize,
        metric_name: &str,
    ) -> Option<Arc<Delta>> {
        let a = self.eval_focus_strip(scene, 0, metric_name)?;
        let b = self.eval_focus_strip(scene, col, metric_name)?;
        let inputs = [Arc::as_ptr(&a) as u64, Arc::as_ptr(&b) as u64, axis.own_step(col, 1e6).to_bits()];
        let mut h = DefaultHasher::new();
        metric_name.hash(&mut h);
        let slot = (h.finish() << 4) | (col as u64 & 0xf);
        let make = || Arc::new(Delta::new(&a, &b, axis.own_step(col, 1.0)));
        Some(self.evals.deltas.get(slot, &inputs, make))
    }
}

#[cfg(test)]
mod tests {
    use super::super::tests::{drive, seeded};
    use super::*;
    use crate::{
        Link,
        evals::{EvalGroup, EvalSort, EvalVerdict},
        link::Screen,
    };
    use std::time::Instant;
    use trk_viz_data::Client;

    #[test]
    fn evals_screen_loads_marin_triple_with_regressions_and_drift() {
        let mut s = Session::new(Client::open(seeded(), || ()).unwrap());
        let mut scene = Scene::open(Link::parse("screen=evals"));
        let start = Instant::now();
        drive(&mut s, &mut scene, start, |s, scene| {
            s.eval_matrix(scene).is_some_and(|m| !m.rows.is_empty()) && s.is_settled(scene) && s.knows_files()
        });

        assert_eq!(scene.evals.runs.iter().map(|r| r.name.as_str()).collect::<Vec<_>>(), evals::FAVORITES);
        let m = s.eval_matrix(&scene).unwrap();
        // 8 new benchmarks + 22 Paloma dropless + 8 uncheatable = 38 eval rows (no timing, no shadowed /loss).
        assert!(m.rows.len() >= 30, "got {} rows", m.rows.len());
        assert_eq!(m.total_hash_drifts, 1, "fork has 1 drifted harness hash");

        // Verify humaneval_plus regressed and drifted on FORK (col 2).
        let he = m.rows.iter().find(|r| r.metric == "eval/code/humaneval_plus").unwrap();
        assert!(he.hash_drift && he.cells[2].hash_drift && !he.cells[1].hash_drift);
        assert_eq!(he.cells[2].verdict, EvalVerdict::Loss);

        // Verify dolma_100_programing_languages regressed on FORK (col 2).
        let prog = m
            .rows
            .iter()
            .find(|r| r.metric == "eval_dropless/paloma/dolma_100_programing_languages-llama3/bpb")
            .unwrap();
        assert_eq!(prog.cells[2].verdict, EvalVerdict::Loss);

        // Overall scorecard on FORK still shows strong net wins and held-out ok!
        let sc = &m.scorecards[2];
        assert!(sc.wins > sc.losses && sc.losses >= 2, "{sc:?}");
        assert!(sc.heldout_ok, "held-out domains improved without drift: {sc:?}");
        assert_eq!(sc.hash_drifts, 1);

        // Worst-first surfaces one of the two planted regressions at the very top.
        let worst = m.visible_rows(EvalGroup::All, EvalSort::WorstFirst);
        let top = &m.rows[worst[0]].metric;
        assert!(
            top == "eval/code/humaneval_plus"
                || top == "eval_dropless/paloma/dolma_100_programing_languages-llama3/bpb",
            "top regression was {top}"
        );

        // Progression drawer loads 2048-bucket Focus curves and rollout table awareness works.
        let selected = scene.evals.selected.clone().unwrap();
        assert!(s.eval_focus_strip(&scene, 0, &selected).is_some());
        assert!(s.eval_focus_strip(&scene, 2, &selected).is_some());
        assert!(!s.runs_with(Screen::Rollouts).is_empty(), "Screen 7 sees rollout tables for handoff");

        // Promoting FORK to baseline reuses loaded data and flips delta signs.
        let old_delta = he.cells[2].delta.unwrap();
        scene.evals.promote(2);
        s.update(&mut scene, start.elapsed().as_secs_f64());
        let flipped = s.eval_matrix(&scene).unwrap();
        let he2 = flipped.rows.iter().find(|r| r.metric == "eval/code/humaneval_plus").unwrap();
        // Column 1 is now the old baseline (parent), so delta is negated.
        assert!((he2.cells[1].delta.unwrap() + old_delta).abs() < 1e-9);
    }
}
