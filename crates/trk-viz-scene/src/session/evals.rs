//! Loads runs, eval bands, and selected-benchmark progression curves for Screen 7 (`7:Evals`).

use super::{BUCKETS, HEARTBEAT, Key, Memo, Pace, Session, Slot};
use crate::{
    anomaly,
    evals::{self, EvalMatrix, ExactSamples, RunRef},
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

/// High-resolution buckets fetched for eval matrix columns so `@step` queries stay exact.
const EVAL_BUCKETS: u32 = 2048;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Part {
    Run,
    Bands,
    Focus,
}

#[derive(Default)]
struct EvalSide {
    key: RunRefKey,
    run: Slot<RunDetail>,
    bands: Slot<Bands>,
    focus: Slot<Bands>,
    round: u64,
    polled: f64,
    strips: Memo<Arc<Strip>>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
struct RunRefKey {
    name: String,
    at_step: Option<i64>,
}

impl From<&RunRef> for RunRefKey {
    fn from(r: &RunRef) -> Self {
        Self { name: r.name.clone(), at_step: r.at_step }
    }
}

impl EvalSide {
    fn metric_id(&self, name: &str) -> Option<i32> {
        self.run.value()?.metrics.iter().find(|m| m.name == name).map(|m| m.id.0)
    }

    fn focus_strip(&mut self, metric_name: &str) -> Option<Arc<Strip>> {
        let id = self.metric_id(metric_name)?;
        let d = self.run.value()?.clone();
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

    fn has_no_eval_metrics(&self) -> bool {
        self.run.value().is_some_and(|d| evals::eval_metric_ids(d).is_empty())
    }
}

#[derive(Default)]
pub(super) struct Evals {
    /// One slot per distinct `(run_name, at_step)` referenced by `scene.evals.runs`.
    sides: Vec<EvalSide>,
    matrix: Memo<Arc<EvalMatrix>>,
}

impl Evals {
    pub fn base(&self, runs: &[RunRef]) -> Option<&Arc<RunDetail>> {
        let key = RunRefKey::from(runs.first()?);
        self.side(&key)?.run.value()
    }

    fn arrange(&mut self, runs: &[RunRef]) {
        let mut keys: Vec<RunRefKey> = Vec::with_capacity(runs.len());
        for r in runs {
            let k = RunRefKey::from(r);
            if !keys.contains(&k) {
                keys.push(k);
            }
        }
        if self.sides.iter().map(|s| &s.key).eq(keys.iter()) {
            return;
        }
        let mut old = std::mem::take(&mut self.sides);
        self.sides = keys
            .into_iter()
            .map(|k| match old.iter().position(|s| s.key == k) {
                Some(i) => old.swap_remove(i),
                None => EvalSide { key: k, ..EvalSide::default() },
            })
            .collect();
    }

    fn side(&self, key: &RunRefKey) -> Option<&EvalSide> {
        self.sides.iter().find(|s| &s.key == key)
    }

    fn side_mut(&mut self, key: &RunRefKey) -> Option<&mut EvalSide> {
        self.sides.iter_mut().find(|s| &s.key == key)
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
            && runs.iter().all(|r| {
                let k = RunRefKey::from(r);
                self.side(&k)
                    .is_some_and(|s| s.run.have.is_some() && (s.bands.have.is_some() || s.has_no_eval_metrics()))
            })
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
        // Fetch table list so Screen 7 knows if any compared run has rollout tables.
        self.ask_table_list(&project, now, wake);

        self.evals.arrange(&scene.evals.runs);
        for i in 0..self.evals.sides.len() {
            self.ask_eval_run(i, &project, now, wake);
        }
        for i in 0..self.evals.sides.len() {
            self.ask_eval_bands(i, &project, now, wake);
        }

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
        let key = Key { project: project.into(), run: side.key.name.clone(), refresh: side.round, ..Key::default() };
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
        let at_step = self.evals.sides[i].key.at_step;
        let range = at_step.map(|s| [0, s.saturating_add(1)]);
        let key = Key {
            project: project.into(),
            run: d.run.name.clone(),
            snapshot: Some(d.snapshot),
            range,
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
        scene.evals.runs.iter().map(|r| self.evals.side(&RunRefKey::from(r))?.run.value().cloned()).collect()
    }

    /// Memoized [`EvalMatrix`] for `scene.evals.runs`.
    pub fn eval_matrix(&mut self, scene: &Scene) -> Option<Arc<EvalMatrix>> {
        let runs = self.eval_runs(scene)?;
        let mut inputs = Vec::with_capacity(runs.len() * 3 + 1);
        let mut at_steps = Vec::with_capacity(runs.len());
        let mut bands = Vec::with_capacity(runs.len());
        let mut allow_summary = Vec::with_capacity(runs.len());
        for r in &scene.evals.runs {
            let side = self.evals.side(&RunRefKey::from(r))?;
            inputs.push(side.run.version());
            inputs.push(side.bands.version());
            let mut h = DefaultHasher::new();
            r.hash(&mut h);
            inputs.push(h.finish());
            at_steps.push(r.at_step);
            bands.push(side.bands.value().cloned());
            allow_summary.push(r.at_step.is_none() && scene.snap.is_none());
        }
        inputs.push(u64::from(scene.snap.is_some()));
        let make =
            || Arc::new(EvalMatrix::build_with_options(&runs, &at_steps, &bands, &allow_summary, &ExactSamples::new()));
        Some(self.evals.matrix.get(0, &inputs, make))
    }

    /// Progression curve for column `col` on `metric_name` (2048 buckets once Focus loads).
    pub fn eval_focus_strip(&mut self, scene: &Scene, col: usize, metric_name: &str) -> Option<Arc<Strip>> {
        let key = RunRefKey::from(scene.evals.runs.get(col)?);
        self.evals.side_mut(&key)?.focus_strip(metric_name)
    }
}

#[cfg(test)]
mod tests {
    use super::super::tests::{drive, seeded};
    use super::*;
    use crate::{
        Link,
        evals::{EvalGroup, EvalSort, EvalVerdict, HeldoutStatus},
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
        assert!(m.rows.len() >= 30, "got {} rows", m.rows.len());
        assert_eq!(m.total_hash_drifts, 1, "fork has 1 drifted harness hash");

        let he = m.rows.iter().find(|r| r.metric == "eval/code/humaneval_plus").unwrap();
        assert!(he.hash_drift && he.cells[2].hash_drift && !he.cells[1].hash_drift);
        assert_eq!(he.cells[2].verdict, EvalVerdict::Loss);

        let prog = m
            .rows
            .iter()
            .find(|r| r.metric == "eval_dropless/paloma/dolma_100_programing_languages-llama3/bpb")
            .unwrap();
        assert_eq!(prog.cells[2].verdict, EvalVerdict::Loss);

        let sc = &m.scorecards[2];
        assert!(sc.wins > sc.losses && sc.losses >= 2, "{sc:?}");
        assert_eq!(sc.heldout, HeldoutStatus::Ok, "held-out domains improved without drift: {sc:?}");
        assert_eq!(sc.hash_drifts, 1);

        let worst = m.visible_rows(EvalGroup::All, EvalSort::WorstFirst);
        let top = &m.rows[worst[0]].metric;
        assert!(
            top == "eval/code/humaneval_plus"
                || top == "eval_dropless/paloma/dolma_100_programing_languages-llama3/bpb",
            "top regression was {top}"
        );

        let selected = scene.evals.selected.clone().unwrap();
        assert!(s.eval_focus_strip(&scene, 0, &selected).is_some());
        assert!(s.eval_focus_strip(&scene, 2, &selected).is_some());

        // Promoting FORK to baseline reuses loaded data and flips delta signs.
        let old_delta = he.cells[2].delta.unwrap();
        scene.evals.promote(2);
        s.update(&mut scene, start.elapsed().as_secs_f64());
        let flipped = s.eval_matrix(&scene).unwrap();
        let he2 = flipped.rows.iter().find(|r| r.metric == "eval/code/humaneval_plus").unwrap();
        assert!((he2.cells[1].delta.unwrap() + old_delta).abs() < 1e-9);
    }

    #[test]
    fn evals_at_step_never_reads_samples_logged_after_step() {
        let mut s = Session::new(Client::open(seeded(), || ()).unwrap());
        let mut scene =
            Scene::open(Link::parse("screen=evals&runs=marin-535b-hero@3000,marin-535b-hero@4000&group=math"));
        assert!(scene.compare.runs.is_empty(), "evals @step link must not pollute compare.runs");
        assert!(scene.group.is_none(), "evals group=math must not pollute Screen 2 layer group");
        let start = Instant::now();
        drive(&mut s, &mut scene, start, |s, scene| {
            s.eval_matrix(scene).is_some_and(|m| !m.rows.is_empty()) && s.is_settled(scene)
        });
        let m = s.eval_matrix(&scene).unwrap();
        let math = m.rows.iter().find(|r| r.metric == "eval/math/math_500").unwrap();
        let v_early = math.cells[0].value.unwrap();
        let v_late = math.cells[1].value.unwrap();
        assert!(v_late >= v_early, "later step should not be lower than earlier step: {v_early} vs {v_late}");
    }
}
