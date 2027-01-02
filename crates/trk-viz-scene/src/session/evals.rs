//! Loads runs, eval bands, and selected-benchmark progression curves for Screen 7 (`7:Evals`).

use super::{BUCKETS, Key, Memo, Pace, REFRESH, Session, Slot, patience};
use crate::{
    anomaly,
    evals::{self, EvalMatrix, RunRef},
    panels::Strip,
    scene::Scene,
};
use std::{
    collections::hash_map::DefaultHasher,
    hash::{Hash, Hasher},
    sync::Arc,
};
use trk_core::api::{QueryKind, RunDetail};
use trk_viz_data::{
    Answer, Ask, Failure, Meta,
    series::{Bands, Ranks},
};

/// The matrix judges noise by these curves, and the drawer shows them until its own have loaded.
const EVAL_BUCKETS: u32 = 2048;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Part {
    Run,
    Bands,
    Ends,
    Focus,
}

#[derive(Default)]
struct EvalSide {
    key: RunRef,
    run: Slot<RunDetail>,
    bands: Slot<Bands>,
    /// What [`evals::endpoint_query`] found.
    ends: Slot<Ranks>,
    focus: Slot<Bands>,
    round: u64,
    polled: f64,
    dirty: bool,
    force_refresh: bool,
    strips: Memo<Arc<Strip>>,
}

impl EvalSide {
    fn is_busy(&self) -> bool {
        self.run.sent.is_some() || self.bands.sent.is_some() || self.ends.sent.is_some() || self.focus.sent.is_some()
    }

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

    /// Why this is not the checkpoint that was asked for.
    fn error(&self) -> Option<String> {
        let d = self.run.value()?;
        // A server from before there was `?snapshot=` answers with the newest.
        if let Some(pin) = self.key.snapshot.filter(|s| *s != d.snapshot) {
            return Some(format!("asked for snapshot {pin} of '{}' and got {}", d.run.name, d.snapshot));
        }
        let step = self.key.at_step?;
        let last = evals::end_step(d);
        (step > last).then(|| format!("step {step} is past the end of '{}' (last step {last})", d.run.name))
    }
}

#[derive(Default)]
pub(super) struct Evals {
    /// One slot per distinct entry of `scene.evals.runs`.
    sides: Vec<EvalSide>,
    matrix: Memo<Arc<EvalMatrix>>,
}

impl Evals {
    pub fn base(&self, runs: &[RunRef]) -> Option<&Arc<RunDetail>> {
        self.side(runs.first()?)?.run.value()
    }

    fn arrange(&mut self, runs: &[RunRef]) {
        let mut keys: Vec<&RunRef> = Vec::with_capacity(runs.len());
        for r in runs {
            if !keys.contains(&r) {
                keys.push(r);
            }
        }
        if self.sides.iter().map(|s| &s.key).eq(keys.iter().copied()) {
            return;
        }
        let mut old = std::mem::take(&mut self.sides);
        self.sides = keys
            .into_iter()
            .map(|k| {
                // Pinning what is on screen leaves it there, and so does letting go of it.
                let holds = |s: &EvalSide| k.snapshot.is_none() || s.run.value().map(|d| d.snapshot) == k.snapshot;
                let same = |s: &EvalSide| (&s.key.name, s.key.at_step) == (&k.name, k.at_step) && holds(s);
                let have = old.iter().position(|s| s.key == *k).or_else(|| old.iter().position(same));
                EvalSide { key: k.clone(), ..have.map(|i| old.swap_remove(i)).unwrap_or_default() }
            })
            .collect();
    }

    fn side(&self, key: &RunRef) -> Option<&EvalSide> {
        self.sides.iter().find(|s| &s.key == key)
    }

    fn side_mut(&mut self, key: &RunRef) -> Option<&mut EvalSide> {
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
            Part::Ends => file!(ends, Ranks),
            Part::Focus => file!(focus, Bands),
        }
    }

    pub fn retry(&mut self) {
        for s in &mut self.sides {
            (s.run.failed, s.bands.failed, s.ends.failed, s.focus.failed) = (None, None, None, None);
        }
    }

    pub fn on_tick(&mut self, tick: &trk_core::watch::RunTick) {
        for side in &mut self.sides {
            if side.key.name == tick.run
                && side.key.at_step.is_none()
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
    }

    pub fn failure(&self) -> Option<(&Failure, f64)> {
        self.sides.iter().find_map(|s| {
            s.run
                .failed
                .as_ref()
                .or(s.bands.failed.as_ref())
                .or(s.ends.failed.as_ref())
                .or(s.focus.failed.as_ref())
                .map(|f| (&f.1, f.2))
        })
    }

    pub fn is_complete(&self, runs: &[RunRef]) -> bool {
        !runs.is_empty()
            && runs.iter().all(|r| {
                self.side(r).is_some_and(|s| {
                    s.run.have.is_some()
                        && (s.error().is_some()
                            || s.has_no_eval_metrics()
                            || (s.bands.have.is_some() && s.ends.have.is_some()))
                })
            })
    }

    pub fn is_loading(&self) -> bool {
        self.sides
            .iter()
            .any(|s| s.run.sent.is_some() || s.bands.sent.is_some() || s.focus.sent.is_some() || s.ends.sent.is_some())
    }
}

impl Session {
    pub(super) fn ask_evals(&mut self, scene: &mut Scene, now: f64, wake: &mut f64) {
        if !scene.evals.errors.is_empty() {
            return;
        }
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
        for i in 0..self.evals.sides.len() {
            self.ask_eval_ends(i, &project, now, wake);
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
        let live = side.run.value().filter(|_| side.key.snapshot.is_none());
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
        } else if let Some(patience) = live.map(|d| patience(d))
            && !busy
        {
            if now >= side.polled + patience {
                side.round += 1;
                side.polled = now;
            }
            *wake = wake.min((side.polled + patience - now).max(0.0));
        }
        let key = Key {
            project: project.into(),
            run: side.key.name.clone(),
            snapshot: side.key.snapshot,
            refresh: side.round,
            ..Key::default()
        };
        if side.run.due(&key, Pace::Now, now, wake) {
            self.seq += 1;
            side.polled = now;
            side.dirty = false;
            side.force_refresh = false;
            side.run.send(self.seq, key.clone(), now);
            self.send_eval(Part::Run, Ask::Run { project: key.project, run: key.run, snapshot: key.snapshot });
        }
    }

    fn ask_eval_bands(&mut self, i: usize, project: &str, now: f64, wake: &mut f64) {
        if self.evals.sides[i].error().is_some() {
            return;
        }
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

    fn ask_eval_ends(&mut self, i: usize, project: &str, now: f64, wake: &mut f64) {
        let side = &mut self.evals.sides[i];
        let Some(d) = side.run.value().cloned() else { return };
        if side.error().is_some() || side.has_no_eval_metrics() {
            return;
        }
        let q = evals::endpoint_query(&d, side.key.at_step);
        let key = Key {
            project: project.into(),
            run: d.run.name.clone(),
            snapshot: q.snapshot,
            range: q.step_range,
            metrics: evals::eval_metric_ids(&d),
            ..Key::default()
        };
        if side.ends.due(&key, Pace::Now, now, wake) {
            self.seq += 1;
            side.ends.send(self.seq, key.clone(), now);
            self.send_eval(Part::Ends, Ask::Query { project: key.project, run: key.run, query: Box::new(q) });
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

    /// Pins every column to what it shows now, or lets them all follow their runs again.
    pub fn toggle_eval_pin(&self, scene: &mut Scene) {
        if scene.evals.is_pinned() {
            scene.evals.runs.iter_mut().for_each(|r| r.snapshot = None);
        } else if let Some(shown) = self.eval_snapshots(scene) {
            scene.evals.runs.iter_mut().zip(shown).for_each(|(r, s)| r.snapshot = Some(s));
        }
    }

    /// Validation errors for Screen 7 (malformed `run@step`, `@step` past the end of a run, another snapshot).
    pub fn evals_errors(&self, scene: &Scene) -> Vec<String> {
        let mut errs = scene.evals.errors.clone();
        for r in &scene.evals.runs {
            if let Some(side) = self.evals.side(r)
                && let Some(e) = side.error()
            {
                errs.push(e);
            }
        }
        errs
    }

    /// Loaded `RunDetail` for each column in `scene.evals.runs`, once all are present.
    pub fn eval_runs(&self, scene: &Scene) -> Option<Vec<Arc<RunDetail>>> {
        if !self.evals_errors(scene).is_empty() || scene.evals.runs.is_empty() {
            return None;
        }
        scene.evals.runs.iter().map(|r| self.evals.side(r)?.run.value().cloned()).collect()
    }

    /// Per-column snapshot numbers for the runs currently loaded on Screen 7 (for `[Copy MCP]`).
    pub fn eval_snapshots(&self, scene: &Scene) -> Option<Vec<i64>> {
        let runs = self.eval_runs(scene)?;
        Some(runs.iter().map(|d| d.snapshot).collect())
    }

    /// Memoized [`EvalMatrix`] for `scene.evals.runs`.
    pub fn eval_matrix(&mut self, scene: &Scene) -> Option<Arc<EvalMatrix>> {
        if !self.evals_errors(scene).is_empty() {
            return None;
        }
        let runs = self.eval_runs(scene)?;
        let Evals { sides: loaded, matrix } = &mut self.evals;
        let mut inputs = Vec::with_capacity(runs.len() * 4);
        let mut sides = Vec::with_capacity(runs.len());
        for r in &scene.evals.runs {
            let side = loaded.iter().find(|s| s.key == *r)?;
            let mut h = DefaultHasher::new();
            r.hash(&mut h);
            inputs.extend([side.run.version(), side.bands.version(), side.ends.version(), h.finish()]);
            sides.push(side);
        }
        let make = || {
            let at_steps: Vec<_> = scene.evals.runs.iter().map(|r| r.at_step).collect();
            let ends: Vec<_> =
                sides.iter().map(|s| s.ends.value().map(|r| evals::endpoints(r)).unwrap_or_default()).collect();
            Arc::new(EvalMatrix::build(&runs, &at_steps, &ends, sides[0].bands.value().map(|b| &**b)))
        };
        Some(matrix.get(0, &inputs, make))
    }

    /// Progression curve for column `col` on `metric_name` (2048 buckets once Focus loads).
    pub fn eval_focus_strip(&mut self, scene: &Scene, col: usize, metric_name: &str) -> Option<Arc<Strip>> {
        self.evals.side_mut(scene.evals.runs.get(col)?)?.focus_strip(metric_name)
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
    fn pinning_keeps_what_is_on_screen_and_the_link_says_so() {
        let mut s = Session::new(Client::open(seeded(), || ()).unwrap());
        let mut scene = Scene::open(Link::parse("screen=evals&runs=marin-535b-v2-parent,marin-535b-hero@4000"));
        let start = Instant::now();
        let settled = |s: &mut Session, scene: &Scene| s.eval_matrix(scene).is_some() && s.is_settled(scene);
        drive(&mut s, &mut scene, start, settled);
        let (live, shown) = (s.eval_matrix(&scene).unwrap(), s.eval_snapshots(&scene).unwrap());
        assert_ne!(shown[0], shown[1]);

        s.toggle_eval_pin(&mut scene);
        s.update(&mut scene, start.elapsed().as_secs_f64());
        assert_eq!(s.eval_matrix(&scene).as_deref(), Some(&*live), "not fetched again first");
        drive(&mut s, &mut scene, start, settled);
        assert_eq!(s.eval_matrix(&scene).as_deref(), Some(&*live));
        assert_eq!(scene.link().snaps, shown.iter().map(i64::to_string).collect::<Vec<_>>());

        s.toggle_eval_pin(&mut scene);
        assert!(!scene.evals.is_pinned() && scene.link().snaps.is_empty());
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

    #[test]
    fn evals_screen_rejects_malformed_and_out_of_range_run_refs() {
        let mut bad_link = Scene::open(Link::parse("screen=evals&runs=long@oops,other,exp"));
        assert!(!bad_link.evals.errors.is_empty(), "malformed run@step must produce an error");
        assert!(bad_link.evals.runs.is_empty(), "must not silently promote `other` to baseline");
        bad_link.evals.add(RunRef::new("marin-535b-v2-parent", None));
        assert!(bad_link.evals.errors.is_empty(), "adding a valid run must clear stale link errors");

        let mut s = Session::new(Client::open(seeded(), || ()).unwrap());
        let mut scene = Scene::open(Link::parse("screen=evals&runs=marin-535b-hero@99999999,marin-535b-v2-parent"));
        let start = Instant::now();
        drive(&mut s, &mut scene, start, |s, scene| !s.evals_errors(scene).is_empty() && s.is_settled(scene));
        let errs = s.evals_errors(&scene);
        assert!(errs.iter().any(|e| e.contains("past the end")), "expected out-of-range error, got {errs:?}");
        assert!(s.eval_matrix(&scene).is_none(), "must not return a matrix for out-of-range @step");
    }

    #[test]
    fn evals_screen_resolves_exact_step_and_verdict_past_4m_steps() {
        use trk_core::{AttemptSpec, WriterSpec, api::CreateRun};
        use trk_store::{Mode, Store, StoreConfig};

        let dir = tempfile::tempdir().unwrap();
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let store = Store::open(StoreConfig::new(Mode::File, dir.path())).await.unwrap();
            let proj = store.runs.ensure_project("p", "p").await.unwrap().id;
            let metric = "eval/core/mmlu_5shot";

            let make = |name: &str| {
                let store = &store;
                let name = name.to_owned();
                async move {
                    let run = trk_core::RunId(
                        store.create_run(proj, CreateRun { name, ..CreateRun::default() }).await.unwrap().run_id,
                    );
                    let att = store.create_attempt(run, AttemptSpec::default()).await.unwrap().attempt_id;
                    let w0 = store
                        .runs
                        .register_writer(
                            run,
                            &WriterSpec { label: "w0".into(), rank: Some(0), ..WriterSpec::default() },
                        )
                        .await
                        .unwrap()
                        .id
                        .0;
                    let w1 = store
                        .runs
                        .register_writer(
                            run,
                            &WriterSpec { label: "w1".into(), rank: Some(1), ..WriterSpec::default() },
                        )
                        .await
                        .unwrap()
                        .id
                        .0;
                    (run, att, w0, w1)
                }
            };
            let append = |run, att, writer, seq: i64, pts: &[(i64, f64)]| {
                let store = &store;
                let steps: Vec<i64> = pts.iter().map(|(s, _)| *s).collect();
                let values: Vec<f64> = pts.iter().map(|(_, v)| *v).collect();
                let body = serde_json::from_value(serde_json::json!({
                    "attempt": att,
                    "writer": writer,
                    "seq": seq,
                    "series": [{ "metric": metric, "steps": steps, "values": values }]
                }))
                .unwrap();
                async move {
                    store.append_json(proj, run, body).await.unwrap();
                }
            };

            let (b_run, b_att, b_w0, _) = make("base").await;
            append(b_run, b_att, b_w0, 1, &[(0, 30.0), (4_301_800, 30.0)]).await;

            // Run 1: single writer past 4,194,304 steps, final bucket starts at 4,300,800 (width 4096),
            // last eval in first half of bucket at 4,301,800 drops to 5 (peak 60 at 4,300,800).
            let (s_run, s_att, s_w0, _) = make("long1").await;
            append(s_run, s_att, s_w0, 1, &[(0, 60.0), (4_300_800, 60.0), (4_301_300, 60.0), (4_301_800, 5.0)]).await;

            // Run 2: two writers past 4,194,304 steps; writer 0 ends with 90 at 4,301,800 while
            // writer 1 stopped at 4,301,300 with 5 -> exact last step 4,301,800 is 90 (Win vs 30).
            let (t_run, t_att, t_w0, t_w1) = make("long2").await;
            append(t_run, t_att, t_w0, 1, &[(0, 60.0), (4_300_800, 60.0), (4_301_800, 90.0)]).await;
            append(t_run, t_att, t_w1, 1, &[(0, 5.0), (4_300_800, 5.0), (4_301_300, 5.0)]).await;
        });

        let mut s = Session::new(Client::open(dir.path(), || ()).unwrap());
        let mut scene = Scene::open(Link::parse("screen=evals&runs=base,long1,long2"));
        let start = Instant::now();
        drive(&mut s, &mut scene, start, |s, scene| {
            s.eval_matrix(scene).is_some_and(|m| !m.rows.is_empty()) && s.is_settled(scene)
        });
        let m = s.eval_matrix(&scene).unwrap();
        assert_eq!(m.columns[1].step, Some(4_301_800), "long1 step must be 4,301,800: {:?}", m.columns[1]);
        assert_eq!(m.columns[2].step, Some(4_301_800), "long2 step must be 4,301,800: {:?}", m.columns[2]);
        let row = m.rows.iter().find(|r| r.metric == "eval/core/mmlu_5shot").unwrap();
        assert_eq!(row.cells[1].value, Some(5.0));
        assert_eq!(row.cells[1].verdict, EvalVerdict::Loss);
        assert_eq!(row.cells[2].value, Some(90.0), "long2 must see writer 0's 90 at 4,301,800: {:?}", row.cells[2]);
        assert_eq!(row.cells[2].verdict, EvalVerdict::Win);
    }
}
