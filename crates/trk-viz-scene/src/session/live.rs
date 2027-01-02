//! Sessions beside a run that changes: what a client that stays open shows has to be what one that
//! opens now does. The clock is the test's own.

use super::*;
use crate::{Link, link::Align};
use std::{
    path::Path,
    sync::mpsc,
    time::{Duration, Instant},
};
use trk_core::{
    AttemptSpec, ProjectId, RunId, RunRecordV4, SchemaOrPlacementSpec, SummaryValues, WriterSpec,
    api::{AttemptCreated, CreateRun, PatchRun, RunsTableQuery},
    rollout::{Rollout, RolloutUpload},
};
use trk_store::{Mode, Store, StoreConfig, catalog::Op};
use trk_viz_data::{Filter, Sort};

/// A server with the run `tail` in project `live`.
struct Lab {
    rt: tokio::runtime::Runtime,
    server: trk_server::Running,
    dir: tempfile::TempDir,
    project: ProjectId,
    run: RunId,
}

impl Lab {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
        let options = trk_server::Options { listen: ([127, 0, 0, 1], 0).into(), ..trk_server::Options::default() };
        let server = rt.block_on(trk_server::start(StoreConfig::new(Mode::File, dir.path()), options)).unwrap();
        let project = rt.block_on(server.store.runs.ensure_project("lab", "live")).unwrap().id;
        let mut lab = Self { rt, server, dir, project, run: RunId(0) };
        lab.run = lab.create("tail");
        lab
    }
    fn store(&self) -> &Arc<Store> {
        &self.server.store
    }
    fn create(&self, name: &str) -> RunId {
        let req = CreateRun { name: name.into(), ..CreateRun::default() };
        RunId(self.rt.block_on(self.store().create_run(self.project, req)).unwrap().run_id)
    }
    fn state(&self, state: RunState) {
        let patch = PatchRun { state: Some(state), ..PatchRun::default() };
        self.rt.block_on(self.store().patch_run(self.run, patch, None)).unwrap();
    }
    fn attempt(&self, resume_step: Option<i64>) -> AttemptCreated {
        let spec = AttemptSpec { resume_step, ..AttemptSpec::default() };
        self.rt.block_on(self.store().create_attempt(self.run, spec)).unwrap()
    }
    /// The attempt's number as the loss at every step. Returns the run's snapshot after it.
    fn log(&self, a: &AttemptCreated, steps: std::ops::Range<i64>) -> i64 {
        self.rt.block_on(async {
            let spec = WriterSpec { label: "trainer".into(), ..WriterSpec::default() };
            let writer = self.store().runs.register_writer(self.run, &spec).await.unwrap().id.0;
            let steps: Vec<_> = steps.collect();
            let values = vec![a.attempt_number as f64; steps.len()];
            let series = serde_json::json!([{"metric": "loss", "steps": steps, "values": values}]);
            let body = serde_json::json!({"attempt": a.attempt_id, "writer": writer, "seq": a.attempt_number, "series": series});
            let body = serde_json::from_value(body).unwrap();
            self.store().append_json(self.project, self.run, body).await.unwrap();
            self.store().metrics.head(self.run).await.unwrap()
        })
    }
    /// An attempt that goes on from where `steps` begin, and logs them.
    fn resume(&self, steps: std::ops::Range<i64>) -> i64 {
        self.log(&self.attempt(Some(steps.start)), steps)
    }
    /// `count` episodes at step 10 that all say `text`, and at step 5 one that passed.
    fn answer(&self, run: RunId, text: &str, count: i64) {
        let episode = |id, reward| Rollout {
            episode_id: id,
            prompt: "Answer".into(),
            completion: text.into(),
            verifier: format!("judge_{text}"),
            reward,
            ..Rollout::default()
        };
        for (step, episodes) in [(5, vec![episode(7, 1.0)]), (10, (1..=count).map(|id| episode(id, 0.0)).collect())] {
            let up = RolloutUpload { step, max_tokens: None, episodes };
            self.rt.block_on(self.store().put_rollouts(run, up)).unwrap();
        }
    }
    fn read(&self, run: &str) -> Tab {
        let view = format!("project=live&screen=rollouts&run={run}&step=10&ep=1");
        let mut t = Tab { s: Session::new(self.http()), scene: Scene::open(Link::parse(&view)) };
        t.drive(0.0, |_| true);
        t.drive(0.1, |t| t.s.counterpart(10, 1).is_some());
        t
    }
    fn http(&self) -> Client<Tag> {
        Client::http(&format!("http://{}", self.server.addr), None, || ())
    }
    fn open(&self, view: &str) -> Tab {
        Tab::open(self.http(), view)
    }
    /// Stops the server and leaves its directory.
    fn stop(self) -> tempfile::TempDir {
        self.rt.block_on(self.server.stop()).unwrap();
        self.dir
    }
}

struct Tab {
    s: Session,
    scene: Scene,
}

impl Tab {
    fn open(client: Client<Tag>, view: &str) -> Self {
        let scene = Scene::open(Link::parse(&format!("project=live&run=tail&screen=run&{view}")));
        let mut tab = Self { s: Session::new(client), scene };
        tab.drive(0.0, |t| t.s.detail().is_some() && t.s.hits_loaded());
        tab
    }
    fn update(&mut self, now: f64) -> f64 {
        self.s.update(&mut self.scene, now)
    }
    /// At `now`, until nothing more is on its way and `done`.
    fn drive(&mut self, now: f64, done: impl Fn(&Self) -> bool) {
        let start = Instant::now();
        loop {
            self.update(now);
            assert_eq!(self.s.problem(now), None);
            if !self.s.is_loading() && self.s.delta.is_none() && done(self) {
                return;
            }
            assert!(start.elapsed().as_secs() < 20, "nothing happened");
            std::thread::sleep(Duration::from_millis(2));
        }
    }
    /// The episodes on the list, and what the first one's verifier, transcript and counterpart say.
    fn episode(&self) -> (usize, String, String, String) {
        let page = self.s.page().unwrap();
        let text = self.s.transcript(10, 1).map(|e| e.rollout.completion.clone());
        let healthy = self.s.counterpart(10, 1).flatten().map(|h| h.episode.rollout.completion.clone());
        let verifier = page.episodes[0].rollout.verifier.clone();
        (page.episodes.len(), verifier, text.unwrap_or_default(), healthy.unwrap_or_default())
    }
    fn head(&self) -> Option<i64> {
        self.s.snapshot(&self.scene)
    }
    /// The loss in view: first and last step, how many, the highest attempt's, and abandoned attempts.
    fn curve(&mut self) -> (i64, i64, usize, f64, usize) {
        let v = self.scene.viewport(self.s.detail().unwrap());
        let Some(strip) = self.s.panels().first().and_then(|p| self.s.strip(p.metric, v)) else {
            return (-1, -1, 0, 0.0, 0);
        };
        let seen = &strip.rows[strip.visible(v)];
        let step = |r: Option<&panels::Row>| r.map_or(-1, |r| r.bucket);
        let top = seen.iter().map(|r| r.max).fold(0.0, f64::max);
        (step(seen.first()), step(seen.last()), seen.len(), top, strip.ghosts.len())
    }
}

#[test]
fn a_restart_shows_what_a_fresh_client_does() {
    for view in ["view=lineage", "view=exec", "view=all"] {
        let lab = Lab::new();
        lab.resume(0..100);
        let mut live = lab.open(view);
        assert_eq!(live.curve(), (0, 99, 100, 1.0, 0));
        let head = lab.resume(60..120);
        live.drive(2.0, |t| t.head() == Some(head));
        assert_eq!(live.curve(), lab.open(view).curve(), "{view}");
        // And it stays that way when the slower parts have caught up.
        live.drive(30.0, |_| true);
        assert_eq!(live.curve(), lab.open(view).curve(), "{view}");
        lab.stop();
    }
}

#[test]
fn an_execution_without_samples_is_empty_until_they_come() {
    let lab = Lab::new();
    lab.resume(0..100);
    let mut live = lab.open("view=exec");
    let next = lab.attempt(Some(60));
    live.drive(2.0, |t| t.head() == Some(next.snapshot));
    assert_eq!(live.curve(), (-1, -1, 0, 0.0, 0), "the old execution is over");
    assert_eq!(live.curve(), lab.open("view=exec").curve());
    let head = lab.log(&next, 60..70);
    live.drive(4.0, |t| t.head() == Some(head));
    assert_eq!(live.curve(), (60, 69, 10, 2.0, 0));
    lab.stop();
}

#[test]
fn a_window_from_before_a_restart_is_not_drawn_after_it() {
    let lab = Lab::new();
    lab.resume(0..5000);
    let link = "view=lineage&step=3000..3200";
    let mut live = lab.open(link);
    live.drive(1.0, |t| t.s.window.have.is_some());
    assert_eq!(live.curve(), (3000, 3199, 200, 1.0, 0));
    let head = lab.resume(3100..3150);
    live.drive(3.0, |t| t.head() == Some(head));
    let (_, last, _, top, _) = live.curve();
    assert!(last < 3152 && top == 2.0, "up to {last}, of attempt {top}");
    live.drive(4.0, |t| t.s.window.have.as_ref().is_some_and(|w| w.key.snapshot == Some(head)));
    let mut fresh = lab.open(link);
    fresh.drive(1.0, |t| t.s.window.have.is_some());
    assert_eq!(live.curve(), fresh.curve());
    lab.stop();
}

/// An answer that names where the history starts over holds all of it, also what came before.
#[test]
fn an_update_that_starts_over_replaces_the_curves() {
    let lab = Lab::new();
    lab.resume(0..100);
    let mut live = lab.open("view=lineage");
    let have = live.s.bands.have.as_ref().unwrap();
    let (key, meta) = (have.key.clone(), have.meta.clone());
    let meta = Meta { snapshot: key.snapshot.map(|s| s + 1), truncate_from: Some(60), ..meta };
    live.s.delta = Some((1000, key));
    live.s.receive_delta(1000, &meta, Ok(Answer::Bands(Bands { width: 1, series: vec![] })), 1.0);
    assert_eq!(live.curve(), (-1, -1, 0, 0.0, 0));
    lab.stop();
}

#[test]
fn a_pinned_run_keeps_the_attempts_it_had() {
    let lab = Lab::new();
    let snap = lab.resume(0..100);
    let view = format!("view=all&snap={snap}");
    let before = lab.open(&view).curve();
    assert_eq!(before, (0, 99, 100, 1.0, 0));
    lab.resume(60..120);
    let shown = |mut t: Tab| {
        let d = t.s.detail().unwrap().clone();
        assert_eq!((t.head(), d.snapshot, d.attempts.len()), (Some(snap), snap, 1));
        assert_eq!(crate::scene::last_step(&d), 99, "the axis ends with the curves");
        t.curve()
    };
    assert_eq!(shown(lab.open(&view)), before);

    // Pinned and let go again on a screen that stays open.
    let mut t = lab.open("view=all");
    assert_eq!(t.s.detail().unwrap().attempts.len(), 2);
    t.scene.snap = Some(snap);
    t.drive(1.0, |t| t.s.detail().unwrap().attempts.len() == 1);
    assert_eq!(t.curve(), before);
    t.scene.snap = None;
    t.drive(2.0, |t| t.s.detail().unwrap().attempts.len() == 2);
    assert_eq!(t.curve(), lab.open("view=all").curve());

    // The same link reads the same from the directory alone.
    let dir = lab.stop();
    let local = |dir: &Path| Client::open(dir, || ()).unwrap();
    assert_eq!(shown(Tab::open(local(dir.path()), &view)), before);
}

#[test]
fn switching_back_keeps_what_was_there() {
    let lab = Lab::new();
    lab.resume(0..100);
    lab.resume(60..120);
    let (tx, arrived) = mpsc::channel();
    let wake = move || {
        let _ = tx.send(());
    };
    let client = Client::http(&format!("http://{}", lab.server.addr), None, wake);
    let mut t = Tab::open(client, "view=lineage");
    let before = t.curve();
    while arrived.try_recv().is_ok() {}
    for queued in [true, false] {
        t.scene.view = ViewName::Execution;
        t.update(0.1);
        let wait = |n: usize| (0..n).for_each(|_| arrived.recv_timeout(Duration::from_secs(10)).unwrap());
        // The hits and the bands of the other view, before or after the switch back is drawn.
        if queued {
            wait(2);
        }
        t.scene.view = ViewName::Lineage;
        t.update(0.2);
        assert_eq!(t.curve(), before, "right away, queued: {queued}");
        if !queued {
            wait(2);
        }
        t.drive(0.3, |_| true);
        assert_eq!(t.curve(), before, "later, queued: {queued}");
        assert!(arrived.try_recv().is_err(), "nothing had to be fetched again, queued: {queued}");
    }
    lab.stop();
}

#[test]
fn a_run_that_is_not_running_is_looked_at_again() {
    let lab = Lab::new();
    let mut live = lab.open("view=lineage");
    assert_eq!(live.s.detail().unwrap().run.state, RunState::Created);
    let minute = |t: &mut Tab, from: i32| {
        for now in from..from + 60 {
            t.drive(f64::from(now), |_| true);
        }
    };
    lab.resume(0..100);
    minute(&mut live, 1);
    assert_eq!(live.s.detail().unwrap().run.state, RunState::Running);
    assert_eq!(live.curve(), (0, 99, 100, 1.0, 0));

    // Finished and then taken up again.
    lab.state(RunState::Finished);
    minute(&mut live, 61);
    assert_eq!(live.s.detail().unwrap().run.state, RunState::Finished);
    lab.resume(100..150);
    minute(&mut live, 121);
    assert_eq!(live.curve(), (0, 149, 150, 2.0, 0));

    // Pinned, there is nothing to look for.
    live.scene.snap = live.head();
    live.drive(181.0, |_| true);
    let version = live.s.detail_version();
    minute(&mut live, 182);
    assert_eq!(live.s.detail_version(), version);
    lab.stop();
}

#[test]
fn compared_runs_are_looked_at_again_too() {
    let lab = Lab::new();
    let snap = lab.resume(0..100);
    lab.create("other");
    lab.state(RunState::Finished);
    let open = |query: &str| {
        let scene = Scene::open(Link::parse(&format!("project=live&{query}")));
        let mut t = Tab { s: Session::new(lab.http()), scene };
        t.drive(0.0, |_| true);
        t
    };
    let mut pair = open("screen=compare&runs=tail,other&align=step");
    assert_eq!(pair.scene.compare.align, Align::Step);
    let (mut matrix, mut pinned) =
        (open("screen=evals&runs=tail,other"), open(&format!("screen=evals&runs=tail,other&snaps={snap},")));
    let last = |t: &mut Tab| match t.scene.screen {
        Screen::Compare => t.s.versus().map(|v| crate::scene::last_step(&v.runs[0])),
        _ => t.s.eval_runs(&t.scene).map(|r| crate::scene::last_step(&r[0])),
    };
    assert_eq!([&mut pair, &mut matrix, &mut pinned].map(last), [Some(99); 3]);
    lab.resume(100..150);
    for now in 1..=60 {
        for t in [&mut pair, &mut matrix, &mut pinned] {
            t.drive(f64::from(now), |_| true);
        }
    }
    assert_eq!([&mut pair, &mut matrix, &mut pinned].map(last), [Some(149), Some(149), Some(99)]);
    lab.stop();
}

#[test]
fn a_brush_asks_once_per_interval_however_fast_the_answers() {
    let lab = Lab::new();
    lab.rt.block_on(async {
        let a = lab.store().create_attempt(lab.run, AttemptSpec::default()).await.unwrap().attempt_id;
        let spec = WriterSpec { label: "trainer".into(), ..WriterSpec::default() };
        let runs = &lab.store().runs;
        let writer = runs.register_writer(lab.run, &spec).await.unwrap().id.0;
        let schema = runs.register_schema(lab.run, &SchemaOrPlacementSpec::Routing { experts: 3 }).await.unwrap();
        let row = |layer: i32, step: i64| {
            let metric = format!("moe/layer_{layer}/expert_counts");
            serde_json::json!({"metric": metric, "step": step, "schema_id": schema, "counts": [1, 2, 3]})
        };
        let rows: Vec<_> = (0..6).flat_map(|layer| (0..10).map(move |step| (layer, step))).collect();
        let rows: Vec<_> = rows.into_iter().map(|(layer, step)| row(layer, step)).collect();
        let body = serde_json::json!({"attempt": a, "writer": writer, "seq": 1, "fixed_counts": rows});
        lab.store().append_json(lab.project, lab.run, serde_json::from_value(body).unwrap()).await.unwrap();
    });
    let mut t = lab.open("view=lineage");
    t.scene.go(Screen::Routing);
    let d = t.s.detail().unwrap().clone();
    let mut seen = vec![];
    // Every 16 ms another window, each answered before the next.
    for frame in 0..4 {
        t.scene.set_window(f64::from(frame), 10.0, &d);
        t.drive(0.1 + 0.016 * f64::from(frame), |t| t.s.matrix_version() > 0);
        seen.push(t.s.matrix().unwrap().kpi.observed_steps);
    }
    assert_eq!(seen, [10, 10, 10, 10]);
    // The brush holds still, and the last window is asked for when the interval is over.
    let wake = t.update(0.15);
    assert!(wake > 0.0 && wake <= 0.0101, "{wake}");
    t.drive(0.161, |_| true);
    assert_eq!(t.s.matrix().unwrap().kpi.observed_steps, 7);
    lab.stop();
}

#[test]
fn rollouts_logged_again_are_read_again() {
    for count in [1, 2] {
        let lab = Lab::new();
        lab.answer(lab.run, "ORCHID", 1);
        let mut t = lab.read("tail");
        let says = |n: usize, text: &str| (n, format!("judge_{text}"), text.to_owned(), text.to_owned());
        assert_eq!(t.episode(), says(1, "ORCHID"));
        lab.answer(lab.run, "LILAC", count);
        // The run is looked at again, then its page, and then what the episode is compared with.
        for now in [40.0, 40.1, 40.2] {
            t.drive(now, |_| true);
        }
        t.drive(40.3, |t| t.s.counterpart(10, 1).is_some());
        assert_eq!(t.episode(), says(count as usize, "LILAC"), "{count} episodes");
        lab.stop();
    }
}

#[test]
fn episodes_of_one_run_are_not_read_as_those_of_another() {
    let lab = Lab::new();
    lab.answer(lab.run, "ORCHID", 1);
    lab.answer(lab.create("other"), "LILAC", 1);
    let mut t = lab.read("tail");
    let old = t.s.page().unwrap().episodes[0].clone();
    t.scene.select_run("other");
    // The switch is drawn before anything of the other run is here.
    t.update(1.0);
    assert!(t.s.page().is_none() && t.s.transcript(10, 1).is_none() && t.s.counterpart(10, 1).is_none());
    t.drive(1.0, |_| true);
    t.drive(1.1, |t| t.s.counterpart(10, 1).is_some());
    let shown = t.episode();
    assert_eq!((shown.2.as_str(), shown.3.as_str()), ("LILAC", "LILAC"));
    // An answer to the first run's question comes late, whichever it was.
    for seq in 1..=t.s.seq {
        let mut late = old.clone();
        late.rollout.completion = "ORCHID".into();
        let page = trk_core::rollout::RolloutPage { step: Some(10), episodes: vec![late], ..Default::default() };
        t.s.files.receive(files::Part::Texts, seq, Meta::default(), Ok(Answer::Rollouts(Box::new(page))), 1.2);
    }
    t.drive(1.2, |_| true);
    assert_eq!(t.episode(), shown);
    lab.stop();
}

/// The table filters and sorts by itself, and everyone else asks the server.
#[test]
fn the_runs_table_picks_and_sorts_like_the_store() {
    let lab = Lab::new();
    // One run per state. Nobody kept the largest gradient, and at first nobody saved a checkpoint.
    let run = |i: usize, saved: bool| {
        let v = i as f64;
        let of = |name: &str, lst: Option<f64>| (name.to_owned(), SummaryValues { lst, ..SummaryValues::default() });
        let score = SummaryValues { lst: Some(1.0 + v / 4.0), ckpt: saved.then_some(9.0 - v), ..Default::default() };
        let loss = if i == 2 { None } else { Some(v) };
        let summary = [of("grad_norm", Some(v)), of("loss", loss), of("mfu", Some(v / 10.0)), of("reward", Some(-v))];
        Op::Run(Box::new(RunRecordV4 {
            id: RunId(lab.run.0 + 1 + i as i64),
            project: lab.project,
            name: format!("r{i}"),
            version: 1 + i64::from(saved),
            state: RunState::ALL[i],
            summary: summary.into_iter().chain([("eval/bpb".to_owned(), score)]).collect(),
            last_step: Some(10 * i as i64),
            spike_count: i as i32 % 3,
            nan_count: i as i32 % 2,
            updated_at: i as i64,
            ..RunRecordV4::default()
        }))
    };
    let mut t = Tab { s: Session::new(lab.http()), scene: Scene::open(Link::parse("project=live&screen=runs")) };
    let mut now = 0.0;
    for saved in [false, true] {
        let all = (0..RunState::ALL.len()).map(|i| run(i, saved && i % 2 == 1)).collect();
        lab.rt.block_on(lab.store().runs.import(all)).unwrap();
        for (filter, sort) in [
            ("bpb < 2", "bpb:asc"),
            ("eval_bpb >= 1.5", "eval_bpb:desc"),
            ("bpb_ckpt > 1", "bpb_ckpt:asc"),
            ("eval/bpb < 2", "eval/bpb:lst:desc"),
            ("grad > 2", "grad:desc"),
            ("grad_norm <= 2", "grad_norm:asc"),
            ("grad_max > 1", "grad_max:asc"),
            ("loss < 5", "loss:desc"),
            ("mfu > 0.1", "mfu:asc"),
            ("mfu_lst > 0.1", "mfu_lst:desc"),
            ("mfu_max > 0.1", "mfu_max:desc"),
            ("reward < 0", "reward:asc"),
            ("spikes > 0", "spikes:desc"),
            ("anomalies > 0", "anomalies:asc"),
            ("nans = 1", "nans:asc"),
            ("last_step >= 20", "last_step:desc"),
            ("run:r", "run:desc"),
            ("state!=running", "state:asc"),
            ("", "state:desc"),
        ] {
            (t.scene.filter, t.scene.sort) = (filter.into(), Sort::parse(sort));
            for _ in 0..3 {
                now += RUNS_REFRESH + 1.0;
                t.drive(now, |_| true);
            }
            let table = t.s.runs().unwrap();
            let rows = table.order(&t.scene.sort).and_then(|o| table.filter(&Filter::parse(filter)?, &o, 0)).unwrap();
            let shown: Vec<&str> = rows.iter().map(|r| table.name(*r as usize)).collect();
            let q = RunsTableQuery { filter: filter.into(), sort: Some(sort.into()), ..RunsTableQuery::default() };
            let page = lab.rt.block_on(lab.store().runs.query_runs_columns(lab.project, &q)).unwrap();
            let names = arrow_array::cast::AsArray::as_string::<i32>(page.batch.column(1)).clone();
            assert_eq!(shown, names.iter().flatten().collect::<Vec<_>>(), "'{filter}' by {sort}, saved {saved}");
        }
    }
    lab.stop();
}
