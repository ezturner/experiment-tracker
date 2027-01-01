//! Sessions beside a run that changes: what a client that stays open shows has to be what one that
//! opens now does. The clock is the test's own.

use super::*;
use crate::Link;
use std::{
    path::Path,
    sync::mpsc,
    time::{Duration, Instant},
};
use trk_core::{
    AttemptSpec, ProjectId, RunId, WriterSpec,
    api::{AttemptCreated, CreateRun},
};
use trk_store::{Mode, Store, StoreConfig};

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
