//! Sessions beside a run that changes: what a client that stays open shows has to be what one that
//! opens now does. The clock is the test's own.

use super::*;
use crate::Link;
use std::{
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
