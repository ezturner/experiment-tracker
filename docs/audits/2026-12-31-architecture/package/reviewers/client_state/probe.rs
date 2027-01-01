use std::{
    thread,
    time::{Duration, Instant},
};
use trk_core::{AttemptSpec, ProjectId, RunId, RunState, WriterSpec, api::CreateRun};
use trk_store::{Mode, Store, StoreConfig};
use trk_viz_data::Client;
use trk_viz_scene::{Link, Scene, Session};

struct Lab<'a> {
    rt: &'a tokio::runtime::Runtime,
    store: &'a std::sync::Arc<Store>,
    addr: String,
    project: ProjectId,
    run: RunId,
}
fn example<T>(test: impl FnOnce(&Lab) -> T) -> T {
    saved_example(test).0
}
fn saved_example<T>(test: impl FnOnce(&Lab) -> T) -> (T, tempfile::TempDir) {
    let exe = std::env::current_exe().unwrap();
    let dir = tempfile::tempdir_in(exe.parent().unwrap()).unwrap();
    let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
    let options = trk_server::Options { listen: ([127, 0, 0, 1], 0).into(), ..Default::default() };
    let server = rt.block_on(trk_server::start(StoreConfig::new(Mode::File, dir.path()), options)).unwrap();
    let store = &server.store;
    let project = rt.block_on(store.runs.ensure_project("lab", "live")).unwrap().id;
    let row =
        rt.block_on(store.create_run(project, CreateRun { name: "tail".into(), ..Default::default() })).unwrap();
    let result =
        test(&Lab { rt: &rt, store, addr: format!("http://{}", server.addr), project, run: RunId(row.run_id) });
    rt.block_on(server.stop()).unwrap();
    (result, dir)
}
impl Lab<'_> {
    fn attempt(&self, first: i64, end: i64) -> i64 {
        let spec = AttemptSpec { resume_step: Some(first), ..Default::default() };
        let a = self.rt.block_on(self.store.create_attempt(self.run, spec)).unwrap();
        self.log(a, first, end, true)
    }
    fn log(&self, a: trk_core::api::AttemptCreated, first: i64, end: i64, has_loss: bool) -> i64 {
        self.rt.block_on(async {
            let spec = WriterSpec {label:"trainer".into(), ..Default::default()};
            let writer = self.store.runs.register_writer(self.run, &spec).await.unwrap().id.0;
            let steps: Vec<_> = (first..end).collect();
            let series = |name: &str| serde_json::json!({"metric":name,"steps":steps,"values":vec![a.attempt_number as f64;steps.len()]});
            let mut rows = vec![series("lr")];
            if has_loss {rows.push(series("loss"));}
            let body = serde_json::json!({"attempt":a.attempt_id, "writer":writer, "seq": a.attempt_number, "series":rows});
            self.store.append_json(self.project, self.run, serde_json::from_value(body).unwrap()).await.unwrap();
            self.store.metrics.head(self.run).await.unwrap()
        })
    }
    fn open(&self, view: &str) -> Tab {
        Tab::start(Client::http(&self.addr, None, || ()), view)
    }
}
struct Tab(Session, Scene);
impl Tab {
    fn start(client: Client<trk_viz_scene::session::Tag>, view: &str) -> Tab {
        let scene = Scene::open(Link::parse(&format!("project=live&run=tail&screen=run&view={view}")));
        let mut tab = Tab(Session::new(client), scene);
        tab.drive(0., |tab| tab.0.detail().is_some() && tab.0.hits_loaded());
        tab
    }
    fn drive(&mut self, now: f64, ready: impl Fn(&Self) -> bool) {
        let start = Instant::now();
        loop {
            self.0.update(&mut self.1, now);
            assert_eq!(self.0.problem(now), None);
            if !self.0.is_loading() && ready(self) {
                return;
            }
            assert!(start.elapsed().as_secs() < 8, "client did not settle");
            thread::sleep(Duration::from_millis(3));
        }
    }
    fn curve(&mut self) -> (i64, i64, usize, usize) {
        let id = self.0.panels()[0].metric;
        assert_eq!(self.0.panels()[0].name, "loss");
        let v = self.1.viewport(self.0.detail().unwrap());
        let strip = self.0.strip(id, v).unwrap();
        assert_eq!(strip.width, 1);
        let seen = &strip.rows[strip.visible(v)];
        (
            seen.first().map_or(-1, |r| r.bucket),
            seen.last().map_or(-1, |r| r.bucket),
            seen.len(),
            strip.ghosts.len(),
        )
    }
}
fn restart(view: &str) {
    let (warm, fresh) = example(|lab| {
        lab.attempt(0, 100);
        let mut live = lab.open(view);
        assert_eq!(live.curve(), (0, 99, 100, 0));
        let head = lab.attempt(60, 120);
        live.drive(2., |tab| tab.0.delta_bytes.is_some());
        assert_eq!(live.0.snapshot(&live.1), Some(head));
        let after_poll = live.curve();
        live.drive(7., |tab| tab.0.detail().unwrap().attempts.len() == 2);
        let version = live.0.detail_version();
        live.drive(24., |tab| tab.0.detail_version() > version);
        let mut fresh = lab.open(view);
        assert_eq!(fresh.0.snapshot(&fresh.1), Some(head));
        eprintln!(
            "visible {view} after poll {after_poll:?}, after metadata {:?}, clean {:?}",
            live.curve(),
            fresh.curve()
        );
        assert_eq!(live.curve(), fresh.curve(), "metadata refresh adjusted the visible axis");
        (after_poll.0, fresh.curve().0)
    });
    assert_eq!(warm, fresh, "first visible step as soon as snapshot changes");
}
#[test]
fn live_exec_matches_clean_load() {
    restart("exec")
}
#[test]
fn live_lineage_control() {
    restart("lineage")
}

#[test]
fn pinned_all_attempts_survives_head_rewind() {
    let (before, after) = example(|lab| {
        let snap = lab.attempt(0, 100);
        let view = format!("all&snap={snap}");
        let original = lab.open(&view).curve();
        let head = lab.attempt(60, 120);
        let mut reopened = lab.open(&view);
        assert_eq!(reopened.0.snapshot(&reopened.1), Some(snap));
        let historical = lab.rt.block_on(lab.store.run_detail_at(lab.run, Some(snap))).unwrap();
        assert_eq!(historical.attempts.len(), 1);
        assert_eq!(historical.attempts[0].abandoned_from, None);
        eprintln!("requested {snap}, detail {}, current head {head}", reopened.0.detail().unwrap().snapshot);
        (original, reopened.curve())
    });
    assert_eq!(before, after, "(first step, last step, rows, ghosts) for the same pinned link");
}

#[test]
fn created_run_discovers_first_attempt() {
    let (cached, fresh) = example(|lab| {
        let mut live = lab.open("lineage");
        assert_eq!(live.0.detail().unwrap().run.state, RunState::Created);
        let head = lab.attempt(0, 100);
        for now in 1..=60 {
            live.drive(now as f64, |_| true);
        }
        let cached = live.0.detail().unwrap().run.state;
        let fresh = lab.open("lineage");
        assert_eq!(fresh.0.snapshot(&fresh.1), Some(head));
        live.0.refresh_run();
        live.drive(61., |tab| tab.0.detail().unwrap().run.state == RunState::Running);
        assert_eq!(live.curve(), (0, 99, 100, 0));
        (cached, fresh.0.detail().unwrap().run.state)
    });
    assert_eq!(cached, fresh, "state after 60 simulated seconds and then in fresh session");
}

#[test]
fn local_pinned_detail_after_server_stop() {
    let ((view, before), dir) = saved_example(|lab| {
        let snap = lab.attempt(0, 100);
        let view = format!("all&snap={snap}");
        let before = lab.open(&view).curve();
        lab.attempt(60, 120);
        (view, before)
    });
    let mut reopened = Tab::start(Client::open(dir.path(), || ()).unwrap(), &view);
    assert_eq!(before, reopened.curve(), "local data directory opened only after shutdown");
}

#[test]
fn switch_back_while_exec_reply_in_flight() {
    use axum::{
        body::{Body, to_bytes},
        extract::Request,
        http::StatusCode,
        middleware::{Next, from_fn},
        response::IntoResponse,
    };
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::SeqCst},
    };
    use tokio::{net::TcpListener, sync::Notify};
    use trk_core::api::{QueryKind, QueryRequest, ViewName};
    let (initial, returned, attempts, failed) = example(|lab| {
        lab.attempt(0, 100);
        lab.attempt(60, 120);
        let release = Arc::new(Notify::new());
        let requests = Arc::new(AtomicUsize::new(0));
        let gate = release.clone();
        let counter = requests.clone();
        let middleware = move |req: Request, next: Next| {
            let gate = gate.clone();
            let counter = counter.clone();
            async move {
                if !req.uri().path().ends_with("/query") {
                    return next.run(req).await;
                }
                let (parts, body) = req.into_parts();
                let bytes = to_bytes(body, 8192).await.unwrap();
                let q: QueryRequest = serde_json::from_slice(&bytes).unwrap();
                if q.kind == QueryKind::Bands {
                    if q.view == ViewName::Execution {
                        gate.notified().await;
                    }
                    if q.view == ViewName::Lineage && counter.fetch_add(1, SeqCst) == 1 {
                        return StatusCode::SERVICE_UNAVAILABLE.into_response();
                    }
                }
                next.run(Request::from_parts(parts, Body::from(bytes))).await
            }
        };
        let (addr, proxy) = lab.rt.block_on(async {
            let tcp = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
            let addr = format!("http://{}", tcp.local_addr().unwrap());
            let app = trk_server::app(lab.store.clone(), Default::default()).layer(from_fn(middleware));
            (addr, tokio::spawn(async move { axum::serve(tcp, app).await.unwrap() }))
        });
        let mut t = Tab::start(Client::http(&addr, None, || ()), "lineage");
        let initial = t.curve();
        t.1.view = ViewName::Execution;
        t.0.update(&mut t.1, 0.1);
        t.1.view = ViewName::Lineage;
        t.0.update(&mut t.1, 0.2);
        release.notify_one();
        let start = Instant::now();
        while t.0.is_loading() {
            assert!(start.elapsed().as_secs() < 8);
            thread::sleep(Duration::from_millis(3));
            t.0.update(&mut t.1, 0.3);
        }
        let failed = t.0.problem(0.3).map(|p| p.failure.status);
        let after = t.curve();
        let n = requests.load(SeqCst);
        t.0.retry();
        t.drive(0.4, |_| true);
        assert_eq!(t.curve(), initial, "manual retry recovers");
        proxy.abort();
        (initial, after, n, failed)
    });
    eprintln!("lineage fetch count {attempts}, failure {failed:?}");
    assert_eq!(returned, initial, "last good Lineage curve after Lineage -> Exec -> Lineage");
}

#[test]
fn lineage_sees_implicit_rewind_after_polling_empty_attempt() {
    let (cached, fresh) = example(|lab| {
        lab.attempt(0, 100);
        let mut live = lab.open("lineage");
        let attempt = lab.rt.block_on(lab.store.create_attempt(lab.run, AttemptSpec::default())).unwrap();
        live.drive(2., |tab| tab.0.snapshot(&tab.1) == Some(attempt.snapshot));
        assert_eq!(live.curve(), (0, 99, 100, 0));
        let head = lab.log(attempt, 60, 120, false);
        live.drive(4., |tab| tab.0.snapshot(&tab.1) == Some(head));
        live.drive(7., |tab| tab.0.detail().unwrap().attempts.len() == 2);
        assert_eq!(live.0.detail().unwrap().attempts[0].abandoned_from, Some(60));
        let mut fresh = lab.open("lineage");
        assert_eq!(fresh.0.snapshot(&fresh.1), Some(head));
        (live.curve(), fresh.curve())
    });
    assert_eq!(cached, fresh, "default Lineage after a restart without an initial resume_step");
}

#[test]
fn exec_waiting_for_first_restarted_batch() {
    let (cached, fresh) = example(|lab| {
        lab.attempt(0, 100);
        let mut live = lab.open("exec");
        let spec = AttemptSpec { resume_step: Some(60), ..Default::default() };
        let attempt = lab.rt.block_on(lab.store.create_attempt(lab.run, spec)).unwrap();
        live.drive(2., |tab| tab.0.snapshot(&tab.1) == Some(attempt.snapshot));
        live.drive(7., |tab| tab.0.detail().unwrap().attempts.len() == 2);
        let mut fresh = lab.open("exec");
        assert_eq!(fresh.0.snapshot(&fresh.1), Some(attempt.snapshot));
        (live.curve(), fresh.curve())
    });
    assert_eq!(cached, fresh, "new execution with no samples yet");
}

#[test]
fn fast_replies_still_throttle_routing_brush() {
    use trk_core::SchemaOrPlacementSpec;
    use trk_viz_scene::link::Screen;
    let revisions = example(|lab| {
        lab.rt.block_on(async {
            let a = lab.store.create_attempt(lab.run, Default::default()).await.unwrap();
            let spec = WriterSpec { label: "trainer".into(), ..Default::default() };
            let writer = lab.store.runs.register_writer(lab.run, &spec).await.unwrap().id.0;
            let schema = lab
                .store
                .runs
                .register_schema(lab.run, &SchemaOrPlacementSpec::Routing { experts: 3 })
                .await
                .unwrap();
            let rows:Vec<_> = (0..6).map(|i|serde_json::json!({
                "metric":format!("moe/layer_{i}/expert_counts"),"step":40,"schema_id":schema,"counts":[1,2,3]
            })).collect();
            let body = serde_json::json!({"attempt":a.attempt_id,"writer":writer,"seq":1,"fixed_counts":rows,
                "series":[{"metric":"loss","steps":[0,100],"values":[0.5,0.3]}]});
            lab.store.append_json(lab.project, lab.run, serde_json::from_value(body).unwrap()).await.unwrap();
        });
        let mut t = lab.open("lineage");
        t.1.go(Screen::Routing);
        let d = t.0.detail().unwrap().clone();
        let mut versions = vec![];
        for (i, now) in [0.1, 0.116, 0.132, 0.148].into_iter().enumerate() {
            t.1.set_window(i as f64, 80., &d);
            t.drive(now, |t| t.0.matrix_version() > 0);
            versions.push(t.0.matrix_version());
        }
        versions.dedup();
        versions
    });
    eprintln!("distinct routing replies over 48 simulated milliseconds: {revisions:?}");
    assert_eq!(revisions.len(), 1, "60 ms brush throttle with a response between each frame");
}
