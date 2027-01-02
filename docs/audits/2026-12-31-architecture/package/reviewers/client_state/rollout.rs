// Headless setup adapted from the UI reviewer’s fixture. No physical device or OS clipboard.
#![allow(dead_code)]
extern crate eframe as desktop;
extern crate self as eframe;
pub use desktop::{App, Frame, egui, egui_wgpu};
pub struct CreationContext<'s> {
    pub wgpu_render_state: Option<&'s ()>,
    pub egui_ctx: egui::Context,
}
#[path = "../../../../crates/trk-ui/src/gpu/mod.rs"]
mod kernels;
mod gpu {
    pub use super::kernels::{Gpu, curves, heat};
    pub fn install(_: &&()) -> Gpu {
        Gpu {
            backend: "headless",
            adapter: String::new(),
            compute: false,
            timestamps: false,
            meter: Default::default(),
        }
    }
}
#[path = "../../../../crates/trk-ui/src/app.rs"]
mod app;
#[path = "../../../../crates/trk-ui/src/brush.rs"]
mod brush;
#[path = "../../../../crates/trk-ui/src/chrome.rs"]
mod chrome;
#[path = "../../../../crates/trk-ui/src/compare.rs"]
mod compare;
#[path = "../../../../crates/trk-ui/src/dock.rs"]
mod dock;
#[path = "../../../../crates/trk-ui/src/evals.rs"]
mod evals;
#[path = "../../../../crates/trk-ui/src/ledger.rs"]
mod ledger;
#[path = "../../../../crates/trk-ui/src/paint.rs"]
mod paint;
#[path = "../../../../crates/trk-ui/src/plot.rs"]
mod plot;
#[path = "../../../../crates/trk-ui/src/rollouts.rs"]
mod rollouts;
#[path = "../../../../crates/trk-ui/src/routing.rs"]
mod routing;
#[path = "../../../../crates/trk-ui/src/run.rs"]
mod run;
#[path = "../../../../crates/trk-ui/src/runs.rs"]
mod runs;
#[path = "../../../../crates/trk-ui/src/sql.rs"]
mod sql;
#[path = "../../../../crates/trk-ui/src/theme.rs"]
mod theme;
#[path = "../../../../crates/trk-ui/src/traces.rs"]
mod traces;

include!("probe.rs");
use egui::{Event, Key as K, Modifiers};
use std::path::Path;
use std::{cell::RefCell, rc::Rc};
use trk_core::rollout::{Rollout, RolloutUpload};
struct Headless {
    ctx: egui::Context,
    app: app::App,
    frame: Frame,
    link: Rc<RefCell<String>>,
    size: egui::Vec2,
    copied: String,
    labels: Vec<(String, egui::Pos2)>,
}
impl Headless {
    fn open(dir: &Path, query: &str) -> Self {
        let cc = CreationContext { wgpu_render_state: Some(&()), egui_ctx: Default::default() };
        let root = dir.to_owned();
        let link = Rc::new(RefCell::new(String::new()));
        let visited = link.clone();
        let launch = app::Launch {
            client: Box::new(move |_| Client::open(&root, || ()).unwrap()),
            link: Link::parse(query),
            direct: true,
            provenance: false,
            copy: Box::new(Link::write),
            visit: Box::new(move |s| *visited.borrow_mut() = s.to_owned()),
            page: Box::new(|_| false),
            save: Box::new(|_| unreachable!()),
        };
        let app = app::App::new(&cc, launch).unwrap();
        Self {
            ctx: cc.egui_ctx,
            app,
            frame: Frame::_new_kittest(),
            link,
            size: egui::vec2(1440., 900.),
            copied: String::new(),
            labels: vec![],
        }
    }
    fn draw(&mut self, events: Vec<Event>) {
        let input = egui::RawInput {
            screen_rect: Some(egui::Rect::from_min_size(egui::Pos2::ZERO, self.size)),
            events,
            ..Default::default()
        };
        let out = self.ctx.run_ui(input, |ui| self.app.ui(ui, &mut self.frame));
        self.labels = out
            .shapes
            .iter()
            .filter_map(|s| match &s.shape {
                egui::Shape::Text(t) => Some((t.galley.text().to_owned(), t.pos + t.galley.size() * 0.5)),
                _ => None,
            })
            .collect();
        for cmd in out.platform_output.commands {
            if let egui::OutputCommand::CopyText(s) = cmd {
                self.copied = s
            }
        }
    }
    fn wait(&mut self, condition: impl Fn(&str) -> bool) {
        let start = Instant::now();
        loop {
            self.draw(vec![]);
            if self.labels.iter().any(|(s, _)| condition(s)) {
                return;
            }
            assert!(start.elapsed() < Duration::from_secs(5), "{:?}", self.labels);
            std::thread::sleep(Duration::from_millis(3));
        }
    }
    fn key(&mut self, key: K, modifiers: Modifiers) {
        self.draw(
            [true, false]
                .into_iter()
                .map(|pressed| Event::Key { key, physical_key: None, pressed, repeat: false, modifiers })
                .collect(),
        );
    }
    fn click(&mut self, text: &str) {
        let pos = self.labels.iter().find(|(s, _)| s == text).unwrap().1;
        self.draw(vec![Event::PointerMoved(pos)]);
        for pressed in [true, false] {
            self.draw(vec![Event::PointerButton {
                pos,
                button: egui::PointerButton::Primary,
                pressed,
                modifiers: Modifiers::NONE,
            }])
        }
    }
    fn palette(&mut self, text: &str) -> bool {
        self.key(K::K, Modifiers::COMMAND);
        self.draw(vec![]);
        self.draw(vec![Event::Text(text.to_owned())]);
        self.draw(vec![]);
        if self.labels.iter().any(|(s, _)| s == "nothing matches") {
            return false;
        }
        assert!(self.labels.iter().filter(|(s, _)| s == text).count() >= 2, "{:?}", self.labels);
        self.key(K::Enter, Modifiers::NONE);
        self.draw(vec![]);
        true
    }
}

fn put(lab: &Lab, run: RunId, completion: &str, rows: i64) {
    let episodes = (1..=rows)
        .map(|episode_id| Rollout {
            episode_id,
            prompt: "Answer".into(),
            completion: completion.into(),
            verifier: format!("judge_{completion}"),
            tokens: 1,
            ..Default::default()
        })
        .collect();
    let upload = RolloutUpload { step: 10, max_tokens: None, episodes };
    lab.rt.block_on(lab.store.put_rollouts(run, upload)).unwrap();
}
fn branch(lab: &Lab) -> RunId {
    let req = CreateRun { name: "branch".into(), ..Default::default() };
    let branch = RunId(lab.rt.block_on(lab.store.create_run(lab.project, req)).unwrap().run_id);
    put(lab, lab.run, "ORCHID", 1);
    put(lab, branch, "LILAC", 1);
    branch
}
fn query(name: &str) -> String {
    format!("screen=rollouts&project=live&run={name}&step=10&ep=1")
}
fn visible(ui: &mut Headless) -> String {
    ui.wait(|s| matches!(s, "ORCHID" | "LILAC"));
    ui.labels.iter().find(|(s, _)| matches!(s.as_str(), "ORCHID" | "LILAC")).unwrap().0.clone()
}
#[test]
fn rollout_render_after_switch() {
    let (_, dir) = saved_example(branch);
    let mut ui = Headless::open(dir.path(), &query("tail"));
    assert_eq!(visible(&mut ui), "ORCHID");
    ui.palette("branch");
    ui.wait(|s| s.contains("judge_LILAC"));
    assert!(ui.link.borrow().contains("run=branch"));
    let switched = visible(&mut ui);
    ui.click("[Copy JSON]");
    let json: serde_json::Value = serde_json::from_str(&ui.copied).unwrap();
    assert_eq!(json["completion"], "LILAC");
    let shown_again = visible(&mut ui);
    ui.size.x += 200.;
    let resized = visible(&mut ui);
    drop(ui);
    let fresh = visible(&mut Headless::open(dir.path(), &query("branch")));
    eprintln!(
        "after switch {switched}, repeat {shown_again}, copied {}, resized {resized}, fresh {fresh}",
        json["completion"]
    );
    assert_eq!(fresh, "LILAC");
    assert_eq!(resized, fresh);
    assert_eq!(switched, fresh, "display should match the selected run");
}

fn open_http(addr: &str, run: &str) -> Tab {
    let mut t = Tab(Session::new(Client::http(addr, None, || ())), Scene::open(Link::parse(&query(run))));
    t.drive(0., |t| t.0.transcript(10, 1).is_some());
    t
}
fn state(t: &Tab) -> (usize, String, String) {
    let p = t.0.page().unwrap();
    (
        p.episodes.len(),
        p.episodes[0].rollout.verifier.clone(),
        t.0.transcript(10, 1).unwrap().rollout.completion.clone(),
    )
}
fn replacement(count: i64) {
    let (stale, fresh) = example(|lab| {
        lab.attempt(0, 20);
        put(lab, lab.run, "ORCHID", 1);
        let mut t = open_http(&lab.addr, "tail");
        let old = lab.rt.block_on(lab.store.rollout_version(lab.run)).unwrap();
        let version = t.0.detail_version();
        put(lab, lab.run, "LILAC", count);
        assert_ne!(old, lab.rt.block_on(lab.store.rollout_version(lab.run)).unwrap());
        t.drive(16., |t| t.0.detail_version() > version);
        assert_eq!(t.0.detail().unwrap().rollouts[0].counts.all as i64, count);
        let current = open_http(&lab.addr, "tail");
        (state(&t), state(&current))
    });
    assert_eq!(fresh.2, "LILAC");
    assert_eq!(stale, fresh, "page size, verifier, and transcript after a natural heartbeat refresh");
}
#[test]
fn rollout_replace_same_count() {
    replacement(1)
}
#[test]
fn rollout_replace_new_count() {
    replacement(2)
}

#[test]
fn rollout_delayed_reply_from_previous_run() {
    use axum::{
        extract::Request,
        middleware::{Next, from_fn},
    };
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering::SeqCst},
    };
    use tokio::{net::TcpListener, sync::Notify};
    let (after, fresh) = example(|lab| {
        branch(lab);
        let release = Arc::new(Notify::new());
        let ready = Arc::new(AtomicBool::new(false));
        let (gate, blocked) = (release.clone(), ready.clone());
        let middleware = move |req: Request, next: Next| {
            let (gate, blocked) = (gate.clone(), blocked.clone());
            async move {
                let old = req.uri().path().ends_with("/runs/tail/rollouts")
                    && req.uri().query().is_some_and(|q| q.contains("ids="));
                let mut response = next.run(req).await;
                if old {
                    // Unchanged response body. A recognizable timing header signals delivery.
                    response.headers_mut().insert("x-trk-server-us", "87654321".parse().unwrap());
                    blocked.store(true, SeqCst);
                    gate.notified().await;
                }
                response
            }
        };
        let (addr, proxy) = lab.rt.block_on(async {
            let tcp = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
            let addr = format!("http://{}", tcp.local_addr().unwrap());
            let app = trk_server::app(lab.store.clone(), Default::default()).layer(from_fn(middleware));
            (addr, tokio::spawn(async move { axum::serve(tcp, app).await.unwrap() }))
        });
        let mut t = Tab(Session::new(Client::http(&addr, None, || ())), Scene::open(Link::parse(&query("tail"))));
        let start = Instant::now();
        while !ready.load(SeqCst) {
            assert!(start.elapsed() < Duration::from_secs(5));
            t.0.update(&mut t.1, 0.);
            thread::sleep(Duration::from_millis(3));
        }
        assert_eq!(t.0.page().unwrap().run, "tail");
        assert!(t.0.transcript(10, 1).is_none());
        t.1.select_run("branch");
        t.drive(0., |t| t.0.transcript(10, 1).is_some() && t.0.knows_files());
        assert_eq!(t.0.page().unwrap().run, "branch");
        let fresh = state(&open_http(&lab.addr, "branch"));
        assert_eq!(fresh.2, "LILAC");
        assert_eq!(state(&t), fresh);
        release.notify_one();
        t.drive(0., |t| t.0.server_us == Some(87654321));
        assert_eq!(t.0.page().unwrap().run, "branch");
        proxy.abort();
        (state(&t), fresh)
    });
    assert_eq!(after, fresh, "a late tail text reply must leave branch intact");
}
