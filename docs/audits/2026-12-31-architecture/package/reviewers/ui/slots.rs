//! Real app, UI modules and local client. No window, device or shader execution.
//! Keep this source four directories below the repository root for #[path].
//! Run with the audit helper. audit_* tests assert desired outcomes.
#![allow(dead_code)]
extern crate eframe as desktop;
extern crate self as eframe;
pub use desktop::{App, Frame, egui};
mod egui_wgpu {
    use super::*;
    pub use desktop::egui_wgpu::{CallbackResources, CallbackTrait, RenderState, ScreenDescriptor, wgpu};
    pub struct Callback;
    impl Callback {
        // Observe the real ID and source passed to the renderer. No wgpu dispatch.
        pub fn new_paint_callback(rect: egui::Rect, value: impl CallbackTrait + 'static) -> egui::PaintCallback {
            let any = &value as &dyn std::any::Any;
            if let Some(c) = any.downcast_ref::<gpu::curves::Curves>() {
                if let gpu::curves::Source::Band(s) = &c.source {
                    if !s.rows.is_empty() {
                        SEEN.with_borrow_mut(|seen| {
                            seen.insert(c.id, (s.metric, rect.center(), std::sync::Arc::downgrade(s)));
                        });
                    }
                }
            }
            desktop::egui_wgpu::Callback::new_paint_callback(rect, value)
        }
    }
}
type Observed = (i32, egui::Pos2, std::sync::Weak<trk_viz_scene::panels::Strip>);
thread_local! {static SEEN:RefCell<std::collections::HashMap<egui::Id,Observed>>=RefCell::new(Default::default());}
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

use std::{
    path::Path,
    time::{Duration, Instant},
};
use trk_core::{
    AttemptSpec, FixedCountsBatch, MetricSpec, RunId, ScalarColumns, WriterSpec, api::CreateRun, frame::Key,
};
use trk_store::{Mode, Store, StoreConfig};
use trk_viz_data::Client;
use trk_viz_scene::Link;

use egui::{Event, Key as K, Modifiers};
use std::{cell::RefCell, rc::Rc};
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
fn data(names: &[String]) -> tempfile::TempDir {
    let dir = tempfile::tempdir_in(Path::new(file!()).parent().unwrap()).unwrap();
    let runtime = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
    runtime.block_on(async {
        let store = Store::open(StoreConfig::new(Mode::File, dir.path())).await.unwrap();
        let p = store.runs.ensure_project("local", "lab").await.unwrap().id;
        let run =
            RunId(store.create_run(p, CreateRun { name: "layers".into(), ..Default::default() }).await.unwrap().run_id);
        let attempt = store.create_attempt(run, AttemptSpec::default()).await.unwrap().attempt_id;
        let writer = store
            .runs
            .register_writer(run, &WriterSpec { label: "r0".into(), rank: Some(0), ..Default::default() })
            .await
            .unwrap()
            .id
            .0;
        let specs: Vec<_> =
            names.iter().map(|name| MetricSpec::scalar(name)).chain([MetricSpec::scalar("loss")]).collect();
        let ids = store.runs.intern_metrics(p, &specs).await.unwrap();
        let mut scalar = ScalarColumns::default();
        for (i, id) in ids.iter().enumerate() {
            for step in 0..64 {
                scalar.push(id.id.0, Some(step), None, None, (i + 1) as f64);
            }
        }
        store
            .append_columns(p, run, Key { attempt, writer, seq: 1 }, scalar, FixedCountsBatch::default())
            .await
            .unwrap();
        store.close().await.unwrap();
    });
    dir
}
#[test]
fn audit_curve_resource_keys() {
    const N: usize = 72;
    let names: Vec<_> = (0..N).map(|i| format!("grad/layer_{i}/norm")).collect();
    let dir = data(&names);
    SEEN.with_borrow_mut(|seen| seen.clear());
    let mut ui = Headless::open(dir.path(), "screen=run&run=layers&project=lab&heatmap=0&tree=0");
    let med = |step: usize| format!("med {}", trk_viz_scene::format::value(step as f64));
    ui.wait(|s| s == med(N + 1));
    for _ in 0..10 {
        ui.draw(vec![]);
    }
    assert_eq!(SEEN.with_borrow(|seen| seen.len()), 1, "unchanged loss plot keeps its ID");
    for (i, name) in names.iter().enumerate() {
        assert!(ui.palette(name));
        ui.wait(|s| s == med(i + 1));
    }
    ui.draw(vec![]);
    let (ids, positions, alive) = SEEN.with_borrow(|seen| {
        let positions: std::collections::HashSet<_> = seen.values().map(|(_, p, _)| (p.x as u32, p.y as u32)).collect();
        let alive = seen.values().filter(|(_, _, w)| w.strong_count() > 0).count();
        (seen.len(), positions.len(), alive)
    });
    eprintln!(
        "After {N} scalar pins, {positions} distinct plot positions generated {ids} distinct nonempty curve IDs. With rendering disabled {alive} sources remain live."
    );
    assert_eq!(positions, 2);
    assert!(alive <= 64, "scene cache should be bounded independently");
    drop(ui);
    assert!(
        SEEN.with_borrow(|seen| seen.values().all(|(_, _, w)| w.strong_count() == 0)),
        "observer never holds strips alive"
    );
    assert_eq!(ids, positions, "renderer cache keys for two visible plots");
}

#[test]
fn control_runs_tab_space() {
    let dir = data(&[]);
    let mut ui = Headless::open(dir.path(), "screen=runs&project=lab");
    ui.wait(|s| s.contains(" / 1 runs"));
    for _ in 0..16 {
        ui.key(K::Tab, Modifiers::NONE);
        ui.draw(vec![]);
        let sql = ui.labels.iter().find(|(s, _)| s == "[SQL]").unwrap().1;
        let focused = ui.ctx.memory(|m| m.focused()).and_then(|id| ui.ctx.read_response(id));
        if let Some(button) = focused.filter(|r| r.rect.contains(sql)) {
            assert!(button.has_focus());
            ui.key(K::Space, Modifiers::NONE);
            ui.draw(vec![]);
            eprintln!("Tab to [SQL], Space, resulting link {}", ui.link.borrow());
            assert!(ui.labels.iter().any(|(s, _)| s == "SQL>"));
            assert!(ui.link.borrow().contains("screen=runs&"));
            return;
        }
    }
    panic!("SQL was unreachable through Tab");
}
