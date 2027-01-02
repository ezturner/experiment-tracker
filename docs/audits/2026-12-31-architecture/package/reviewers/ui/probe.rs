//! Real app, UI modules and local client. No window, device or shader execution.
//! Keep this source four directories below the repository root for #[path].
//! Run with the audit helper. audit_* tests assert desired outcomes.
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

use std::{
    path::Path,
    time::{Duration, Instant},
};
use trk_core::{
    AttemptSpec, Counts, FixedCountsBatch, FixedCountsSeries, MetricSpec, NULL, RunId, ScalarColumns,
    SchemaOrPlacementSpec, WriterSpec, api::CreateRun, frame::Key,
};
use trk_store::{Mode, Store, StoreConfig};
use trk_viz_data::Client;
use trk_viz_scene::Link;

fn data() -> (tempfile::TempDir, i64) {
    let dir = tempfile::tempdir_in(Path::new(file!()).parent().unwrap()).unwrap();
    let runtime = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
    let snap = runtime.block_on(async {
        let store = Store::open(StoreConfig::new(Mode::File, dir.path())).await.unwrap();
        let catalog = &store.runs;
        let p = catalog.ensure_project("local", "lab").await.unwrap().id;
        let w = WriterSpec { label: "r0".into(), rank: Some(0), ..Default::default() };
        let mut specs = vec![MetricSpec::scalar("loss")];
        specs.extend((0..4).map(|l| MetricSpec::fixed_counts(format!("moe/layer_{l}/expert_counts"))));
        let ids = catalog.intern_metrics(p, &specs).await.unwrap();
        for (name, x, y) in [("base", 10., 10.), ("other", 9., 11.)] {
            let req = CreateRun { name: name.into(), ..Default::default() };
            let r = RunId(store.create_run(p, req).await.unwrap().run_id);
            let attempt = store.create_attempt(r, AttemptSpec::default()).await.unwrap().attempt_id;
            let writer = catalog.register_writer(r, &w).await.unwrap().id.0;
            let schema_id = catalog.register_schema(r, &SchemaOrPlacementSpec::Routing { experts: 4 }).await.unwrap();
            let series = ids
                .iter()
                .skip(1)
                .map(|id| FixedCountsSeries {
                    metric: id.id.0,
                    schema_id,
                    placement_id: 0,
                    width: 4,
                    times_ms: vec![NULL; 2],
                    steps: vec![0, 100],
                    counts: Counts::U32(vec![1; 8]),
                })
                .collect();
            let mut scalar = ScalarColumns::default();
            scalar.push(ids[0].id.0, Some(10), None, None, x);
            scalar.push(ids[0].id.0, Some(11), None, None, y);
            let key = Key { attempt, writer, seq: 1 };
            store.append_columns(p, r, key, scalar, FixedCountsBatch { series }).await.unwrap();
            if name == "base" {
                use trk_core::rollout::{Rollout, RolloutUpload};
                let episodes = (0..201)
                    .map(|episode_id| Rollout {
                        episode_id,
                        reward: if episode_id == 200 { 0.75 } else { 0. },
                        ..Default::default()
                    })
                    .collect();
                store.put_rollouts(r, RolloutUpload { step: 10, episodes, max_tokens: None }).await.unwrap();
            }
        }
        let layers = catalog
            .intern_metrics(p, &(0..4).map(|l| MetricSpec::scalar(format!("grad/layer_{l}/norm"))).collect::<Vec<_>>())
            .await
            .unwrap();
        let r =
            RunId(store.create_run(p, CreateRun { name: "sparse".into(), ..Default::default() }).await.unwrap().run_id);
        let a = store.create_attempt(r, AttemptSpec::default()).await.unwrap();
        let writer = catalog.register_writer(r, &w).await.unwrap().id.0;
        let mut scalar = ScalarColumns::default();
        for m in layers {
            for step in [0, 10000] {
                scalar.push(m.id.0, Some(step), None, None, 0.5);
            }
        }
        store
            .append_columns(p, r, Key { attempt: a.attempt_id, writer, seq: 1 }, scalar, FixedCountsBatch::default())
            .await
            .unwrap();
        let r = RunId(
            store.create_run(p, CreateRun { name: "resumed".into(), ..Default::default() }).await.unwrap().run_id,
        );
        let mut snap = 0;
        for (first, end) in [(0, 100), (60, 120)] {
            let a =
                store.create_attempt(r, AttemptSpec { resume_step: Some(first), ..Default::default() }).await.unwrap();
            let writer = catalog.register_writer(r, &w).await.unwrap().id.0;
            let key = Key { attempt: a.attempt_id, writer, seq: a.attempt_number.into() };
            let mut scalar = ScalarColumns::default();
            for step in first..end {
                scalar.push(ids[0].id.0, Some(step), None, None, step as f64);
            }
            let reply = store.append_columns(p, r, key, scalar, FixedCountsBatch::default()).await.unwrap();
            if first == 0 {
                snap = reply.snapshot
            }
        }
        store.close().await.unwrap();
        snap
    });
    (dir, snap)
}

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
const COMPARE: &str = "screen=compare&project=lab&runs=base,other&align=step";
const RESUMED: &str = "screen=run&run=resumed&project=lab&view=all&heatmap=0";

#[test]
fn audit_compare_same_step() {
    let (dir, _) = data();
    let mut ui = Headless::open(dir.path(), &format!("{COMPARE}&hover_step=10"));
    ui.wait(|s| s == "B 9.0000");
    let values: Vec<_> = ui
        .labels
        .iter()
        .map(|(s, _)| s.as_str())
        .filter(|s| s.starts_with("Δ ") || s.starts_with("A ") || s.starts_with("B "))
        .collect();
    assert!(
        values.contains(&"A 10.0000") && values.contains(&"B 9.0000") && values.contains(&"Δ -1.0000"),
        "step 10 readouts {values:?}"
    );
}

#[test]
fn audit_routing_gap() {
    let (dir, _) = data();
    let q = "screen=routing&run=base&project=lab&step=";
    Headless::open(dir.path(), &format!("{q}0..1")).wait(|s| s == "MOE 4×4");
    Headless::open(dir.path(), &format!("{q}10..20")).wait(|s| s == "MOE 0×0" || s.contains("no samples"));
}

#[test]
fn audit_pinned_last_step() {
    let (dir, snap) = data();
    let mut ui = Headless::open(dir.path(), &format!("{RESUMED}&snap={snap}"));
    ui.wait(|s| s.starts_with("med "));
    let labels: Vec<_> = ui
        .labels
        .iter()
        .map(|(s, _)| s.as_str())
        .filter(|s| s.starts_with("med ") || s.starts_with("snap=") || s.starts_with("att#") || s.starts_with("dur="))
        .collect();
    eprintln!("snap {snap} labels {labels:?}");
    assert!(labels.iter().any(|s| s.starts_with(&format!("snap={snap} "))));
    assert!(labels.iter().any(|s| s.starts_with("med 99.")), "original last recorded loss at step 99");
}

#[test]
fn audit_small_height_with_sql() {
    let (dir, _) = data();
    let mut ui = Headless::open(dir.path(), RESUMED);
    ui.size.y = 435.;
    ui.wait(|s| s.starts_with("med "));
    ui.key(K::S, Modifiers::SHIFT);
    ui.wait(|s| s == "SQL>");
}

#[test]
fn audit_palette_compare_reset() {
    let (dir, _) = data();
    let mut ui = Headless::open(dir.path(), &format!("{COMPARE}&step=5..15&hover_step=10"));
    ui.wait(|s| s == "B 9.0000");
    assert!(ui.link.borrow().contains("step=5..15"));
    assert!(ui.palette("reset zoom"));
    let after = ui.link.borrow().clone();
    ui.draw(vec![]);
    ui.key(K::Num0, Modifiers::NONE);
    let control = ui.link.borrow().clone();
    eprintln!("palette {after} versus 0 key {control}");
    assert!(!control.contains("step=5..15"));
    assert_eq!(after, control);
}

#[test]
fn audit_late_fraction() {
    let (dir, _) = data();
    let mut ui = Headless::open(dir.path(), "screen=run&run=base&project=lab&heatmap=0");
    ui.wait(|s| s.starts_with("med "));
    ui.key(K::S, Modifiers::SHIFT);
    ui.wait(|s| s == "SQL>");
    ui.key(K::A, Modifiers::COMMAND);
    ui.draw(vec![Event::Paste("SELECT episode_id,reward FROM rollouts ORDER BY episode_id".into())]);
    ui.key(K::Enter, Modifiers::NONE);
    ui.wait(|s| s.starts_with("201 rows"));
    ui.click("[Copy TSV]");
    let row = ui.copied.lines().last().unwrap().to_owned();
    assert!(row.ends_with("0.75"), "{row}");
    ui.draw(vec![Event::PointerMoved(egui::pos2(120., 760.))]);
    ui.draw(vec![Event::MouseWheel {
        phase: egui::TouchPhase::Move,
        source: egui::MouseWheelSource::Unknown,
        unit: egui::MouseWheelUnit::Point,
        delta: egui::vec2(0., -6500.),
        modifiers: Modifiers::NONE,
    }]);
    ui.wait(|s| s == "200");
    let y = ui.labels.iter().find(|(s, p)| s == "200" && p.y > 650.).unwrap().1.y;
    let labels: Vec<_> = ui.labels.iter().filter(|(_, p)| (p.y - y).abs() < 1.).map(|(s, _)| s.as_str()).collect();
    assert!(labels.iter().any(|s| s.starts_with("0.75")), "Copy TSV {row:?}, displayed {labels:?}");
}

#[test]
fn audit_native_resized_sql() {
    let (dir, _) = data();
    let mut ui = Headless::open(dir.path(), RESUMED);
    ui.size.y = 600.;
    ui.wait(|s| s.starts_with("med "));
    ui.key(K::S, Modifiers::SHIFT);
    ui.wait(|s| s == "SQL>");
    let start = egui::pos2(600., 358.);
    let end = egui::pos2(600., 200.);
    ui.draw(vec![Event::PointerMoved(start)]);
    ui.draw(vec![Event::PointerButton {
        pos: start,
        button: egui::PointerButton::Primary,
        pressed: true,
        modifiers: Modifiers::NONE,
    }]);
    ui.draw(vec![Event::PointerMoved(end)]);
    ui.draw(vec![Event::PointerButton {
        pos: end,
        button: egui::PointerButton::Primary,
        pressed: false,
        modifiers: Modifiers::NONE,
    }]);
    ui.draw(vec![]);
    assert!(ui.labels.iter().any(|(s, p)| s == "SQL>" && p.y < 330.), "{:?}", ui.labels);
}

#[test]
fn audit_palette_pin_counts() {
    let (dir, _) = data();
    let mut ui = Headless::open(dir.path(), "screen=run&run=base&project=lab&heatmap=0");
    ui.wait(|s| s.starts_with("med "));
    if !ui.palette("moe/layer_0/expert_counts") {
        return;
    }
    // Here routing the supported counts to the existing Routing view is a valid action.
    ui.wait(|s| s.contains("does not hold scalars") || s == "MOE 4×4");
    let problem = ui.labels.iter().find(|(s, _)| s.contains("does not hold scalars"));
    assert!(problem.is_none(), "selected a listed command {problem:?}");
}

#[test]
fn audit_empty_heatmap_window() {
    let (dir, _) = data();
    let q = "screen=run&run=sparse&project=lab&group=grad/layer_N/norm&heatmap=1";
    Headless::open(dir.path(), q).wait(|s| s == "L03");
    Headless::open(dir.path(), &format!("{q}&step=5000..5010")).wait(|s| s.contains("no samples"));
}

#[test]
fn audit_tree_count_group() {
    let (dir, _) = data();
    let mut ui = Headless::open(dir.path(), "screen=run&run=base&project=lab&heatmap=0&tree=1");
    ui.wait(|s| s.starts_with("med "));
    ui.wait(|s| s == "moe/expert_counts [4]");
    ui.click("moe/expert_counts [4]");
    // Here routing the supported counts to the existing Routing view is a valid action.
    ui.wait(|s| s.contains("does not hold scalars") || s == "MOE 4×4");
    let problem = ui.labels.iter().find(|(s, _)| s.contains("does not hold scalars"));
    assert!(problem.is_none(), "selected count group {problem:?}");
}

#[test]
fn audit_runs_tab_enter() {
    let (dir, _) = data();
    let mut ui = Headless::open(dir.path(), "screen=runs&project=lab");
    ui.wait(|s| s.contains(" / 4 runs"));
    for _ in 0..16 {
        ui.key(K::Tab, Modifiers::NONE);
        ui.draw(vec![]);
        let sql = ui.labels.iter().find(|(s, _)| s == "[SQL]").unwrap().1;
        let focused = ui.ctx.memory(|m| m.focused()).and_then(|id| ui.ctx.read_response(id));
        if let Some(button) = focused.filter(|r| r.rect.contains(sql)) {
            assert!(button.has_focus());
            let before = ui.link.borrow().clone();
            ui.key(K::Enter, Modifiers::NONE);
            ui.draw(vec![]);
            let after = ui.link.borrow().clone();
            assert!(ui.labels.iter().any(|(s, _)| s == "SQL>"), "Tab to [SQL], Enter, from {before:?} to {after:?}");
            return;
        }
    }
    panic!("SQL was unreachable through Tab");
}
