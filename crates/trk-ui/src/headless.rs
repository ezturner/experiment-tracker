//! The whole app in egui without a window or a device: what a click, a key or a resize does to it.
//! Callbacks for the GPU are made but never run.

use crate::{
    app::{App, Launch},
    gpu::Gpu,
};
use eframe::{
    App as _, Frame,
    egui::{self, Event, Key as K, Modifiers, PointerButton, Pos2, RawInput, Rect, Shape, Vec2, pos2, vec2},
};
use std::{
    cell::RefCell,
    path::Path,
    rc::Rc,
    time::{Duration, Instant},
};
use trk_core::{
    AttemptSpec, Counts, FixedCountsBatch, FixedCountsSeries, MetricSpec, NULL, RunId, ScalarColumns,
    SchemaOrPlacementSpec, WriterSpec,
    api::CreateRun,
    frame::Key,
    rollout::{Rollout, RolloutUpload},
};
use trk_store::{Mode, Store, StoreConfig};
use trk_viz_data::Client;
use trk_viz_scene::Link;

const LAYERS: usize = 4;

/// Project `lab`. `base` and `other` have a loss at steps 10 and 11 and expert counts at 0 and 100,
/// `sparse` has an entropy and a layer group at steps 0 and 10,000, and `resumed` went back from step
/// 100 to 60. At step 10 every episode of `base` says ORCHID and the last one has a reward; the one of
/// `other` says LILAC.
fn data() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    let runtime = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
    runtime.block_on(async {
        let store = Store::open(StoreConfig::new(Mode::File, dir.path())).await.unwrap();
        let p = store.runs.ensure_project("local", "lab").await.unwrap().id;
        let mut specs = vec![MetricSpec::scalar("loss")];
        specs.extend((0..LAYERS).map(|l| MetricSpec::fixed_counts(format!("moe/layer_{l}/expert_counts"))));
        specs.extend((0..LAYERS).map(|l| MetricSpec::scalar(format!("grad/layer_{l}/norm"))));
        specs.push(MetricSpec::scalar("entropy"));
        let ids: Vec<i32> = store.runs.intern_metrics(p, &specs).await.unwrap().into_iter().map(|m| m.id.0).collect();
        let (loss, counts, layers) = (ids[0], &ids[1..=LAYERS], &ids[1 + LAYERS..]);
        let run = async |name: &str| {
            let req = CreateRun { name: name.into(), ..CreateRun::default() };
            RunId(store.create_run(p, req).await.unwrap().run_id)
        };
        let attempt = async |run: RunId, resume_step: Option<i64>, rows: &[(i32, i64, f64)], counts| {
            let spec = AttemptSpec { resume_step, ..AttemptSpec::default() };
            let attempt = store.create_attempt(run, spec).await.unwrap().attempt_id;
            let spec = WriterSpec { label: "r0".into(), rank: Some(0), ..WriterSpec::default() };
            let writer = store.runs.register_writer(run, &spec).await.unwrap().id.0;
            let mut scalar = ScalarColumns::default();
            for (metric, step, value) in rows {
                scalar.push(*metric, Some(*step), None, None, *value);
            }
            store.append_columns(p, run, Key { attempt, writer, seq: 1 }, scalar, counts).await.unwrap();
        };
        for (name, x, y, text, episodes) in [("base", 10.0, 10.0, "ORCHID", 201), ("other", 9.0, 11.0, "LILAC", 1)] {
            let r = run(name).await;
            let episode = |i: i64| Rollout {
                episode_id: i,
                completion: text.into(),
                verifier: format!("judge_{text}"),
                reward: if i == 200 { 0.75 } else { 0.0 },
                ..Rollout::default()
            };
            let up = RolloutUpload { step: 10, max_tokens: None, episodes: (0..episodes).map(episode).collect() };
            store.put_rollouts(r, up).await.unwrap();
            let schema = SchemaOrPlacementSpec::Routing { experts: 4 };
            let schema_id = store.runs.register_schema(r, &schema).await.unwrap();
            let of = |metric: &i32| FixedCountsSeries {
                metric: *metric,
                schema_id,
                placement_id: 0,
                width: 4,
                times_ms: vec![NULL; 2],
                steps: vec![0, 100],
                counts: Counts::U32(vec![1; 8]),
            };
            let series = counts.iter().map(of).collect();
            attempt(r, None, &[(loss, 10, x), (loss, 11, y)], FixedCountsBatch { series }).await;
        }
        let rows: Vec<_> = layers.iter().flat_map(|m| [0, 10_000].map(|step| (*m, step, 0.5))).collect();
        attempt(run("sparse").await, None, &rows, FixedCountsBatch::default()).await;
        let r = run("resumed").await;
        for (first, end) in [(0, 100), (60, 120)] {
            let rows: Vec<_> = (first..end).map(|step| (loss, step, step as f64)).collect();
            attempt(r, Some(first), &rows, FixedCountsBatch::default()).await;
        }
        store.close().await.unwrap();
    });
    dir
}

struct Headless {
    ctx: egui::Context,
    app: App,
    frame: Frame,
    /// What the address bar would show.
    link: Rc<RefCell<String>>,
    size: Vec2,
    /// Every text drawn last, and the middle of it.
    labels: Vec<(String, Pos2)>,
}

impl Headless {
    fn open(dir: &Path, link: &str) -> Self {
        let (root, visited) = (dir.to_owned(), Rc::new(RefCell::new(String::new())));
        let link_of = visited.clone();
        let launch = Launch {
            client: Box::new(move |_| Client::open(&root, || ()).unwrap()),
            link: Link::parse(link),
            direct: true,
            data_dir: Some(dir.display().to_string()),
            provenance: false,
            copy: Box::new(Link::write),
            visit: Box::new(move |s| *visited.borrow_mut() = s.to_owned()),
            page: Box::new(|_| false),
            save: Box::new(|_| Err("no files here".into())),
        };
        let gpu = Gpu {
            backend: "headless",
            adapter: String::new(),
            compute: false,
            timestamps: false,
            meter: Default::default(),
        };
        let ctx = egui::Context::default();
        let app = App::with(&ctx, gpu, launch);
        let size = vec2(1440.0, 900.0);
        Self { ctx, app, frame: Frame::_new_kittest(), link: link_of, size, labels: vec![] }
    }

    fn draw(&mut self, events: Vec<Event>) {
        let screen_rect = Some(Rect::from_min_size(Pos2::ZERO, self.size));
        let input = RawInput { screen_rect, events, ..RawInput::default() };
        let mut out = self.ctx.run_ui(input, |ui| self.app.ui(ui, &mut self.frame));
        out.textures_delta.clear();
        let text = |s: &Shape| match s {
            Shape::Text(t) => Some((t.galley.text().to_owned(), t.pos + t.galley.size() * 0.5)),
            _ => None,
        };
        self.labels = out.shapes.iter().filter_map(|s| text(&s.shape)).collect();
    }

    fn sees(&self, is: impl Fn(&str) -> bool) -> bool {
        self.labels.iter().any(|(s, _)| is(s))
    }

    /// Draws until some text is there.
    fn wait(&mut self, is: impl Fn(&str) -> bool) {
        let start = Instant::now();
        loop {
            self.draw(vec![]);
            if self.sees(&is) {
                return;
            }
            assert!(start.elapsed() < Duration::from_secs(10), "{:?}", self.labels);
            std::thread::sleep(Duration::from_millis(3));
        }
    }

    fn key(&mut self, key: K, modifiers: Modifiers) {
        let event = |pressed| Event::Key { key, physical_key: None, pressed, repeat: false, modifiers };
        self.draw(vec![event(true), event(false)]);
    }

    fn press(&mut self, pos: Pos2, pressed: bool) {
        self.draw(vec![Event::PointerButton {
            pos,
            button: PointerButton::Primary,
            pressed,
            modifiers: Modifiers::NONE,
        }]);
    }

    fn drag(&mut self, from: Pos2, to: Pos2) {
        self.draw(vec![Event::PointerMoved(from)]);
        self.press(from, true);
        self.draw(vec![Event::PointerMoved(from.lerp(to, 0.5))]);
        self.draw(vec![Event::PointerMoved(to)]);
        self.press(to, false);
    }

    fn click(&mut self, at: Pos2) {
        self.drag(at, at);
    }

    fn double_click(&mut self, at: Pos2) {
        // Long enough after any other click not to count as the third.
        for _ in 0..60 {
            self.draw(vec![]);
        }
        self.click(at);
        self.click(at);
    }

    /// Runs the command of the palette that `text` finds first.
    fn palette(&mut self, text: &str) {
        self.key(K::K, Modifiers::COMMAND);
        self.draw(vec![]);
        self.draw(vec![Event::Text(text.to_owned())]);
        self.draw(vec![]);
        // Typed above, and listed below.
        assert!(self.labels.iter().filter(|(s, _)| s == text).count() >= 2, "no {text} in {:?}", self.labels);
        self.key(K::Enter, Modifiers::NONE);
        self.draw(vec![]);
    }

    fn at(&self, text: &str) -> Pos2 {
        self.labels.iter().find(|(s, _)| s == text).unwrap_or_else(|| panic!("no {text} in {:?}", self.labels)).1
    }
}

const SPARSE: &str = "screen=run&run=sparse&project=lab&group=grad/layer_N/norm&heatmap=1";
const ROUTING: &str = "screen=routing&run=base&project=lab";
const RESUMED: &str = "screen=run&run=resumed&project=lab&view=all";

#[test]
fn a_heatmap_without_samples_in_view_says_so_and_zooms_back_out() {
    let dir = data();
    let mut ui = Headless::open(dir.path(), SPARSE);
    ui.wait(|s| s == "L03");
    // Over the heatmap's own axis, from about step 4,000 to 6,000.
    let cells = ui.at("L03");
    let at = |ui: &Headless, f: f32| pos2(cells.x + 20.0 + f * (ui.size.x - cells.x - 90.0), cells.y);
    let (from, to) = (at(&ui, 0.4), at(&ui, 0.6));
    ui.drag(from, to);
    ui.wait(|s| s.contains("no samples in this window"));
    assert!(ui.link.borrow().contains("step="), "{}", ui.link.borrow());
    // Nothing is under the pointer, so a click has no layer to pin.
    ui.click(from);
    ui.draw(vec![]);
    assert!(!ui.link.borrow().contains("layer="), "{}", ui.link.borrow());
    ui.key(K::Num0, Modifiers::NONE);
    ui.wait(|s| s == "L03");
    // A link opens right there, too.
    Headless::open(dir.path(), &format!("{SPARSE}&step=5000..5010")).wait(|s| s.contains("no samples in this window"));
}

#[test]
fn a_routing_window_without_samples_says_so_and_goes_back() {
    let dir = data();
    let mut ui = Headless::open(dir.path(), &format!("{ROUTING}&step=10..20"));
    ui.wait(|s| s.contains("no samples in this window"));
    assert!(!ui.sees(|s| s.starts_with("avg_max=")), "figures of nothing: {:?}", ui.labels);
    // The pointer finds no cell, and the brush still works.
    ui.click(ui.at("no samples in this window"));
    let brush = pos2(700.0, ui.at("100").y);
    ui.double_click(brush);
    ui.wait(|s| s == "MOE 4×4");
}

/// Every plot has to survive the height that is left when a drawer opens or a window shrinks.
#[test]
fn no_window_size_is_too_small_to_draw() {
    let dir = data();
    for (link, ready) in [
        (RESUMED, "med "),
        (SPARSE, "L03"),
        (ROUTING, "MOE 4×4"),
        ("screen=compare&project=lab&runs=base,other&align=step", "B "),
        ("screen=evals&project=lab&runs=base,other", ""),
    ] {
        let mut ui = Headless::open(dir.path(), link);
        ui.wait(|s| s.starts_with(ready));
        for sql in [false, true] {
            if sql {
                ui.key(K::S, Modifiers::SHIFT);
                ui.wait(|s| s == "SQL>");
            }
            for size in (60..=900).step_by(3) {
                ui.size = vec2(1440.0, size as f32);
                ui.draw(vec![]);
            }
            for size in (60..=1440).step_by(7) {
                ui.size = vec2(size as f32, 900.0);
                ui.draw(vec![]);
            }
            ui.size = vec2(1440.0, 900.0);
            ui.draw(vec![]);
        }
    }
}

#[test]
fn the_sql_drawer_fits_over_a_rewound_run() {
    let dir = data();
    let mut ui = Headless::open(dir.path(), RESUMED);
    ui.size.y = 435.0;
    ui.wait(|s| s.starts_with("med "));
    assert!(ui.sees(|s| s == "att#1"), "{:?}", ui.labels);
    ui.key(K::S, Modifiers::SHIFT);
    ui.wait(|s| s == "SQL>");
    ui.size.y = 600.0;
    ui.draw(vec![]);
    ui.draw(vec![]);
    // Dragged up until hardly any of the plots is left.
    let top = ui.at("SQL>").y;
    for to in [300.0, 200.0, 120.0, 60.0] {
        let edge = ui.at("SQL>").y - 14.0;
        ui.drag(pos2(700.0, edge), pos2(700.0, to));
    }
    assert!(ui.at("SQL>").y < top, "the drawer did not grow");
}

#[test]
fn the_transcript_is_the_one_of_the_run_on_screen() {
    let dir = data();
    let mut ui = Headless::open(dir.path(), "screen=rollouts&project=lab&run=base&step=10&ep=0");
    ui.wait(|s| s == "ORCHID");
    ui.palette("other");
    ui.wait(|s| s.contains("judge_LILAC"));
    ui.wait(|s| matches!(s, "LILAC" | "ORCHID"));
    assert!(ui.sees(|s| s == "LILAC") && !ui.sees(|s| s == "ORCHID"), "{:?}", ui.labels);
    // And back.
    ui.palette("base");
    ui.wait(|s| s.contains("judge_ORCHID"));
    ui.wait(|s| matches!(s, "LILAC" | "ORCHID"));
    assert!(ui.sees(|s| s == "ORCHID") && !ui.sees(|s| s == "LILAC"), "{:?}", ui.labels);
}

/// Each column of the matrix has a snapshot of its own, which is what every pin there has to set.
#[test]
fn whatever_pins_the_eval_matrix_pins_its_columns() {
    let dir = data();
    let mut ui = Headless::open(dir.path(), "screen=evals&project=lab&runs=base,other");
    ui.wait(|s| s == "Copy TSV");
    let link = |ui: &mut Headless, pinned: bool| {
        ui.draw(vec![]);
        ui.draw(vec![]);
        assert_eq!(ui.link.borrow().contains("snap"), pinned, "{}", ui.link.borrow());
        assert_eq!(ui.sees(|s| s.contains(" snap=")), pinned, "the columns say so: {:?}", ui.labels);
    };
    link(&mut ui, false);
    // On the screen itself, where no footer has to be switched on first.
    ui.click(ui.at("Pin"));
    link(&mut ui, true);
    ui.click(ui.at("Unpin"));
    link(&mut ui, false);
    // In the settings (bottom of the left navigation rail), and back in the header.
    ui.click(crate::chrome::rail_button_center(ui.size, false, "nav_settings"));
    ui.wait(|s| s == "Snapshot Pinning");
    ui.click(ui.at("Pin"));
    ui.key(K::Escape, Modifiers::NONE);
    link(&mut ui, true);
    ui.click(ui.at("pinned ×"));
    link(&mut ui, false);
    ui.palette("toggle: pin snapshot");
    link(&mut ui, true);
}

/// Only scalars have curves. Expert counts are on the routing screen.
#[test]
fn expert_counts_open_where_they_are_drawn() {
    let dir = data();
    let run = "screen=run&project=lab&run=base&tree=1";
    let routing = |ui: &mut Headless| {
        ui.wait(|s| s == "MOE 4×4" || s.contains("does not hold scalars"));
        assert!(!ui.sees(|s| s.contains("does not hold scalars")), "{:?}", ui.labels);
        assert!(ui.link.borrow().contains("screen=routing"), "{}", ui.link.borrow());
    };
    let mut ui = Headless::open(dir.path(), run);
    ui.wait(|s| s == "moe/expert_counts [4]");
    ui.click(ui.at("moe/expert_counts [4]"));
    routing(&mut ui);
    for command in ["moe/layer_0/expert_counts", "moe/layer_N/expert_counts"] {
        let mut ui = Headless::open(dir.path(), run);
        ui.wait(|s| s.starts_with("med "));
        ui.palette(command);
        routing(&mut ui);
    }
    // A link may still ask for their heatmap.
    let mut ui = Headless::open(dir.path(), &format!("{run}&heatmap=1&group=moe/layer_N/expert_counts"));
    ui.wait(|s| s.starts_with("med "));
    for _ in 0..50 {
        ui.draw(vec![]);
        std::thread::sleep(Duration::from_millis(2));
    }
    assert!(!ui.sees(|s| s.contains("does not hold scalars")), "{:?}", ui.labels);
}

#[test]
fn the_palette_resets_the_zoom_of_the_screen_on_show() {
    let dir = data();
    let link = "screen=compare&project=lab&runs=base,other&align=step&step=5..15";
    let after = |reset: &dyn Fn(&mut Headless)| {
        let mut ui = Headless::open(dir.path(), link);
        ui.wait(|s| s.starts_with("B "));
        assert!(ui.link.borrow().contains("step=5..15"), "{}", ui.link.borrow());
        reset(&mut ui);
        ui.draw(vec![]);
        ui.link.borrow().clone()
    };
    let key = after(&|ui| ui.key(K::Num0, Modifiers::NONE));
    assert!(!key.contains("step="), "{key}");
    assert_eq!(after(&|ui| ui.palette("reset zoom")), key);
}

#[test]
fn enter_and_space_press_the_focused_button() {
    let dir = data();
    for key in [K::Enter, K::Space] {
        let mut ui = Headless::open(dir.path(), "screen=runs&project=lab");
        ui.wait(|s| s == "sparse");
        let sql_pos = crate::chrome::rail_button_center(ui.size, false, "nav_sql");
        let mut found = false;
        for _ in 0..32 {
            ui.key(K::Tab, Modifiers::NONE);
            ui.draw(vec![]);
            let focused = ui.ctx.memory(|m| m.focused()).and_then(|id| ui.ctx.read_response(id));
            if focused.is_some_and(|r| r.rect.contains(sql_pos)) {
                found = true;
                break;
            }
        }
        assert!(found, "Tab never reached the SQL rail button");
        ui.key(key, Modifiers::NONE);
        ui.draw(vec![]);
        assert!(ui.sees(|s| s == "SQL>") && ui.link.borrow().contains("screen=runs"), "{key:?}: {}", ui.link.borrow());
    }
    // Without a focused button, and from the filter, Enter opens the selected run as before.
    for filter in [false, true] {
        let mut ui = Headless::open(dir.path(), "screen=runs&project=lab");
        ui.wait(|s| s == "sparse");
        if filter {
            ui.key(K::Slash, Modifiers::NONE);
            ui.draw(vec![]);
            ui.draw(vec![Event::Text("sparse".into())]);
        }
        ui.key(K::Enter, Modifiers::NONE);
        ui.draw(vec![]);
        assert!(ui.link.borrow().contains("screen=run&"), "filter {filter}: {}", ui.link.borrow());
    }
}

/// What only the last of many rows has must not be rounded away.
#[test]
fn a_late_fraction_shows_in_the_grid() {
    let dir = data();
    let mut ui = Headless::open(dir.path(), "screen=run&run=base&project=lab");
    ui.wait(|s| s.starts_with("med "));
    ui.key(K::S, Modifiers::SHIFT);
    ui.wait(|s| s == "SQL>");
    ui.key(K::A, Modifiers::COMMAND);
    ui.draw(vec![Event::Paste("SELECT episode_id, reward FROM rollouts ORDER BY episode_id".into())]);
    ui.key(K::Enter, Modifiers::NONE);
    ui.wait(|s| s.starts_with("201 rows"));
    ui.draw(vec![Event::PointerMoved(ui.at("episode_id") + vec2(0.0, 60.0))]);
    ui.draw(vec![Event::MouseWheel {
        phase: egui::TouchPhase::Move,
        source: egui::MouseWheelSource::Unknown,
        unit: egui::MouseWheelUnit::Point,
        delta: vec2(0.0, -6500.0),
        modifiers: Modifiers::NONE,
    }]);
    ui.wait(|s| s == "200");
    let y = ui.labels.iter().filter(|(s, _)| s == "200").map(|(_, p)| p.y).fold(0.0, f32::max);
    let row: Vec<&str> = ui.labels.iter().filter(|(_, p)| (p.y - y).abs() < 1.0).map(|(s, _)| s.as_str()).collect();
    assert!(row.contains(&"0.7500"), "{row:?}");
}

/// The renderer keeps buffers for every curve it has seen, so there may only be as many as places.
#[test]
fn a_plot_keeps_its_buffers_whatever_it_shows() {
    let dir = data();
    let seen = || crate::gpu::curves::tests::SEEN.take();
    let mut ui = Headless::open(dir.path(), "screen=run&project=lab&run=sparse&tree=0&heatmap=0");
    ui.wait(|s| s == "entropy");
    ui.wait(|s| s.starts_with("med "));
    seen();
    for layer in 0..LAYERS {
        ui.palette(&format!("grad/layer_{layer}/norm"));
        ui.wait(|s| s == format!("grad/layer_{layer}/norm"));
        for _ in 0..20 {
            ui.draw(vec![]);
            std::thread::sleep(Duration::from_millis(1));
        }
    }
    assert_eq!(seen().len(), 2, "two plots");
    let mut places = vec![];
    for runs in ["base,other", "sparse,base"] {
        let mut ui = Headless::open(dir.path(), &format!("screen=compare&project=lab&runs={runs}&align=step&delta=1"));
        ui.wait(|s| s.starts_with("A "));
        seen();
        ui.draw(vec![]);
        places.push(seen());
    }
    assert_eq!(places[0].len(), 3, "both runs and their difference");
    assert!(!places[1].is_empty() && places[1].is_subset(&places[0]), "{places:?}");
}
