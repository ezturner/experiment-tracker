//! The frame loop: input, data, measurements, then whichever screen is open.

use crate::{
    chrome, compare, evals,
    gpu::{self, Gpu},
    rollouts, routing, run, runs, settings, sql,
    theme::{self, Metrics, WireframeTheme},
    traces,
};
use eframe::egui::{self, Key, Modifiers, Pos2, Ui};
use std::{collections::VecDeque, time::Duration};
use trk_core::api::RunDetail;
use trk_viz_data::{Client, File, series::median};
use trk_viz_scene::{
    Link, Scene, Session,
    compare::MOST,
    link::{Compute, Screen, Theme},
    session::Tag,
    timing::Sample,
};
use web_time::{Instant, SystemTime, UNIX_EPOCH};

/// What the footer's times stand for: the last two seconds, and no more frames than this.
const FRAMES: usize = 240;
const RECENT: f64 = 2.0;

/// Everything a screen may read and change while drawing one frame.
pub struct Cx<'a> {
    pub t: &'static WireframeTheme,
    pub m: Metrics,
    pub scene: &'a mut Scene,
    pub session: &'a mut Session,
    pub gpu: &'a Gpu,
    pub local: &'a mut Local,
    pub keys: Keys,
    pub frame: u64,
    /// Forces every kernel to run, this many times.
    pub repeat: Option<u32>,
    pub now_ms: i64,
    /// Seconds since the start.
    pub time: f64,
}

impl Cx<'_> {
    /// Goes to a screen, which for the fourth means with the runs checked on the first.
    pub fn go(&mut self, screen: Screen) {
        self.local.go(self.scene, self.session, screen, self.time);
    }
    /// Draws the open menu. Returns the item just picked.
    pub fn menu(&mut self, ui: &Ui, at: Pos2, width: f32, items: &[(String, String)]) -> Option<usize> {
        // At least `width`, and more if a name and its note would meet.
        let advance = ui.ctx().fonts_mut(|f| f.glyph_width(&theme::font::mono(), '0'));
        let longest = items.iter().map(|(a, b)| a.chars().count() + b.chars().count()).max().unwrap_or(0);
        let width = width.max((longest as f32 * advance + 36.0).ceil());
        let (picked, outside) = chrome::menu(ui, self.t, "menu", at, width, items);
        if picked.is_some() || (outside && !self.local.menu_fresh) {
            self.local.menu = None;
        }
        picked
    }
    pub fn toast(&mut self, text: impl Into<String>) {
        self.local.toast = Some((text.into(), self.time + 3.0));
    }
    /// Shows a metric where it is drawn, or says that it is nowhere.
    pub fn open_metric(&mut self, d: &RunDetail, id: i32) {
        if !self.scene.open_metric(d, id) {
            self.toast("nothing draws this kind of metric");
        }
    }
    /// The same for the layers of a group.
    pub fn open_group(&mut self, d: &RunDetail, key: &str) {
        if !self.scene.open_group(d, key) {
            self.toast("nothing draws this kind of metric");
        }
    }
    pub fn open_palette(&mut self) {
        self.scene.display_menu = false;
        self.scene.palette = true;
        self.local.palette_text.clear();
        self.local.palette_row = 0;
        self.local.palette_fresh = true;
    }
}

/// Keys for the list that has the attention.
#[derive(Clone, Copy, Default)]
pub struct Keys {
    pub down: bool,
    pub up: bool,
    pub enter: bool,
    pub space: bool,
    /// Nothing is being typed into, so letters are commands.
    pub free: bool,
}

/// The lists that hang below a control of Screens 5 and 6. One is open at most.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Menu {
    Step,
    Target,
    Reference,
    Sort,
    /// Other runs with something to show.
    Run,
    /// Abandoned-attempt rewind steps when a run has several.
    Rewinds,
}

type Save = Box<dyn Fn(&File) -> Result<String, String>>;

/// State of widgets, which no link reproduces.
pub struct Local {
    pub runs: runs::RunsView,
    pub runs_row: Option<usize>,
    pub scroll_to: Option<usize>,
    pub only_checked: bool,
    pub state_menu: bool,
    /// Screen 4's `[+Run]`: what is typed there, and whether it just opened.
    pub add_run: Option<(String, bool)>,
    /// Screen 7's `[+Ckpt]`: what is typed there, and whether it just opened.
    pub add_ckpt: Option<(String, bool)>,
    /// The SQL drawer's result, laid out.
    pub sql: sql::View,
    pub focus_sql: bool,
    pub pointing: bool,
    pub tree_row: Option<usize>,
    pub tree_offset: f32,
    pub anomaly_row: Option<usize>,
    /// The next filter field drawn takes the keyboard.
    pub focus_filter: bool,
    /// Steps being brushed, from where the drag began.
    pub brush: Option<[f64; 2]>,
    pub palette_text: String,
    pub palette_row: usize,
    pub palette_fresh: bool,
    pub sidebar_expanded: bool,
    /// Last drawn `Display ▾` button rect in `top_bar`, used to anchor `display_popover`.
    pub display_btn: Option<eframe::egui::Rect>,
    pub start_sweep: bool,
    /// Holds the checkpoint popover open.
    pub provenance: bool,
    /// Which menu is open, and where.
    pub menu: Option<(Menu, Pos2)>,
    /// It opened in this frame: the click that did it is not one elsewhere.
    menu_fresh: bool,
    pub rollouts: rollouts::View,
    /// What laying out Screen 5 or 6 took in recent frames: when, and microseconds.
    layouts: VecDeque<(f64, f64)>,
    pub toast: Option<(String, f64)>,
    pub fps: Option<f64>,
    /// What the latest frames cost, whether or not a kernel ran in them.
    pub frames: VecDeque<Cost>,
    /// Reading a data directory without a server.
    pub direct: bool,
    /// Data directory path when reading directly without a server (`--dir`).
    pub data_dir: Option<String>,
    /// Turns a link into something that can be pasted elsewhere.
    pub link: Box<dyn Fn(&Link) -> String>,
    /// Opens a page of the server in a browser. `false` where that cannot be done.
    pub page: Box<dyn Fn(&str) -> bool>,
    /// Puts a file where downloads go, and says where that was.
    pub save: Save,
}

impl Local {
    #[cfg(test)]
    pub fn for_test() -> Self {
        Self {
            runs: runs::RunsView::default(),
            runs_row: None,
            scroll_to: None,
            only_checked: false,
            state_menu: false,
            add_run: None,
            add_ckpt: None,
            sql: sql::View::default(),
            focus_sql: false,
            pointing: false,
            tree_row: None,
            tree_offset: 0.0,
            anomaly_row: None,
            focus_filter: false,
            brush: None,
            palette_text: String::new(),
            palette_row: 0,
            palette_fresh: false,
            sidebar_expanded: false,
            display_btn: None,
            start_sweep: false,
            provenance: false,
            menu: None,
            menu_fresh: false,
            rollouts: rollouts::View::default(),
            layouts: VecDeque::new(),
            toast: None,
            fps: None,
            frames: VecDeque::new(),
            direct: false,
            data_dir: None,
            link: Box::new(|_| String::new()),
            page: Box::new(|_| false),
            save: Box::new(|_| Ok(String::new())),
        }
    }

    /// Opens a menu, or closes it when it is the one already open.
    pub fn open_menu(&mut self, menu: Menu, at: Pos2) {
        self.menu = if self.menu.is_some_and(|m| m.0 == menu) { None } else { Some((menu, at)) };
        self.menu_fresh = true;
    }

    /// Files how long a screen took to lay out in the frame at `time`.
    pub fn laid_out(&mut self, start: Instant, time: f64) {
        while self.layouts.len() == FRAMES || self.layouts.front().is_some_and(|l| time - l.0 > RECENT) {
            self.layouts.pop_front();
        }
        self.layouts.push_back((time, start.elapsed().as_secs_f64() * 1e6));
    }
    /// The median of the last two seconds, like the other times in the footer.
    pub fn layout_us(&self) -> Option<f64> {
        median(&mut self.layouts.iter().map(|l| l.1).collect::<Vec<_>>())
    }

    fn go(&mut self, scene: &mut Scene, session: &Session, screen: Screen, time: f64) {
        scene.go(screen);
        self.menu = None;
        self.add_run = None;
        self.add_ckpt = None;
        self.brush = None;
        let Some(table) = session.runs().filter(|_| screen == Screen::Compare && scene.checked.len() >= 2) else {
            return;
        };
        let named = scene.checked.iter().filter_map(|id| {
            let row = table.id.binary_search(id).ok()?;
            Some((*id, table.name(row).to_owned()))
        });
        let named: Vec<_> = named.collect();
        scene.compare.take(&named);
        if named.len() > MOST {
            self.toast = Some((format!("comparing the first {MOST} of {} checked runs", named.len()), time + 3.0));
        }
    }
}

#[derive(Clone, Copy)]
pub struct Cost {
    /// Seconds since the start.
    pub at: f64,
    /// Seconds since the frame before, if that one was followed right away.
    pub gap: Option<f64>,
    pub frame_ms: f64,
    pub upload_us: f64,
    pub draw_us: f64,
}

/// How the app was started.
pub struct Launch {
    pub client: Box<dyn FnOnce(egui::Context) -> Client<Tag>>,
    pub link: Link,
    pub direct: bool,
    pub data_dir: Option<String>,
    pub provenance: bool,
    pub copy: Box<dyn Fn(&Link) -> String>,
    /// Called with the link of each new view, for the browser's address bar.
    pub visit: Box<dyn Fn(&str)>,
    pub page: Box<dyn Fn(&str) -> bool>,
    pub save: Save,
}

pub struct App {
    scene: Scene,
    session: Session,
    gpu: Gpu,
    local: Local,
    visit: Box<dyn Fn(&str)>,
    visited: String,
    themed: Option<Theme>,
    frame: u64,
    start: Instant,
    /// When the frame before this one began.
    last_frame: f64,
    /// GPU time per run of the kernels, in microseconds.
    kernel_us: Option<f64>,
    /// When kernels last ran without a usable GPU time.
    unmeasured: Option<f64>,
    waiting: bool,
    /// A link asked for a sweep: frames since everything it will draw has been here.
    settled: Option<u32>,
}

/// Frames without news before a link's sweep begins, so it measures the view and not its loading.
const SETTLE: u32 = 20;

impl App {
    pub fn new(cc: &eframe::CreationContext<'_>, launch: Launch) -> Result<Self, String> {
        let state = cc.wgpu_render_state.as_ref().ok_or("no graphics device: neither WebGPU nor WebGL2 works here")?;
        let gpu = gpu::install(state);
        Ok(Self::with(&cc.egui_ctx, gpu, launch))
    }

    /// The app on a context and a device that are there already, which a test makes up.
    pub fn with(ctx: &egui::Context, gpu: Gpu, launch: Launch) -> Self {
        theme::install_fonts(ctx);
        egui_extras::install_image_loaders(ctx);
        // The browser's and the desktop's zoom are enough.
        ctx.options_mut(|o| o.zoom_with_keyboard = false);
        let settled = (launch.link.sweep && gpu.compute).then_some(0);
        let mut scene = Scene::open(launch.link);
        scene.gpu_available = gpu.compute;
        Self {
            session: Session::new((launch.client)(ctx.clone())),
            scene,
            gpu,
            local: Local {
                runs: runs::RunsView::default(),
                runs_row: None,
                scroll_to: None,
                only_checked: false,
                state_menu: false,
                add_run: None,
                add_ckpt: None,
                sql: sql::View::default(),
                focus_sql: false,
                pointing: false,
                tree_row: None,
                tree_offset: 0.0,
                anomaly_row: None,
                focus_filter: false,
                brush: None,
                palette_text: String::new(),
                palette_row: 0,
                palette_fresh: false,
                sidebar_expanded: false,
                display_btn: None,
                start_sweep: false,
                provenance: launch.provenance,
                menu: None,
                menu_fresh: false,
                rollouts: rollouts::View::default(),
                layouts: VecDeque::new(),
                toast: None,
                fps: None,
                frames: VecDeque::new(),
                direct: launch.direct,
                data_dir: launch.data_dir,
                link: launch.copy,
                page: launch.page,
                save: launch.save,
            },
            visit: launch.visit,
            visited: String::new(),
            themed: None,
            frame: 0,
            start: Instant::now(),
            last_frame: 0.0,
            kernel_us: None,
            unmeasured: None,
            waiting: false,
            settled,
        }
    }

    /// Files what the previous frame cost, and any GPU times that have come back.
    fn measure(&mut self, frame: &eframe::Frame, now: f64) {
        let reading = self.gpu.meter.read();
        let total_ms = frame.info().cpu_usage.map(|s| f64::from(s) * 1e3);
        let extra = reading.repeats_us / 1e3;
        let frame_ms = total_ms.map(|t| (t - extra).max(0.0));
        // Only frames that follow each other closely say anything about the rate.
        let gap = Some(now - self.last_frame).filter(|g| *g > 0.0 && *g < 0.1);
        self.last_frame = now;
        if let Some(ms) = frame_ms {
            // By time as well: at one frame a second, what a drag cost would linger for minutes.
            let old = |c: &Cost| now - c.at > RECENT;
            while self.local.frames.len() == FRAMES || self.local.frames.front().is_some_and(old) {
                self.local.frames.pop_front();
            }
            let (upload_us, draw_us) = (reading.upload_us, reading.draw_us);
            self.local.frames.push_back(Cost { at: now, gap, frame_ms: ms, upload_us, draw_us });
        }
        if let Some(d) = reading.decision {
            self.scene.routed = d;
        }
        if let Some((n, compute, sample)) = reading.frame {
            self.scene.record(n, compute, Sample { frame_ms, ..sample });
            if compute == Compute::Gpu {
                self.unmeasured = Some(now);
            }
        }
        for (n, us) in reading.gpu {
            self.kernel_us = Some(us);
            self.unmeasured = None;
            self.scene.amend(n, Compute::Gpu, |s| s.compute_us = Some(us));
        }
        self.waiting = reading.waiting;

        let gaps: Vec<f64> = self.local.frames.iter().filter_map(|c| c.gap).collect();
        if gaps.len() >= 5 {
            self.local.fps = Some(gaps.len() as f64 / gaps.iter().sum::<f64>());
        }
    }

    /// How often each kernel has to run this frame for the GPU's clock to resolve it.
    fn repeats(&self) -> u32 {
        if !self.gpu.meter.is_coarse() {
            return 1;
        }
        // About 4 ms: sixty ticks of the browsers' clock, and still within a frame.
        self.kernel_us.map_or(16, |us| (4_000.0 / us.max(1.0)).clamp(1.0, 64.0) as u32)
    }

    fn keyboard(&mut self, ctx: &egui::Context, time: f64) -> Keys {
        let typing = ctx.memory(|m| m.focused().is_some()) && ctx.egui_wants_keyboard_input();
        let palette = self.scene.palette;
        let pressed = |m: Modifiers, k: Key| ctx.input_mut(|i| i.consume_key(m, k));
        if pressed(Modifiers::COMMAND, Key::K) {
            self.scene.palette = !palette;
            if self.scene.palette {
                self.scene.display_menu = false;
            }
            self.local.palette_text.clear();
            self.local.palette_row = 0;
        }
        if pressed(Modifiers::COMMAND, Key::Comma) {
            self.scene.toggle_settings();
            if !self.scene.settings {
                ctx.memory_mut(|m| {
                    if let Some(id) = m.focused() {
                        m.surrender_focus(id);
                    }
                });
            }
            return Keys::default();
        }
        // A button that has the focus is what Enter presses, as Space does.
        let button = ctx.memory(|m| m.focused().is_some()) && !ctx.text_edit_focused();
        let mut keys = Keys {
            down: pressed(Modifiers::NONE, Key::ArrowDown),
            up: pressed(Modifiers::NONE, Key::ArrowUp),
            enter: !button && pressed(Modifiers::NONE, Key::Enter),
            space: false,
            free: false,
        };
        if pressed(Modifiers::NONE, Key::Escape) {
            if self.scene.settings {
                ctx.memory_mut(|m| {
                    if let Some(id) = m.focused() {
                        m.surrender_focus(id);
                    }
                });
            }
            self.escape();
        }
        if typing || palette || self.scene.palette {
            return keys;
        }
        keys.free = true;
        let on_run = self.scene.screen == Screen::Run;
        let digits = [Key::Num1, Key::Num2, Key::Num3, Key::Num4, Key::Num5, Key::Num6, Key::Num7];
        // Over the episodes, the first digits filter by outcome (not when Settings is open).
        let taken = if !self.scene.settings && self.scene.screen == Screen::Rollouts { 3 } else { 0 };
        for (key, screen) in digits.into_iter().zip(Screen::ALL).skip(taken) {
            if pressed(Modifiers::NONE, key) {
                self.local.go(&mut self.scene, &self.session, screen, time);
            }
        }
        if pressed(Modifiers::SHIFT, Key::S) {
            sql::open_or_toggle(&mut self.scene, &mut self.local);
        }
        if pressed(Modifiers::NONE, Key::Slash) {
            self.local.focus_filter = true;
            if !self.scene.settings && on_run {
                self.scene.tree = true;
            }
        }
        if pressed(Modifiers::NONE, Key::Comma) {
            self.scene.toggle_settings();
        }
        if pressed(Modifiers::SHIFT, Key::T) {
            self.scene.toggle_theme();
        }
        if pressed(Modifiers::SHIFT, Key::Questionmark) || pressed(Modifiers::NONE, Key::Questionmark) {
            self.scene.help = !self.scene.help;
        }
        // While full-page Settings is open, do not let screen-specific hotkeys mutate the hidden screen.
        if self.scene.settings {
            keys.free = false;
            return keys;
        }
        keys.down |= pressed(Modifiers::NONE, Key::J);
        keys.up |= pressed(Modifiers::NONE, Key::K);
        // On plots, space is for panning.
        keys.space = self.scene.screen == Screen::Runs && pressed(Modifiers::NONE, Key::Space);
        if pressed(Modifiers::SHIFT, Key::P) {
            self.scene.profiler = !self.scene.profiler;
        }
        if pressed(Modifiers::NONE, Key::G) {
            self.scene.cycle_compute();
        }
        if matches!(self.scene.screen, Screen::Run | Screen::Routing) && pressed(Modifiers::NONE, Key::V) {
            self.scene.cycle_view();
        }
        if self.scene.screen == Screen::Compare {
            let c = &mut self.scene.compare;
            if pressed(Modifiers::NONE, Key::A) {
                compare::cycle(&mut self.scene, &mut self.session);
            } else if pressed(Modifiers::NONE, Key::D) {
                c.delta = !c.delta;
            } else if pressed(Modifiers::NONE, Key::C) {
                c.config = !c.config;
            }
        }
        if self.scene.screen == Screen::Evals {
            let e = &mut self.scene.evals;
            if pressed(Modifiers::NONE, Key::M) {
                e.cycle_mode();
            } else if pressed(Modifiers::NONE, Key::S) {
                e.cycle_sort();
            } else if pressed(Modifiers::NONE, Key::H) {
                e.drawer = !e.drawer;
            } else if pressed(Modifiers::NONE, Key::A) {
                e.toggle_align();
            }
        }
        if on_run {
            if pressed(Modifiers::NONE, Key::I) {
                self.scene.ledger = !self.scene.ledger;
                if self.scene.ledger {
                    self.scene.logs = false;
                    self.scene.artifacts = false;
                    self.scene.tables = false;
                }
            }
            if pressed(Modifiers::NONE, Key::B) {
                self.scene.toggle_band();
            }
            if pressed(Modifiers::NONE, Key::H) {
                self.scene.heatmap = !self.scene.heatmap;
            }
            if pressed(Modifiers::NONE, Key::OpenBracket) {
                self.scene.tree = !self.scene.tree;
            }
        }
        // Over the episodes, this one filters too.
        if self.scene.screen != Screen::Rollouts && pressed(Modifiers::NONE, Key::Num0) {
            self.scene.reset_view();
        }
        keys
    }

    /// Closes the topmost thing, or clears the open screen's filter.
    fn escape(&mut self) {
        let (s, l) = (&mut self.scene, &mut self.local);
        if s.palette {
            s.palette = false;
        } else if s.settings {
            if !s.settings_search.is_empty() {
                s.settings_search.clear();
            } else {
                s.close_settings();
            }
        } else if s.display_menu {
            s.display_menu = false;
        } else if l.menu.take().is_some() || l.add_run.take().is_some() || l.add_ckpt.take().is_some() {
        } else if l.state_menu {
            l.state_menu = false;
        } else if l.brush.take().is_some() {
        } else if s.profiler {
            s.profiler = false;
        } else if s.ledger {
            s.ledger = false;
        } else if s.logs {
            s.logs = false;
        } else if s.artifacts {
            s.artifacts = false;
        } else if s.tables {
            s.tables = false;
        } else if s.sql.open {
            s.sql.open = false;
        } else if s.help {
            s.help = false;
        } else {
            match s.screen {
                Screen::Runs => {
                    s.reset_runs_view();
                    l.only_checked = false;
                }
                Screen::Run => s.tree_search.clear(),
                Screen::Routing => s.anomaly_filter.clear(),
                Screen::Compare => {}
                Screen::Traces => {
                    let x = &mut s.traces;
                    if x.zoom.take().is_none() && x.pinned.take().is_none() {
                        x.filter.clear();
                    }
                }
                // The digits of the first screens do something else here, so this is a way out too.
                Screen::Rollouts if s.rollouts.filter.is_empty() && !s.rollouts.diff => {
                    s.go(Screen::Run);
                }
                Screen::Rollouts if s.rollouts.diff => s.rollouts.diff = false,
                Screen::Rollouts => s.rollouts.filter.clear(),
                Screen::Evals => {
                    if s.evals.zoom.take().is_none() {
                        s.evals.group = trk_viz_scene::evals::EvalGroup::All;
                    }
                }
            }
        }
    }
}

impl eframe::App for App {
    fn ui(&mut self, ui: &mut Ui, frame: &mut eframe::Frame) {
        let ctx = ui.ctx().clone();
        self.frame += 1;
        let time = self.start.elapsed().as_secs_f64();
        self.measure(frame, time);
        if self.themed != Some(self.scene.theme) {
            WireframeTheme::of(self.scene.theme).apply(&ctx, self.scene.theme);
            self.themed = Some(self.scene.theme);
        }
        let mut keys = self.keyboard(&ctx, time);
        let wake = self.session.update(&mut self.scene, time);

        if let Some(n) = self.settled {
            let here = self.session.is_settled(&self.scene) && !self.waiting;
            self.settled = Some(if here { n + 1 } else { 0 }).filter(|n| *n <= SETTLE);
            self.local.start_sweep |= self.settled.is_none();
        }
        if std::mem::take(&mut self.local.start_sweep)
            && let Some(home) = self.session.viewport(&self.scene)
        {
            self.scene.start_sweep(home);
        }
        // A sweep whose last GPU times are still on their way waits for them.
        let swept = self.scene.sweep_progress().is_some_and(|(done, all)| done == all);
        let mut repeat = None;
        if !self.scene.settings && !(swept && self.waiting) && self.scene.sweep_frame(self.frame).is_some() {
            repeat = Some(self.repeats());
        } else if !self.scene.settings
            && self.gpu.meter.is_coarse()
            && self.gpu.compute
            && self.scene.compute() == Compute::Gpu
            && self.unmeasured.is_some_and(|at| time - at > 0.2)
            && !self.waiting
        {
            // Once things have settled, one measured frame that repeats the work.
            repeat = Some(self.repeats().max(16));
            self.unmeasured = None;
        }

        let now_ms = SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_millis() as i64);
        self.gpu.meter.start(self.frame);
        let palette = self.scene.palette;
        let palette_keys = keys;
        if palette {
            keys = Keys::default();
        }
        let m = Metrics::for_viewport(ctx.content_rect().width());
        let mut cx = Cx {
            t: WireframeTheme::of(self.scene.theme),
            m,
            scene: &mut self.scene,
            session: &mut self.session,
            gpu: &self.gpu,
            local: &mut self.local,
            keys,
            frame: self.frame,
            repeat,
            now_ms,
            time,
        };
        for file in cx.session.take_files() {
            let saved = file.map_err(|f| f.message).and_then(|f| (cx.local.save)(&f));
            cx.toast(saved.unwrap_or_else(|e| format!("not saved: {e}")));
        }
        if !cx.scene.settings {
            match cx.scene.screen {
                Screen::Traces if cx.keys.free => traces::keys(&mut cx, &ctx),
                Screen::Rollouts if cx.keys.free => rollouts::keys(&mut cx, &ctx),
                _ => {}
            }
        }
        chrome::sidebar(&mut cx, ui);
        chrome::top_bar(&mut cx, ui);
        chrome::problem(&mut cx, ui);
        if cx.scene.show_telemetry || cx.scene.help {
            chrome::footer(&mut cx, ui);
        }
        if cx.scene.settings {
            settings::show(&mut cx, ui);
        } else {
            if cx.scene.sql.open {
                sql::show(&mut cx, ui);
            }
            match cx.scene.screen {
                Screen::Runs => runs::show(&mut cx, ui),
                Screen::Run => run::show(&mut cx, ui),
                Screen::Routing => routing::show(&mut cx, ui),
                Screen::Compare => compare::show(&mut cx, ui),
                Screen::Traces => traces::show(&mut cx, ui),
                Screen::Rollouts => rollouts::show(&mut cx, ui),
                Screen::Evals => evals::show(&mut cx, ui),
            }
        }
        cx.local.menu_fresh = false;
        if !cx.scene.settings && cx.scene.profiler {
            chrome::profiler(&mut cx, &ctx);
        }
        if !cx.scene.settings && cx.scene.display_menu {
            chrome::display_popover(&mut cx, &ctx);
        }
        if palette && cx.scene.palette {
            cx.keys = palette_keys;
            chrome::palette(&mut cx, &ctx);
        }
        chrome::toast(&mut cx, &ctx);

        // One new step a second: often enough for ages and stale marks.
        ctx.request_repaint_after(Duration::from_secs_f64(wake.clamp(0.001, 1.0)));
        let sweeping = self.scene.sweep_progress().is_some();
        let active_plot_work = !self.scene.settings
            && (sweeping || self.settled.is_some() || self.local.start_sweep || self.unmeasured.is_some());
        if active_plot_work || self.waiting || self.frame < 3 {
            ctx.request_repaint();
        }
        let link = self.scene.link().write();
        if link != self.visited && !sweeping && self.local.brush.is_none() && !ctx.input(|i| i.pointer.any_down()) {
            (self.visit)(&link);
            self.visited = link;
        }
    }

    fn clear_color(&self, _: &egui::Visuals) -> [f32; 4] {
        let [r, g, b, a] = WireframeTheme::of(self.scene.theme).bg_canvas.to_array().map(|v| f32::from(v) / 255.0);
        [r, g, b, a]
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    fn test_app(link: &str) -> App {
        let gpu = Gpu {
            backend: "Vulkan",
            adapter: "headless".into(),
            compute: true,
            timestamps: false,
            meter: Arc::default(),
        };
        let mut scene = Scene::open(Link::parse(link));
        scene.gpu_available = true;
        App {
            scene,
            session: Session::new(Client::http("http://127.0.0.1:1", None, || ())),
            gpu,
            local: Local::for_test(),
            visit: Box::new(|_| ()),
            visited: String::new(),
            themed: None,
            frame: 0,
            start: Instant::now(),
            last_frame: 0.0,
            kernel_us: None,
            unmeasured: None,
            waiting: false,
            settled: None,
        }
    }

    fn key_event(key: Key, modifiers: Modifiers) -> egui::Event {
        egui::Event::Key { key, physical_key: None, pressed: true, repeat: false, modifiers }
    }

    #[test]
    fn settings_keyboard_guards_ctrl_comma_shift_s_and_escape() {
        let ctx = egui::Context::default();
        let mut app = test_app("screen=run&run=hero");
        app.scene.open_settings();
        let before_heatmap = app.scene.heatmap;
        let before_band = app.scene.band;
        let before_tree = app.scene.tree;

        // Hidden-screen shortcuts must be blocked while Settings is open.
        for key in [Key::H, Key::B, Key::I, Key::OpenBracket, Key::V, Key::G] {
            let input = egui::RawInput { events: vec![key_event(key, Modifiers::NONE)], ..Default::default() };
            let mut out = ctx.run_ui(input, |ui| {
                let keys = app.keyboard(ui.ctx(), 0.1);
                assert!(!keys.free);
            });
            out.textures_delta.clear();
        }
        assert_eq!(app.scene.heatmap, before_heatmap);
        assert_eq!(app.scene.band, before_band);
        assert!(!app.scene.ledger);
        assert_eq!(app.scene.tree, before_tree);

        // Shift+S from Settings when SQL is already open closes Settings and keeps SQL open.
        app.scene.sql.open = true;
        let input = egui::RawInput { events: vec![key_event(Key::S, Modifiers::SHIFT)], ..Default::default() };
        let mut out = ctx.run_ui(input, |ui| {
            let _ = app.keyboard(ui.ctx(), 0.2);
        });
        out.textures_delta.clear();
        assert!(!app.scene.settings && app.scene.sql.open, "Shift+S from Settings must not toggle open SQL off");

        // Escape clears search first, then closes Settings on the second press.
        app.scene.open_settings();
        app.scene.settings_search = "heatmap".into();
        let esc = || egui::RawInput { events: vec![key_event(Key::Escape, Modifiers::NONE)], ..Default::default() };
        let mut out = ctx.run_ui(esc(), |ui| {
            let _ = app.keyboard(ui.ctx(), 0.3);
        });
        out.textures_delta.clear();
        assert!(app.scene.settings && app.scene.settings_search.is_empty());
        let mut out = ctx.run_ui(esc(), |ui| {
            let _ = app.keyboard(ui.ctx(), 0.4);
        });
        out.textures_delta.clear();
        assert!(!app.scene.settings);

        // Ctrl+, closes Settings even while a text widget has focus.
        app.scene.open_settings();
        let focus_id = egui::Id::unique("fake_search_focus");
        ctx.memory_mut(|m| m.request_focus(focus_id));
        let input = egui::RawInput { events: vec![key_event(Key::Comma, Modifiers::COMMAND)], ..Default::default() };
        let mut out = ctx.run_ui(input, |ui| {
            let _ = app.keyboard(ui.ctx(), 0.5);
        });
        out.textures_delta.clear();
        assert!(!app.scene.settings, "Ctrl+, must toggle Settings off even while search is focused");
    }

    #[test]
    fn keyboard_before_sidebar_activates_focused_rail_item_and_consumes_enter() {
        let ctx = egui::Context::default();
        theme::install_fonts(&ctx);
        egui_extras::install_image_loaders(&ctx);
        let mut app = test_app("screen=compare&project=east&run=hero");
        let viewport = egui::Rect::from_min_size(egui::pos2(0.0, 0.0), egui::vec2(1280.0, 800.0));

        let step = |app: &mut App, events: Vec<egui::Event>| -> bool {
            let input = egui::RawInput { screen_rect: Some(viewport), events, ..Default::default() };
            let mut leftover_enter = false;
            let mut out = ctx.run_ui(input, |ui| {
                // Exact App::ui frame order: keyboard() runs before sidebar() and top_bar().
                let keys = app.keyboard(ui.ctx(), 0.1);
                let mut cx = Cx {
                    t: WireframeTheme::of(app.scene.theme),
                    m: Metrics::for_viewport(ui.ctx().content_rect().width()),
                    scene: &mut app.scene,
                    session: &mut app.session,
                    gpu: &app.gpu,
                    local: &mut app.local,
                    keys,
                    frame: 1,
                    repeat: None,
                    now_ms: 0,
                    time: 0.1,
                };
                chrome::sidebar(&mut cx, ui);
                chrome::top_bar(&mut cx, ui);
                egui::CentralPanel::default().show(ui, |_| {});
                leftover_enter = cx.keys.enter;
            });
            out.textures_delta.clear();
            leftover_enter
        };

        step(&mut app, vec![]);
        step(&mut app, vec![key_event(Key::Tab, Modifiers::NONE)]);
        assert!(ctx.memory(|m| m.focused().is_some()), "Tab must focus first rail button");

        let leftover = step(&mut app, vec![key_event(Key::Enter, Modifiers::NONE)]);
        assert_eq!(app.scene.screen, Screen::Runs, "Enter on focused rail item must navigate even after App::keyboard");
        assert!(!leftover, "Enter must be consumed so underlying screen does not also open a row");

        // Tab past the remaining 9 rail items + top-bar search pill onto the project/run selector on Runs.
        for _ in 0..11 {
            step(&mut app, vec![key_event(Key::Tab, Modifiers::NONE)]);
        }
        let leftover = step(&mut app, vec![key_event(Key::Enter, Modifiers::NONE)]);
        assert!(app.scene.palette, "Enter on focused top-bar selector must open palette");
        assert!(!leftover, "Enter on focused selector must be consumed");
    }
}
