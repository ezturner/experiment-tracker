//! What every screen shares: top bar, footer, error strip, command palette and the profiler.

use crate::{
    app::{Cost, Cx, Menu},
    paint::{self, Bar, Side, Spans, place},
    theme::{WireframeTheme, font, size},
};
use eframe::egui::{self, Align2, Area, CursorIcon, Frame, Id, Order, Panel, Pos2, Rect, Sense, Ui, pos2, vec2};
use trk_core::{
    RunState,
    api::{SQL_PRESETS, ViewName},
    filter,
};
use trk_viz_data::{Failure, series::median};
use trk_viz_scene::{
    evals::{EvalMode, EvalSort},
    format,
    link::{Align, BandMode, Colormap, Compute, ComputePolicy, Kinds, Screen, Theme},
    timing::{Quantiles, SweepResult, ratio},
};

pub fn top_bar(cx: &mut Cx<'_>, ui: &mut Ui) {
    let t = cx.t;
    let frame = Frame::new().fill(t.bg_panel);
    Panel::top("trk_top").exact_size(size::TOP_BAR).frame(frame).show_separator_line(false).show(ui, |ui| {
        let r = ui.max_rect();
        paint::hline(ui.painter(), r.left()..=r.right(), r.bottom() - 1.0, t.hairline);
        let mut bar = Bar::new(ui, t, r);
        bar.text(Side::Left, Spans::new("trk", font::brand(), t.ink_primary));

        // Right actions (Spotify / Linear quiet header): Settings | Display ▾ | SQL | (pinned snap)
        let settings_ink = if cx.scene.settings { t.ink_primary } else { t.ink_secondary };
        if let Some(r) = bar.button(Side::Right, "settings", Spans::new("Settings", font::ui(), settings_ink)) {
            if cx.scene.settings {
                let line = Rect::from_min_max(
                    pos2(r.rect.left() + 4.0, r.rect.bottom() - 2.0),
                    pos2(r.rect.right() - 4.0, r.rect.bottom()),
                );
                bar.ui.painter().rect_filled(line, 0.0, t.accent_active);
            }
            if r.on_hover_text("Appearance, compute, workspace & developer settings (Ctrl ,)").clicked() {
                cx.scene.settings = !cx.scene.settings;
                if cx.scene.settings {
                    cx.scene.display_menu = false;
                }
            }
        }
        if cx.scene.screen.has_display_options() {
            bar.separator(Side::Right);
            let disp_ink = if cx.scene.display_menu { t.ink_primary } else { t.ink_secondary };
            if let Some(r) = bar.button(Side::Right, "display", Spans::new("Display ▾", font::ui(), disp_ink)) {
                if cx.scene.display_menu {
                    let line = Rect::from_min_max(
                        pos2(r.rect.left() + 4.0, r.rect.bottom() - 2.0),
                        pos2(r.rect.right() - 4.0, r.rect.bottom()),
                    );
                    bar.ui.painter().rect_filled(line, 0.0, t.accent_active);
                }
                if r.on_hover_text("View and overlay options for this screen").clicked() {
                    cx.scene.display_menu = !cx.scene.display_menu;
                    if cx.scene.display_menu {
                        cx.scene.settings = false;
                    }
                }
            }
        }
        bar.separator(Side::Right);
        let sql_ink = if cx.scene.sql.open { t.ink_primary } else { t.ink_secondary };
        if let Some(r) = bar.button(Side::Right, "sql", Spans::new("SQL", font::ui(), sql_ink)) {
            if cx.scene.sql.open {
                let line = Rect::from_min_max(
                    pos2(r.rect.left() + 4.0, r.rect.bottom() - 2.0),
                    pos2(r.rect.right() - 4.0, r.rect.bottom()),
                );
                bar.ui.painter().rect_filled(line, 0.0, t.accent_active);
            }
            if r.on_hover_text("Ask with SQL, read-only (Shift S)").clicked() {
                crate::sql::toggle(cx.scene, cx.local);
            }
        }
        if let Some(snap) = cx.scene.snap {
            bar.separator(Side::Right);
            let label = Spans::new(format!("snap={snap} ×"), font::mono(), t.spike_amber);
            if bar
                .button(Side::Right, "unpin_snap", label)
                .is_some_and(|r| r.on_hover_text("Pinned snapshot — click to resume live updates").clicked())
            {
                cx.scene.snap = None;
                cx.session.refresh_run();
            }
        }
        bar.separator(Side::Left);

        // Clean screen tabs without `1:`..`7:` numeric prefixes (1-7 hotkeys remain active).
        let on_run = cx.scene.screen.has_run();
        let compact = r.width() < 1100.0;
        let tabs = Screen::ALL.map(|s| {
            let label = if compact { s.short_name() } else { s.name() };
            (s, label)
        });
        let width = |ui: &Ui, s: &str| Spans::new(s, font::ui(), t.ink_primary).galley(ui.painter()).size().x;
        let need: f32 = tabs.iter().map(|(_, name)| width(bar.ui, name) + TAB).sum::<f32>() + 18.0;
        if let Some(name) = selector(cx, bar.ui, on_run, bar.room() - need)
            && let Some(r) = bar.button(Side::Left, "selector", name)
        {
            let (project, run) = (cx.scene.project.as_deref().unwrap_or("…"), cx.scene.run.as_deref());
            let full = run.filter(|_| on_run).map_or(project.into(), |r| format!("{project} / {r}"));
            if r.on_hover_text(format!("{full}\nGo to a run (Ctrl K)")).clicked() {
                cx.open_palette();
            }
        }
        bar.separator(Side::Left);

        for (i, (screen, name)) in tabs.iter().enumerate() {
            let on = cx.scene.screen == *screen;
            let ink = if on { t.ink_primary } else { t.ink_secondary };
            let galley = Spans::new(*name, font::ui(), ink).galley(bar.ui.painter());
            let Some(tab) = bar.take(Side::Left, galley.size().x + TAB) else { continue };
            let response = bar.click(tab, ("tab", i)).on_hover_text(format!("{} ({})", screen.name(), screen.digit()));
            let at = tab.center() - galley.size() / 2.0;
            bar.ui.painter().galley(paint::snap(bar.ui.painter(), at), galley, t.ink_primary);
            if on {
                let line = Rect::from_min_max(
                    pos2(tab.left() + 4.0, tab.bottom() - 2.0),
                    pos2(tab.right() - 4.0, tab.bottom()),
                );
                bar.ui.painter().rect_filled(line, 0.0, t.accent_active);
            }
            if response.clicked() {
                cx.go(*screen);
            }
        }
    });
}

/// Space around the name of a tab.
const TAB: f32 = 14.0;

/// `project / run ▾` in at most `room`: without the project first, then with the end of the run cut off.
fn selector(cx: &Cx<'_>, ui: &Ui, on_run: bool, room: f32) -> Option<Spans> {
    let t = cx.t;
    let project = cx.scene.project.as_deref().unwrap_or("…");
    let run = cx.scene.run.as_deref().filter(|_| on_run);
    let arrow = |s: Spans| s.then(" ▾", font::mono(), t.ink_muted);
    let mono = |s: &str, c| Spans::new(s, font::mono(), c);
    let short = |s: &str| arrow(mono(s, t.ink_primary));
    let full = match run {
        Some(r) => arrow(mono(project, t.ink_secondary).then(" / ", font::mono(), t.ink_muted).then(
            r,
            font::mono(),
            t.ink_primary,
        )),
        None => short(project),
    };
    let fits = |s: &Spans| s.clone().galley(ui.painter()).size().x + 8.0 <= room;
    if fits(&full) {
        return Some(full);
    }
    let name: Vec<char> = run.unwrap_or(project).chars().collect();
    let cut = |n: usize| {
        let mut s: String = name[..n].iter().collect();
        if n < name.len() {
            s.push('…');
        }
        short(&s)
    };
    (4..=name.len()).rev().map(cut).find(fits)
}

/// Who was chosen, and who ran the last kernels: `(glyph, name, ink)`.
fn route_label(cx: &Cx<'_>) -> (&'static str, &'static str, egui::Color32) {
    match (cx.scene.chosen_compute(), cx.scene.compute()) {
        _ if !cx.gpu.compute && cfg!(target_arch = "wasm32") => ("○", "CPU WASM", cx.t.ink_secondary),
        _ if !cx.gpu.compute => ("○", "CPU Rust", cx.t.ink_secondary),
        (ComputePolicy::Auto, Compute::Gpu) => ("●", "Auto→GPU", cx.t.ink_primary),
        (ComputePolicy::Auto, Compute::Cpu) => ("○", "Auto→CPU", cx.t.ink_secondary),
        (_, Compute::Gpu) => ("●", "GPU rust-gpu", cx.t.ink_primary),
        (_, Compute::Cpu) => ("○", "CPU Rust/WASM", cx.t.ink_secondary),
    }
}

/// One strip under the top bar while something is failing. What is on screen stays usable.
pub fn problem(cx: &mut Cx<'_>, ui: &mut Ui) {
    let t = cx.t;
    let Some(p) = cx.session.problem(cx.time) else { return };
    // The filter bar and the empty run page explain these in place.
    let in_place = (cx.scene.screen == Screen::Runs && p.failure.status == 400)
        || (cx.scene.screen.has_run() && cx.session.run_failure().is_some())
        || (!p.failure.is_temporary() && nothing_of(cx));
    if in_place {
        return;
    }
    let frame = Frame::new().fill(t.bg_panel);
    Panel::top("trk_problem").exact_size(24.0).frame(frame).show_separator_line(false).show(ui, |ui| {
        let r = ui.max_rect();
        paint::hline(ui.painter(), r.left()..=r.right(), r.bottom() - 1.0, t.hairline);
        let mut bar = Bar::new(ui, t, r);
        let ink = if p.failure.is_temporary() { t.spike_amber } else { t.nan_vermilion };
        if bar
            .button(Side::Right, "retry", Spans::new("[Retry Now]", font::ui(), t.ink_primary))
            .is_some_and(|r| r.clicked())
        {
            cx.session.retry();
        }
        let mut text = p.failure.title();
        match p.retry_in {
            Some(s) => text += &format!(" — retrying in {}s", s.ceil().max(1.0)),
            None => text += &format!(" — {}", p.failure.message),
        }
        if let Some(s) = cx.session.snapshot(cx.scene) {
            text += &format!(" (last good snap={s})");
        }
        let room = bar.room() - 8.0;
        if let Some(r) = bar.take(Side::Left, room) {
            place(bar.ui.painter(), r, Align2::LEFT_CENTER, Spans::new(text, font::mono(), ink));
        }
    });
}

/// Where a run should be: loading, or why it is not there.
pub fn missing_run(cx: &mut Cx<'_>, ui: &mut Ui) {
    let t = cx.t;
    egui::CentralPanel::default().frame(Frame::new().fill(t.bg_canvas)).show(ui, |ui| {
        let r = ui.max_rect();
        let line = |i: f32| Rect::from_min_size(r.min + vec2(size::PAD, 6.0 + 22.0 * i), vec2(r.width() - 12.0, 22.0));
        let name = cx.scene.run.clone().unwrap_or_default();
        match cx.session.run_failure().cloned() {
            Some(Failure { status, message }) => {
                let text = if status == 404 {
                    format!("404 NotFound: run '{name}' not found")
                } else {
                    format!("{status}: {message}")
                };
                place(ui.painter(), line(0.0), Align2::LEFT_CENTER, Spans::new(text, font::mono(), t.nan_vermilion));
                let mut bar = Bar::new(ui, t, line(1.0));
                if bar
                    .button(Side::Left, "back", Spans::new("[Back to Runs (1)]", font::ui(), t.ink_primary))
                    .is_some_and(|r| r.clicked())
                {
                    cx.go(Screen::Runs);
                }
            }
            None => {
                let text = if name.is_empty() && !cx.session.is_loading() {
                    "no runs yet".into()
                } else {
                    format!("fetching {name} snap=head…")
                };
                place(ui.painter(), line(0.0), Align2::LEFT_CENTER, Spans::new(text, font::mono(), t.ink_muted));
            }
        }
    });
}

/// Whether Screen 5 or 6 is open with nothing on it yet.
fn nothing_of(cx: &Cx<'_>) -> bool {
    match cx.scene.screen {
        Screen::Traces => cx.session.profile().is_none(),
        Screen::Rollouts => cx.session.page().is_none_or(|p| p.step.is_none()),
        _ => false,
    }
}

/// One line that says which run is on screen when the open one has nothing for it, and offers others.
pub fn stand_in(cx: &mut Cx<'_>, ui: &mut Ui, what: &str) {
    let t = cx.t;
    let Some(missing) = cx.scene.stands_in_for().map(str::to_owned) else { return };
    let runs: Vec<(String, usize)> =
        cx.session.runs_with(cx.scene.screen).iter().map(|r| (r.run.clone(), r.steps.len())).collect();
    let frame = Frame::new().fill(t.bg_canvas);
    Panel::top("trk_stand_in").exact_size(22.0).frame(frame).show_separator_line(false).show(ui, |ui| {
        let r = ui.max_rect();
        paint::hline(ui.painter(), r.left()..=r.right(), r.bottom() - 1.0, t.hairline);
        let mut bar = Bar::new(ui, t, r);
        let mono = |s: &str, c| Spans::new(s, font::mono(), c);
        let small = |s: &str| Spans::new(s, font::small(), t.ink_muted);
        if bar.button(Side::Right, "keep", mono("[Open Its Curves (2)]", t.ink_secondary)).is_some_and(|b| b.clicked())
        {
            cx.scene.keep_stand_in();
            cx.go(Screen::Run);
            return;
        }
        bar.text(Side::Left, mono(&missing, t.ink_secondary));
        bar.text(Side::Left, small(&format!("  logged no {what} · showing  ")));
        let now = cx.scene.run.clone().unwrap_or_default();
        let label =
            mono("[", t.ink_muted).then(&now, font::mono(), t.ink_primary).then(" ▾]", font::mono(), t.ink_muted);
        if let Some(b) = bar.button(Side::Left, "other run", label)
            && b.clicked()
        {
            cx.local.open_menu(Menu::Run, b.rect.left_bottom());
        }
        if let Some((Menu::Run, at)) = cx.local.menu {
            let note = |n: usize| if n == 1 { "1 step".into() } else { format!("{n} steps") };
            let items: Vec<_> = runs.iter().take(20).map(|(name, n)| (name.clone(), note(*n))).collect();
            if let Some(i) = cx.menu(ui, at, 280.0, &items) {
                cx.scene.stand_in(&runs[i].0);
            }
        }
    });
}

/// Where a profile or the episodes should be: loading, why not, or how to log the first.
pub fn missing_files(cx: &mut Cx<'_>, ui: &mut Ui, r: Rect) {
    let t = cx.t;
    let line = |i: f32| Rect::from_min_size(r.min + vec2(size::PAD, 6.0 + 22.0 * i), vec2(r.width() - 12.0, 22.0));
    let traces = cx.scene.screen == Screen::Traces;
    let (what, path) = if traces { ("profiles", "traces") } else { ("rollouts", "rollouts") };
    let say = |ui: &Ui, i: f32, s: String, c| {
        _ = place(ui.painter(), line(i), Align2::LEFT_CENTER, Spans::new(s, font::mono(), c))
    };
    let steps: Vec<i64> = match cx.session.detail() {
        Some(d) if traces => d.traces.iter().map(|x| x.step).collect(),
        Some(d) => d.rollouts.iter().map(|x| x.step).collect(),
        None => vec![],
    };
    if let Some(f) = cx.session.file_failure().filter(|f| !f.is_temporary()).cloned() {
        say(ui, 0.0, format!("{}: {}", f.title(), trk_core::Error::plain(&f.message)), t.nan_vermilion);
        let mut bar = Bar::new(ui, t, line(1.0));
        bar.text(Side::Left, Spans::new(format!("{what} at:"), font::mono(), t.ink_muted));
        for s in steps.iter().rev().take(8) {
            let label = Spans::new(format!("[{}]", format::steps(*s)), font::mono(), t.ink_primary);
            if bar.button(Side::Left, ("step", s), label).is_some_and(|b| b.clicked()) {
                if traces { cx.scene.traces.open(*s) } else { cx.scene.rollouts.open(*s) }
            }
        }
    } else if steps.is_empty() && cx.session.knows_files() && cx.session.runs_with(cx.scene.screen).is_empty() {
        say(ui, 0.0, format!("no run of this project has logged {what} yet"), t.ink_secondary);
        say(ui, 1.0, format!("POST /v1/projects/{{project}}/runs/{{run}}/{path}"), t.ink_muted);
    } else {
        say(ui, 0.0, format!("fetching {what}…"), t.ink_muted);
    }
}

pub fn footer(cx: &mut Cx<'_>, ui: &mut Ui) {
    let t = cx.t;
    let frame = Frame::new().fill(t.bg_panel);
    if cx.scene.show_telemetry {
        Panel::bottom("trk_footer").exact_size(size::FOOTER).frame(frame).show_separator_line(false).show(ui, |ui| {
            let r = ui.max_rect();
            paint::hline(ui.painter(), r.left()..=r.right(), r.top(), t.hairline);
            let r = Rect::from_min_max(r.min + vec2(0.0, 1.0), r.max);
            let left = telemetry(cx, ui, r);
            watermarks(cx, ui, Rect::from_min_max(r.min, pos2(left, r.bottom())));
        });
    }
    if cx.scene.help {
        Panel::bottom("trk_help").exact_size(size::FOOTER).frame(frame).show_separator_line(false).show(ui, |ui| {
            let r = ui.max_rect();
            paint::hline(ui.painter(), r.left()..=r.right(), r.top(), t.hairline);
            let mut bar = Bar::new(ui, t, r);
            for (key, what) in help(cx.scene.screen) {
                let s =
                    Spans::new(key, font::footer(), t.ink_primary).then(format!(" {what}"), font::small(), t.ink_muted);
                bar.text(Side::Left, s);
                bar.gap(Side::Left, 14.0);
            }
        });
    }
}

/// The keys that do something on a screen.
fn help(screen: Screen) -> impl Iterator<Item = (&'static str, &'static str)> {
    // On the sixth screen the first digits filter.
    let digits = if screen == Screen::Rollouts { "4-7" } else { "1-7" };
    let screens = std::iter::once((digits, "screens"));
    let all: &[_] = &[("Ctrl K", "go to"), ("Ctrl ,", "settings"), ("Shift S", "SQL")];
    let own: &[_] = match screen {
        Screen::Runs => &[("/", "filter"), ("j k", "rows"), ("Enter", "open"), ("Space", "check")],
        Screen::Run => &[
            ("/", "filter"),
            ("i", "integrity"),
            ("v", "view"),
            ("b", "ranks"),
            ("h", "heatmap"),
            ("[", "tree"),
            ("0", "reset zoom"),
        ],
        Screen::Routing => &[("/", "filter"), ("j k Enter", "rows"), ("v", "view")],
        Screen::Compare => &[("a", "align"), ("d", "Δ strips"), ("c", "config"), ("0", "reset zoom")],
        Screen::Traces => &[
            ("click", "Target"),
            ("Shift click", "Ref"),
            ("p", "Perfetto"),
            ("f", "Diff/Abs"),
            ("/", "filter spans"),
            ("j k", "stragglers"),
            ("]", "table"),
            ("0", "reset zoom"),
        ],
        Screen::Rollouts => &[
            ("j k", "episodes"),
            ("0-3", "All/Pass/Fail/Trunc"),
            ("d", "diff healthy"),
            ("[ ]", "step"),
            ("x", "mark"),
            ("e", "export"),
            ("/", "filter"),
            ("Esc", "back"),
        ],
        Screen::Evals => {
            &[("m", "mode"), ("s", "sort"), ("h", "drawer"), ("a", "align"), ("j k", "rows"), ("0", "reset zoom")]
        }
    };
    let plots: &[_] = match screen {
        Screen::Run | Screen::Compare | Screen::Evals => {
            &[("drag", "zoom"), ("wheel", "zoom at cursor"), ("Shift wheel", "pan")]
        }
        _ => &[],
    };
    let rest: &[_] = &[("g", "Auto/GPU/CPU"), ("Shift P", "profiler"), ("Shift T", "theme")];
    screens.chain([all, own, plots, rest].into_iter().flatten().copied())
}

fn watermarks(cx: &mut Cx<'_>, ui: &mut Ui, r: Rect) {
    let t = cx.t;
    let mut bar = Bar::new(ui, t, r);
    if cx.scene.screen == Screen::Compare {
        crate::compare::footer(cx, &mut bar);
        return;
    }
    match cx.scene.screen {
        Screen::Traces => return crate::traces::footer(cx, &mut bar),
        Screen::Rollouts => return crate::rollouts::footer(cx, &mut bar),
        Screen::Evals => return crate::evals::footer(cx, &mut bar),
        _ => {}
    }
    let mono = |s: String, c| Spans::new(s, font::footer(), c);
    let Some(d) = cx.session.detail().cloned().filter(|_| cx.scene.screen != Screen::Runs) else {
        let n = cx.session.runs().map(|r| r.total);
        let text = n.map_or("fetching…".into(), |n| format!("{} runs", format::steps(n as i64)));
        bar.text(Side::Left, mono(text, t.ink_secondary));
        return;
    };
    let snap = cx.session.snapshot(cx.scene).unwrap_or(d.snapshot);
    let label = match cx.scene.snap {
        Some(_) => mono(format!("snap={snap} [pinned · Resume Live]"), t.spike_amber),
        None => mono("snap=".into(), t.ink_muted).then(snap.to_string(), font::footer(), t.ink_primary),
    };
    let tip = if cx.scene.snap.is_some() {
        "follow the run again"
    } else {
        "pin this snapshot: every number stays reproducible"
    };
    if bar.button(Side::Left, "snap", label).is_some_and(|r| r.on_hover_text(tip).clicked()) {
        cx.scene.snap = if cx.scene.snap.is_some() { None } else { Some(snap) };
        cx.session.refresh_run();
    }
    bar.separator(Side::Left);
    let step = |s: Option<i64>| s.map_or("—".into(), format::steps);
    let seen = d.run.last_visible_ms;
    let stale = filter::is_stale(d.run.state, seen, cx.now_ms);
    if stale {
        if let Some(r) = bar.take(Side::Left, 10.0) {
            paint::half_disc(bar.ui.painter(), r.center(), 3.5, t.spike_amber);
        }
        bar.gap(Side::Left, 4.0);
        let age = seen.map_or("—".into(), |s| format::age(cx.now_ms - s));
        bar.text(Side::Left, mono(format!("stale {age}"), t.spike_amber));
        bar.separator(Side::Left);
    } else if d.run.state == RunState::Running {
        bar.text(Side::Left, mono("● ".into(), t.healthy_green));
    }
    let marks = &d.watermarks;
    let s = mono("dur=".into(), t.ink_muted)
        .then(step(marks.durable_step), font::footer(), t.ink_primary)
        .then(" · ", font::footer(), t.ink_muted)
        .then("vis=", font::footer(), t.ink_muted)
        .then(step(marks.visible_step), font::footer(), t.ink_primary);
    bar.text(Side::Left, s);
    let live_status = cx.session.live_status();
    if cx.scene.snap.is_none() && live_status != trk_viz_data::LiveStatus::Inactive {
        bar.separator(Side::Left);
        let (label, color) = match live_status {
            trk_viz_data::LiveStatus::Live => (if cx.local.direct { "dir" } else { "sse" }, t.healthy_green),
            trk_viz_data::LiveStatus::Connecting | trk_viz_data::LiveStatus::Reconnecting => {
                (live_status.label(), t.spike_amber)
            }
            trk_viz_data::LiveStatus::PollingFallback => ("poll", t.ink_muted),
            trk_viz_data::LiveStatus::Inactive => ("", t.ink_muted),
        };
        bar.text(Side::Left, mono(label.into(), color));
    }
    if cx.session.has_unseen_tail() && cx.scene.is_zoomed() {
        bar.gap(Side::Left, 8.0);
        if bar
            .button(Side::Left, "live_tail", mono("[Live →]".into(), t.healthy_green))
            .is_some_and(|r| r.on_hover_text("jump to the latest live steps").clicked())
        {
            cx.scene.reset_zoom();
        }
    }
}

/// Returns where it begins.
fn telemetry(cx: &mut Cx<'_>, ui: &mut Ui, r: Rect) -> f32 {
    let t = cx.t;
    let mut bar = Bar::new(ui, t, r);
    let mono = |s: String, c| Spans::new(s, font::footer(), c);
    const DIGIT: f32 = 6.6;
    if bar.button(Side::Right, "help", mono("[?]".into(), t.ink_secondary)).is_some_and(|r| r.clicked()) {
        cx.scene.help = !cx.scene.help;
    }
    bar.separator(Side::Right);
    if let Some(r) = bar.text(Side::Right, mono(cx.gpu.backend.into(), t.ink_secondary)) {
        let id = bar.ui.scope_id().with("backend");
        bar.ui.interact(r, id, Sense::hover()).on_hover_text(format!("{} {}", cx.gpu.backend, cx.gpu.adapter));
    }
    bar.separator(Side::Right);
    let on_gpu = cx.scene.compute() == Compute::Gpu;
    let stats = if on_gpu { cx.scene.gpu_times.stats() } else { cx.scene.cpu_times.stats() };
    let recent = |f: fn(&Cost) -> f64| median(&mut cx.local.frames.iter().map(f).collect::<Vec<_>>());
    let ms = recent(|c| c.frame_ms).map_or("—".into(), format::millis);
    let fps = cx.local.fps.map_or("—".into(), |f| format!("{f:.0}"));
    bar.fixed(
        Side::Right,
        DIGIT * 15.0,
        Align2::RIGHT_CENTER,
        mono(ms, t.ink_primary).then(format!(" ({fps}fps)"), font::footer(), t.ink_muted),
    );
    bar.separator(Side::Right);
    // The first screen and the last two have no kernels. What they compute is a filter or a layout.
    let own = match cx.scene.screen {
        Screen::Runs => Some(("filter ", Some(cx.local.runs.filter_us))),
        Screen::Traces | Screen::Rollouts => Some(("layout ", cx.local.layout_us())),
        _ => None,
    };
    if let Some((name, us)) = own {
        let text = us.map_or("—".into(), format::micros);
        let s = mono(name.into(), t.ink_muted).then(text, font::footer(), t.ink_primary);
        bar.fixed(Side::Right, DIGIT * 13.0, Align2::RIGHT_CENTER, s);
    }
    let us = |v: Option<f64>| v.map_or("—".into(), format::micros);
    // Uploads and draws as of late. Kernels run only when something changed, so theirs is the last known.
    let compute = stats.compute_us.map(|q| q.p50);
    let kernels = [("drw ", recent(|c| c.draw_us)), ("cmp ", compute), ("up ", recent(|c| c.upload_us))];
    for (label, q) in kernels.into_iter().filter(|_| own.is_none()) {
        let s = mono(label.into(), t.ink_muted).then(us(q), font::footer(), t.ink_primary);
        bar.fixed(Side::Right, DIGIT * (label.len() as f32 + 7.0), Align2::RIGHT_CENTER, s);
        if label != "up " {
            bar.text(Side::Right, mono(" ·".into(), t.ink_muted));
        }
    }
    bar.separator(Side::Right);
    let srv = cx.session.server_us.map_or("—".into(), |us| format::millis(us as f64 / 1e3));
    // A dot while an answer is on its way; what is drawn stays.
    let dot = if cx.session.is_loading() { "· " } else { "  " };
    let s = mono(dot.into(), t.accent_active).then("srv ", font::footer(), t.ink_muted).then(
        srv,
        font::footer(),
        t.ink_primary,
    );
    bar.fixed(Side::Right, DIGIT * 13.0, Align2::RIGHT_CENTER, s);
    bar.separator(Side::Right);
    let (glyph, name, ink) = route_label(cx);
    let dot = if on_gpu { t.accent_active } else { t.ink_secondary };
    let label = mono("[".into(), t.ink_muted)
        .then(glyph, font::footer(), dot)
        .then(format!(" {name}"), font::footer(), ink)
        .then("]", font::footer(), t.ink_muted);
    let button = bar.button(Side::Right, "profile", label);
    let all = button.as_ref().map(|b| Rect::from_min_max(b.rect.min, pos2(r.right() - 34.0, r.bottom())));
    if let Some(all) = all {
        let r = bar
            .ui
            .interact(all, bar.ui.scope_id().with("telemetry"), Sense::click())
            .on_hover_cursor(CursorIcon::PointingHand);
        let tip = "up, drw, ms: median of the last 2 s; nothing is uploaded while nothing changes\n\
                   cmp: median of the frames that had something to compute\n\
                   click for the profiler and A/B sweep (Shift P)";
        if r.on_hover_text(tip).clicked() {
            cx.scene.profiler = !cx.scene.profiler;
        }
    }
    r.right() - size::PAD - bar.room_taken()
}

/// `p50 / p95` in two fixed halves, so the slashes of all rows line up.
fn pair(q: Option<Quantiles>, decimals: usize) -> String {
    let half = |v: f64| {
        // A number too long for its half gives up its decimals first.
        let text = format!("{v:.decimals$}");
        if text.len() > 6 { format!("{v:>6.0}") } else { format!("{text:>6}") }
    };
    match q {
        Some(q) => format!("{} / {}", half(q.p50), half(q.p95)),
        None => format!("{:>6} / {:>6}", "—", "—"),
    }
}

const PROFILER: egui::Vec2 = vec2(380.0, 222.0);

pub fn profiler(cx: &mut Cx<'_>, ctx: &egui::Context) {
    let t = cx.t;
    let screen = ctx.content_rect();
    let at = pos2(screen.right() - PROFILER.x - 4.0, screen.bottom() - size::FOOTER - 4.0 - PROFILER.y);
    let r = Rect::from_min_size(at, PROFILER);
    Area::new(Id::unique("profiler")).order(Order::Foreground).fixed_pos(at).show(ctx, |ui| {
        ui.allocate_rect(r, Sense::click());
        paint::box_(ui.painter(), t, r);
        let progress = cx.scene.sweep_progress();
        let swept = cx.scene.swept();
        let (gpu, cpu) =
            swept.map_or_else(|| (cx.scene.gpu_times.stats(), cx.scene.cpu_times.stats()), |s| (s.gpu, s.cpu));

        let row = |i: f32| Rect::from_min_size(r.min + vec2(0.0, 24.0 + 18.0 * i), vec2(r.width(), 18.0));
        let mut head = Bar::new(ui, t, Rect::from_min_size(r.min, vec2(r.width(), 24.0)));
        if head
            .button(Side::Right, "close profiler", Spans::new("[×]", font::mono(), t.ink_secondary))
            .is_some_and(|r| r.clicked())
        {
            cx.scene.profiler = false;
        }
        let title = match swept {
            Some(_) => format!("A/B sweep · {} + {} frames", gpu.frames, cpu.frames),
            None => format!("rolling · {} GPU + {} CPU frames", gpu.frames, cpu.frames),
        };
        head.text(
            Side::Left,
            Spans::new("COMPUTE  ", font::small(), t.ink_primary).then(title, font::small(), t.ink_muted),
        );
        paint::hline(ui.painter(), r.left()..=r.right(), row(0.0).top() - 1.0, t.hairline);

        let columns = [r.left() + 8.0, r.left() + 236.0, r.right() - 8.0];
        let right = |ui: &Ui, i: f32, x: f32, s: Spans| {
            place(
                ui.painter(),
                Rect::from_min_max(pos2(x - 150.0, row(i).top()), pos2(x, row(i).bottom())),
                Align2::RIGHT_CENTER,
                s,
            );
        };
        let left = |ui: &Ui, i: f32, s: Spans| {
            place(ui.painter(), Rect::from_min_max(pos2(columns[0], row(i).top()), row(i).max), Align2::LEFT_CENTER, s);
        };
        let head = |s: &str| Spans::new(s, font::small(), t.ink_secondary);
        left(ui, 0.0, head("STAGE").then("  p50 / p95", font::tick(), t.ink_muted));
        right(ui, 0.0, columns[1], head("GPU rust-gpu"));
        right(ui, 0.0, columns[2], head("CPU Rust/WASM"));
        paint::hline(ui.painter(), r.left()..=r.right(), row(1.0).top() - 1.0, t.hairline);
        let mono = |s: String, c| Spans::new(s, font::mono(), c);
        for (i, (name, g, c, decimals)) in [
            ("upload µs", gpu.upload_us, cpu.upload_us, 1),
            ("compute µs", gpu.compute_us, cpu.compute_us, 1),
            ("draw µs", gpu.draw_us, cpu.draw_us, 1),
            ("frame ms", gpu.frame_ms, cpu.frame_ms, 2),
        ]
        .into_iter()
        .enumerate()
        {
            let i = i as f32 + 1.0;
            let strong = name.starts_with("compute");
            left(ui, i, Spans::new(name, font::ui(), if strong { t.ink_primary } else { t.ink_secondary }));
            right(ui, i, columns[1], mono(pair(g, decimals), t.ink_primary));
            right(ui, i, columns[2], mono(pair(c, decimals), t.ink_primary));
        }
        let points = |n: u64| if n == 0 { "—".into() } else { format::steps(n as i64) };
        left(ui, 5.0, Spans::new("active_pts", font::ui(), t.ink_secondary));
        right(ui, 5.0, columns[1], mono(points(gpu.points), t.ink_primary));
        right(ui, 5.0, columns[2], mono(points(cpu.points), t.ink_primary));
        left(ui, 6.0, Spans::new("backend", font::ui(), t.ink_secondary));
        let backend = if cx.gpu.compute { cx.gpu.backend } else { "no compute shaders" };
        right(ui, 6.0, columns[1], mono(backend.into(), if cx.gpu.compute { t.ink_primary } else { t.ink_muted }));
        let host = if cfg!(target_arch = "wasm32") { "WASM" } else { "native" };
        right(ui, 6.0, columns[2], mono(format!("{host} + {}", cx.gpu.backend), t.ink_primary));

        left(ui, 7.0, Spans::new("router", font::ui(), t.ink_secondary));
        let route = if progress.is_some() { "sweep: GPU, then CPU".into() } else { cx.scene.routed.text() };
        let line = Rect::from_min_max(pos2(columns[0] + 80.0, row(7.0).top()), pos2(columns[2], row(7.0).bottom()));
        let ink = if cx.scene.compute() == Compute::Gpu { t.ink_primary } else { t.ink_secondary };
        place(ui.painter(), line, Align2::RIGHT_CENTER, mono(route, ink));

        let clock = if !cx.gpu.compute {
            "sweep needs WebGPU".to_owned()
        } else if !cx.gpu.timestamps {
            "this device has no GPU clock: GPU compute time unknown".into()
        } else if cx.gpu.meter.is_coarse() {
            "browser rounds the GPU clock to 65 µs: kernels repeat per sample, averaged".into()
        } else {
            "GPU time from timestamp queries".into()
        };
        left(ui, 8.0, Spans::new(clock, font::small(), t.ink_muted));

        let bottom = Rect::from_min_max(pos2(r.left(), r.bottom() - 28.0), r.max);
        paint::hline(ui.painter(), r.left()..=r.right(), bottom.top(), t.hairline);
        let mut bar = Bar::new(ui, t, bottom);
        match progress {
            Some((done, all)) => {
                let text = format!("sweeping {done:>3}/{all}");
                bar.text(Side::Left, mono(text, t.ink_secondary));
            }
            None => {
                let on = cx.scene.can_sweep() && cx.session.viewport(cx.scene).is_some();
                let ink = if on { t.ink_primary } else { t.ink_muted };
                let b = bar.button(Side::Left, "sweep", Spans::new("[Run 100-Frame A/B Sweep]", font::ui(), ink));
                let tip = if on {
                    "10 warm-up and 100 measured frames each, panning ±1 %"
                } else {
                    "open a run (2) or a comparison (4) on a device with compute shaders"
                };
                if b.is_some_and(|b| b.on_hover_text(tip).clicked()) && on {
                    cx.local.start_sweep = true;
                }
            }
        }
        if progress.is_none() {
            let s = swept.unwrap_or(SweepResult { gpu, cpu });
            let b = bar.button(Side::Left, "copy tsv", Spans::new("[Copy TSV]", font::ui(), t.ink_primary));
            if b.is_some_and(|b| b.clicked()) {
                ui_copy(cx, bar.ui, s.tsv(cx.gpu.backend));
            }
        }
        let speedup = swept.map_or_else(|| ratio(cpu.compute_us, gpu.compute_us), |s| s.compute_speedup());
        let text = speedup.map_or("—".into(), |s| format!("{s:.1}×"));
        let label = Spans::new("speedup: ", font::ui(), t.ink_secondary).then(text, font::mono(), t.accent_active);
        bar.text(Side::Right, label).map(|r| {
            let frame =
                swept.and_then(|s| s.frame_speedup()).map(|f| format!("; whole frames: {f:.2}×")).unwrap_or_default();
            let id = ui.scope_id().with("speedup");
            ui.interact(r, id, Sense::hover()).on_hover_text(format!("compute stage, CPU p50 over GPU p50{frame}"))
        });
    });
}

fn ui_copy(cx: &mut Cx<'_>, ui: &Ui, text: String) {
    ui.ctx().copy_text(text);
    cx.local.toast = Some(("copied".into(), cx.time + 1.5));
}

/// A flat list under a button. Returns the row clicked, and whether a click landed elsewhere.
pub fn menu(
    ui: &Ui,
    t: &'static WireframeTheme,
    id: &str,
    at: Pos2,
    width: f32,
    items: &[(String, String)],
) -> (Option<usize>, bool) {
    let r = Rect::from_min_size(at.round(), vec2(width, items.len() as f32 * 20.0 + 4.0));
    let mut picked = None;
    Area::new(Id::unique(id)).order(Order::Foreground).fixed_pos(r.min).show(ui.ctx(), |ui| {
        ui.allocate_rect(r, Sense::click());
        paint::box_(ui.painter(), t, r);
        for (i, (name, note)) in items.iter().enumerate() {
            let line = Rect::from_min_size(r.min + vec2(1.0, 2.0 + 20.0 * i as f32), vec2(width - 2.0, 20.0));
            let response =
                ui.interact(line, ui.scope_id().with(i), Sense::click()).on_hover_cursor(CursorIcon::PointingHand);
            if response.hovered() {
                ui.painter().rect_filled(line, 0.0, t.bg_hover);
            }
            let text = line.shrink2(vec2(6.0, 0.0));
            place(ui.painter(), text, Align2::LEFT_CENTER, Spans::new(name, font::mono(), t.ink_primary));
            place(ui.painter(), text, Align2::RIGHT_CENTER, Spans::new(note, font::tick(), t.ink_muted));
            if response.clicked() {
                picked = Some(i);
            }
        }
    });
    let outside = ui.input(|i| i.pointer.any_click() && i.pointer.interact_pos().is_some_and(|p| !r.contains(p)));
    (picked, outside)
}

// ----------------------------------------------------------------------------------------- palette

#[derive(Clone)]
enum Command {
    Screen(Screen),
    View(ViewName),
    Anomalies(Kinds),
    Ranks,
    Heatmap,
    Tree,
    ResetZoom,
    Compute(ComputePolicy),
    Theme,
    Settings,
    Telemetry,
    Profiler,
    Pin,
    Ledger,
    Sql(Option<usize>),
    OnlyChecked,
    CopyLink,
    Perfetto,
    SaveTrace,
    ExportRollouts,
    CopyEpisode,
    Run(String),
    Metric(i32),
    Group(String),
}

const SHOWN: usize = 24;

fn commands(screen: Screen, checked: usize) -> Vec<(Command, String, String)> {
    let mut out: Vec<(Command, String, String)> = vec![];
    let mut add = |c: Command, name: &str, key: &str| out.push((c, name.to_owned(), key.to_owned()));
    for s in Screen::ALL {
        add(Command::Screen(s), &format!("go: {}", s.name()), &s.digit().to_string());
    }
    match screen {
        Screen::Traces => {
            add(Command::Perfetto, "trace: open the target in Perfetto", "p");
            add(Command::SaveTrace, "trace: save the target as JSON", "");
        }
        Screen::Rollouts => {
            add(Command::ExportRollouts, "rollouts: export as Parquet", "e");
            add(Command::CopyEpisode, "rollouts: copy the episode as JSON", "");
        }
        _ => {}
    }
    add(Command::Ledger, "toggle: integrity ledger", "i");
    add(Command::Sql(None), "toggle: SQL drawer", "Shift S");
    add(Command::View(ViewName::Lineage), "view: Lineage", "v");
    add(Command::View(ViewName::Execution), "view: Exec", "v");
    add(Command::View(ViewName::AllAttempts), "view: All attempts", "v");
    add(Command::Anomalies(Kinds::Spikes), "anomalies: spikes", "");
    add(Command::Anomalies(Kinds::Nans), "anomalies: NaNs", "");
    add(Command::Ranks, "toggle: Top-5 ranks", "b");
    add(Command::Heatmap, "toggle: layer heatmap", "h");
    add(Command::Tree, "toggle: metric tree", "[");
    add(Command::ResetZoom, "reset zoom", "0");
    for c in ComputePolicy::ALL {
        let name = ["auto, by the size of the work", "GPU (rust-gpu)", "CPU (Rust/WASM)"][c as usize];
        add(Command::Compute(c), &format!("compute: {name}"), "g");
    }
    add(Command::Theme, "toggle: dark / light", "Shift T");
    add(Command::Settings, "open: settings", "Ctrl ,");
    add(Command::Telemetry, "toggle: render telemetry footer", "");
    add(Command::Profiler, "toggle: profiler", "Shift P");
    add(Command::Pin, "toggle: pin snapshot", "");
    add(Command::CopyLink, "copy: link to this view", "");
    if checked > 0 {
        add(Command::OnlyChecked, &format!("toggle: only the {checked} checked runs"), "");
    }
    for (i, p) in SQL_PRESETS.iter().enumerate() {
        add(Command::Sql(Some(i)), &format!("sql: {}", p.name), "");
    }
    out
}

pub fn palette(cx: &mut Cx<'_>, ctx: &egui::Context) {
    let t = cx.t;
    let words: Vec<String> = cx.local.palette_text.split_whitespace().map(str::to_lowercase).collect();
    let matches = |s: &str| words.iter().all(|w| filter::contains(s, w));
    let mut items: Vec<(Command, String, String)> = vec![];
    // Runs first once something is typed: that is what the palette is mostly for.
    if let Some(table) = cx.session.runs() {
        let shown = if words.is_empty() { 5 } else { 8 };
        let favorite = table.find(trk_viz_scene::scene::FAVORITE_RUN).into_iter();
        let order = table.order(&Default::default()).unwrap_or_default().into_iter().map(|r| r as usize);
        let mut seen = std::collections::HashSet::new();
        for r in favorite.chain(order).filter(|r| matches(table.name(*r)) && seen.insert(*r)).take(shown) {
            items.push((Command::Run(table.name(r).into()), table.name(r).into(), "run".into()));
        }
    }
    items.extend(commands(cx.scene.screen, cx.scene.checked.len()).into_iter().filter(|c| matches(&c.1)));
    if let (Some(d), false) = (cx.session.detail(), words.is_empty()) {
        let groups = d.groups.iter().filter(|g| g.metrics.len() > 1 && matches(&g.key));
        items.extend(
            groups.take(6).map(|g| (Command::Group(g.key.clone()), g.key.clone(), format!("[{}]", g.metrics.len()))),
        );
        let metrics = d.metrics.iter().filter(|m| matches(&m.name));
        items.extend(metrics.take(8).map(|m| (Command::Metric(m.id.0), m.name.clone(), "metric".into())));
    }
    items.truncate(SHOWN);
    let last = items.len().saturating_sub(1);
    if cx.keys.down {
        cx.local.palette_row = (cx.local.palette_row + 1).min(last);
    }
    if cx.keys.up {
        cx.local.palette_row = cx.local.palette_row.saturating_sub(1);
    }
    cx.local.palette_row = cx.local.palette_row.min(last);
    let mut run = cx.keys.enter.then_some(cx.local.palette_row);

    let screen = ctx.content_rect();
    let r = Rect::from_min_size(
        pos2((screen.center().x - 240.0).round(), 64.0),
        vec2(480.0, 32.0 + 20.0 * items.len().max(1) as f32 + 4.0),
    );
    Area::new(Id::unique("palette")).order(Order::Foreground).fixed_pos(r.min).show(ctx, |ui| {
        ui.allocate_rect(r, Sense::click());
        paint::box_(ui.painter(), t, r);
        let field = Rect::from_min_size(r.min + vec2(5.0, 5.0), vec2(r.width() - 10.0, 22.0));
        let id = Id::unique("palette input");
        let response = paint::input(ui, t, field, id, &mut cx.local.palette_text, "run, metric or command…", true);
        if response.changed() {
            cx.local.palette_row = 0;
        }
        for (i, (_, name, note)) in items.iter().enumerate() {
            let line = Rect::from_min_size(r.min + vec2(1.0, 32.0 + 20.0 * i as f32), vec2(r.width() - 2.0, 20.0));
            let response =
                ui.interact(line, ui.scope_id().with(i), Sense::click()).on_hover_cursor(CursorIcon::PointingHand);
            if cx.local.palette_row == i {
                ui.painter().rect_filled(line, 0.0, t.bg_selected);
            } else if response.hovered() {
                ui.painter().rect_filled(line, 0.0, t.bg_hover);
            }
            let text = line.shrink2(vec2(10.0, 0.0));
            let short = Rect::from_min_max(text.min, text.max - vec2(60.0, 0.0));
            place(ui.painter(), short, Align2::LEFT_CENTER, Spans::new(name, font::mono(), t.ink_primary));
            place(ui.painter(), text, Align2::RIGHT_CENTER, Spans::new(note, font::tick(), t.ink_muted));
            if response.clicked() {
                run = Some(i);
            }
        }
        if items.is_empty() {
            let line = Rect::from_min_size(r.min + vec2(11.0, 32.0), vec2(300.0, 20.0));
            place(ui.painter(), line, Align2::LEFT_CENTER, Spans::new("nothing matches", font::mono(), t.ink_muted));
        }
    });
    let outside = ctx.input(|i| i.pointer.any_click() && i.pointer.interact_pos().is_some_and(|p| !r.contains(p)));
    if let Some((command, ..)) = run.and_then(|i| items.into_iter().nth(i)) {
        cx.scene.palette = false;
        execute(cx, ctx, command);
    } else if outside && !cx.local.palette_fresh {
        cx.scene.palette = false;
    }
    cx.local.palette_fresh = false;
}

fn execute(cx: &mut Cx<'_>, ctx: &egui::Context, c: Command) {
    let on_run = |cx: &mut Cx<'_>| {
        if !matches!(cx.scene.screen, Screen::Run | Screen::Routing) {
            cx.scene.go(Screen::Run);
        }
    };
    match c {
        Command::Screen(s) => cx.go(s),
        Command::View(v) => {
            on_run(cx);
            cx.scene.view = v;
        }
        Command::Anomalies(k) => {
            cx.scene.kinds = k;
            cx.scene.go(Screen::Routing);
        }
        Command::Ranks => {
            cx.scene.go(Screen::Run);
            cx.scene.toggle_band();
        }
        Command::Heatmap => {
            cx.scene.go(Screen::Run);
            cx.scene.heatmap = !cx.scene.heatmap;
        }
        Command::Tree => {
            cx.scene.go(Screen::Run);
            cx.scene.tree = !cx.scene.tree;
        }
        Command::ResetZoom => cx.scene.reset_zoom(),
        Command::Compute(c) => cx.scene.choose_compute(c),
        Command::Theme => cx.scene.toggle_theme(),
        Command::Settings => {
            cx.scene.settings = !cx.scene.settings;
            cx.scene.display_menu = false;
        }
        Command::Telemetry => cx.scene.show_telemetry = !cx.scene.show_telemetry,
        Command::Profiler => cx.scene.profiler = !cx.scene.profiler,
        Command::Pin => {
            cx.scene.snap = if cx.scene.snap.is_some() { None } else { cx.session.snapshot(cx.scene) };
            cx.session.refresh_run();
        }
        Command::Ledger => {
            let on = cx.scene.screen == Screen::Run && cx.scene.ledger;
            cx.go(Screen::Run);
            cx.scene.ledger = !on;
        }
        Command::Sql(None) => crate::sql::toggle(cx.scene, cx.local),
        Command::Sql(Some(i)) => cx.scene.sql.choose(i),
        Command::OnlyChecked => {
            cx.go(Screen::Runs);
            cx.local.only_checked = !cx.local.only_checked;
        }
        Command::CopyLink => {
            let link = (cx.local.link)(&cx.scene.link());
            ctx.copy_text(link);
            cx.local.toast = Some(("link copied".into(), cx.time + 1.5));
        }
        Command::Perfetto => crate::traces::perfetto(cx),
        Command::SaveTrace => crate::traces::save(cx),
        Command::ExportRollouts => crate::rollouts::export(cx),
        Command::CopyEpisode => crate::rollouts::copy_json(cx, ctx),
        Command::Run(name) => {
            if matches!(cx.scene.screen, Screen::Routing | Screen::Traces | Screen::Rollouts) {
                cx.scene.select_run(&name)
            } else {
                cx.scene.open_run(&name)
            }
        }
        Command::Metric(id) => {
            cx.scene.go(Screen::Run);
            cx.scene.pinned_metric = Some(id);
        }
        Command::Group(key) => {
            cx.scene.go(Screen::Run);
            cx.scene.heatmap = true;
            cx.scene.group = Some(key);
        }
    }
}

const SETTINGS_W: f32 = 448.0;
const SETTINGS_HEAD: f32 = 32.0;
const SETTINGS_SEC_GAP: f32 = 6.0;
const SETTINGS_SEC_HEAD: f32 = 20.0;
const SETTINGS_ROW: f32 = 28.0;
const SETTINGS_ROW_SM: f32 = 26.0;
const SETTINGS_PAD_BOTTOM: f32 = 8.0;
const SETTINGS_H: f32 = SETTINGS_HEAD
    + (SETTINGS_SEC_GAP + SETTINGS_SEC_HEAD + SETTINGS_ROW * 2.0)
    + (SETTINGS_SEC_GAP * 2.0 + SETTINGS_SEC_HEAD + SETTINGS_ROW * 2.0)
    + (SETTINGS_SEC_GAP * 2.0 + SETTINGS_SEC_HEAD + SETTINGS_ROW_SM + SETTINGS_ROW)
    + (SETTINGS_SEC_GAP * 2.0 + SETTINGS_SEC_HEAD + SETTINGS_ROW + SETTINGS_ROW_SM)
    + SETTINGS_PAD_BOTTOM;

const DISPLAY_W: f32 = 288.0;
const DISPLAY_HEAD: f32 = 30.0;
const DISPLAY_TOP_GAP: f32 = 6.0;
const DISPLAY_ROW: f32 = 28.0;
const DISPLAY_PAD_BOTTOM: f32 = 8.0;

const fn display_popover_rows(screen: Screen) -> usize {
    match screen {
        Screen::Run => 5,
        Screen::Routing => 2,
        Screen::Compare => 4,
        Screen::Evals => 3,
        _ => 0,
    }
}

const fn display_popover_height(screen: Screen) -> f32 {
    DISPLAY_HEAD + DISPLAY_TOP_GAP + DISPLAY_ROW * display_popover_rows(screen) as f32 + DISPLAY_PAD_BOTTOM
}

/// Settings modal (`Ctrl+,` or top-right `Settings`), matching `design/trk-ui.fig`.
pub fn settings_modal(cx: &mut Cx<'_>, ctx: &egui::Context) {
    let t = cx.t;
    let screen = ctx.content_rect();
    let size_box = vec2(SETTINGS_W, SETTINGS_H);
    let at = pos2((screen.right() - size_box.x - 12.0).max(12.0), size::TOP_BAR + 8.0);
    let r = Rect::from_min_size(at, size_box);
    let mut close = false;
    Area::new(Id::unique("settings_modal")).order(Order::Foreground).fixed_pos(at).show(ctx, |ui| {
        ui.allocate_rect(r, Sense::click());
        paint::box_(ui.painter(), t, r);

        let mut y = r.top();
        let next_row = |y: &mut f32, h: f32| {
            let rect = Rect::from_min_size(pos2(r.left() + 8.0, *y), vec2(r.width() - 16.0, h));
            *y += h;
            rect
        };

        // Header
        let head_r = next_row(&mut y, SETTINGS_HEAD);
        paint::hline(ui.painter(), r.left()..=r.right(), head_r.bottom(), t.hairline);
        let mut head = Bar::new(ui, t, head_r);
        head.text(Side::Left, Spans::new("Settings", font::brand(), t.ink_primary));
        if head
            .button(Side::Right, "close_settings", Spans::new("×", font::mono(), t.ink_secondary))
            .is_some_and(|b| b.clicked())
        {
            close = true;
        }

        // Section 1: Appearance
        y += SETTINGS_SEC_GAP;
        let sec = next_row(&mut y, SETTINGS_SEC_HEAD);
        place(ui.painter(), sec, Align2::LEFT_CENTER, Spans::new("APPEARANCE", font::small(), t.ink_muted));
        {
            let mut row = Bar::new(ui, t, next_row(&mut y, SETTINGS_ROW));
            row.text(Side::Left, Spans::new("Theme", font::ui(), t.ink_primary));
            let now = cx.scene.theme;
            let items = [
                (
                    Theme::Dark,
                    Spans::new("Dark", font::small(), if now == Theme::Dark { t.ink_primary } else { t.ink_secondary }),
                ),
                (
                    Theme::Light,
                    Spans::new(
                        "Light",
                        font::small(),
                        if now == Theme::Light { t.ink_primary } else { t.ink_secondary },
                    ),
                ),
            ];
            if let Some(th) = row.segments(Side::Right, "set_theme", &items, |x| x == now) {
                cx.scene.theme = th;
            }
        }
        {
            let mut row = Bar::new(ui, t, next_row(&mut y, SETTINGS_ROW));
            row.text(
                Side::Left,
                Spans::new("Heatmap palette", font::ui(), t.ink_primary).then(
                    "  (LogRatio: MoE)",
                    font::small(),
                    t.ink_muted,
                ),
            );
            let now = cx.scene.colormap;
            let items = Colormap::ALL.map(|c| {
                (c, Spans::new(c.name(), font::small(), if c == now { t.ink_primary } else { t.ink_secondary }))
            });
            if let Some(cm) = row.segments(Side::Right, "set_cmap", &items, |x| x == now) {
                cx.scene.colormap = cm;
            }
        }

        // Section 2: Performance & Compute
        y += SETTINGS_SEC_GAP;
        paint::hline(ui.painter(), r.left() + 8.0..=r.right() - 8.0, y, t.hairline);
        y += SETTINGS_SEC_GAP;
        let sec = next_row(&mut y, SETTINGS_SEC_HEAD);
        place(ui.painter(), sec, Align2::LEFT_CENTER, Spans::new("PERFORMANCE & COMPUTE", font::small(), t.ink_muted));
        {
            let mut row = Bar::new(ui, t, next_row(&mut y, SETTINGS_ROW));
            row.text(Side::Left, Spans::new("Compute backend", font::ui(), t.ink_primary));
            if cx.gpu.compute {
                let now = cx.scene.chosen_compute();
                let items = ComputePolicy::ALL.map(|c| {
                    let lbl = ["Auto", "GPU", "CPU"][c as usize];
                    (c, Spans::new(lbl, font::small(), if c == now { t.ink_primary } else { t.ink_secondary }))
                });
                if let Some(c) = row.segments(Side::Right, "set_compute", &items, |x| x == now) {
                    cx.scene.choose_compute(c);
                }
            } else {
                row.text(Side::Right, Spans::new(format!("CPU ({})", cx.gpu.backend), font::mono(), t.ink_muted));
            }
        }
        {
            let mut row = Bar::new(ui, t, next_row(&mut y, SETTINGS_ROW));
            row.text(Side::Left, Spans::new("GPU / CPU Profiler", font::ui(), t.ink_primary));
            let lbl = if cx.scene.profiler { "Hide Profiler" } else { "Open Profiler (Shift+P)" };
            if row
                .button(Side::Right, "set_profiler", Spans::new(lbl, font::small(), t.accent_active))
                .is_some_and(|b| b.clicked())
            {
                cx.scene.profiler = !cx.scene.profiler;
            }
        }

        // Section 3: Workspace & Snapshot
        y += SETTINGS_SEC_GAP;
        paint::hline(ui.painter(), r.left() + 8.0..=r.right() - 8.0, y, t.hairline);
        y += SETTINGS_SEC_GAP;
        let sec = next_row(&mut y, SETTINGS_SEC_HEAD);
        place(ui.painter(), sec, Align2::LEFT_CENTER, Spans::new("WORKSPACE & SNAPSHOT", font::small(), t.ink_muted));
        {
            let mut row = Bar::new(ui, t, next_row(&mut y, SETTINGS_ROW_SM));
            row.text(Side::Left, Spans::new("Storage mode", font::ui(), t.ink_primary));
            let mode = cx.session.projects().map_or("File", |p| match p.mode.as_str() {
                "local" => "PG+Local",
                "cluster" => "Cluster",
                _ => "Mem/File",
            });
            let src = if cx.local.direct { format!("{mode} · direct") } else { mode.into() };
            row.text(Side::Right, Spans::new(src, font::mono(), t.ink_secondary));
        }
        {
            let mut row = Bar::new(ui, t, next_row(&mut y, SETTINGS_ROW));
            row.text(Side::Left, Spans::new("Snapshot", font::ui(), t.ink_primary));
            let snap_now = cx.session.snapshot(cx.scene);
            let lbl = match cx.scene.snap {
                Some(s) => format!("Pinned snap={s} · Resume Live"),
                None => match snap_now {
                    Some(s) => format!("Live (snap={s}) · Pin"),
                    None => "Live (head)".into(),
                },
            };
            let ink = if cx.scene.snap.is_some() { t.spike_amber } else { t.accent_active };
            if row.button(Side::Right, "set_snap", Spans::new(lbl, font::mono(), ink)).is_some_and(|b| b.clicked()) {
                cx.scene.snap = if cx.scene.snap.is_some() { None } else { snap_now };
                cx.session.refresh_run();
            }
        }

        // Section 4: Developer & Shortcuts
        y += SETTINGS_SEC_GAP;
        paint::hline(ui.painter(), r.left() + 8.0..=r.right() - 8.0, y, t.hairline);
        y += SETTINGS_SEC_GAP;
        let sec = next_row(&mut y, SETTINGS_SEC_HEAD);
        place(ui.painter(), sec, Align2::LEFT_CENTER, Spans::new("DEVELOPER & SHORTCUTS", font::small(), t.ink_muted));
        {
            let mut row = Bar::new(ui, t, next_row(&mut y, SETTINGS_ROW));
            row.text(Side::Left, Spans::new("Render telemetry footer", font::ui(), t.ink_primary));
            let on = cx.scene.show_telemetry;
            let items = [
                (false, Spans::new("Off", font::small(), if !on { t.ink_primary } else { t.ink_secondary })),
                (true, Spans::new("On", font::small(), if on { t.ink_primary } else { t.ink_secondary })),
            ];
            if let Some(v) = row.segments(Side::Right, "set_telemetry", &items, |x| x == on) {
                cx.scene.show_telemetry = v;
            }
        }
        {
            let mut row = Bar::new(ui, t, next_row(&mut y, SETTINGS_ROW_SM));
            row.text(Side::Left, Spans::new("Keyboard shortcuts bar", font::ui(), t.ink_primary));
            let lbl = if cx.scene.help { "Hide (?)" } else { "Show (?)" };
            if row
                .button(Side::Right, "set_help", Spans::new(lbl, font::small(), t.accent_active))
                .is_some_and(|b| b.clicked())
            {
                cx.scene.help = !cx.scene.help;
            }
        }
        debug_assert!(y <= r.bottom(), "settings_modal rows ({y}) overflowed box ({})", r.bottom());
    });
    let outside = ctx.input(|i| {
        i.pointer.any_pressed() && i.pointer.interact_pos().is_some_and(|p| !r.contains(p) && p.y > size::TOP_BAR)
    });
    if close || outside {
        cx.scene.settings = false;
    }
}

/// Contextual `Display ▾` popover (Linear pattern) matching `design/trk-ui.fig`.
pub fn display_popover(cx: &mut Cx<'_>, ctx: &egui::Context) {
    if !cx.scene.screen.has_display_options() {
        cx.scene.display_menu = false;
        return;
    }
    let t = cx.t;
    let screen = ctx.content_rect();
    let size_box = vec2(DISPLAY_W, display_popover_height(cx.scene.screen));
    let at = pos2((screen.right() - size_box.x - 64.0).max(12.0), size::TOP_BAR + 8.0);
    let r = Rect::from_min_size(at, size_box);
    let mut close = false;

    Area::new(Id::unique("display_popover")).order(Order::Foreground).fixed_pos(at).show(ctx, |ui| {
        ui.allocate_rect(r, Sense::click());
        paint::box_(ui.painter(), t, r);
        let mut y = r.top();
        let next_row = |y: &mut f32, rh: f32| {
            let rect = Rect::from_min_size(pos2(r.left() + 8.0, *y), vec2(r.width() - 16.0, rh));
            *y += rh;
            rect
        };
        let head_r = next_row(&mut y, DISPLAY_HEAD);
        paint::hline(ui.painter(), r.left()..=r.right(), head_r.bottom(), t.hairline);
        let mut head = Bar::new(ui, t, head_r);
        head.text(
            Side::Left,
            Spans::new(format!("Display · {}", cx.scene.screen.name()), font::brand(), t.ink_primary),
        );
        if head
            .button(Side::Right, "close_display", Spans::new("×", font::mono(), t.ink_secondary))
            .is_some_and(|b| b.clicked())
        {
            close = true;
        }
        y += DISPLAY_TOP_GAP;

        match cx.scene.screen {
            Screen::Run => {
                {
                    let mut row = Bar::new(ui, t, next_row(&mut y, 28.0));
                    row.text(Side::Left, Spans::new("Attempt view", font::ui(), t.ink_primary));
                    let now = cx.scene.view;
                    let items = [
                        (
                            ViewName::Lineage,
                            Spans::new(
                                "Lineage",
                                font::small(),
                                if now == ViewName::Lineage { t.ink_primary } else { t.ink_secondary },
                            ),
                        ),
                        (
                            ViewName::Execution,
                            Spans::new(
                                "Exec",
                                font::small(),
                                if now == ViewName::Execution { t.ink_primary } else { t.ink_secondary },
                            ),
                        ),
                        (
                            ViewName::AllAttempts,
                            Spans::new(
                                "All",
                                font::small(),
                                if now == ViewName::AllAttempts { t.ink_primary } else { t.ink_secondary },
                            ),
                        ),
                    ];
                    if let Some(v) = row.segments(Side::Right, "disp_view", &items, |x| x == now) {
                        cx.scene.view = v;
                    }
                }
                {
                    let mut row = Bar::new(ui, t, next_row(&mut y, 28.0));
                    row.text(Side::Left, Spans::new("Series style", font::ui(), t.ink_primary));
                    let now = cx.scene.band;
                    let items = [
                        (
                            BandMode::Bands,
                            Spans::new(
                                "Bands",
                                font::small(),
                                if now == BandMode::Bands { t.ink_primary } else { t.ink_secondary },
                            ),
                        ),
                        (
                            BandMode::Ranks,
                            Spans::new(
                                "Ranks",
                                font::small(),
                                if now == BandMode::Ranks { t.ink_primary } else { t.ink_secondary },
                            ),
                        ),
                    ];
                    if let Some(b) = row.segments(Side::Right, "disp_band", &items, |x| x == now) {
                        cx.scene.band = b;
                        cx.scene.writer = None;
                    }
                }
                {
                    let mut row = Bar::new(ui, t, next_row(&mut y, 28.0));
                    row.text(Side::Left, Spans::new("Layer heatmap dock", font::ui(), t.ink_primary));
                    let on = cx.scene.heatmap;
                    let items = [
                        (true, Spans::new("On", font::small(), if on { t.ink_primary } else { t.ink_secondary })),
                        (false, Spans::new("Off", font::small(), if !on { t.ink_primary } else { t.ink_secondary })),
                    ];
                    if let Some(v) = row.segments(Side::Right, "disp_heat", &items, |x| x == on) {
                        cx.scene.heatmap = v;
                    }
                }
                {
                    let mut row = Bar::new(ui, t, next_row(&mut y, 28.0));
                    row.text(Side::Left, Spans::new("Metric tree sidebar", font::ui(), t.ink_primary));
                    let on = cx.scene.tree;
                    let items = [
                        (true, Spans::new("On", font::small(), if on { t.ink_primary } else { t.ink_secondary })),
                        (false, Spans::new("Off", font::small(), if !on { t.ink_primary } else { t.ink_secondary })),
                    ];
                    if let Some(v) = row.segments(Side::Right, "disp_tree", &items, |x| x == on) {
                        cx.scene.tree = v;
                    }
                }
                {
                    let mut row = Bar::new(ui, t, next_row(&mut y, 28.0));
                    row.text(Side::Left, Spans::new("Integrity ledger", font::ui(), t.ink_primary));
                    let lbl = if cx.scene.ledger { "Close (i)" } else { "Open (i)" };
                    if row
                        .button(Side::Right, "disp_ledger", Spans::new(lbl, font::small(), t.accent_active))
                        .is_some_and(|b| b.clicked())
                    {
                        cx.scene.ledger = !cx.scene.ledger;
                        close = true;
                    }
                }
            }
            Screen::Routing => {
                {
                    let mut row = Bar::new(ui, t, next_row(&mut y, 28.0));
                    row.text(Side::Left, Spans::new("Attempt view", font::ui(), t.ink_primary));
                    let now = cx.scene.view;
                    let items = [
                        (
                            ViewName::Lineage,
                            Spans::new(
                                "Lineage",
                                font::small(),
                                if now == ViewName::Lineage { t.ink_primary } else { t.ink_secondary },
                            ),
                        ),
                        (
                            ViewName::Execution,
                            Spans::new(
                                "Exec",
                                font::small(),
                                if now == ViewName::Execution { t.ink_primary } else { t.ink_secondary },
                            ),
                        ),
                        (
                            ViewName::AllAttempts,
                            Spans::new(
                                "All",
                                font::small(),
                                if now == ViewName::AllAttempts { t.ink_primary } else { t.ink_secondary },
                            ),
                        ),
                    ];
                    if let Some(v) = row.segments(Side::Right, "disp_r_view", &items, |x| x == now) {
                        cx.scene.view = v;
                    }
                }
                {
                    let mut row = Bar::new(ui, t, next_row(&mut y, 28.0));
                    row.text(Side::Left, Spans::new("Heatmap palette", font::ui(), t.ink_primary));
                    let now = cx.scene.colormap;
                    let items = Colormap::ALL.map(|c| {
                        (c, Spans::new(c.name(), font::small(), if c == now { t.ink_primary } else { t.ink_secondary }))
                    });
                    if let Some(cm) = row.segments(Side::Right, "disp_r_cmap", &items, |x| x == now) {
                        cx.scene.colormap = cm;
                    }
                }
            }
            Screen::Compare => {
                {
                    let mut row = Bar::new(ui, t, next_row(&mut y, 28.0));
                    row.text(Side::Left, Spans::new("Align X-axis", font::ui(), t.ink_primary));
                    let now = cx.scene.compare.align;
                    let items = [
                        (
                            Align::Step,
                            Spans::new(
                                "Step",
                                font::small(),
                                if now == Align::Step { t.ink_primary } else { t.ink_secondary },
                            ),
                        ),
                        (
                            Align::Fork,
                            Spans::new(
                                "Fork",
                                font::small(),
                                if now == Align::Fork { t.ink_primary } else { t.ink_secondary },
                            ),
                        ),
                        (
                            Align::Tokens,
                            Spans::new(
                                "Tokens",
                                font::small(),
                                if now == Align::Tokens { t.ink_primary } else { t.ink_secondary },
                            ),
                        ),
                    ];
                    if let Some(a) = row.segments(Side::Right, "disp_c_align", &items, |x| x == now) {
                        cx.scene.compare.align = a;
                    }
                }
                {
                    let mut row = Bar::new(ui, t, next_row(&mut y, 28.0));
                    row.text(Side::Left, Spans::new("Config diff panel", font::ui(), t.ink_primary));
                    let on = cx.scene.compare.config;
                    let items = [
                        (true, Spans::new("On", font::small(), if on { t.ink_primary } else { t.ink_secondary })),
                        (false, Spans::new("Off", font::small(), if !on { t.ink_primary } else { t.ink_secondary })),
                    ];
                    if let Some(v) = row.segments(Side::Right, "disp_c_cfg", &items, |x| x == on) {
                        cx.scene.compare.config = v;
                    }
                }
                {
                    let mut row = Bar::new(ui, t, next_row(&mut y, 28.0));
                    row.text(Side::Left, Spans::new("All config keys", font::ui(), t.ink_primary));
                    let on = cx.scene.compare.all_keys;
                    let items = [
                        (true, Spans::new("All", font::small(), if on { t.ink_primary } else { t.ink_secondary })),
                        (false, Spans::new("Diff", font::small(), if !on { t.ink_primary } else { t.ink_secondary })),
                    ];
                    if let Some(v) = row.segments(Side::Right, "disp_c_keys", &items, |x| x == on) {
                        cx.scene.compare.all_keys = v;
                    }
                }
                {
                    let mut row = Bar::new(ui, t, next_row(&mut y, 28.0));
                    row.text(Side::Left, Spans::new("B − A residual strip", font::ui(), t.ink_primary));
                    let on = cx.scene.compare.delta;
                    let items = [
                        (true, Spans::new("On", font::small(), if on { t.ink_primary } else { t.ink_secondary })),
                        (false, Spans::new("Off", font::small(), if !on { t.ink_primary } else { t.ink_secondary })),
                    ];
                    if let Some(v) = row.segments(Side::Right, "disp_c_delta", &items, |x| x == on) {
                        cx.scene.compare.delta = v;
                    }
                }
            }
            Screen::Evals => {
                {
                    let mut row = Bar::new(ui, t, next_row(&mut y, 28.0));
                    row.text(Side::Left, Spans::new("Cell values", font::ui(), t.ink_primary));
                    let now = cx.scene.evals.mode;
                    let items = [
                        (
                            EvalMode::Delta,
                            Spans::new(
                                "Δ Base",
                                font::small(),
                                if now == EvalMode::Delta { t.ink_primary } else { t.ink_secondary },
                            ),
                        ),
                        (
                            EvalMode::ZScore,
                            Spans::new(
                                "z-σ",
                                font::small(),
                                if now == EvalMode::ZScore { t.ink_primary } else { t.ink_secondary },
                            ),
                        ),
                        (
                            EvalMode::Raw,
                            Spans::new(
                                "Raw",
                                font::small(),
                                if now == EvalMode::Raw { t.ink_primary } else { t.ink_secondary },
                            ),
                        ),
                    ];
                    if let Some(m) = row.segments(Side::Right, "disp_e_mode", &items, |x| x == now) {
                        cx.scene.evals.mode = m;
                    }
                }
                {
                    let mut row = Bar::new(ui, t, next_row(&mut y, 28.0));
                    row.text(Side::Left, Spans::new("Sort order", font::ui(), t.ink_primary));
                    let now = cx.scene.evals.sort;
                    let items = [
                        (
                            EvalSort::WorstFirst,
                            Spans::new(
                                "Worst",
                                font::small(),
                                if now == EvalSort::WorstFirst { t.ink_primary } else { t.ink_secondary },
                            ),
                        ),
                        (
                            EvalSort::BestFirst,
                            Spans::new(
                                "Best",
                                font::small(),
                                if now == EvalSort::BestFirst { t.ink_primary } else { t.ink_secondary },
                            ),
                        ),
                        (
                            EvalSort::Grouped,
                            Spans::new(
                                "Grouped",
                                font::small(),
                                if now == EvalSort::Grouped { t.ink_primary } else { t.ink_secondary },
                            ),
                        ),
                    ];
                    if let Some(s) = row.segments(Side::Right, "disp_e_sort", &items, |x| x == now) {
                        cx.scene.evals.sort = s;
                    }
                }
                {
                    let mut row = Bar::new(ui, t, next_row(&mut y, 28.0));
                    row.text(Side::Left, Spans::new("Curve drawer", font::ui(), t.ink_primary));
                    let on = cx.scene.evals.drawer;
                    let items = [
                        (true, Spans::new("On", font::small(), if on { t.ink_primary } else { t.ink_secondary })),
                        (false, Spans::new("Off", font::small(), if !on { t.ink_primary } else { t.ink_secondary })),
                    ];
                    if let Some(v) = row.segments(Side::Right, "disp_e_drawer", &items, |x| x == on) {
                        cx.scene.evals.drawer = v;
                    }
                }
            }
            _ => {}
        }
        debug_assert!(y <= r.bottom(), "display_popover rows ({y}) overflowed box ({})", r.bottom());
    });
    let outside = ctx.input(|i| {
        i.pointer.any_pressed() && i.pointer.interact_pos().is_some_and(|p| !r.contains(p) && p.y > size::TOP_BAR)
    });
    if close || outside {
        cx.scene.display_menu = false;
    }
}

/// A word near the bottom for things that leave no other trace.
pub fn toast(cx: &mut Cx<'_>, ctx: &egui::Context) {
    let Some((text, until)) = cx.local.toast.clone() else { return };
    if cx.time > until {
        cx.local.toast = None;
        return;
    }
    let screen = ctx.content_rect();
    let text = Spans::new(text, font::small(), cx.t.ink_primary);
    let width = ctx.fonts_mut(|f| f.layout_job(text.clone().job()).size().x);
    let size = vec2((width + 20.0).max(120.0).ceil(), 20.0);
    let r = Rect::from_center_size(pos2(screen.center().x, screen.bottom() - size::FOOTER - 18.0), size);
    Area::new(Id::unique("toast")).order(Order::Tooltip).fixed_pos(r.min).interactable(false).show(ctx, |ui| {
        ui.allocate_rect(r, Sense::hover());
        paint::box_(ui.painter(), cx.t, r);
        place(ui.painter(), r, Align2::CENTER_CENTER, text);
    });
    ctx.request_repaint_after(std::time::Duration::from_millis(200));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_profiler_fits_its_rows() {
        // Title, eight rows and the action bar.
        const { assert!(24.0 + 18.0 * 8.0 + 28.0 <= PROFILER.y) };
    }

    #[test]
    fn the_settings_modal_fits_its_rows() {
        use crate::{app::Local, gpu::Gpu};
        use std::sync::Arc;
        use trk_viz_data::Client;
        use trk_viz_scene::{Link, Scene, Session};

        let ctx = egui::Context::default();
        let mut scene = Scene::open(Link::default());
        scene.settings = true;
        let mut session = Session::new(Client::http("http://127.0.0.1:1", None, || ()));
        let gpu = Gpu {
            backend: "Vulkan",
            adapter: "headless".into(),
            compute: true,
            timestamps: false,
            meter: Arc::default(),
        };
        let mut local = Local::for_test();

        // Frame 1: render settings modal at minimum 960x600 window; `debug_assert!(y <= r.bottom())`
        // verifies every drawn row fits strictly inside the modal box.
        let mut input = egui::RawInput {
            screen_rect: Some(Rect::from_min_size(pos2(0.0, 0.0), vec2(960.0, 600.0))),
            time: Some(0.0),
            ..Default::default()
        };
        let at = pos2((960.0 - SETTINGS_W - 12.0).max(12.0), size::TOP_BAR + 8.0);
        let p = pos2(at.x + SETTINGS_W - 36.0, at.y + SETTINGS_H - SETTINGS_PAD_BOTTOM - SETTINGS_ROW_SM * 0.5);
        for (step, events) in [
            vec![],
            vec![egui::Event::PointerMoved(p)],
            vec![
                egui::Event::PointerMoved(p),
                egui::Event::PointerButton {
                    pos: p,
                    button: egui::PointerButton::Primary,
                    pressed: true,
                    modifiers: egui::Modifiers::NONE,
                },
            ],
            vec![
                egui::Event::PointerMoved(p),
                egui::Event::PointerButton {
                    pos: p,
                    button: egui::PointerButton::Primary,
                    pressed: false,
                    modifiers: egui::Modifiers::NONE,
                },
            ],
        ]
        .into_iter()
        .enumerate()
        {
            input.time = Some(step as f64 * 0.05);
            input.events = events;
            let mut out = ctx.run_ui(input.clone(), |ui| {
                let mut cx = Cx {
                    t: &crate::theme::WireframeTheme::DARK,
                    scene: &mut scene,
                    session: &mut session,
                    gpu: &gpu,
                    local: &mut local,
                    keys: Default::default(),
                    frame: step as u64 + 1,
                    repeat: None,
                    now_ms: 0,
                    time: step as f64 * 0.05,
                };
                settings_modal(&mut cx, ui.ctx());
            });
            out.textures_delta.clear();
        }
        assert!(scene.settings, "clicking bottom row must be inside modal rect, not outside");
        assert!(scene.help, "clicking 'Show (?)' on bottom row must toggle keyboard shortcuts bar");
    }

    #[test]
    fn the_display_popover_fits_its_rows() {
        for screen in [Screen::Run, Screen::Routing, Screen::Compare, Screen::Evals] {
            let h = display_popover_height(screen);
            let used = DISPLAY_HEAD + DISPLAY_TOP_GAP + DISPLAY_ROW * display_popover_rows(screen) as f32;
            assert!(used + DISPLAY_PAD_BOTTOM <= h, "{screen:?}: used={used}, box={h}");
        }
    }

    #[test]
    fn profiler_numbers_line_up_at_the_slash() {
        let q = |p50, p95| Some(Quantiles { p50, p95, mean: p50 });
        let rows = [pair(q(3.24, 45.17), 1), pair(q(580.0, 12_345.6), 1), pair(q(1.88, 4.06), 2), pair(None, 1)];
        assert_eq!(rows, ["   3.2 /   45.2", " 580.0 /  12346", "  1.88 /   4.06", "     — /      —"]);
        assert!(rows.iter().all(|r| r.chars().count() == 15 && r.chars().nth(7) == Some('/')));
    }
}
