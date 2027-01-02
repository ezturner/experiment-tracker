//! What every screen shares: left navigation rail, context top bar, footer, error strip, command palette, display popover, and profiler.

use crate::{
    app::{Cost, Cx, Menu},
    icons::{self, Icon},
    paint::{self, Bar, Side, Spans, place},
    theme::{Metrics, WireframeTheme, font, radius, size},
};
use eframe::egui::{
    self, Align2, Area, CursorIcon, Frame, Id, Order, Panel, Pos2, Rect, ScrollArea, Sense, Stroke, StrokeKind, Ui,
    pos2, vec2,
};
use trk_core::{
    RunState,
    api::{SQL_PRESETS, ViewName},
    filter,
};
use trk_viz_data::{Failure, series::median};
use trk_viz_scene::{
    evals::{EvalMode, EvalSort},
    format,
    link::{Align, BandMode, Colormap, Compute, ComputePolicy, Kinds, Screen},
    timing::{Quantiles, SweepResult, ratio},
};

/// Width currently occupied by the left navigation rail.
pub fn rail_width(cx: &Cx<'_>) -> f32 {
    if cx.local.sidebar_expanded && !cx.m.narrow { cx.m.rail_expanded } else { cx.m.rail_compact }
}

/// Total height currently occupied by visible bottom bars (telemetry footer + keyboard hints strip).
pub fn footer_height(cx: &Cx<'_>) -> f32 {
    let mut h = 0.0;
    if cx.scene.show_telemetry {
        h += cx.m.footer;
    }
    if cx.scene.help {
        h += cx.m.footer;
    }
    h
}

/// Platform-aware command modifier name (`Cmd` on macOS, `Ctrl` elsewhere).
pub(crate) fn cmd_mod(ctx: &egui::Context) -> &'static str {
    if ctx.os() == egui::os::OperatingSystem::Mac { "Cmd" } else { "Ctrl" }
}

/// Platform-aware command shortcut label using space separator to match `Shift S` / `Shift T`.
pub(crate) fn cmd_key(ctx: &egui::Context, key: &str) -> String {
    format!("{} {key}", cmd_mod(ctx))
}

/// Activates a focusable chrome control via pointer click or keyboard Enter (consuming Enter
/// before the underlying screen can act on it, since `App::keyboard` consumes `Key::Enter`
/// before panels render).
fn activate(cx: &mut Cx<'_>, r: &egui::Response) -> bool {
    r.clicked() || (r.has_focus() && std::mem::take(&mut cx.keys.enter))
}

struct SidebarLayout {
    head: Rect,
    x_pad: f32,
    item_w: f32,
    div_inset: f32,
    nav_clip: Rect,
    nav_content_h: f32,
    needs_scroll: bool,
    bottom_div_y: f32,
    toggle_rect: Option<Rect>,
    settings_rect: Rect,
}

impl SidebarLayout {
    fn compute(m: Metrics, r: Rect, expanded: bool) -> Self {
        let head = Rect::from_min_size(r.min, vec2(r.width() - 1.0, m.top_bar));
        let x_pad = if expanded { m.pad_sm } else { ((r.width() - 1.0 - m.rail_btn) * 0.5).floor().max(m.pad_xs) };
        let item_w = if expanded { (r.width() - 1.0 - 2.0 * x_pad).max(m.rail_btn) } else { m.rail_btn };
        let div_inset = if expanded { m.pad_md } else { m.pad_sm };

        // Bottom dock always reserves room for Settings (and the expand toggle when not narrow).
        let settings_y = (r.bottom() - m.pad_sm - m.rail_btn).max(head.bottom() + m.pad_sm);
        let settings_rect = Rect::from_min_size(pos2(r.left() + x_pad, settings_y), vec2(item_w, m.rail_btn));
        let toggle_rect = (!m.narrow).then(|| {
            let toggle_y = settings_y - m.rail_btn - m.gap_sm;
            Rect::from_min_size(pos2(r.left() + x_pad, toggle_y), vec2(item_w, m.rail_btn))
        });
        let bottom_top = toggle_rect.map_or(settings_rect.top(), |tr| tr.top());
        let bottom_div_y = bottom_top - m.pad_sm;

        let nav_top = head.bottom() + m.pad_sm;
        let nav_bottom = (bottom_div_y - m.pad_sm).max(nav_top);
        let nav_clip = Rect::from_min_max(pos2(r.left(), nav_top), pos2(r.right() - 1.0, nav_bottom));
        let nav_content_h =
            Screen::ALL.len() as f32 * (m.rail_btn + m.gap_sm) + m.pad_xs + m.pad_sm + 1.0 + m.rail_btn + m.pad_xs;
        let needs_scroll = nav_content_h > nav_clip.height();

        Self {
            head,
            x_pad,
            item_w,
            div_inset,
            nav_clip,
            nav_content_h,
            needs_scroll,
            bottom_div_y,
            toggle_rect,
            settings_rect,
        }
    }

    fn screen_rect(&self, m: Metrics, origin_y: f32, index: usize) -> Rect {
        let y = origin_y + index as f32 * (m.rail_btn + m.gap_sm);
        Rect::from_min_size(pos2(self.nav_clip.left() + self.x_pad, y), vec2(self.item_w, m.rail_btn))
    }

    fn divider_y(&self, m: Metrics, origin_y: f32) -> f32 {
        origin_y + Screen::ALL.len() as f32 * (m.rail_btn + m.gap_sm) + m.pad_xs
    }

    fn sql_rect(&self, m: Metrics, origin_y: f32) -> Rect {
        let y = self.divider_y(m, origin_y) + m.pad_sm + 1.0;
        Rect::from_min_size(pos2(self.nav_clip.left() + self.x_pad, y), vec2(self.item_w, m.rail_btn))
    }
}

#[cfg(test)]
pub(crate) fn rail_button_center(viewport: egui::Vec2, expanded: bool, id: &str) -> Pos2 {
    let m = Metrics::for_viewport(viewport.x);
    let expanded = expanded && !m.narrow;
    let width = if expanded { m.rail_expanded } else { m.rail_compact };
    let r = Rect::from_min_size(Pos2::ZERO, vec2(width, viewport.y));
    let lay = SidebarLayout::compute(m, r, expanded);
    match id {
        "nav_sql" => lay.sql_rect(m, lay.nav_clip.top()).center(),
        "nav_settings" => lay.settings_rect.center(),
        other => panic!("unknown sidebar test target: {other}"),
    }
}

/// Full-height left navigation rail (compact icon rail with tooltips + expand toggle, Settings at bottom).
pub fn sidebar(cx: &mut Cx<'_>, ui: &mut Ui) {
    let t = cx.t;
    let m = cx.m;
    let in_settings = cx.scene.settings;
    let expanded = cx.local.sidebar_expanded && !m.narrow;
    let width = rail_width(cx);
    let settings_key = cmd_key(ui.ctx(), ",");
    let frame = Frame::new().fill(t.bg_panel);
    Panel::left("trk_sidebar").exact_size(width).resizable(false).frame(frame).show_separator_line(false).show(
        ui,
        |ui| {
            let r = ui.max_rect();
            paint::vline(ui.painter(), r.right() - 1.0, r.y_range().into(), t.hairline);
            let lay = SidebarLayout::compute(m, r, expanded);

            // Top brand cell aligned cleanly with the context top bar.
            paint::hline(ui.painter(), r.left()..=(r.right() - 1.0), lay.head.bottom() - 1.0, t.hairline);
            if expanded {
                let inner = lay.head.shrink2(vec2(m.pad_md, 0.0));
                place(ui.painter(), inner, Align2::LEFT_CENTER, Spans::new("trk", font::brand(), t.ink_primary));
            } else {
                place(ui.painter(), lay.head, Align2::CENTER_CENTER, Spans::new("trk", font::brand(), t.ink_primary));
            }

            // Primary navigation destinations (Screens 1..7) + SQL tool.
            // On short windows, scroll the nav list so bottom-docked Settings/Expand stay pinned and visible.
            let draw_nav = |cx: &mut Cx<'_>, ui: &mut Ui, origin_y: f32| {
                for (idx, screen) in Screen::ALL.into_iter().enumerate() {
                    let is_screen = cx.scene.screen == screen;
                    let state = if is_screen && !in_settings {
                        NavState::Active
                    } else if is_screen {
                        NavState::Underlying
                    } else {
                        NavState::Inactive
                    };
                    let btn_rect = lay.screen_rect(m, origin_y, idx);
                    let resp = sidebar_item(
                        ui,
                        t,
                        m,
                        btn_rect,
                        ("nav", screen.digit()),
                        Icon::for_screen(screen),
                        screen.name(),
                        &screen.digit().to_string(),
                        state,
                        expanded,
                    );
                    if activate(cx, &resp) {
                        cx.go(screen);
                    }
                }

                // Subtle divider between screen routes and global SQL drawer.
                paint::hline(
                    ui.painter(),
                    (r.left() + lay.div_inset)..=(r.right() - 1.0 - lay.div_inset),
                    lay.divider_y(m, origin_y),
                    t.hairline,
                );

                let sql_state = if !in_settings && cx.scene.sql.open { NavState::Active } else { NavState::Inactive };
                let sql_rect = lay.sql_rect(m, origin_y);
                let sql_resp =
                    sidebar_item(ui, t, m, sql_rect, "nav_sql", Icon::Sql, "SQL", "Shift S", sql_state, expanded);
                if activate(cx, &sql_resp) {
                    crate::sql::open_or_toggle(cx.scene, cx.local);
                }
            };

            if lay.needs_scroll && lay.nav_clip.height() > 0.0 {
                let mut child = ui.new_child(egui::UiBuilder::new().max_rect(lay.nav_clip));
                ScrollArea::vertical().id_salt("trk_sidebar_nav").auto_shrink(false).show(&mut child, |ui| {
                    let (scroll_rect, _) =
                        ui.allocate_exact_size(vec2(lay.nav_clip.width(), lay.nav_content_h), Sense::hover());
                    draw_nav(cx, ui, scroll_rect.top());
                });
            } else {
                draw_nav(cx, ui, lay.nav_clip.top());
            }

            // Bottom-docked divider + expand/collapse toggle + full-page Settings.
            if lay.bottom_div_y > lay.head.bottom() + m.pad_xs {
                paint::hline(
                    ui.painter(),
                    (r.left() + lay.div_inset)..=(r.right() - 1.0 - lay.div_inset),
                    lay.bottom_div_y,
                    t.hairline,
                );
            }
            if let Some(toggle_rect) = lay.toggle_rect {
                let (icon, label) = if expanded {
                    (Icon::SidebarCollapse, "Collapse sidebar")
                } else {
                    (Icon::SidebarExpand, "Expand sidebar")
                };
                let toggle_resp =
                    sidebar_item(ui, t, m, toggle_rect, "nav_expand", icon, label, "", NavState::Inactive, expanded);
                if activate(cx, &toggle_resp) {
                    cx.local.sidebar_expanded = !cx.local.sidebar_expanded;
                }
            }
            let settings_resp = sidebar_item(
                ui,
                t,
                m,
                lay.settings_rect,
                "nav_settings",
                Icon::Settings,
                "Settings",
                &settings_key,
                if in_settings { NavState::Active } else { NavState::Inactive },
                expanded,
            );
            if activate(cx, &settings_resp) {
                cx.scene.toggle_settings();
            }
        },
    );
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum NavState {
    Inactive,
    /// Underlying screen while full-page Settings is open.
    Underlying,
    Active,
}

#[allow(clippy::too_many_arguments)]
fn sidebar_item(
    ui: &mut Ui,
    t: &'static WireframeTheme,
    m: Metrics,
    rect: Rect,
    id: impl std::hash::Hash + std::fmt::Debug,
    icon: Icon,
    label: &str,
    hotkey: &str,
    state: NavState,
    expanded: bool,
) -> egui::Response {
    let response = ui.interact(rect, ui.scope_id().with(id), Sense::click()).on_hover_cursor(CursorIcon::PointingHand);
    response.widget_info(|| egui::WidgetInfo::selected(egui::Role::Button, true, state == NavState::Active, label));
    let fill = match state {
        NavState::Active => Some(t.accent_tint),
        NavState::Underlying | NavState::Inactive if response.hovered() => Some(t.bg_hover),
        _ => None,
    };
    if let Some(fill) = fill {
        ui.painter().rect_filled(rect, radius::CONTROL, fill);
    }
    if response.has_focus() {
        ui.painter().rect_stroke(rect, radius::CONTROL, Stroke::new(1.0, t.accent_active), StrokeKind::Inside);
    }
    if state != NavState::Inactive {
        let bar = Rect::from_min_max(
            pos2(rect.left(), rect.top() + m.pad_xs),
            pos2(rect.left() + 2.0, rect.bottom() - m.pad_xs),
        );
        let bar_color = if state == NavState::Active { t.accent_active } else { t.ink_secondary };
        ui.painter().rect_filled(bar, 1.0, bar_color);
    }
    let tint = if state == NavState::Active {
        t.accent_active
    } else if response.hovered() || response.has_focus() {
        t.ink_primary
    } else {
        t.ink_secondary
    };
    if expanded {
        let icon_slot = Rect::from_min_size(pos2(rect.left() + m.pad_sm, rect.top()), vec2(m.icon, rect.height()));
        icons::paint(ui, icon_slot, icon, m.icon, tint);
        let text_ink = if state == NavState::Active || response.hovered() || response.has_focus() {
            t.ink_primary
        } else {
            t.ink_secondary
        };
        let hotkey_w = if hotkey.is_empty() {
            0.0
        } else {
            Spans::new(hotkey, font::tick(), t.ink_secondary).galley(ui.painter()).size().x.ceil() + m.gap_sm
        };
        let label_rect = Rect::from_min_max(
            pos2(icon_slot.right() + m.gap_md, rect.top()),
            pos2((rect.right() - m.pad_sm - hotkey_w).max(icon_slot.right() + m.gap_md), rect.bottom()),
        );
        place(ui.painter(), label_rect, Align2::LEFT_CENTER, Spans::new(label, font::ui(), text_ink));
        if !hotkey.is_empty() {
            let key_rect =
                Rect::from_min_max(pos2(label_rect.right(), rect.top()), pos2(rect.right() - m.pad_sm, rect.bottom()));
            place(ui.painter(), key_rect, Align2::RIGHT_CENTER, Spans::new(hotkey, font::tick(), t.ink_secondary));
        }
        response
    } else {
        icons::paint(ui, rect, icon, m.icon, tint);
        let tip = if hotkey.is_empty() { label.to_owned() } else { format!("{label}  ({hotkey})") };
        if response.has_focus() && !response.hovered() {
            egui::Tooltip::for_widget(&response).show(|ui| {
                ui.label(&tip);
            });
        }
        response.on_hover_text(tip)
    }
}

pub fn top_bar(cx: &mut Cx<'_>, ui: &mut Ui) {
    let t = cx.t;
    let m = cx.m;
    let in_settings = cx.scene.settings;
    let k_hint = cmd_key(ui.ctx(), "K");
    cx.local.display_btn = None;
    let frame = Frame::new().fill(t.bg_panel);
    Panel::top("trk_top").exact_size(m.top_bar).frame(frame).show_separator_line(false).show(ui, |ui| {
        let r = ui.max_rect();
        paint::hline(ui.painter(), r.left()..=r.right(), r.bottom() - 1.0, t.hairline);
        let mut bar = Bar::new(ui, t, r);

        // Left: active page title (+ project/run selector when viewing a workspace screen).
        let title = if in_settings { "Settings" } else { cx.scene.screen.name() };
        bar.text(Side::Left, Spans::new(title, font::brand(), t.ink_primary));

        // Right: Command Palette pill | Display ▾ | (pinned snap)
        let search_w = (if m.narrow { m.rem * 10.5 } else { m.rem * 15.0 }).round();
        if let Some(sr) = bar.take(Side::Right, search_w) {
            let box_r = sr.shrink2(vec2(0.0, m.pad_xs));
            let tip = format!("Jump to a run, metric, or command ({k_hint})");
            let resp = bar
                .ui
                .interact(box_r, bar.ui.scope_id().with("cmd_btn"), Sense::click())
                .on_hover_cursor(CursorIcon::PointingHand);
            resp.widget_info(|| egui::WidgetInfo::labeled(egui::Role::Button, true, "Search or jump"));
            let fill = if resp.hovered() { t.bg_hover } else { t.bg_input };
            let stroke = if resp.has_focus() {
                t.accent_active
            } else if resp.hovered() {
                t.hairline_strong
            } else {
                t.hairline
            };
            bar.ui.painter().rect(box_r, radius::CONTROL, fill, (1.0, stroke), StrokeKind::Inside);
            let icon_r =
                Rect::from_min_size(pos2(box_r.left() + m.pad_sm, box_r.top()), vec2(m.icon_sm, box_r.height()));
            icons::paint(bar.ui, icon_r, Icon::Search, m.icon_sm, t.ink_secondary);
            let key_w =
                Spans::new(&k_hint, font::tick(), t.ink_secondary).galley(bar.ui.painter()).size().x.ceil() + m.gap_sm;
            let hint_r = Rect::from_min_max(
                pos2(icon_r.right() + m.gap_sm, box_r.top()),
                pos2((box_r.right() - m.pad_sm - key_w).max(icon_r.right() + m.gap_sm), box_r.bottom()),
            );
            let key_r =
                Rect::from_min_max(pos2(hint_r.right(), box_r.top()), pos2(box_r.right() - m.pad_sm, box_r.bottom()));
            let hint = if m.narrow { "Go to…" } else { "Search or jump…" };
            place(bar.ui.painter(), hint_r, Align2::LEFT_CENTER, Spans::new(hint, font::small(), t.ink_secondary));
            place(bar.ui.painter(), key_r, Align2::RIGHT_CENTER, Spans::new(&k_hint, font::tick(), t.ink_secondary));
            if resp.has_focus() && !resp.hovered() {
                egui::Tooltip::for_widget(&resp).show(|ui| {
                    ui.label(&tip);
                });
            }
            let resp = resp.on_hover_text(tip);
            if activate(cx, &resp) {
                cx.open_palette();
            }
        }
        if !in_settings && cx.scene.screen.has_display_options() {
            bar.separator(Side::Right);
            let disp_ink = if cx.scene.display_menu { t.ink_primary } else { t.ink_secondary };
            if let Some(r) = bar.button(Side::Right, "display", Spans::new("Display ▾", font::ui(), disp_ink)) {
                cx.local.display_btn = Some(r.rect);
                if cx.scene.display_menu {
                    let line = Rect::from_min_max(
                        pos2(r.rect.left() + 4.0, r.rect.bottom() - 2.0),
                        pos2(r.rect.right() - 4.0, r.rect.bottom()),
                    );
                    bar.ui.painter().rect_filled(line, 0.0, t.accent_active);
                }
                let r = r.on_hover_text("View and overlay options for this screen");
                if activate(cx, &r) {
                    cx.scene.display_menu = !cx.scene.display_menu;
                }
            }
        }
        if cx.scene.is_pinned() {
            bar.separator(Side::Right);
            let snap = cx.scene.snap.filter(|_| cx.scene.screen != Screen::Evals);
            let label = snap.map_or("pinned ×".into(), |s| format!("snap={s} ×"));
            let label = Spans::new(label, font::mono(), t.spike_amber);
            if let Some(r) = bar.button(Side::Right, "unpin_snap", label) {
                let r = r.on_hover_text("Pinned snapshot — click to resume live updates");
                if activate(cx, &r) {
                    cx.session.toggle_pin(cx.scene);
                }
            }
        }

        if !in_settings {
            bar.separator(Side::Left);
            let on_run = cx.scene.screen.has_run();
            if let Some(name) = selector(cx, bar.ui, on_run, (bar.room() - m.pad_sm).max(0.0))
                && let Some(r) = bar.button(Side::Left, "selector", name)
            {
                let (project, run) = (cx.scene.project.as_deref().unwrap_or("…"), cx.scene.run.as_deref());
                let full = run.filter(|_| on_run).map_or(project.into(), |r| format!("{project} / {r}"));
                let r = r.on_hover_text(format!("{full}\nGo to a run ({k_hint})"));
                if activate(cx, &r) {
                    cx.open_palette();
                }
            }
        }
    });
}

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
    Panel::top("trk_problem").exact_size(size::TABLE_ROW).frame(frame).show_separator_line(false).show(ui, |ui| {
        let r = ui.max_rect();
        paint::hline(ui.painter(), r.left()..=r.right(), r.bottom() - 1.0, t.hairline);
        let mut bar = Bar::new(ui, t, r);
        let ink = if p.failure.is_temporary() { t.spike_amber } else { t.nan_vermilion };
        if bar
            .chip(Side::Right, "retry", Spans::new("Retry Now", font::small(), t.ink_primary), false)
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
                    .chip(Side::Left, "back", Spans::new("Back to Runs (1)", font::small(), t.ink_primary), false)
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
    Panel::top("trk_stand_in").exact_size(size::TREE_ROW).frame(frame).show_separator_line(false).show(ui, |ui| {
        let r = ui.max_rect();
        paint::hline(ui.painter(), r.left()..=r.right(), r.bottom() - 1.0, t.hairline);
        let mut bar = Bar::new(ui, t, r);
        let mono = |s: &str, c| Spans::new(s, font::mono(), c);
        let small = |s: &str| Spans::new(s, font::small(), t.ink_muted);
        if bar
            .chip(Side::Right, "keep", Spans::new("Open Its Curves (2)", font::small(), t.ink_secondary), false)
            .is_some_and(|b| b.clicked())
        {
            cx.scene.keep_stand_in();
            cx.go(Screen::Run);
            return;
        }
        bar.text(Side::Left, mono(&missing, t.ink_secondary));
        bar.text(Side::Left, small(&format!("  logged no {what} · showing  ")));
        let now = cx.scene.run.clone().unwrap_or_default();
        let label = mono(&now, t.ink_primary).then(" ▾", font::mono(), t.ink_muted);
        if let Some(b) = bar.chip(Side::Left, "other run", label, false)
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
            let label = Spans::new(format::steps(*s), font::mono(), t.ink_primary);
            if bar.chip(Side::Left, ("step", s), label, false).is_some_and(|b| b.clicked()) {
                if traces { cx.scene.traces.open(*s) } else { cx.scene.rollouts.open(*s) }
            }
            bar.gap(Side::Left, 4.0);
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
        Panel::bottom("trk_footer").exact_size(cx.m.footer).frame(frame).show_separator_line(false).show(ui, |ui| {
            let r = ui.max_rect();
            paint::hline(ui.painter(), r.left()..=r.right(), r.top(), t.hairline);
            let r = Rect::from_min_max(r.min + vec2(0.0, 1.0), r.max);
            let left = telemetry(cx, ui, r);
            watermarks(cx, ui, Rect::from_min_max(r.min, pos2(left, r.bottom())));
        });
    }
    if cx.scene.help {
        Panel::bottom("trk_help").exact_size(cx.m.footer).frame(frame).show_separator_line(false).show(ui, |ui| {
            let r = ui.max_rect();
            paint::hline(ui.painter(), r.left()..=r.right(), r.top(), t.hairline);
            let hints = help(ui.ctx(), cx.scene.screen);
            let mut bar = Bar::new(ui, t, r);
            for (key, what) in hints {
                let s =
                    Spans::new(key, font::footer(), t.ink_primary).then(format!(" {what}"), font::small(), t.ink_muted);
                bar.text(Side::Left, s);
                bar.gap(Side::Left, 14.0);
            }
        });
    }
}

/// The keys that do something on a screen.
fn help(ctx: &egui::Context, screen: Screen) -> Vec<(String, &'static str)> {
    // On the sixth screen the first digits filter.
    let digits = if screen == Screen::Rollouts { "4-7" } else { "1-7" };
    let mut out = vec![
        (digits.to_owned(), "screens"),
        (cmd_key(ctx, "K"), "go to"),
        (cmd_key(ctx, ","), "settings"),
        ("Shift S".to_owned(), "SQL"),
    ];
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
        Screen::Routing => &[("/", "filter"), ("j k Enter", "rows"), ("v", "view"), ("0", "reset window")],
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
    out.extend([own, plots, rest].into_iter().flatten().map(|(k, w)| ((*k).to_owned(), *w)));
    out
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
        Some(_) => mono(format!("snap={snap} · pinned · Resume Live"), t.spike_amber),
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
    let mono = |s: String, c| Spans::new(s, font::footer(), c);
    let digit = Spans::new("0", font::footer(), t.ink_primary).galley(ui.painter()).size().x.ceil();
    let mut bar = Bar::new(ui, t, r);
    if bar.chip(Side::Right, "help", mono("?".into(), t.ink_secondary), cx.scene.help).is_some_and(|r| r.clicked()) {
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
        digit * 15.0,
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
        bar.fixed(Side::Right, digit * 13.0, Align2::RIGHT_CENTER, s);
    }
    let us = |v: Option<f64>| v.map_or("—".into(), format::micros);
    // Uploads and draws as of late. Kernels run only when something changed, so theirs is the last known.
    let compute = stats.compute_us.map(|q| q.p50);
    let kernels = [("drw ", recent(|c| c.draw_us)), ("cmp ", compute), ("up ", recent(|c| c.upload_us))];
    for (label, q) in kernels.into_iter().filter(|_| own.is_none()) {
        let s = mono(label.into(), t.ink_muted).then(us(q), font::footer(), t.ink_primary);
        bar.fixed(Side::Right, digit * (label.len() as f32 + 7.0), Align2::RIGHT_CENTER, s);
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
    bar.fixed(Side::Right, digit * 13.0, Align2::RIGHT_CENTER, s);
    bar.separator(Side::Right);
    let (glyph, name, ink) = route_label(cx);
    let dot = if on_gpu { t.accent_active } else { t.ink_secondary };
    let label = mono(glyph.into(), dot).then(format!(" {name}"), font::footer(), ink);
    let button = bar.chip(Side::Right, "profile", label, cx.scene.profiler);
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
    let at = pos2(screen.right() - PROFILER.x - 4.0, screen.bottom() - footer_height(cx) - 4.0 - PROFILER.y);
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
            .button(Side::Right, "close profiler", Spans::new("×", font::mono(), t.ink_secondary))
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
                let b = bar.chip(Side::Left, "sweep", Spans::new("Run 100-Frame A/B Sweep", font::small(), ink), false);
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
            bar.gap(Side::Left, 6.0);
            let s = swept.unwrap_or(SweepResult { gpu, cpu });
            let b = bar.chip(Side::Left, "copy tsv", Spans::new("Copy TSV", font::small(), t.ink_primary), false);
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
    let row_h = size::TREE_ROW;
    let screen = ui.ctx().content_rect();
    let max_h = (screen.bottom() - at.round().y - 8.0).max(row_h + 4.0);
    let content_h = items.len() as f32 * row_h + 4.0;
    let box_h = content_h.min(max_h);
    let r = Rect::from_min_size(at.round(), vec2(width, box_h));
    let mut picked = None;
    Area::new(Id::unique(id)).order(Order::Foreground).fixed_pos(r.min).show(ui.ctx(), |ui| {
        ui.allocate_rect(r, Sense::click());
        paint::box_(ui.painter(), t, r);
        let mut draw_rows = |ui: &mut Ui, origin: Pos2| {
            for (i, (name, note)) in items.iter().enumerate() {
                let line = Rect::from_min_size(origin + vec2(0.0, row_h * i as f32), vec2(width - 2.0, row_h));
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
        };
        if content_h > box_h {
            let clip = Rect::from_min_max(r.min + vec2(1.0, 2.0), r.max - vec2(1.0, 2.0));
            let mut child = ui.new_child(egui::UiBuilder::new().max_rect(clip));
            ScrollArea::vertical().id_salt((id, "scroll")).auto_shrink(false).show(&mut child, |ui| {
                let (inner, _) = ui.allocate_exact_size(vec2(width - 2.0, items.len() as f32 * row_h), Sense::hover());
                draw_rows(ui, inner.min);
            });
        } else {
            draw_rows(ui, r.min + vec2(1.0, 2.0));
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
    Sidebar,
    Settings,
    Telemetry,
    Profiler,
    Pin,
    Ledger,
    Tables,
    Artifacts,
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

fn commands(ctx: &egui::Context, screen: Screen, checked: usize, narrow: bool) -> Vec<(Command, String, String)> {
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
    add(Command::Tables, "toggle: table inspector", "");
    add(Command::Artifacts, "toggle: artifacts & media", "");
    add(Command::Sql(None), "toggle: SQL drawer", "Shift S");
    add(Command::View(ViewName::Lineage), "view: Lineage", "v");
    add(Command::View(ViewName::Execution), "view: Exec", "v");
    add(Command::View(ViewName::AllAttempts), "view: All attempts", "v");
    add(Command::Anomalies(Kinds::Spikes), "anomalies: spikes", "");
    add(Command::Anomalies(Kinds::Nans), "anomalies: NaNs", "");
    add(Command::Ranks, "toggle: Top-5 ranks", "b");
    add(Command::Heatmap, "toggle: layer heatmap", "h");
    add(Command::Tree, "toggle: metric tree", "[");
    if !matches!(screen, Screen::Runs | Screen::Rollouts) {
        add(Command::ResetZoom, "reset zoom", "0");
    }
    for c in ComputePolicy::ALL {
        let name = ["auto, by the size of the work", "GPU (rust-gpu)", "CPU (Rust/WASM)"][c as usize];
        add(Command::Compute(c), &format!("compute: {name}"), "g");
    }
    add(Command::Theme, "toggle: dark / light", "Shift T");
    if !narrow {
        add(Command::Sidebar, "toggle: expand left sidebar", "");
    }
    let settings_key = cmd_key(ctx, ",");
    add(Command::Settings, "open: settings", &settings_key);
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
    items.extend(
        commands(ctx, cx.scene.screen, cx.scene.checked.len(), cx.m.narrow).into_iter().filter(|c| matches(&c.1)),
    );
    if let (Some(d), false) = (cx.session.detail(), words.is_empty()) {
        let groups = d.groups.iter().filter(|g| g.metrics.len() > 1 && matches(&g.key));
        items.extend(
            groups.take(6).map(|g| (Command::Group(g.key.clone()), g.key.clone(), format!("[{}]", g.metrics.len()))),
        );
        let metrics = d.metrics.iter().filter(|m| matches(&m.name));
        items.extend(metrics.take(8).map(|m| (Command::Metric(m.id.0), m.name.clone(), "metric".into())));
    }
    let screen = ctx.content_rect();
    let row_h = size::TREE_ROW;
    let head_h = size::TOP_BAR + 4.0;
    let fit = ((screen.bottom() - 64.0 - head_h - 4.0 - cx.m.pad_sm) / row_h).floor().max(1.0) as usize;
    items.truncate(SHOWN.min(fit));
    let last = items.len().saturating_sub(1);
    if cx.keys.down {
        cx.local.palette_row = (cx.local.palette_row + 1).min(last);
    }
    if cx.keys.up {
        cx.local.palette_row = cx.local.palette_row.saturating_sub(1);
    }
    cx.local.palette_row = cx.local.palette_row.min(last);
    let mut run = cx.keys.enter.then_some(cx.local.palette_row);

    let content_left = screen.left() + rail_width(cx);
    let r = Rect::from_min_size(
        pos2(((content_left + screen.right()) * 0.5 - 240.0).max(content_left + cx.m.pad_sm).round(), 64.0),
        vec2(480.0, head_h + row_h * items.len().max(1) as f32 + 4.0),
    );
    Area::new(Id::unique("palette")).order(Order::Foreground).fixed_pos(r.min).show(ctx, |ui| {
        ui.allocate_rect(r, Sense::click());
        paint::box_(ui.painter(), t, r);
        let field = Rect::from_min_size(r.min + vec2(5.0, 5.0), vec2(r.width() - 10.0, size::TREE_ROW));
        let id = Id::unique("palette input");
        let response = paint::input(ui, t, field, id, &mut cx.local.palette_text, "run, metric or command…", true);
        if response.changed() {
            cx.local.palette_row = 0;
        }
        for (i, (_, name, note)) in items.iter().enumerate() {
            let line = Rect::from_min_size(r.min + vec2(1.0, head_h + row_h * i as f32), vec2(r.width() - 2.0, row_h));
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
            place(ui.painter(), text, Align2::RIGHT_CENTER, Spans::new(note, font::tick(), t.ink_secondary));
            if response.clicked() {
                run = Some(i);
            }
        }
        if items.is_empty() {
            let line = Rect::from_min_size(r.min + vec2(11.0, head_h), vec2(300.0, row_h));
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
        } else {
            cx.scene.close_settings();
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
        Command::ResetZoom => {
            cx.scene.close_settings();
            cx.scene.reset_view();
        }
        Command::Compute(c) => cx.scene.choose_compute(c),
        Command::Theme => cx.scene.toggle_theme(),
        Command::Sidebar => {
            if cx.m.narrow {
                cx.toast("Sidebar stays compact on narrow windows");
            } else {
                cx.local.sidebar_expanded = !cx.local.sidebar_expanded;
            }
        }
        Command::Settings => cx.scene.toggle_settings(),
        Command::Telemetry => cx.scene.show_telemetry = !cx.scene.show_telemetry,
        Command::Profiler => {
            if cx.scene.settings {
                cx.scene.close_settings();
                cx.scene.profiler = true;
            } else {
                cx.scene.profiler = !cx.scene.profiler;
            }
        }
        Command::Pin => cx.session.toggle_pin(cx.scene),
        Command::Ledger => {
            let from_settings = cx.scene.settings;
            let on = cx.scene.screen == Screen::Run && cx.scene.ledger;
            cx.go(Screen::Run);
            cx.scene.ledger = if from_settings { true } else { !on };
            if cx.scene.ledger {
                cx.scene.logs = false;
                cx.scene.artifacts = false;
                cx.scene.tables = false;
            }
        }
        Command::Tables => {
            let from_settings = cx.scene.settings;
            let on = cx.scene.screen == Screen::Run && cx.scene.tables;
            cx.go(Screen::Run);
            cx.scene.tables = if from_settings { true } else { !on };
            if cx.scene.tables {
                cx.scene.ledger = false;
                cx.scene.logs = false;
                cx.scene.artifacts = false;
            }
        }
        Command::Artifacts => {
            let from_settings = cx.scene.settings;
            let on = cx.scene.screen == Screen::Run && cx.scene.artifacts;
            cx.go(Screen::Run);
            cx.scene.artifacts = if from_settings { true } else { !on };
            if cx.scene.artifacts {
                cx.scene.ledger = false;
                cx.scene.logs = false;
                cx.scene.tables = false;
            }
        }
        Command::Sql(None) => crate::sql::open_or_toggle(cx.scene, cx.local),
        Command::Sql(Some(i)) => {
            cx.scene.close_settings();
            cx.scene.sql.choose(i);
        }
        Command::OnlyChecked => {
            cx.go(Screen::Runs);
            cx.local.only_checked = !cx.local.only_checked;
        }
        Command::CopyLink => {
            let link = (cx.local.link)(&cx.scene.link());
            ctx.copy_text(link);
            cx.local.toast = Some(("link copied".into(), cx.time + 1.5));
        }
        Command::Perfetto => {
            cx.scene.close_settings();
            crate::traces::perfetto(cx);
        }
        Command::SaveTrace => {
            cx.scene.close_settings();
            crate::traces::save(cx);
        }
        Command::ExportRollouts => {
            cx.scene.close_settings();
            crate::rollouts::export(cx);
        }
        Command::CopyEpisode => {
            cx.scene.close_settings();
            crate::rollouts::copy_json(cx, ctx);
        }
        Command::Run(name) => {
            if matches!(cx.scene.screen, Screen::Routing | Screen::Traces | Screen::Rollouts) {
                cx.scene.select_run(&name);
                cx.scene.close_settings();
            } else {
                cx.scene.open_run(&name);
            }
        }
        Command::Metric(id) => {
            if let Some(d) = cx.session.detail().cloned() {
                cx.open_metric(&d, id);
            }
        }
        Command::Group(key) => {
            if let Some(d) = cx.session.detail().cloned() {
                cx.open_group(&d, &key);
            }
        }
    }
}

const DISPLAY_W: f32 = 288.0;
const DISPLAY_HEAD: f32 = size::TOOLBAR;
const DISPLAY_TOP_GAP: f32 = 6.0;
const DISPLAY_ROW: f32 = size::TABLE_HEADER;
const DISPLAY_PAD_BOTTOM: f32 = 8.0;

fn display_popover_rect(screen: Rect, rail_w: f32, m: Metrics, btn: Option<Rect>, screen_kind: Screen) -> Rect {
    let size_box = vec2(DISPLAY_W, display_popover_height(screen_kind));
    let content_left = screen.left() + rail_w;
    let min_x = content_left + m.pad_sm;
    let max_x = (screen.right() - size_box.x - m.pad_sm).max(min_x);
    let (x, y) = match btn {
        Some(b) => ((b.right() - size_box.x).clamp(min_x, max_x), b.bottom() + 4.0),
        None => (max_x, m.top_bar + 4.0),
    };
    Rect::from_min_size(pos2(x.round(), y.round()), size_box)
}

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

/// Contextual `Display ▾` popover (Linear pattern) matching `design/trk-ui.fig`.
pub fn display_popover(cx: &mut Cx<'_>, ctx: &egui::Context) {
    if !cx.scene.screen.has_display_options() {
        cx.scene.display_menu = false;
        return;
    }
    let t = cx.t;
    let screen = ctx.content_rect();
    let r = display_popover_rect(screen, rail_width(cx), cx.m, cx.local.display_btn, cx.scene.screen);
    let at = r.min;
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
                        if cx.scene.ledger {
                            cx.scene.logs = false;
                        }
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
        i.pointer.any_pressed() && i.pointer.interact_pos().is_some_and(|p| !r.contains(p) && p.y > cx.m.top_bar)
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
    let content_left = screen.left() + rail_width(cx);
    let center_x = ((content_left + screen.right()) * 0.5).round();
    let r = Rect::from_center_size(pos2(center_x, screen.bottom() - footer_height(cx) - 18.0), size);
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

    #[test]
    fn command_palette_closes_settings_and_never_toggles_open_drawers_off() {
        use crate::{app::Local, gpu::Gpu};
        use std::sync::Arc;
        use trk_viz_data::Client;
        use trk_viz_scene::{Link, Scene, Session};

        let ctx = egui::Context::default();
        let gpu = Gpu {
            backend: "Vulkan",
            adapter: "headless".into(),
            compute: true,
            timestamps: false,
            meter: Arc::default(),
        };
        let mut session = Session::new(Client::http("http://127.0.0.1:1", None, || ()));
        let mut local = Local::for_test();

        let run_cmd = |scene: &mut Scene, local: &mut Local, session: &mut Session, cmd: Command| {
            let mut cx = Cx {
                t: WireframeTheme::of(scene.theme),
                m: Metrics::for_viewport(1280.0),
                scene,
                session,
                gpu: &gpu,
                local,
                keys: Default::default(),
                frame: 1,
                repeat: None,
                now_ms: 0,
                time: 0.1,
            };
            execute(&mut cx, &ctx, cmd);
        };

        // View change from Settings over Routing closes Settings.
        let mut scene = Scene::open(Link::parse("screen=routing&run=hero"));
        scene.open_settings();
        scene.settings_search = "foo".into();
        run_cmd(&mut scene, &mut local, &mut session, Command::View(ViewName::Execution));
        assert!(!scene.settings && scene.settings_search.is_empty());
        assert_eq!(scene.view, ViewName::Execution);

        // Selecting a run from Settings over Routing closes Settings.
        scene.open_settings();
        run_cmd(&mut scene, &mut local, &mut session, Command::Run("other".into()));
        assert!(!scene.settings);
        assert_eq!(scene.run.as_deref(), Some("other"));

        // ResetZoom closes Settings.
        scene.open_settings();
        run_cmd(&mut scene, &mut local, &mut session, Command::ResetZoom);
        assert!(!scene.settings);

        // SQL and Profiler from Settings keep already-open drawers open instead of toggling them off.
        scene.sql.open = true;
        scene.profiler = true;
        scene.open_settings();
        run_cmd(&mut scene, &mut local, &mut session, Command::Sql(None));
        assert!(!scene.settings && scene.sql.open, "SQL stays open when invoked from Settings");

        scene.open_settings();
        run_cmd(&mut scene, &mut local, &mut session, Command::Profiler);
        assert!(!scene.settings && scene.profiler, "Profiler stays open when invoked from Settings");

        scene.go(Screen::Run);
        scene.ledger = true;
        scene.open_settings();
        run_cmd(&mut scene, &mut local, &mut session, Command::Ledger);
        assert!(!scene.settings && scene.ledger, "Ledger stays open when invoked from Settings");
    }

    #[test]
    fn sidebar_routes_screens_sql_expand_short_windows_keyboard_and_display_popover() {
        use crate::{app::Local, gpu::Gpu, theme};
        use std::sync::Arc;
        use trk_viz_data::Client;
        use trk_viz_scene::{Link, Scene, Session};

        let ctx = egui::Context::default();
        theme::install_fonts(&ctx);
        egui_extras::install_image_loaders(&ctx);
        let gpu = Gpu {
            backend: "Vulkan",
            adapter: "headless".into(),
            compute: true,
            timestamps: false,
            meter: Arc::default(),
        };
        let mut scene = Scene::open(Link::parse("screen=run&project=east&run=hero"));
        let mut session = Session::new(Client::http("http://127.0.0.1:1", None, || ()));
        let mut local = Local::for_test();

        let run_frame = |viewport: egui::Vec2,
                         scene: &mut Scene,
                         session: &mut Session,
                         local: &mut Local,
                         events: Vec<egui::Event>| {
            let input = egui::RawInput {
                screen_rect: Some(Rect::from_min_size(pos2(0.0, 0.0), viewport)),
                events,
                ..Default::default()
            };
            let mut out = ctx.run_ui(input, |ui| {
                let mut cx = Cx {
                    t: WireframeTheme::of(scene.theme),
                    m: Metrics::for_viewport(ui.ctx().content_rect().width()),
                    scene,
                    session,
                    gpu: &gpu,
                    local,
                    keys: Default::default(),
                    frame: 1,
                    repeat: None,
                    now_ms: 0,
                    time: 0.1,
                };
                sidebar(&mut cx, ui);
                top_bar(&mut cx, ui);
                egui::CentralPanel::default().show(ui, |_| {});
                if !cx.scene.settings && cx.scene.display_menu {
                    display_popover(&mut cx, ui.ctx());
                }
                if cx.scene.palette {
                    palette(&mut cx, ui.ctx());
                }
            });
            out.textures_delta.clear();
        };

        let click = |viewport: egui::Vec2, scene: &mut Scene, session: &mut Session, local: &mut Local, pos: Pos2| {
            run_frame(
                viewport,
                scene,
                session,
                local,
                vec![
                    egui::Event::PointerMoved(pos),
                    egui::Event::PointerButton {
                        pos,
                        button: egui::PointerButton::Primary,
                        pressed: true,
                        modifiers: egui::Modifiers::NONE,
                    },
                ],
            );
            run_frame(
                viewport,
                scene,
                session,
                local,
                vec![
                    egui::Event::PointerMoved(pos),
                    egui::Event::PointerButton {
                        pos,
                        button: egui::PointerButton::Primary,
                        pressed: false,
                        modifiers: egui::Modifiers::NONE,
                    },
                ],
            );
        };

        // 1. Standard 1280x800: Settings toggle, expand toggle, Underlying screen navigation, SQL invariant.
        let std_vp = vec2(1280.0, 800.0);
        let std_m = Metrics::for_viewport(std_vp.x);
        run_frame(std_vp, &mut scene, &mut session, &mut local, vec![]);
        let compact_lay = SidebarLayout::compute(
            std_m,
            Rect::from_min_size(pos2(0.0, 0.0), vec2(std_m.rail_compact, std_vp.y)),
            false,
        );
        assert!(!compact_lay.needs_scroll);
        assert_eq!(compact_lay.x_pad.fract(), 0.0, "compact x_pad must be integer");

        // Display popover anchors horizontally over the Display button and strictly right of the rail.
        let disp_btn = local.display_btn.expect("Display button rect recorded on Curves screen");
        let pop_r = display_popover_rect(
            Rect::from_min_size(pos2(0.0, 0.0), std_vp),
            std_m.rail_compact,
            std_m,
            Some(disp_btn),
            Screen::Run,
        );
        assert!(pop_r.left() >= std_m.rail_compact, "popover must stay right of rail");
        assert!(
            pop_r.right() >= disp_btn.left() && pop_r.left() <= disp_btn.right(),
            "popover {pop_r:?} must horizontally overlap Display button {disp_btn:?}"
        );

        // Open Display popover, then click search pill -> closes Display popover AND opens palette.
        scene.display_menu = true;
        run_frame(std_vp, &mut scene, &mut session, &mut local, vec![]);
        click(std_vp, &mut scene, &mut session, &mut local, pos2(std_vp.x - 24.0, std_m.top_bar * 0.5));
        assert!(scene.palette && !scene.display_menu, "search pill must open palette and close Display popover");
        scene.palette = false;

        // Click bottom-docked Settings icon -> opens full-page Settings (preserving underlying screen).
        run_frame(std_vp, &mut scene, &mut session, &mut local, vec![]);
        click(std_vp, &mut scene, &mut session, &mut local, compact_lay.settings_rect.center());
        assert!(scene.settings && scene.screen == Screen::Run);

        // Click expand toggle -> expands left sidebar.
        click(std_vp, &mut scene, &mut session, &mut local, compact_lay.toggle_rect.unwrap().center());
        assert!(local.sidebar_expanded);
        run_frame(std_vp, &mut scene, &mut session, &mut local, vec![]);
        let exp_lay = SidebarLayout::compute(
            std_m,
            Rect::from_min_size(pos2(0.0, 0.0), vec2(std_m.rail_expanded, std_vp.y)),
            true,
        );

        // Click underlying screen (Run, index 1) -> returns to Run and closes Settings.
        click(
            std_vp,
            &mut scene,
            &mut session,
            &mut local,
            exp_lay.screen_rect(std_m, exp_lay.nav_clip.top(), 1).center(),
        );
        assert!(!scene.settings && scene.screen == Screen::Run);

        // Open Settings, then click Compare (index 3) -> switches screen and closes Settings.
        scene.open_settings();
        run_frame(std_vp, &mut scene, &mut session, &mut local, vec![]);
        click(
            std_vp,
            &mut scene,
            &mut session,
            &mut local,
            exp_lay.screen_rect(std_m, exp_lay.nav_clip.top(), 3).center(),
        );
        assert!(!scene.settings && scene.screen == Screen::Compare);

        // Open SQL, open Settings, click SQL in rail -> closes Settings and keeps SQL open.
        scene.sql.open = true;
        scene.open_settings();
        run_frame(std_vp, &mut scene, &mut session, &mut local, vec![]);
        click(std_vp, &mut scene, &mut session, &mut local, exp_lay.sql_rect(std_m, exp_lay.nav_clip.top()).center());
        assert!(!scene.settings && scene.sql.open);

        // 2. Short 1280x360 viewport: nav scrolls while bottom Settings stays inside viewport and clickable.
        let short_vp = vec2(1280.0, 360.0);
        let short_lay = SidebarLayout::compute(
            std_m,
            Rect::from_min_size(pos2(0.0, 0.0), vec2(std_m.rail_expanded, short_vp.y)),
            true,
        );
        assert!(short_lay.needs_scroll, "short 360pt window should enable nav scrolling");
        assert!(short_lay.settings_rect.bottom() <= short_vp.y, "Settings must remain inside 360pt viewport");
        run_frame(short_vp, &mut scene, &mut session, &mut local, vec![]);
        click(short_vp, &mut scene, &mut session, &mut local, short_lay.settings_rect.center());
        assert!(scene.settings, "Settings must remain clickable on 1280x360 window");
        scene.close_settings();

        // 3. Narrow 960x800 and Wide 1920x800: narrow keeps rail compact even when sidebar_expanded is true.
        let narrow_vp = vec2(960.0, 800.0);
        let narrow_m = Metrics::for_viewport(narrow_vp.x);
        assert!(narrow_m.narrow && local.sidebar_expanded);
        let narrow_cmds = commands(&ctx, Screen::Runs, 0, true);
        assert!(!narrow_cmds.iter().any(|(c, _, _)| matches!(c, Command::Sidebar)));
        let narrow_lay = SidebarLayout::compute(
            narrow_m,
            Rect::from_min_size(pos2(0.0, 0.0), vec2(narrow_m.rail_compact, narrow_vp.y)),
            false,
        );
        assert!(narrow_lay.toggle_rect.is_none(), "narrow rail must hide expand toggle");
        run_frame(narrow_vp, &mut scene, &mut session, &mut local, vec![]);
        click(narrow_vp, &mut scene, &mut session, &mut local, narrow_lay.settings_rect.center());
        assert!(scene.settings, "narrow rail stays compact and Settings works at compact position");
        scene.close_settings();
        run_frame(narrow_vp, &mut scene, &mut session, &mut local, vec![]);
        click(
            narrow_vp,
            &mut scene,
            &mut session,
            &mut local,
            pos2(narrow_m.rail_compact + 16.0, narrow_lay.settings_rect.center().y),
        );
        assert!(!scene.settings, "960 rail must stay compact and not draw an expanded Settings button");

        // Palette fits inside a 960x600 viewport without extending below the bottom edge.
        let small_vp = vec2(960.0, 600.0);
        scene.palette = true;
        let mut pal_bottom = 0.0_f32;
        let input =
            egui::RawInput { screen_rect: Some(Rect::from_min_size(pos2(0.0, 0.0), small_vp)), ..Default::default() };
        let mut out = ctx.run_ui(input, |ui| {
            let mut cx = Cx {
                t: WireframeTheme::of(scene.theme),
                m: Metrics::for_viewport(small_vp.x),
                scene: &mut scene,
                session: &mut session,
                gpu: &gpu,
                local: &mut local,
                keys: Default::default(),
                frame: 1,
                repeat: None,
                now_ms: 0,
                time: 0.1,
            };
            palette(&mut cx, ui.ctx());
            if let Some(area) = ui.ctx().memory(|mem| mem.area_rect(Id::unique("palette"))) {
                pal_bottom = area.bottom();
            }
        });
        out.textures_delta.clear();
        assert!(pal_bottom > 0.0 && pal_bottom <= small_vp.y, "palette overflowed 960x600 (bottom={pal_bottom})");
        scene.palette = false;

        // Wide 1920x800 uses expanded width when sidebar_expanded is true.
        let wide_vp = vec2(1920.0, 800.0);
        let wide_m = Metrics::for_viewport(wide_vp.x);
        assert!(!wide_m.narrow && wide_m.rem == 13.0);
        let wide_lay = SidebarLayout::compute(
            wide_m,
            Rect::from_min_size(pos2(0.0, 0.0), vec2(wide_m.rail_expanded, wide_vp.y)),
            true,
        );
        run_frame(wide_vp, &mut scene, &mut session, &mut local, vec![]);
        click(wide_vp, &mut scene, &mut session, &mut local, wide_lay.settings_rect.center());
        assert!(scene.settings, "wide expanded rail must place Settings across expanded width");
        scene.close_settings();

        // 4. Keyboard focus + Enter activation on sidebar item.
        run_frame(std_vp, &mut scene, &mut session, &mut local, vec![]);
        let tab = egui::Event::Key {
            key: egui::Key::Tab,
            physical_key: None,
            pressed: true,
            repeat: false,
            modifiers: egui::Modifiers::NONE,
        };
        let enter = egui::Event::Key {
            key: egui::Key::Enter,
            physical_key: None,
            pressed: true,
            repeat: false,
            modifiers: egui::Modifiers::NONE,
        };
        run_frame(std_vp, &mut scene, &mut session, &mut local, vec![tab]);
        assert!(ctx.memory(|mem| mem.focused().is_some()), "Tab must move keyboard focus onto rail item");
        run_frame(std_vp, &mut scene, &mut session, &mut local, vec![enter]);
        assert_eq!(scene.screen, Screen::Runs, "Enter on focused first rail item must navigate to Runs");
    }
}
