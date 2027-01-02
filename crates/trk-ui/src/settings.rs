//! Full-page Option A Settings (`Scene.settings == true`), modeled after Zed's flat cardless
//! settings workspace while preserving `Scene.screen` underneath.

use crate::{
    app::Cx,
    paint::{self, Spans, place},
    theme::{WireframeTheme, font, radius},
};
use eframe::egui::{
    self, Align2, Color32, CursorIcon, Frame, Id, Panel, Rect, ScrollArea, Sense, Stroke, StrokeKind, Ui, pos2, vec2,
};
use trk_viz_scene::{
    ledger::{env_cli_command, env_mcp_call},
    link::{Colormap, ComputePolicy, Screen, Theme},
    scene::SettingsPane,
};

const RAIL_W: f32 = 224.0;
const CONTENT_MAX_W: f32 = 780.0;
const CONTENT_PAD_X: f32 = 24.0;
const CONTENT_PAD_Y: f32 = 20.0;
const ROW_H: f32 = 64.0;

#[derive(Clone, Copy, PartialEq, Eq)]
enum GeneralSection {
    Appearance,
    Compute,
    Developer,
    Workspace,
}

impl GeneralSection {
    const ALL: [Self; 4] = [Self::Appearance, Self::Compute, Self::Developer, Self::Workspace];

    const fn label(self) -> &'static str {
        match self {
            Self::Appearance => "Appearance",
            Self::Compute => "Compute & Performance",
            Self::Developer => "Developer & Diagnostics",
            Self::Workspace => "Workspace & Snapshot",
        }
    }

    const fn heading(self) -> &'static str {
        match self {
            Self::Appearance => "APPEARANCE",
            Self::Compute => "COMPUTE & PERFORMANCE",
            Self::Developer => "DEVELOPER & DIAGNOSTICS",
            Self::Workspace => "WORKSPACE & SNAPSHOT",
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ScrollTarget {
    Top,
    Section(GeneralSection),
}

struct ShortcutRow {
    group: &'static str,
    keys: &'static [&'static str],
    desc: &'static str,
}

const SHORTCUTS: &[ShortcutRow] = &[
    ShortcutRow { group: "GLOBAL", keys: &["Mod", "K"], desc: "Open command palette (runs, metrics, commands)" },
    ShortcutRow { group: "GLOBAL", keys: &["Mod", ","], desc: "Toggle Settings page" },
    ShortcutRow { group: "GLOBAL", keys: &["1", "–", "7"], desc: "Switch directly between screens" },
    ShortcutRow { group: "GLOBAL", keys: &["Shift", "S"], desc: "Toggle read-only SQL drawer" },
    ShortcutRow { group: "GLOBAL", keys: &["Shift", "T"], desc: "Toggle Dark / Light theme" },
    ShortcutRow { group: "GLOBAL", keys: &["Shift", "P"], desc: "Toggle GPU / CPU Performance Profiler" },
    ShortcutRow { group: "GLOBAL", keys: &["g"], desc: "Cycle Compute Backend (Auto / GPU / CPU)" },
    ShortcutRow { group: "GLOBAL", keys: &["?"], desc: "Toggle Keyboard Hints Strip" },
    ShortcutRow { group: "GLOBAL", keys: &["Esc"], desc: "Clear search, close Settings or topmost overlay" },
    ShortcutRow { group: "RUNS & FLEET", keys: &["/"], desc: "Focus run filter bar" },
    ShortcutRow { group: "RUNS & FLEET", keys: &["j", "k"], desc: "Move row selection down / up" },
    ShortcutRow { group: "RUNS & FLEET", keys: &["Space"], desc: "Check or uncheck highlighted run for Compare" },
    ShortcutRow { group: "RUNS & FLEET", keys: &["Enter"], desc: "Open highlighted run curves" },
    ShortcutRow { group: "CURVES & ROUTING", keys: &["i"], desc: "Toggle Run Integrity Ledger" },
    ShortcutRow { group: "CURVES & ROUTING", keys: &["v"], desc: "Cycle attempt view (Lineage / Exec / All)" },
    ShortcutRow { group: "CURVES & ROUTING", keys: &["b"], desc: "Toggle Bands / Top-5 Ranks series style" },
    ShortcutRow { group: "CURVES & ROUTING", keys: &["h"], desc: "Toggle Layer Heatmap dock" },
    ShortcutRow { group: "CURVES & ROUTING", keys: &["["], desc: "Toggle Metric Tree sidebar" },
    ShortcutRow { group: "CURVES & ROUTING", keys: &["0"], desc: "Reset X/Y plot zoom" },
    ShortcutRow { group: "COMPARE & EVALS", keys: &["a"], desc: "Cycle X-axis alignment (Step / Fork / Tokens)" },
    ShortcutRow { group: "COMPARE & EVALS", keys: &["d"], desc: "Toggle B − A residual strip on Compare" },
    ShortcutRow { group: "COMPARE & EVALS", keys: &["c"], desc: "Toggle Config Diff panel on Compare" },
    ShortcutRow { group: "COMPARE & EVALS", keys: &["m"], desc: "Cycle Eval cell value mode (Δ Base / z-σ / Raw)" },
    ShortcutRow { group: "COMPARE & EVALS", keys: &["s"], desc: "Cycle Eval sort order (Worst / Best / Grouped)" },
    ShortcutRow { group: "TRACES & ROLLOUTS", keys: &["p"], desc: "Open target trace rank in Perfetto" },
    ShortcutRow { group: "TRACES & ROLLOUTS", keys: &["f"], desc: "Toggle Diff Heat / Category flamegraph coloring" },
    ShortcutRow {
        group: "TRACES & ROLLOUTS",
        keys: &["0", "–", "3"],
        desc: "Filter Rollouts by All / Pass / Fail / Trunc",
    },
    ShortcutRow { group: "TRACES & ROLLOUTS", keys: &["d"], desc: "Diff failed episode against nearest earlier pass" },
    ShortcutRow { group: "TRACES & ROLLOUTS", keys: &["[", "]"], desc: "Previous / next logged rollout step" },
    ShortcutRow { group: "TRACES & ROLLOUTS", keys: &["x"], desc: "Mark episode for Parquet export or SQL" },
    ShortcutRow { group: "TRACES & ROLLOUTS", keys: &["e"], desc: "Export visible or marked rollouts as Parquet" },
];

pub fn show(cx: &mut Cx<'_>, ui: &mut Ui) {
    let t = cx.t;
    let mut jump: Option<ScrollTarget> = None;

    Panel::left("trk_settings_rail")
        .exact_size(RAIL_W)
        .frame(Frame::new().fill(t.bg_panel))
        .show_separator_line(false)
        .show(ui, |ui| {
            let r = ui.max_rect();
            paint::vline(ui.painter(), r.right() - 1.0, r.top()..=r.bottom(), t.hairline);
            jump = left_rail(cx, ui, r);
        });

    egui::CentralPanel::default().frame(Frame::new().fill(t.bg_canvas)).show(ui, |ui| {
        let mut area = ScrollArea::vertical().id_salt("trk_settings_body").auto_shrink(false).animated(false);
        if jump == Some(ScrollTarget::Top) {
            area = area.vertical_scroll_offset(0.0);
        }
        let scroll_section = match jump {
            Some(ScrollTarget::Section(sec)) => Some(sec),
            _ => None,
        };
        area.show(ui, |ui| {
            let avail = ui.available_width();
            let col_w = (avail - 2.0 * CONTENT_PAD_X).clamp(320.0, CONTENT_MAX_W);
            let left_margin = ((avail - col_w) * 0.5).max(CONTENT_PAD_X);
            ui.add_space(CONTENT_PAD_Y);
            ui.horizontal(|ui| {
                ui.add_space(left_margin);
                ui.vertical(|ui| {
                    ui.set_width(col_w);
                    let query = cx.scene.settings_search.trim().to_owned();
                    if !query.is_empty() {
                        search_pane(cx, ui, col_w, &query);
                    } else {
                        match cx.scene.settings_pane {
                            SettingsPane::General => general_pane(cx, ui, col_w, scroll_section),
                            SettingsPane::Shortcuts => shortcuts_pane(t, ui, col_w),
                            SettingsPane::Environment => environment_pane(cx, ui, col_w),
                        }
                    }
                    ui.add_space(28.0);
                });
            });
        });
    });
}

fn left_rail(cx: &mut Cx<'_>, ui: &mut Ui, r: Rect) -> Option<ScrollTarget> {
    let t = cx.t;
    let mut jump = None;
    let pad = 12.0;
    let inner_w = r.width() - 2.0 * pad - 1.0;
    let mut y = r.top() + 12.0;

    // Back to origin screen button
    let back_rect = Rect::from_min_size(pos2(r.left() + pad, y), vec2(inner_w, 28.0));
    let back_resp = ui
        .interact(back_rect, ui.scope_id().with("settings_back"), Sense::click())
        .on_hover_cursor(CursorIcon::PointingHand);
    ui.painter().rect_filled(back_rect, radius::CONTROL, if back_resp.hovered() { t.bg_hover } else { t.bg_canvas });
    ui.painter().rect_stroke(back_rect, radius::CONTROL, Stroke::new(1.0, t.hairline_strong), StrokeKind::Inside);
    let back_label = format!("← Back to {}", cx.scene.screen.name());
    place(
        ui.painter(),
        Rect::from_min_max(
            pos2(back_rect.left() + 8.0, back_rect.top()),
            pos2(back_rect.right() - 36.0, back_rect.bottom()),
        ),
        Align2::LEFT_CENTER,
        Spans::new(back_label, font::ui(), t.ink_primary),
    );
    paint::keycap(ui.painter(), pos2(back_rect.right() - 32.0, back_rect.center().y), "Esc", t);
    if back_resp.clicked() {
        cx.scene.close_settings();
    }
    y += 38.0;

    // Live search field
    let search_rect = Rect::from_min_size(pos2(r.left() + pad, y), vec2(inner_w, 28.0));
    let focus = std::mem::take(&mut cx.local.focus_filter);
    paint::input(
        ui,
        t,
        search_rect,
        Id::unique("settings_search"),
        &mut cx.scene.settings_search,
        "Search settings…",
        focus,
    );
    if cx.scene.settings_search.is_empty() {
        paint::keycap(ui.painter(), pos2(search_rect.right() - 24.0, search_rect.center().y), "/", t);
    }
    y += 42.0;

    let searching = !cx.scene.settings_search.trim().is_empty();

    // PREFERENCES header
    let sec = Rect::from_min_size(pos2(r.left() + pad + 4.0, y), vec2(inner_w - 4.0, 18.0));
    place(ui.painter(), sec, Align2::LEFT_CENTER, Spans::new("PREFERENCES", font::tick(), t.ink_secondary));
    y += 22.0;

    // General nav item
    let gen_active = !searching && cx.scene.settings_pane == SettingsPane::General;
    if rail_nav_item(
        ui,
        t,
        Rect::from_min_size(pos2(r.left() + pad, y), vec2(inner_w, 26.0)),
        "nav_general",
        "General",
        gen_active,
        false,
    ) {
        cx.scene.settings_pane = SettingsPane::General;
        cx.scene.settings_search.clear();
        jump = Some(ScrollTarget::Top);
    }
    y += 28.0;

    // Sub-anchors under General
    for section in GeneralSection::ALL {
        let row_r = Rect::from_min_size(pos2(r.left() + pad, y), vec2(inner_w, 22.0));
        if rail_nav_item(ui, t, row_r, ("nav_sub", section.label()), section.label(), false, true) {
            cx.scene.settings_pane = SettingsPane::General;
            cx.scene.settings_search.clear();
            jump = Some(match section {
                GeneralSection::Appearance => ScrollTarget::Top,
                other => ScrollTarget::Section(other),
            });
        }
        y += 24.0;
    }

    y += 14.0;
    // REFERENCE header
    let sec2 = Rect::from_min_size(pos2(r.left() + pad + 4.0, y), vec2(inner_w - 4.0, 18.0));
    place(ui.painter(), sec2, Align2::LEFT_CENTER, Spans::new("REFERENCE", font::tick(), t.ink_secondary));
    y += 22.0;

    let sc_active = !searching && cx.scene.settings_pane == SettingsPane::Shortcuts;
    if rail_nav_item(
        ui,
        t,
        Rect::from_min_size(pos2(r.left() + pad, y), vec2(inner_w, 26.0)),
        "nav_shortcuts",
        "Keyboard Shortcuts",
        sc_active,
        false,
    ) {
        cx.scene.settings_pane = SettingsPane::Shortcuts;
        cx.scene.settings_search.clear();
        jump = Some(ScrollTarget::Top);
    }
    y += 28.0;

    let env_active = !searching && cx.scene.settings_pane == SettingsPane::Environment;
    if rail_nav_item(
        ui,
        t,
        Rect::from_min_size(pos2(r.left() + pad, y), vec2(inner_w, 26.0)),
        "nav_env",
        "Environment",
        env_active,
        false,
    ) {
        cx.scene.settings_pane = SettingsPane::Environment;
        cx.scene.settings_search.clear();
        jump = Some(ScrollTarget::Top);
    }

    // Quiet runtime footer anchored at rail bottom
    let foot_h = 46.0;
    if r.bottom() - y > foot_h + 16.0 {
        let foot = Rect::from_min_max(pos2(r.left(), r.bottom() - foot_h), pos2(r.right() - 1.0, r.bottom()));
        paint::hline(ui.painter(), foot.left()..=foot.right(), foot.top(), t.hairline);
        let l1 = Rect::from_min_size(pos2(foot.left() + pad, foot.top() + 8.0), vec2(inner_w, 14.0));
        let l2 = Rect::from_min_size(pos2(foot.left() + pad, foot.top() + 24.0), vec2(inner_w, 14.0));
        place(
            ui.painter(),
            l1,
            Align2::LEFT_CENTER,
            Spans::new(format!("trk v{} · trk-ui", env!("CARGO_PKG_VERSION")), font::tick(), t.ink_primary),
        );
        let mode = storage_label(cx);
        let sub = format!("{mode} · {}", cx.gpu.backend);
        place(ui.painter(), l2, Align2::LEFT_CENTER, Spans::new(sub, font::tick(), t.ink_secondary));
    }

    jump
}

fn rail_nav_item(
    ui: &mut Ui,
    t: &WireframeTheme,
    rect: Rect,
    id: impl std::hash::Hash + std::fmt::Debug,
    label: &str,
    active: bool,
    sub: bool,
) -> bool {
    let resp = ui.interact(rect, ui.scope_id().with(id), Sense::click()).on_hover_cursor(CursorIcon::PointingHand);
    if active {
        ui.painter().rect_filled(rect, radius::CONTROL, t.accent_tint);
        let bar = Rect::from_min_size(pos2(rect.left(), rect.top() + 3.0), vec2(2.0, rect.height() - 6.0));
        ui.painter().rect_filled(bar, 0.0, t.accent_active);
    } else if resp.hovered() {
        ui.painter().rect_filled(rect, radius::CONTROL, t.bg_hover);
    }
    let indent = if sub { 20.0 } else { 10.0 };
    let ink = if active || resp.hovered() { t.ink_primary } else { t.ink_secondary };
    let text_rect = Rect::from_min_max(pos2(rect.left() + indent, rect.top()), pos2(rect.right() - 8.0, rect.bottom()));
    place(
        ui.painter(),
        text_rect,
        Align2::LEFT_CENTER,
        Spans::new(label, if sub { font::small() } else { font::ui() }, ink),
    );
    resp.clicked()
}

fn page_header(
    ui: &mut Ui,
    t: &WireframeTheme,
    col_w: f32,
    title: &str,
    subtitle: &str,
    action: Option<(&str, bool)>,
) -> bool {
    let (rect, _) = ui.allocate_exact_size(vec2(col_w, 46.0), Sense::hover());
    let mut clicked = false;
    let right_pad = if action.is_some() { 130.0 } else { 0.0 };
    place(
        ui.painter(),
        Rect::from_min_size(rect.min, vec2(col_w - right_pad, 22.0)),
        Align2::LEFT_CENTER,
        Spans::new(title, font::brand(), t.ink_primary),
    );
    place(
        ui.painter(),
        Rect::from_min_size(pos2(rect.left(), rect.top() + 22.0), vec2(col_w - right_pad, 18.0)),
        Align2::LEFT_CENTER,
        Spans::new(subtitle, font::small(), t.ink_secondary),
    );
    if let Some((label, enabled)) = action
        && enabled
    {
        let galley = Spans::new(label, font::small(), t.ink_primary).galley(ui.painter());
        let w = galley.size().x.ceil() + 16.0;
        let btn = Rect::from_min_size(pos2(rect.right() - w, rect.top() + 8.0), vec2(w, 26.0));
        let resp = ui
            .interact(btn, ui.scope_id().with(("page_hdr_btn", label)), Sense::click())
            .on_hover_cursor(CursorIcon::PointingHand);
        ui.painter().rect_filled(btn, radius::CONTROL, if resp.hovered() { t.bg_hover } else { t.bg_panel });
        ui.painter().rect_stroke(btn, radius::CONTROL, Stroke::new(1.0, t.hairline_strong), StrokeKind::Inside);
        ui.painter().galley(
            paint::snap(ui.painter(), btn.center() - galley.size() * 0.5),
            galley,
            Color32::PLACEHOLDER,
        );
        clicked = resp.clicked();
    }
    paint::hline(ui.painter(), rect.left()..=rect.right(), rect.bottom() - 1.0, t.hairline);
    ui.add_space(14.0);
    clicked
}

fn section_heading(ui: &mut Ui, t: &WireframeTheme, col_w: f32, label: &str) -> Rect {
    let (rect, _) = ui.allocate_exact_size(vec2(col_w, 22.0), Sense::hover());
    place(ui.painter(), rect, Align2::LEFT_CENTER, Spans::new(label, font::tick(), t.ink_secondary));
    paint::hline(ui.painter(), rect.left()..=rect.right(), rect.bottom() - 1.0, t.hairline);
    rect
}

struct RowSpec<'a> {
    id: &'a str,
    title: &'a str,
    description: &'a str,
    modified: bool,
    divider: bool,
}

fn setting_row(
    ui: &mut Ui,
    t: &WireframeTheme,
    col_w: f32,
    spec: RowSpec<'_>,
    control: impl FnOnce(&mut Ui, Rect),
) -> bool {
    let ctrl_w = 264.0_f32.min(col_w * 0.44);
    let text_w = (col_w - ctrl_w - 16.0).max(160.0);

    // Wrap descriptions cleanly up to 2 lines so shortcut hints are never truncated at 960x600 or 1440x900.
    let mut desc_job = Spans::new(spec.description, font::small(), t.ink_secondary).job();
    desc_job.wrap = egui::text::TextWrapping {
        max_width: text_w,
        max_rows: 2,
        break_anywhere: false,
        overflow_character: Some('…'),
    };
    let desc_galley = ui.painter().layout_job(desc_job);
    let row_h = (32.0 + desc_galley.size().y + 12.0).max(ROW_H);

    let (rect, _) = ui.allocate_exact_size(vec2(col_w, row_h), Sense::hover());
    let mut reset_clicked = false;

    let title_rect = Rect::from_min_size(pos2(rect.left(), rect.top() + 10.0), vec2(text_w, 18.0));
    let drawn = place(ui.painter(), title_rect, Align2::LEFT_CENTER, Spans::new(spec.title, font::ui(), t.ink_primary));

    if spec.modified {
        let label_galley = Spans::new("— Modified", font::tick(), t.ink_secondary).galley(ui.painter());
        let icon_w = 12.0;
        let badge_w = 4.0 + icon_w + 4.0 + label_galley.size().x + 4.0;
        let badge_r = Rect::from_min_size(pos2(drawn.right() + 10.0, title_rect.top()), vec2(badge_w, 18.0));
        if badge_r.right() <= title_rect.right() {
            let resp = ui
                .interact(badge_r, ui.scope_id().with(("reset", spec.id)), Sense::click())
                .on_hover_cursor(CursorIcon::PointingHand)
                .on_hover_text("Reset to default");
            if resp.hovered() {
                ui.painter().rect_filled(badge_r, radius::CONTROL, t.bg_hover);
            }
            paint::reset_arrow(
                ui.painter(),
                pos2(badge_r.left() + 4.0 + icon_w * 0.5, badge_r.center().y),
                4.2,
                t.accent_active,
            );
            ui.painter().galley(
                paint::snap(
                    ui.painter(),
                    pos2(badge_r.left() + 4.0 + icon_w + 4.0, badge_r.center().y - label_galley.size().y * 0.5),
                ),
                label_galley,
                Color32::PLACEHOLDER,
            );
            reset_clicked = resp.clicked();
        }
    }

    ui.painter().galley(
        paint::snap(ui.painter(), pos2(rect.left(), rect.top() + 30.0)),
        desc_galley,
        Color32::PLACEHOLDER,
    );

    let ctrl_rect = Rect::from_min_size(pos2(rect.right() - ctrl_w, rect.center().y - 17.0), vec2(ctrl_w, 34.0));
    control(ui, ctrl_rect);

    if spec.divider {
        paint::hline(ui.painter(), rect.left()..=rect.right(), rect.bottom() - 1.0, t.hairline);
    }
    reset_clicked
}

fn segmented_control<T: Copy + PartialEq>(
    ui: &mut Ui,
    t: &WireframeTheme,
    rect: Rect,
    id: &str,
    items: &[(T, &str, Option<Colormap>)],
    current: T,
) -> Option<T> {
    let widths: Vec<f32> = items
        .iter()
        .map(|(_, label, map)| {
            let tw = Spans::new(*label, font::small(), t.ink_primary).galley(ui.painter()).size().x.ceil();
            tw + 18.0 + if map.is_some() { 22.0 } else { 0.0 }
        })
        .collect();
    let total_w: f32 = widths.iter().sum();
    let h = 28.0;
    let frame = Rect::from_min_size(
        pos2((rect.right() - total_w).max(rect.left()), rect.center().y - h * 0.5),
        vec2(total_w, h),
    );
    ui.painter().rect_filled(frame, radius::CONTROL, t.bg_panel);
    let mut x = frame.left();
    let mut picked = None;
    for (i, ((val, label, map), w)) in items.iter().zip(widths).enumerate() {
        let cell = Rect::from_min_size(pos2(x, frame.top()), vec2(w, h));
        let resp =
            ui.interact(cell, ui.scope_id().with((id, i)), Sense::click()).on_hover_cursor(CursorIcon::PointingHand);
        let active = *val == current;
        if active {
            ui.painter().rect_filled(cell, radius::COMPACT, t.accent_tint);
            let bar = Rect::from_min_max(
                pos2(cell.left() + 1.0, cell.bottom() - 2.0),
                pos2(cell.right() - 1.0, cell.bottom()),
            );
            ui.painter().rect_filled(bar, 0.0, t.accent_active);
        } else if resp.hovered() {
            ui.painter().rect_filled(cell, radius::COMPACT, t.bg_hover);
        }
        if i > 0 {
            paint::vline(ui.painter(), x, frame.top()..=frame.bottom(), t.hairline);
        }
        let ink = if active { t.ink_primary } else { t.ink_secondary };
        let galley = Spans::new(*label, font::small(), ink).galley(ui.painter());
        if let Some(cm) = *map {
            let sw_w = 18.0;
            let gap = 5.0;
            let group_w = sw_w + gap + galley.size().x;
            let gx = cell.center().x - group_w * 0.5;
            let sw = Rect::from_min_size(pos2(gx, cell.center().y - 4.0), vec2(sw_w, 8.0));
            paint::colormap_swatch(ui.painter(), sw, cm, t.hairline_strong);
            ui.painter().galley(
                paint::snap(ui.painter(), pos2(gx + sw_w + gap, cell.center().y - galley.size().y * 0.5)),
                galley,
                Color32::PLACEHOLDER,
            );
        } else {
            ui.painter().galley(
                paint::snap(ui.painter(), cell.center() - galley.size() * 0.5),
                galley,
                Color32::PLACEHOLDER,
            );
        }
        if resp.clicked() {
            picked = Some(*val);
        }
        x += w;
    }
    ui.painter().rect_stroke(frame, radius::CONTROL, Stroke::new(1.0, t.hairline_strong), StrokeKind::Inside);
    picked
}

fn action_button(ui: &mut Ui, t: &WireframeTheme, rect: Rect, id: &str, label: &str, accent: Option<Color32>) -> bool {
    let ink = accent.unwrap_or(t.ink_primary);
    let galley = Spans::new(label, font::small(), ink).galley(ui.painter());
    let w = galley.size().x.ceil() + 18.0;
    let h = 28.0;
    let btn = Rect::from_min_size(pos2(rect.right() - w, rect.center().y - h * 0.5), vec2(w, h));
    let resp = ui.interact(btn, ui.scope_id().with(id), Sense::click()).on_hover_cursor(CursorIcon::PointingHand);
    let border = accent.unwrap_or(t.hairline_strong);
    ui.painter().rect_filled(btn, radius::CONTROL, if resp.hovered() { t.bg_hover } else { t.bg_panel });
    ui.painter().rect_stroke(btn, radius::CONTROL, Stroke::new(1.0, border), StrokeKind::Inside);
    ui.painter().galley(paint::snap(ui.painter(), btn.center() - galley.size() * 0.5), galley, Color32::PLACEHOLDER);
    resp.clicked()
}

fn general_pane(cx: &mut Cx<'_>, ui: &mut Ui, col_w: f32, scroll_to: Option<GeneralSection>) {
    let t = cx.t;
    let modified = cx.scene.has_modified_settings();
    if page_header(
        ui,
        t,
        col_w,
        "General",
        "Appearance, compute routing, developer diagnostics, and snapshot defaults.",
        Some(("Reset Modified", modified)),
    ) && cx.scene.reset_settings_defaults()
    {
        cx.session.refresh_run();
    }

    let h_app = section_heading(ui, t, col_w, GeneralSection::Appearance.heading());
    if scroll_to == Some(GeneralSection::Appearance) {
        ui.scroll_to_rect(h_app, Some(egui::Align::TOP));
    }
    row_theme(cx, ui, col_w, true);
    row_colormap(cx, ui, col_w, false);

    ui.add_space(18.0);
    let h_cmp = section_heading(ui, t, col_w, GeneralSection::Compute.heading());
    if scroll_to == Some(GeneralSection::Compute) {
        ui.scroll_to_rect(h_cmp, Some(egui::Align::TOP));
    }
    row_compute(cx, ui, col_w, true);
    row_profiler(cx, ui, col_w, false);

    ui.add_space(18.0);
    let h_dev = section_heading(ui, t, col_w, GeneralSection::Developer.heading());
    if scroll_to == Some(GeneralSection::Developer) {
        ui.scroll_to_rect(h_dev, Some(egui::Align::TOP));
    }
    row_telemetry(cx, ui, col_w, true);
    row_hints(cx, ui, col_w, false);

    ui.add_space(18.0);
    let h_ws = section_heading(ui, t, col_w, GeneralSection::Workspace.heading());
    row_snapshot(cx, ui, col_w, false);
    if scroll_to == Some(GeneralSection::Workspace) {
        let bottom = ui.min_rect().bottom().max(h_ws.bottom());
        ui.scroll_to_rect(Rect::from_min_max(h_ws.min, pos2(h_ws.right(), bottom)), Some(egui::Align::TOP));
    }
}

fn row_theme(cx: &mut Cx<'_>, ui: &mut Ui, col_w: f32, divider: bool) {
    let t = cx.t;
    let now = cx.scene.theme;
    let mut picked = None;
    let reset = setting_row(
        ui,
        t,
        col_w,
        RowSpec {
            id: "theme",
            title: "Theme",
            description: "Flat neutral wireframe palette across all screens. Shortcut:\u{00A0}Shift+T",
            modified: now != Theme::Dark,
            divider,
        },
        |ui, rect| {
            picked = segmented_control(
                ui,
                t,
                rect,
                "seg_theme",
                &[(Theme::Dark, "Dark", None), (Theme::Light, "Light", None)],
                now,
            );
        },
    );
    if reset {
        cx.scene.theme = Theme::Dark;
    } else if let Some(th) = picked {
        cx.scene.theme = th;
    }
}

fn row_colormap(cx: &mut Cx<'_>, ui: &mut Ui, col_w: f32, divider: bool) {
    let t = cx.t;
    let now = cx.scene.colormap;
    let mut picked = None;
    let reset = setting_row(
        ui,
        t,
        col_w,
        RowSpec {
            id: "colormap",
            title: "Heatmap Palette",
            description: "Color scale for layer heatmaps and MoE expert routing (LogRatio centers on 1.0×).",
            modified: now != Colormap::Inferno,
            divider,
        },
        |ui, rect| {
            let items = Colormap::ALL.map(|c| (c, c.name(), Some(c)));
            picked = segmented_control(ui, t, rect, "seg_cmap", &items, now);
        },
    );
    if reset {
        cx.scene.colormap = Colormap::Inferno;
    } else if let Some(cm) = picked {
        cx.scene.colormap = cm;
    }
}

fn row_compute(cx: &mut Cx<'_>, ui: &mut Ui, col_w: f32, divider: bool) {
    let t = cx.t;
    let now = cx.scene.chosen_compute();
    let gpu_ok = cx.gpu.compute;
    let backend = cx.gpu.backend;
    let mut picked = None;
    let reset = setting_row(
        ui,
        t,
        col_w,
        RowSpec {
            id: "compute",
            title: "Compute Backend",
            description: "Route downsampling and heatmap quantization to GPU rust-gpu or CPU Rust/WASM. Shortcut:\u{00A0}g",
            modified: gpu_ok && now != ComputePolicy::Auto,
            divider,
        },
        |ui, rect| {
            if gpu_ok {
                let items = [
                    (ComputePolicy::Auto, "Auto", None),
                    (ComputePolicy::Gpu, "GPU", None),
                    (ComputePolicy::Cpu, "CPU", None),
                ];
                picked = segmented_control(ui, t, rect, "seg_compute", &items, now);
            } else {
                place(
                    ui.painter(),
                    rect,
                    Align2::RIGHT_CENTER,
                    Spans::new(format!("CPU ({backend}) · no compute shaders"), font::mono(), t.ink_secondary),
                );
            }
        },
    );
    if reset {
        cx.scene.choose_compute(ComputePolicy::Auto);
    } else if let Some(c) = picked {
        cx.scene.choose_compute(c);
    }
}

fn row_profiler(cx: &mut Cx<'_>, ui: &mut Ui, col_w: f32, divider: bool) {
    let t = cx.t;
    let mut open = false;
    let label = if cx.scene.profiler { "Profiler Open · View" } else { "Open Profiler" };
    setting_row(
        ui,
        t,
        col_w,
        RowSpec {
            id: "profiler",
            title: "Performance Profiler",
            description: "Inspect upload/compute/draw latency and run a 100-frame GPU vs CPU A/B sweep. Shortcut:\u{00A0}Shift+P",
            modified: false,
            divider,
        },
        |ui, rect| {
            open = action_button(ui, t, rect, "btn_open_profiler", label, Some(t.accent_active));
        },
    );
    if open {
        cx.scene.profiler = true;
        cx.scene.close_settings();
    }
}

fn row_telemetry(cx: &mut Cx<'_>, ui: &mut Ui, col_w: f32, divider: bool) {
    let t = cx.t;
    let on = cx.scene.show_telemetry;
    let mut toggled = false;
    let reset = setting_row(
        ui,
        t,
        col_w,
        RowSpec {
            id: "telemetry",
            title: "Render Telemetry Footer",
            description: "Show live upload, compute, draw µs, FPS, and server latency along the bottom bar.",
            modified: on,
            divider,
        },
        |ui, rect| {
            let sw = Rect::from_min_size(pos2(rect.right() - 40.0, rect.center().y - 12.0), vec2(40.0, 24.0));
            toggled = paint::toggle_switch(ui, t, sw, ui.scope_id().with("sw_telemetry"), on).clicked();
        },
    );
    if reset {
        cx.scene.show_telemetry = false;
    } else if toggled {
        cx.scene.show_telemetry = !on;
    }
}

fn row_hints(cx: &mut Cx<'_>, ui: &mut Ui, col_w: f32, divider: bool) {
    let t = cx.t;
    let on = cx.scene.help;
    let mut toggled = false;
    let reset = setting_row(
        ui,
        t,
        col_w,
        RowSpec {
            id: "hints",
            title: "Keyboard Hints Strip",
            description: "Display context-sensitive keyboard shortcuts at the bottom of the workspace. Shortcut:\u{00A0}?",
            modified: on,
            divider,
        },
        |ui, rect| {
            let sw = Rect::from_min_size(pos2(rect.right() - 40.0, rect.center().y - 12.0), vec2(40.0, 24.0));
            toggled = paint::toggle_switch(ui, t, sw, ui.scope_id().with("sw_hints"), on).clicked();
        },
    );
    if reset {
        cx.scene.help = false;
    } else if toggled {
        cx.scene.help = !on;
    }
}

fn row_snapshot(cx: &mut Cx<'_>, ui: &mut Ui, col_w: f32, divider: bool) {
    let t = cx.t;
    let compare = cx.scene.screen == Screen::Compare;
    let evals = cx.scene.screen == Screen::Evals;
    let is_pinned = cx.scene.is_pinned();
    let pinned = cx.scene.snap;
    let live_snap = cx.session.snapshot(cx.scene);
    let mut toggle = false;
    let reset = setting_row(
        ui,
        t,
        col_w,
        RowSpec {
            id: "snapshot",
            title: "Snapshot Pinning",
            description: "Freeze reads at a single snapshot ID so curves, tables, and SQL stay reproducible.",
            modified: !compare && is_pinned,
            divider,
        },
        |ui, rect| {
            if compare {
                place(
                    ui.painter(),
                    rect,
                    Align2::RIGHT_CENTER,
                    Spans::new("Per-column snapshots", font::mono(), t.ink_secondary),
                );
            } else if evals {
                let (status, status_color, btn_id, btn_label, accent) = if is_pinned {
                    ("Pinned · per-column", t.spike_amber, "btn_snap_resume", "Resume live", Some(t.spike_amber))
                } else {
                    ("Live · per-column", t.ink_secondary, "btn_snap_pin", "Pin", None)
                };
                let btn_w = Spans::new(btn_label, font::small(), accent.unwrap_or(t.ink_primary))
                    .galley(ui.painter())
                    .size()
                    .x
                    .ceil()
                    + 18.0;
                let status_r = Rect::from_min_max(rect.min, pos2(rect.right() - btn_w - 10.0, rect.bottom()));
                place(ui.painter(), status_r, Align2::RIGHT_CENTER, Spans::new(status, font::mono(), status_color));
                toggle = action_button(ui, t, rect, btn_id, btn_label, accent);
            } else if let Some(s) = pinned {
                let btn_label = "Resume live";
                let btn_w =
                    Spans::new(btn_label, font::small(), t.spike_amber).galley(ui.painter()).size().x.ceil() + 18.0;
                let status_r = Rect::from_min_max(rect.min, pos2(rect.right() - btn_w - 10.0, rect.bottom()));
                place(
                    ui.painter(),
                    status_r,
                    Align2::RIGHT_CENTER,
                    Spans::new(format!("Pinned · snap={s}"), font::mono(), t.spike_amber),
                );
                toggle = action_button(ui, t, rect, "btn_snap_resume", btn_label, Some(t.spike_amber));
            } else if let Some(s) = live_snap {
                let btn_label = "Pin";
                let btn_w =
                    Spans::new(btn_label, font::small(), t.ink_primary).galley(ui.painter()).size().x.ceil() + 18.0;
                let status_r = Rect::from_min_max(rect.min, pos2(rect.right() - btn_w - 10.0, rect.bottom()));
                place(
                    ui.painter(),
                    status_r,
                    Align2::RIGHT_CENTER,
                    Spans::new(format!("Live · snap={s}"), font::mono(), t.ink_secondary),
                );
                toggle = action_button(ui, t, rect, "btn_snap_pin", btn_label, None);
            } else {
                place(
                    ui.painter(),
                    rect,
                    Align2::RIGHT_CENTER,
                    Spans::new("Live · head", font::mono(), t.ink_secondary),
                );
            }
        },
    );
    if (reset && is_pinned) || toggle {
        cx.session.toggle_pin(cx.scene);
    }
}

fn shortcuts_pane(t: &WireframeTheme, ui: &mut Ui, col_w: f32) {
    page_header(
        ui,
        t,
        col_w,
        "Keyboard Shortcuts",
        "Read-only reference for global and screen-specific keyboard commands.",
        None,
    );
    let mut last_group = "";
    for (idx, row) in SHORTCUTS.iter().enumerate() {
        if row.group != last_group {
            if !last_group.is_empty() {
                ui.add_space(16.0);
            }
            section_heading(ui, t, col_w, row.group);
            last_group = row.group;
        }
        let next_same = SHORTCUTS.get(idx + 1).is_some_and(|n| n.group == row.group);
        draw_shortcut_row(t, ui, col_w, row, next_same);
    }
}

fn draw_shortcut_row(t: &WireframeTheme, ui: &mut Ui, col_w: f32, row: &ShortcutRow, divider: bool) {
    let mod_key = crate::chrome::cmd_mod(ui.ctx());
    let resolve = |k: &'static str| if k == "Mod" { mod_key } else { k };
    let (rect, _) = ui.allocate_exact_size(vec2(col_w, 34.0), Sense::hover());
    place(
        ui.painter(),
        Rect::from_min_max(rect.min, pos2(rect.right() - 160.0, rect.bottom())),
        Align2::LEFT_CENTER,
        Spans::new(row.desc, font::ui(), t.ink_primary),
    );
    let mut total_w = 0.0;
    for (i, k) in row.keys.iter().enumerate() {
        let label = resolve(k);
        if label == "–" {
            total_w += 14.0;
        } else {
            let gw = Spans::new(label, font::tick(), t.ink_secondary).galley(ui.painter()).size().x;
            total_w += (gw + 10.0).max(20.0).ceil();
        }
        if i + 1 < row.keys.len() {
            total_w += 4.0;
        }
    }
    let mut x = rect.right() - total_w;
    for k in row.keys {
        let label = resolve(k);
        if label == "–" {
            place(
                ui.painter(),
                Rect::from_min_size(pos2(x, rect.top()), vec2(14.0, rect.height())),
                Align2::CENTER_CENTER,
                Spans::new("–", font::mono(), t.ink_muted),
            );
            x += 18.0;
        } else {
            let w = paint::keycap(ui.painter(), pos2(x, rect.center().y), label, t);
            x += w + 4.0;
        }
    }
    if divider {
        paint::hline(ui.painter(), rect.left()..=rect.right(), rect.bottom() - 1.0, t.hairline);
    }
}

fn environment_pane(cx: &mut Cx<'_>, ui: &mut Ui, col_w: f32) {
    let t = cx.t;
    page_header(
        ui,
        t,
        col_w,
        "Environment",
        "Active runtime details, graphics capabilities, and reproducible CLI / MCP commands.",
        None,
    );
    let rows = env_facts(cx, ui.ctx().pixels_per_point());
    section_heading(ui, t, col_w, "ACTIVE RUNTIME");
    for (i, (label, val)) in rows.iter().enumerate() {
        env_fact_row(t, ui, col_w, label, val, i + 1 < rows.len());
    }

    ui.add_space(18.0);
    section_heading(ui, t, col_w, "AGENT & CLI COMMANDS");
    let snippets = env_snippets(cx);
    for (i, (title, cmd, btn_label)) in snippets.iter().enumerate() {
        if env_snippet_row(t, ui, col_w, title, cmd, btn_label, i + 1 < snippets.len()) {
            ui.ctx().copy_text(cmd.clone());
            cx.toast(format!("Copied {btn_label}"));
        }
    }

    ui.add_space(18.0);
    section_heading(ui, t, col_w, "THIRD-PARTY ICON LICENSES");
    for (i, (name, summary, notice)) in ICON_LICENSES.iter().enumerate() {
        if env_snippet_row(t, ui, col_w, name, summary, "Copy License", i + 1 < ICON_LICENSES.len()) {
            ui.ctx().copy_text((*notice).to_owned());
            cx.toast(format!("Copied {name} notice"));
        }
    }
}

fn env_fact_row(t: &WireframeTheme, ui: &mut Ui, col_w: f32, label: &str, value: &str, divider: bool) {
    let (rect, _) = ui.allocate_exact_size(vec2(col_w, 36.0), Sense::hover());
    place(
        ui.painter(),
        Rect::from_min_size(rect.min, vec2(210.0, rect.height())),
        Align2::LEFT_CENTER,
        Spans::new(label, font::ui(), t.ink_secondary),
    );
    place(
        ui.painter(),
        Rect::from_min_max(pos2(rect.left() + 216.0, rect.top()), rect.max),
        Align2::RIGHT_CENTER,
        Spans::new(value, font::mono(), t.ink_primary),
    );
    if divider {
        paint::hline(ui.painter(), rect.left()..=rect.right(), rect.bottom() - 1.0, t.hairline);
    }
}

fn env_snippet_row(
    t: &WireframeTheme,
    ui: &mut Ui,
    col_w: f32,
    title: &str,
    cmd: &str,
    btn_label: &str,
    divider: bool,
) -> bool {
    let (rect, _) = ui.allocate_exact_size(vec2(col_w, 66.0), Sense::hover());
    place(
        ui.painter(),
        Rect::from_min_size(pos2(rect.left(), rect.top() + 8.0), vec2(col_w - 110.0, 18.0)),
        Align2::LEFT_CENTER,
        Spans::new(title, font::ui(), t.ink_primary),
    );
    let box_r = Rect::from_min_size(pos2(rect.left(), rect.top() + 30.0), vec2((col_w - 116.0).max(160.0), 26.0));
    ui.painter().rect_filled(box_r, radius::CONTROL, t.bg_input);
    ui.painter().rect_stroke(box_r, radius::CONTROL, Stroke::new(1.0, t.hairline), StrokeKind::Inside);
    place(
        ui.painter(),
        box_r.shrink2(vec2(8.0, 0.0)),
        Align2::LEFT_CENTER,
        Spans::new(cmd, font::mono(), t.ink_secondary),
    );
    let btn_r = Rect::from_min_size(pos2(rect.right() - 108.0, rect.top() + 26.0), vec2(108.0, 34.0));
    let clicked = action_button(ui, t, btn_r, title, btn_label, None);
    if divider {
        paint::hline(ui.painter(), rect.left()..=rect.right(), rect.bottom() - 1.0, t.hairline);
    }
    clicked
}

fn search_pane(cx: &mut Cx<'_>, ui: &mut Ui, col_w: f32, query: &str) {
    let t = cx.t;
    let q = query.to_lowercase();
    let matches = |haystack: &str| haystack.to_lowercase().contains(&q);

    let g_theme = matches("theme dark light appearance palette shift+t");
    let g_cmap = matches("heatmap palette colormap inferno viridis logratio moe appearance");
    let g_compute = matches("compute backend gpu cpu auto rust-gpu wasm performance");
    let g_prof = matches("performance profiler sweep latency upload draw shift+p");
    let g_tele = matches("render telemetry footer fps latency developer diagnostics");
    let g_hints = matches("keyboard hints strip shortcuts bar developer diagnostics");
    let g_snap = matches("snapshot pinning workspace live head reproducible");
    let g_count = [g_theme, g_cmap, g_compute, g_prof, g_tele, g_hints, g_snap].into_iter().filter(|b| *b).count();

    let mod_key = crate::chrome::cmd_mod(ui.ctx());
    let sc_hits: Vec<&ShortcutRow> = SHORTCUTS
        .iter()
        .filter(|r| {
            matches(r.desc) || matches(r.group) || r.keys.iter().any(|k| matches(if *k == "Mod" { mod_key } else { k }))
        })
        .collect();

    let facts = env_facts(cx, ui.ctx().pixels_per_point());
    let fact_hits: Vec<&(String, String)> =
        facts.iter().filter(|(k, v)| matches(k) || matches(v) || matches("environment runtime")).collect();

    let snippets = env_snippets(cx);
    let snippet_hits: Vec<&(String, String, String)> = snippets
        .iter()
        .filter(|(title, cmd, btn)| {
            matches(title) || matches(cmd) || matches(btn) || matches("agent cli mcp command copy")
        })
        .collect();

    let license_hits: Vec<&(&str, &str, &str)> = ICON_LICENSES
        .iter()
        .filter(|(name, summary, notice)| {
            matches(name) || matches(summary) || matches(notice) || matches("third party icon license notice")
        })
        .collect();

    let total = g_count + sc_hits.len() + fact_hits.len() + snippet_hits.len() + license_hits.len();
    let sub = format!("{total} {} for \"{query}\"", if total == 1 { "match" } else { "matches" });
    if page_header(ui, t, col_w, "Search Settings", &sub, Some(("Clear Search", true))) {
        cx.scene.settings_search.clear();
        return;
    }

    if total == 0 {
        let (r, _) = ui.allocate_exact_size(vec2(col_w, 40.0), Sense::hover());
        place(
            ui.painter(),
            r,
            Align2::LEFT_CENTER,
            Spans::new(
                format!("No settings, shortcuts, or environment entries match \"{query}\"."),
                font::ui(),
                t.ink_secondary,
            ),
        );
        return;
    }

    if g_count > 0 {
        section_heading(ui, t, col_w, "GENERAL");
        let mut left = g_count;
        let mut next_div = || {
            left -= 1;
            left > 0
        };
        if g_theme {
            row_theme(cx, ui, col_w, next_div());
        }
        if g_cmap {
            row_colormap(cx, ui, col_w, next_div());
        }
        if g_compute {
            row_compute(cx, ui, col_w, next_div());
        }
        if g_prof {
            row_profiler(cx, ui, col_w, next_div());
        }
        if g_tele {
            row_telemetry(cx, ui, col_w, next_div());
        }
        if g_hints {
            row_hints(cx, ui, col_w, next_div());
        }
        if g_snap {
            row_snapshot(cx, ui, col_w, next_div());
        }
    }

    if !sc_hits.is_empty() {
        if g_count > 0 {
            ui.add_space(18.0);
        }
        section_heading(ui, t, col_w, "KEYBOARD SHORTCUTS");
        for (i, row) in sc_hits.iter().enumerate() {
            draw_shortcut_row(t, ui, col_w, row, i + 1 < sc_hits.len());
        }
    }

    if !fact_hits.is_empty() {
        if g_count > 0 || !sc_hits.is_empty() {
            ui.add_space(18.0);
        }
        section_heading(ui, t, col_w, "ENVIRONMENT");
        for (i, (k, v)) in fact_hits.iter().enumerate() {
            env_fact_row(t, ui, col_w, k, v, i + 1 < fact_hits.len());
        }
    }

    if !snippet_hits.is_empty() {
        if g_count > 0 || !sc_hits.is_empty() || !fact_hits.is_empty() {
            ui.add_space(18.0);
        }
        section_heading(ui, t, col_w, "AGENT & CLI COMMANDS");
        for (i, (title, cmd, btn_label)) in snippet_hits.iter().enumerate() {
            if env_snippet_row(t, ui, col_w, title, cmd, btn_label, i + 1 < snippet_hits.len()) {
                ui.ctx().copy_text(cmd.clone());
                cx.toast(format!("Copied {btn_label}"));
            }
        }
    }

    if !license_hits.is_empty() {
        if g_count > 0 || !sc_hits.is_empty() || !fact_hits.is_empty() || !snippet_hits.is_empty() {
            ui.add_space(18.0);
        }
        section_heading(ui, t, col_w, "THIRD-PARTY ICON LICENSES");
        for (i, (name, summary, notice)) in license_hits.iter().enumerate() {
            if env_snippet_row(t, ui, col_w, name, summary, "Copy License", i + 1 < license_hits.len()) {
                ui.ctx().copy_text((*notice).to_owned());
                cx.toast(format!("Copied {name} notice"));
            }
        }
    }
}

const ICON_LICENSES: &[(&str, &str, &str)] = &[
    (
        "Lucide Icons (ISC + Feather MIT)",
        "lucide-static v1.98.0 · ISC License (portions © Cole Bemis, MIT)",
        include_str!("../icons/lucide/LICENSE-ISC.txt"),
    ),
    (
        "Tabler Icons (MIT)",
        "tabler-icons v3.x · MIT License · Copyright (c) 2020-2026 Paweł Kuna",
        include_str!("../icons/tabler/LICENSE-MIT.txt"),
    ),
    (
        "Phosphor Icons (MIT)",
        "phosphor-icons v2.x · MIT License · Copyright (c) 2023 Phosphor Icons",
        include_str!("../icons/phosphor/LICENSE-MIT.txt"),
    ),
];

fn storage_label(cx: &Cx<'_>) -> String {
    let mode = cx.session.projects().map_or("File", |p| match p.mode.as_str() {
        "local" => "PG+Local",
        "cluster" => "Cluster",
        _ => "Mem/File",
    });
    if cx.local.direct { format!("{mode} · direct") } else { mode.into() }
}

fn env_facts(cx: &Cx<'_>, ppp: f32) -> Vec<(String, String)> {
    let host = if cfg!(target_arch = "wasm32") { "WASM" } else { "Native" };
    let compute = if cx.gpu.compute {
        format!("{} ({}) · compute shaders ready", cx.gpu.backend, cx.gpu.adapter)
    } else {
        format!("{} · CPU software kernels", cx.gpu.backend)
    };
    let project = cx.scene.project.as_deref().unwrap_or("—");
    let run = cx.scene.run.as_deref().unwrap_or("—");
    let snap = cx.scene.snap.or_else(|| cx.session.snapshot(cx.scene)).map_or("head".into(), |s| s.to_string());
    let scale_source = if cfg!(target_arch = "wasm32") { "OS/browser" } else { "OS" };
    vec![
        ("Frontend & Version".into(), format!("trk-ui v{} ({host})", env!("CARGO_PKG_VERSION"))),
        ("Graphics & Compute".into(), compute),
        ("Storage Mode & Source".into(), storage_label(cx)),
        ("Display Scale".into(), format!("{ppp:.2}× ({scale_source})")),
        ("Active Context".into(), format!("{project} / {run} · {} · snap={snap}", cx.scene.screen.name())),
    ]
}

fn env_snippets(cx: &Cx<'_>) -> Vec<(String, String, String)> {
    let project = cx.scene.project.as_deref().unwrap_or("default");
    let run = cx.scene.run.as_deref();
    let mode = cx.session.projects().map_or("file", |p| p.mode.as_str());
    let snap = cx.scene.snap;
    let cli = env_cli_command(mode, cx.local.data_dir.as_deref(), project, run, snap);
    let mcp = env_mcp_call(project, run, snap);
    let link = (cx.local.link)(&cx.scene.link());
    let mut out = vec![("CLI Query".into(), cli, "Copy CLI".into()), ("MCP Tool Call".into(), mcp, "Copy MCP".into())];
    if !link.is_empty() {
        out.push(("Reproducible Link".into(), link, "Copy Link".into()));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{app::Local, gpu::Gpu, theme};
    use std::sync::Arc;
    use trk_viz_data::Client;
    use trk_viz_scene::{Link, Scene, Session};

    fn collect_texts(shapes: &[egui::epaint::ClippedShape], out: &mut Vec<(String, Rect, bool)>) {
        for clipped in shapes {
            collect_shape(&clipped.shape, out);
        }
    }

    fn collect_shape(shape: &egui::Shape, out: &mut Vec<(String, Rect, bool)>) {
        match shape {
            egui::Shape::Text(t) => {
                let r = t.galley.rect.translate(t.pos.to_vec2());
                out.push((t.galley.text().to_owned(), r, t.galley.elided));
            }
            egui::Shape::Vec(v) => {
                for s in v {
                    collect_shape(s, out);
                }
            }
            _ => {}
        }
    }

    fn render_frame(
        ctx: &egui::Context,
        scene: &mut Scene,
        session: &mut Session,
        local: &mut Local,
        size: [f32; 2],
        events: Vec<egui::Event>,
    ) -> Vec<(String, Rect, bool)> {
        let gpu = Gpu {
            backend: "Vulkan",
            adapter: "headless".into(),
            compute: true,
            timestamps: false,
            meter: Arc::default(),
        };
        let input = egui::RawInput {
            screen_rect: Some(Rect::from_min_size(pos2(0.0, 0.0), vec2(size[0], size[1]))),
            time: Some(0.1),
            events,
            ..Default::default()
        };
        let mut texts = Vec::new();
        let mut out = ctx.run_ui(input, |ui| {
            let mut cx = Cx {
                t: WireframeTheme::of(scene.theme),
                m: crate::theme::Metrics::for_viewport(size[0]),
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
            show(&mut cx, ui);
        });
        collect_texts(&out.shapes, &mut texts);
        out.textures_delta.clear();
        texts
    }

    fn click_at(
        ctx: &egui::Context,
        scene: &mut Scene,
        session: &mut Session,
        local: &mut Local,
        size: [f32; 2],
        pos: egui::Pos2,
    ) -> Vec<(String, Rect, bool)> {
        let down = vec![
            egui::Event::PointerMoved(pos),
            egui::Event::PointerButton {
                pos,
                button: egui::PointerButton::Primary,
                pressed: true,
                modifiers: egui::Modifiers::NONE,
            },
        ];
        let _ = render_frame(ctx, scene, session, local, size, down);
        let up = vec![
            egui::Event::PointerMoved(pos),
            egui::Event::PointerButton {
                pos,
                button: egui::PointerButton::Primary,
                pressed: false,
                modifiers: egui::Modifiers::NONE,
            },
        ];
        render_frame(ctx, scene, session, local, size, up)
    }

    #[test]
    fn full_page_settings_renders_all_panes_without_truncating_descriptions() {
        let ctx = egui::Context::default();
        theme::install_fonts(&ctx);
        let mut scene = Scene::open(Link::parse("project=east&run=hero"));
        scene.open_settings();
        let mut session = Session::new(Client::http("http://127.0.0.1:1", None, || ()));
        let mut local = Local::for_test();
        local.data_dir = Some("/tmp/my store".into());

        for size in [[960.0, 600.0], [1440.0, 900.0]] {
            scene.settings_pane = SettingsPane::General;
            scene.settings_search.clear();
            let texts = render_frame(&ctx, &mut scene, &mut session, &mut local, size, vec![]);
            for want in [
                "Shortcut:\u{00A0}Shift+T",
                "Shortcut:\u{00A0}g",
                "Shortcut:\u{00A0}Shift+P",
                "Shortcut:\u{00A0}?",
                "LogRatio centers on 1.0×",
                "along the bottom bar.",
                "stay reproducible.",
            ] {
                let found = texts.iter().find(|(t, _, _)| t.contains(want));
                let (text, _, elided) = found.unwrap_or_else(|| panic!("missing `{want}` at {size:?}"));
                assert!(!elided, "description truncated at {size:?}: `{text}`");
            }
            for pane in [SettingsPane::Shortcuts, SettingsPane::Environment] {
                scene.settings_pane = pane;
                let _ = render_frame(&ctx, &mut scene, &mut session, &mut local, size, vec![]);
            }
            scene.settings_search = "mcp".into();
            let hits = render_frame(&ctx, &mut scene, &mut session, &mut local, size, vec![]);
            assert!(
                hits.iter().any(|(t, _, _)| t.contains("run_health(")),
                "searching `mcp` must show registered `run_health` snippet"
            );
            assert!(
                !hits.iter().any(|(t, _, _)| t.contains("trk_get_run") || t.contains("trk_list_runs")),
                "must never emit unregistered trk_* MCP tool names"
            );
            scene.settings_search = "no_such_setting_xyz".into();
            let _ = render_frame(&ctx, &mut scene, &mut session, &mut local, size, vec![]);
        }
        assert!(scene.settings);
    }

    #[test]
    fn clicking_controls_and_reset_modified_mutates_scene_and_scrolls_sections() {
        let ctx = egui::Context::default();
        theme::install_fonts(&ctx);
        let mut scene = Scene::open(Link::parse("screen=run&project=east&run=hero"));
        scene.open_settings();
        scene.snap = Some(17);
        let mut session = Session::new(Client::http("http://127.0.0.1:1", None, || ()));
        let mut local = Local::for_test();
        let size = [960.0, 600.0];

        // Initial render: click Theme "Light" segment.
        let texts = render_frame(&ctx, &mut scene, &mut session, &mut local, size, vec![]);
        let light_pos = texts.iter().find(|(t, _, _)| t == "Light").expect("Light button").1.center();
        let texts = click_at(&ctx, &mut scene, &mut session, &mut local, size, light_pos);
        assert_eq!(scene.theme, Theme::Light);
        assert!(scene.has_modified_settings());

        // Click "Reset Modified" in the rendered header; clears theme AND pinned snapshot.
        let reset_pos = texts.iter().find(|(t, _, _)| t == "Reset Modified").expect("Reset Modified button").1.center();
        let texts = click_at(&ctx, &mut scene, &mut session, &mut local, size, reset_pos);
        assert_eq!(scene.theme, Theme::Dark);
        assert_eq!(scene.snap, None, "Reset Modified must unpin snapshot");
        assert!(!scene.has_modified_settings());

        // Click "Workspace & Snapshot" in the left rail at 960x600 and verify the heading scrolls into view.
        let ws_nav = texts.iter().find(|(t, _, _)| t == "Workspace & Snapshot").expect("Workspace nav").1.center();
        let _ = click_at(&ctx, &mut scene, &mut session, &mut local, size, ws_nav);
        let after = render_frame(&ctx, &mut scene, &mut session, &mut local, size, vec![]);
        let ws_head = after.iter().find(|(t, _, _)| t == "WORKSPACE & SNAPSHOT").expect("Workspace heading").1;
        assert!(ws_head.top() < 600.0, "Workspace heading should be visible at 960x600 (top={})", ws_head.top());

        // Click "← Back to Curves" to exit Settings while preserving origin screen.
        let back_pos = after.iter().find(|(t, _, _)| t == "← Back to Curves").expect("Back button").1.center();
        let _ = click_at(&ctx, &mut scene, &mut session, &mut local, size, back_pos);
        assert!(!scene.settings);
        assert_eq!(scene.screen, Screen::Run);
    }

    #[test]
    fn settings_beside_left_sidebar_never_truncates_and_exposes_icon_licenses() {
        let ctx = egui::Context::default();
        theme::install_fonts(&ctx);
        egui_extras::install_image_loaders(&ctx);
        let mut scene = Scene::open(Link::parse("project=east&run=hero"));
        scene.open_settings();
        let mut session = Session::new(Client::http("http://127.0.0.1:1", None, || ()));
        let mut local = Local::for_test();
        let gpu = Gpu {
            backend: "Vulkan",
            adapter: "headless".into(),
            compute: true,
            timestamps: false,
            meter: Arc::default(),
        };
        let input = egui::RawInput {
            screen_rect: Some(Rect::from_min_size(pos2(0.0, 0.0), vec2(960.0, 600.0))),
            time: Some(0.1),
            ..Default::default()
        };
        let mut texts = Vec::new();
        let mut out = ctx.run_ui(input, |ui| {
            let mut cx = Cx {
                t: WireframeTheme::of(scene.theme),
                m: crate::theme::Metrics::for_viewport(960.0),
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
            crate::chrome::sidebar(&mut cx, ui);
            crate::chrome::top_bar(&mut cx, ui);
            show(&mut cx, ui);
        });
        collect_texts(&out.shapes, &mut texts);
        out.textures_delta.clear();
        for want in ["Shortcut:\u{00A0}Shift+T", "Shortcut:\u{00A0}g", "Shortcut:\u{00A0}Shift+P", "stay reproducible."]
        {
            let (text, _, elided) =
                texts.iter().find(|(t, _, _)| t.contains(want)).unwrap_or_else(|| panic!("missing `{want}`"));
            assert!(!elided, "description truncated next to sidebar at 960x600: `{text}`");
        }
        scene.settings_search = "lucide".into();
        let hits = render_frame(&ctx, &mut scene, &mut session, &mut local, [960.0, 600.0], vec![]);
        assert!(hits.iter().any(|(t, _, _)| t.contains("Lucide Icons")), "searching lucide must surface icon license");
    }
}
