//! Compact read-only Table Inspector drawer (paginated, sortable, with 1-click SQL handoff).

use crate::{
    app::Cx,
    paint::{self, Bar, Side, Spans},
    theme::{font, size},
};
use eframe::egui::{Area, Grid, Id, Order, Pos2, Rect, RichText, ScrollArea, Sense, TextEdit, Ui, pos2, vec2};
use trk_core::table::{Cell, cell};

const WIDTH: f32 = 720.0;
const HEIGHT: f32 = 420.0;
const HEAD: f32 = 24.0;
const CONTROLS_H: f32 = 54.0;
const FOOT_H: f32 = 24.0;
const PAGE_SIZE: usize = 50;

fn cell_text(c: &Cell<'_>) -> String {
    match c {
        Cell::Null => "—".into(),
        Cell::Float(v) if v.is_finite() => format!("{v:.4}"),
        Cell::Single(v) if v.is_finite() => format!("{v:.4}"),
        other => {
            let s = other.to_string().replace(['\n', '\r', '\t'], " ");
            if s.chars().count() > 80 {
                let mut truncated: String = s.chars().take(79).collect();
                truncated.push('…');
                truncated
            } else {
                s
            }
        }
    }
}

pub fn show(cx: &mut Cx<'_>, ui: &Ui, at: Pos2) {
    let t = cx.t;
    let screen = ui.ctx().content_rect();
    let width = WIDTH.min((screen.width() - 16.0).max(340.0));
    let height = HEIGHT.min((screen.bottom() - at.y - 8.0).max(220.0));
    let x = at.x.min(screen.right() - width - 8.0).max(screen.left() + 8.0);

    let tables_list = cx.session.run_tables().ok().flatten().cloned();
    // Keep selected table in sync with available tables (also clearing stale names after run switch).
    if let Some(list) = &tables_list {
        let still_exists = cx.scene.table_name.as_deref().is_some_and(|name| list.iter().any(|info| info.name == name));
        if !still_exists {
            cx.scene.table_name = list.first().map(|info| info.name.clone());
            cx.scene.table_step = None;
            cx.scene.table_sort = None;
            cx.scene.table_offset = 0;
        }
    }
    let active_table = cx.scene.table_name.clone();

    let area = Area::new(Id::unique("trk_table_inspector")).order(Order::Foreground).fixed_pos(pos2(x, at.y)).show(
        ui.ctx(),
        |ui| {
            let (rect, _) = ui.allocate_exact_size(vec2(width, height), Sense::click());
            paint::box_(ui.painter(), t, rect);

            // Header bar
            let head = Rect::from_min_size(rect.min, vec2(width, HEAD));
            let mut bar = Bar::new(ui, t, head);
            let title = match &active_table {
                Some(name) => format!("Table Inspector · {name}"),
                None => "Table Inspector".into(),
            };
            bar.text(Side::Left, Spans::new(title, font::small(), t.ink_primary));
            if bar
                .button(Side::Right, "close_tables", Spans::new("×", font::small(), t.ink_secondary))
                .is_some_and(|b| b.clicked())
            {
                cx.scene.tables = false;
            }
            bar.gap(Side::Right, 6.0);
            if bar
                .button(Side::Right, "refresh_tables", Spans::new("↻ Refresh", font::tick(), t.ink_secondary))
                .is_some_and(|b| b.clicked())
            {
                cx.scene.tables_refresh = cx.scene.tables_refresh.wrapping_add(1);
            }
            if let Some(ref tbl) = active_table {
                bar.gap(Side::Right, 8.0);
                if bar
                    .button(Side::Right, "open_table_sql", Spans::new("Open in SQL →", font::tick(), t.accent_active))
                    .is_some_and(|b| b.on_hover_text("Open this table in the read-only SQL drawer").clicked())
                {
                    let escaped = tbl.replace('"', "\"\"");
                    cx.scene.sql.show(format!("SELECT * FROM \"{escaped}\" LIMIT 200"));
                    cx.scene.sql.ask = true;
                    cx.scene.tables = false;
                }
            }
            paint::hline(ui.painter(), rect.left()..=rect.right(), head.bottom() - 1.0, t.hairline);

            // Controls strip: single-line scrollable table/step tabs + search filter (never overlaps)
            let controls = Rect::from_min_size(
                pos2(rect.left() + size::PAD, head.bottom() + 2.0),
                vec2(width - 2.0 * size::PAD, CONTROLS_H - 4.0),
            );
            ui.scope_builder(eframe::egui::UiBuilder::new().max_rect(controls), |ui| {
                ui.set_clip_rect(controls);
                ScrollArea::horizontal().id_salt("trk_table_tabs_scroll").max_height(24.0).show(ui, |ui| {
                    ui.horizontal(|ui| {
                        ui.spacing_mut().item_spacing.x = 6.0;
                        if let Some(list) = &tables_list {
                            for info in list.iter() {
                                let selected = active_table.as_deref() == Some(info.name.as_str());
                                let label = RichText::new(format!("{} ({})", info.name, info.latest_rows))
                                    .font(font::tick())
                                    .color(if selected { t.accent_active } else { t.ink_secondary });
                                if ui.selectable_label(selected, label).clicked() && !selected {
                                    cx.scene.table_name = Some(info.name.clone());
                                    cx.scene.table_step = None;
                                    cx.scene.table_sort = None;
                                    cx.scene.table_offset = 0;
                                }
                            }
                            if let Some(info) = active_table.as_deref().and_then(|n| list.iter().find(|t| t.name == n))
                                && info.steps.len() > 1
                            {
                                ui.separator();
                                let latest_sel = cx.scene.table_step.is_none();
                                if ui.selectable_label(latest_sel, RichText::new("Latest").font(font::tick())).clicked()
                                {
                                    cx.scene.table_step = None;
                                    cx.scene.table_offset = 0;
                                }
                                for &step in info.steps.iter().rev() {
                                    let sel = cx.scene.table_step == Some(step);
                                    if ui
                                        .selectable_label(sel, RichText::new(format!("s{step}")).font(font::tick()))
                                        .clicked()
                                    {
                                        cx.scene.table_step = Some(step);
                                        cx.scene.table_offset = 0;
                                    }
                                }
                            }
                        }
                    });
                });
                let prev = cx.scene.table_filter.clone();
                ui.add_sized(
                    vec2(controls.width(), 20.0),
                    TextEdit::singleline(&mut cx.scene.table_filter)
                        .hint_text("Search text columns (case-insensitive)…")
                        .font(font::tick()),
                );
                if cx.scene.table_filter != prev {
                    cx.scene.table_offset = 0;
                }
            });

            let body_top = head.bottom() + CONTROLS_H;
            let foot_top = rect.bottom() - FOOT_H;
            paint::hline(ui.painter(), rect.left()..=rect.right(), body_top - 1.0, t.hairline);

            // Body: scrollable, sortable table grid
            let body = Rect::from_min_max(
                pos2(rect.left() + size::PAD, body_top + 4.0),
                pos2(rect.right() - size::PAD, foot_top - 4.0),
            );
            let mut page_info: Option<(usize, usize, usize, i64)> = None;
            ui.scope_builder(eframe::egui::UiBuilder::new().max_rect(body), |ui| {
                ui.set_clip_rect(body);
                ScrollArea::both().auto_shrink([false, false]).show(ui, |ui| match cx.session.run_tables() {
                    Err(f) => {
                        ui.colored_label(t.nan_vermilion, format!("{}: {}", f.title(), f.message));
                    }
                    Ok(None) => {
                        ui.colored_label(t.ink_muted, "Loading run tables…");
                    }
                    Ok(Some(list)) if list.is_empty() => {
                        ui.colored_label(t.ink_muted, "No custom tables or rollouts logged on this run yet.");
                    }
                    Ok(Some(_)) => {
                        let page_res = match active_table.as_deref() {
                            Some(tbl) => cx.session.table_page_for(tbl),
                            None => Ok(None),
                        };
                        match page_res {
                            Err(f) => {
                                ui.colored_label(t.nan_vermilion, format!("{}: {}", f.title(), f.message));
                            }
                            Ok(None) => {
                                ui.colored_label(t.ink_muted, "Loading table rows…");
                            }
                            Ok(Some(page)) => {
                                // Clamp stale offset if matched rows shrank after a refresh or step change.
                                if page.matched == 0 && cx.scene.table_offset > 0 {
                                    cx.scene.table_offset = 0;
                                } else if page.matched > 0 && cx.scene.table_offset >= page.matched {
                                    cx.scene.table_offset = ((page.matched - 1) / PAGE_SIZE) * PAGE_SIZE;
                                }
                                let batch = &page.batch;
                                page_info = Some((batch.num_rows(), page.matched, page.total, page.step));
                                if batch.num_rows() == 0 {
                                    let msg = if page.matched > 0 {
                                        "Refreshing page…"
                                    } else {
                                        "No rows match the current filter."
                                    };
                                    ui.colored_label(t.ink_muted, msg);
                                } else {
                                    let schema = batch.schema();
                                    Grid::new(("trk_table_inspector_grid", active_table.as_deref()))
                                        .striped(true)
                                        .spacing(vec2(10.0, 3.0))
                                        .show(ui, |ui| {
                                            for field in schema.fields() {
                                                let name = field.name();
                                                let current_sort = cx.scene.table_sort.as_deref();
                                                let asc = format!("{name}:asc");
                                                let desc = format!("{name}:desc");
                                                let marker = if current_sort == Some(asc.as_str()) {
                                                    " ▲"
                                                } else if current_sort == Some(desc.as_str()) {
                                                    " ▼"
                                                } else {
                                                    ""
                                                };
                                                let hdr = RichText::new(format!("{name}{marker}"))
                                                    .font(font::tick())
                                                    .color(if marker.is_empty() {
                                                        t.ink_secondary
                                                    } else {
                                                        t.accent_active
                                                    });
                                                if ui
                                                    .button(hdr)
                                                    .on_hover_text("Click to sort by this column")
                                                    .clicked()
                                                {
                                                    cx.scene.table_sort = if current_sort == Some(asc.as_str()) {
                                                        Some(desc)
                                                    } else {
                                                        Some(asc)
                                                    };
                                                    cx.scene.table_offset = 0;
                                                }
                                            }
                                            ui.end_row();
                                            for r in 0..batch.num_rows() {
                                                for c in 0..batch.num_columns() {
                                                    let txt = cell_text(&cell(batch.column(c), r));
                                                    ui.label(
                                                        RichText::new(txt).font(font::tick()).color(t.ink_primary),
                                                    );
                                                }
                                                ui.end_row();
                                            }
                                        });
                                }
                            }
                        }
                    }
                });
            });

            // Footer pagination bar
            paint::hline(ui.painter(), rect.left()..=rect.right(), foot_top, t.hairline);
            let foot = Rect::from_min_max(pos2(rect.left(), foot_top + 1.0), rect.max);
            let mut fbar = Bar::new(ui, t, foot);
            if let Some((shown, matched, total, step)) = page_info {
                let start = if shown == 0 { 0 } else { cx.scene.table_offset + 1 };
                let end = if shown == 0 { 0 } else { cx.scene.table_offset + shown };
                fbar.text(
                    Side::Left,
                    Spans::new(
                        format!("Rows {start}–{end} of {matched} (total {total}) · step {step}"),
                        font::tick(),
                        t.ink_muted,
                    ),
                );
                let has_next = shown > 0 && cx.scene.table_offset + shown < matched;
                let has_prev = cx.scene.table_offset > 0;
                if has_next
                    && fbar
                        .button(Side::Right, "table_next", Spans::new("Next →", font::tick(), t.ink_primary))
                        .is_some_and(|b| b.clicked())
                {
                    cx.scene.table_offset = cx.scene.table_offset.saturating_add(PAGE_SIZE);
                }
                if has_prev {
                    fbar.gap(Side::Right, 8.0);
                    if fbar
                        .button(Side::Right, "table_prev", Spans::new("← Prev", font::tick(), t.ink_primary))
                        .is_some_and(|b| b.clicked())
                    {
                        cx.scene.table_offset = cx.scene.table_offset.saturating_sub(PAGE_SIZE);
                    }
                }
            }
        },
    );
    let _ = area;
}
