//! Screen 1: every run of the project, filtered and sorted as you type.

use crate::{
    app::Cx,
    chrome,
    paint::{self, Bar, Side, Spans, place},
    theme::{WireframeTheme, font, size},
};
use eframe::egui::{self, Align2, CursorIcon, Frame, Pos2, Rect, Sense, Stroke, StrokeKind, Ui, pos2, vec2};
use egui_extras::{Column, TableBuilder};
use std::sync::Arc;
use trk_core::{NULL, RunState, filter::STALE_AFTER_MS};
use trk_viz_data::{Filter, RunsTable, Sort};
use trk_viz_scene::{
    fleet, format,
    link::{Kinds, Screen},
    scene::FAVORITE_RUN,
};
use web_time::Instant;

/// The rows on screen, and what they were computed from.
#[derive(Default)]
pub struct RunsView {
    order_key: Option<(u64, String)>,
    order: Vec<u32>,
    shown_key: Option<(String, Vec<i64>, i64, bool, bool)>,
    pub shown: Arc<Vec<u32>>,
    pub fleet: Option<fleet::FleetSummary>,
    /// Time the last filter or sort took: what a keystroke or a click on a column costs.
    pub filter_us: f64,
    error: Option<String>,
}

impl RunsView {
    fn update(&mut self, table: &RunsTable, version: u64, cx: &Cx<'_>) {
        let start = Instant::now();
        let order_key = (version, cx.scene.sort.text());
        if self.order_key.as_ref() != Some(&order_key) {
            match table.order(&cx.scene.sort) {
                Ok(o) => self.order = o,
                Err(e) => {
                    self.order = (0..table.len() as u32).collect();
                    self.error = Some(e.to_string());
                }
            }
            self.order_key = Some(order_key);
            self.shown_key = None;
        }
        // Runs turn stale by the clock alone; fleet triage also shows live HB age.
        let fleet_triage = cx.scene.fleet && cx.scene.sort == Sort::default();
        let clock = if cx.scene.fleet || cx.scene.filter.contains("stale") { cx.now_ms / 1000 } else { 0 };
        let only = if cx.local.only_checked { cx.scene.checked.clone() } else { vec![] };
        let key = (cx.scene.filter.clone(), only, clock, cx.scene.fleet, fleet_triage);
        if self.shown_key.as_ref() == Some(&key) {
            return;
        }
        let result = Filter::parse(&cx.scene.filter).and_then(|f| table.filter(&f, &self.order, cx.now_ms));
        match result {
            Ok(mut rows) => {
                if !key.1.is_empty() {
                    rows.retain(|r| key.1.contains(&table.id[*r as usize]));
                }
                if fleet_triage {
                    fleet::triage_sort(table, &mut rows, cx.now_ms);
                } else if !cx.scene.fleet
                    && let Some(i) = rows.iter().position(|r| table.name(*r as usize) == FAVORITE_RUN)
                {
                    // The favorite leads whatever the order, as long as it matches.
                    rows[..=i].rotate_right(1);
                }
                let took = start.elapsed().as_secs_f64() * 1e6;
                self.fleet = cx.scene.fleet.then(|| fleet::summarize(table, &rows, cx.now_ms));
                (self.shown, self.filter_us, self.error) = (Arc::new(rows), took, None);
            }
            // Half-typed filters keep the last good rows.
            Err(e) => self.error = Some(e.to_string()),
        }
        self.shown_key = Some(key);
    }
}

pub fn show(cx: &mut Cx<'_>, ui: &mut Ui) {
    let t = cx.t;
    let table = cx.session.runs().cloned();
    if let Some(table) = &table {
        let mut view = std::mem::take(&mut cx.local.runs);
        view.update(table, cx.session.runs_version(), cx);
        cx.local.runs = view;
    }
    egui::CentralPanel::default().frame(Frame::new().fill(t.bg_canvas)).show(ui, |ui| {
        let all = ui.max_rect();
        let bar = Rect::from_min_size(all.min, vec2(all.width(), size::TOOLBAR));
        ui.painter().rect_filled(bar, 0.0, t.bg_panel);
        paint::hline(ui.painter(), all.left()..=all.right(), bar.bottom() - 1.0, t.hairline);
        toolbar(cx, ui, table.as_deref(), bar);
        let mut top = bar.bottom();
        if cx.scene.fleet
            && let Some(summary) = cx.local.runs.fleet.as_ref()
        {
            let strip = Rect::from_min_size(pos2(all.left(), top), vec2(all.width(), size::FLEET_STRIP));
            ui.painter().rect_filled(strip, 0.0, t.bg_panel);
            paint::hline(ui.painter(), all.left()..=all.right(), strip.bottom() - 1.0, t.hairline);
            fleet_strip(cx.t, ui, summary, strip);
            top = strip.bottom();
        }
        let body = Rect::from_min_max(pos2(all.left(), top), all.max);
        let mut inner = ui.new_child(egui::UiBuilder::new().max_rect(body));
        match table {
            Some(table) => rows(cx, &mut inner, &table, body),
            None => {
                let line =
                    Rect::from_min_size(body.min + vec2(size::PAD, size::TABLE_HEADER), vec2(body.width(), 22.0));
                let note =
                    if cx.session.is_loading() { "fetching snap=head…" } else { "no project on this server yet" };
                place(inner.painter(), line, Align2::LEFT_CENTER, Spans::new(note, font::mono(), t.ink_muted));
            }
        }
    });
}

fn toolbar(cx: &mut Cx<'_>, ui: &mut Ui, table: Option<&RunsTable>, rect: Rect) {
    let t = cx.t;
    let mut bar = Bar::new(ui, t, rect);
    if let Some(r) = bar.take(Side::Left, 22.0) {
        paint::keycap(bar.ui.painter(), pos2(r.left(), r.center().y), "/", t);
    }
    bar.gap(Side::Left, 6.0);
    let focus = std::mem::take(&mut cx.local.focus_filter);
    let id = egui::Id::unique("runs filter");
    let hint = "lr <= 3e-4 loss < 2.2 state:run";
    if bar.input(Side::Left, id, 360.0, &mut cx.scene.filter, hint, focus).is_some_and(|r| r.changed()) {
        cx.scene.sync_fleet_from_filter();
        cx.local.runs_row = None;
    }
    bar.gap(Side::Left, 8.0);

    // Right to left: compare, then what the filter did.
    let checked = cx.scene.checked.len();
    let on = checked >= 2;
    let ink = if on { t.ink_primary } else { t.ink_muted };
    let compare = bar.chip(Side::Right, "compare", Spans::new(format!("Compare ({checked})"), font::small(), ink), on);
    if let Some(r) = compare {
        let r = r.on_hover_text(if on { "what sets these runs apart (4)" } else { "check two runs to compare them" });
        if r.clicked() && on {
            cx.go(Screen::Compare);
        }
    }
    if !on {
        cx.local.only_checked = false;
    }

    let Some(table) = table else { return };
    let view = &cx.local.runs;
    if let Some(e) = &view.error {
        let fetching = cx.session.is_loading() && e.contains("unknown column");
        let (text, ink) = if fetching { ("fetching column…", t.ink_muted) } else { (e.as_str(), t.nan_vermilion) };
        bar.text(Side::Left, Spans::new(text, font::mono(), ink));
    } else {
        let digits = format::steps(table.total as i64).len();
        let shown = format::steps(view.shown.len() as i64);
        let text = format!("{shown:>digits$} / {} runs", format::steps(table.total as i64));
        let spans = Spans::new(text, font::mono(), t.ink_secondary);
        let spans = spans.then(
            if view.filter_us < 5.0 { " (<0.01 ms)".into() } else { format!(" ({:.2} ms)", view.filter_us / 1e3) },
            font::mono(),
            t.ink_muted,
        );
        let partial = match table.is_complete() {
            true => String::new(),
            false => format!(" · only {} loaded", format::steps(table.id.len() as i64)),
        };
        let spans = spans.then(partial, font::mono(), t.nan_vermilion);
        bar.text(Side::Left, spans);
    }
    bar.gap(Side::Left, 8.0);
    let fleet_ink = if cx.scene.fleet { t.ink_primary } else { t.ink_secondary };
    if let Some(r) =
        bar.chip(Side::Left, "active_fleet", Spans::new("Active Fleet", font::small(), fleet_ink), cx.scene.fleet)
        && r.on_hover_text("Filter live & stale jobs, sorted by anomalies, staleness and MFU drop").clicked()
    {
        cx.scene.toggle_fleet();
        cx.local.runs_row = None;
    }
    bar.gap(Side::Left, 6.0);
    let current = cx.scene.filter.split_whitespace().find_map(|w| w.strip_prefix("state:")).unwrap_or("All").to_owned();
    let states = Spans::new(format!("State: {current} ▾"), font::small(), t.ink_secondary);
    let states = bar.chip(Side::Left, "states", states, cx.local.state_menu);
    if !cx.scene.filter.is_empty() || cx.scene.fleet || cx.scene.sort != Sort::default() {
        bar.gap(Side::Left, 6.0);
        let reset = bar.chip(Side::Left, "reset", Spans::new("Reset", font::small(), t.ink_primary), false);
        if reset.is_some_and(|r| r.on_hover_text("Reset filters and sort (Esc)").clicked()) {
            cx.scene.reset_runs_view();
        }
    }
    let Some(button) = states else { return };
    if button.clicked() {
        cx.local.state_menu = !cx.local.state_menu;
    }
    if cx.local.state_menu {
        let counts = table.states();
        let mut items = vec![(String::new(), "All".to_owned(), table.len())];
        items.extend(
            [
                ("run", RunState::Running),
                ("fin", RunState::Finished),
                ("fail", RunState::Failed),
                ("crash", RunState::Crashed),
                ("pre", RunState::Preempted),
            ]
            .map(|(word, s)| (format!("state:{word}"), word.to_owned(), counts.get(s.as_str()).copied().unwrap_or(0))),
        );
        let stale = (0..table.len()).filter(|r| table.is_stale(*r, cx.now_ms)).count();
        items.push(("state:stale".into(), "stale".into(), stale));
        let labels: Vec<_> = items.iter().map(|(_, l, n)| (l.clone(), format::steps(*n as i64))).collect();
        let (picked, close) = chrome::menu(ui, t, "state menu", button.rect.left_bottom(), 140.0, &labels);
        if let Some(i) = picked {
            let mut words: Vec<&str> =
                cx.scene.filter.split_whitespace().filter(|w| !w.starts_with("state:")).collect();
            if !items[i].0.is_empty() {
                words.push(&items[i].0);
            }
            cx.scene.filter = words.join(" ");
            cx.scene.sync_fleet_from_filter();
        }
        if picked.is_some() || (close && !button.clicked()) {
            cx.local.state_menu = false;
        }
    }
}

/// `(sort key, title, provenance, width)`
const COLUMNS: [(&str, &str, &str, f32); 7] = [
    ("state", "STATE", "", 78.0),
    ("step", "STEP", "", 86.0),
    ("loss_lst", "LOSS", "(lst)", 92.0),
    ("bpb_ckpt", "BPB", "(ckpt)", 94.0),
    ("grad_max", "GRAD", "(max)", 94.0),
    ("lr", "LR", "(sum)", 82.0),
    ("spike_count", "ANOMALIES", "", 104.0 + EDGE),
];
/// More space right of the last column, which ends at the window.
const EDGE: f32 = 6.0;

fn rows(cx: &mut Cx<'_>, ui: &mut Ui, table: &RunsTable, body: Rect) {
    let t = cx.t;
    let shown = cx.local.runs.shown.clone();
    if !shown.is_empty() {
        let last = shown.len() - 1;
        let moved = match (cx.keys.down, cx.keys.up) {
            (true, _) => Some(cx.local.runs_row.map_or(0, |i| (i + 1).min(last))),
            (_, true) => Some(cx.local.runs_row.map_or(0, |i| i.saturating_sub(1))),
            _ => None,
        };
        cx.local.runs_row = moved.or(cx.local.runs_row).map(|i| i.min(last));
        cx.local.scroll_to = moved;
    }
    let highlighted = cx.local.runs_row.and_then(|i| shown.get(i)).map(|r| *r as usize);
    if cx.keys.enter
        && let Some(r) = highlighted.or(shown.first().map(|r| *r as usize))
    {
        cx.scene.open_run(table.name(r));
        return;
    }
    if cx.keys.space
        && let Some(r) = highlighted
    {
        toggle(&mut cx.scene.checked, table.id[r]);
    }

    let mut builder = TableBuilder::new(ui)
        .striped(true)
        .sense(Sense::click())
        .auto_shrink(false)
        .min_scrolled_height(0.0)
        .max_scroll_height(paint::whole_rows(body.height() - size::TABLE_HEADER))
        .column(Column::exact(26.0))
        .column(Column::remainder().at_least(200.0).clip(true));
    for (.., width) in &COLUMNS[..6] {
        builder = builder.column(Column::exact(*width));
    }
    if cx.scene.fleet {
        builder = builder.column(Column::exact(64.0)).column(Column::exact(64.0));
    }
    builder = builder.column(Column::exact(COLUMNS[6].3));
    if let Some(i) = cx.local.scroll_to.take() {
        builder = builder.scroll_to_row(i, None);
    }
    let pinned = !cx.scene.fleet && shown.first().is_some_and(|r| table.name(*r as usize) == FAVORITE_RUN);
    let mut pin = None;
    builder
        .header(size::TABLE_HEADER, |mut row| {
            row.col(|ui| {
                place(ui.painter(), ui.max_rect(), Align2::CENTER_CENTER, Spans::new("[ ]", font::tick(), t.ink_muted));
                paint::hline(ui.painter(), body.left()..=body.right(), ui.max_rect().bottom() - 1.0, t.hairline);
            });
            row.col(|ui| title(cx, ui, ("name", "RUN", ""), false));
            for (i, (key, name, source, _)) in COLUMNS[..6].iter().copied().enumerate() {
                row.col(|ui| title(cx, ui, (key, name, source), i > 0));
            }
            if cx.scene.fleet {
                row.col(|ui| title(cx, ui, ("mfu", "MFU", ""), true));
                row.col(|ui| title(cx, ui, ("hb_age", "HB AGE", ""), true));
            }
            let (key, name, source, _) = COLUMNS[6];
            row.col(|ui| title(cx, ui, (key, name, source), true));
        })
        .body(|b| {
            b.rows(size::TABLE_ROW, shown.len(), |mut row| {
                let i = row.index();
                let r = shown[i] as usize;
                row.set_selected(cx.local.runs_row == Some(i));
                let check = row.col(|ui| checkbox(ui, t, cx.scene.checked.contains(&table.id[r])));
                if check.1.clicked() {
                    toggle(&mut cx.scene.checked, table.id[r]);
                }
                let mut open = row.col(|ui| name(ui, t, table, r)).1.clicked();
                open |= row.col(|ui| state(ui, t, table, r, cx.now_ms)).1.clicked();
                open |= row.col(|ui| step(ui, t, table, r)).1.clicked();
                for (key, _, _, _) in &COLUMNS[2..6] {
                    open |= row.col(|ui| number(ui, t, table, key, r)).1.clicked();
                }
                if cx.scene.fleet {
                    open |= row.col(|ui| mfu_cell(ui, t, table, r)).1.clicked();
                    open |= row.col(|ui| hb_age_cell(ui, t, table, r, cx.now_ms)).1.clicked();
                }
                let (cell, response) = row.col(|ui| anomalies(ui, t, table, r));
                if response.clicked() {
                    // Two slots: spikes on the left, NaNs on the right.
                    let nan = response.interact_pointer_pos().is_some_and(|p| p.x > cell.right() - 46.0 - EDGE);
                    cx.scene.open_anomalies(table.name(r), if nan { Kinds::Nans } else { Kinds::Spikes });
                } else if open {
                    cx.local.runs_row = Some(i);
                    cx.scene.open_run(table.name(r));
                }
                let whole = row.response();
                if pinned && i == 0 {
                    pin = Some(whole.rect);
                }
                if whole.hovered() {
                    cx.local.pointing = true;
                }
            });
        });
    if let Some(r) = pin {
        // The pinned run is set apart by a line, not by a color.
        let below = Rect::from_min_max(pos2(body.left(), body.top() + size::TABLE_HEADER), body.max);
        let all = ui.painter().with_clip_rect(below);
        paint::hline(&all, body.left()..=body.right(), r.bottom() - 1.0, t.hairline_strong);
    }
    if std::mem::take(&mut cx.local.pointing) {
        ui.ctx().set_cursor_icon(CursorIcon::PointingHand);
    }

    if shown.is_empty() {
        let line = Rect::from_min_size(body.min + vec2(size::PAD, size::TABLE_HEADER), vec2(body.width() - 12.0, 22.0));
        let mut bar = Bar::new(ui, t, line);
        if table.is_empty() {
            let command = "trk bench seed-marin";
            bar.text(
                Side::Left,
                Spans::new(format!("No runs found. Seed Marin sample: {command}"), font::mono(), t.ink_secondary),
            );
            bar.gap(Side::Left, 8.0);
            if bar
                .chip(Side::Left, "copy seed", Spans::new("Copy", font::small(), t.ink_primary), false)
                .is_some_and(|r| r.clicked())
            {
                bar.ui.ctx().copy_text(command.into());
            }
        } else {
            let text = format!("0 / {} runs match filter.", format::steps(table.total as i64));
            bar.text(Side::Left, Spans::new(text, font::mono(), t.ink_secondary));
            bar.gap(Side::Left, 8.0);
            let reset = bar.chip(
                Side::Left,
                "reset empty",
                Spans::new("Reset Filter (Esc)", font::small(), t.ink_primary),
                false,
            );
            if reset.is_some_and(|r| r.clicked()) {
                cx.scene.reset_runs_view();
                cx.local.only_checked = false;
            }
        }
    }
}

fn toggle(checked: &mut Vec<i64>, id: i64) {
    match checked.iter().position(|c| *c == id) {
        Some(i) => drop(checked.remove(i)),
        None => checked.push(id),
    }
}

fn title(cx: &mut Cx<'_>, ui: &mut Ui, (key, name, source): (&str, &str, &str), right: bool) {
    let t = cx.t;
    let r = ui.max_rect();
    let mut response =
        ui.interact(r, ui.scope_id().with("sort"), Sense::click()).on_hover_cursor(CursorIcon::PointingHand);
    if key == "hb_age" {
        response = response.on_hover_text("Time since data was last visible (matches stale >30s rule)");
    }
    let sorted = cx.scene.sort.column == key;
    let ink = if sorted || response.hovered() { t.ink_primary } else { t.ink_secondary };
    let mut spans = Spans::new(name, font::small(), ink);
    if !source.is_empty() {
        spans = spans.then(format!(" {source}"), font::tick(), t.ink_muted);
    }
    if sorted {
        spans = spans.then(if cx.scene.sort.descending { " ▾" } else { " ▴" }, font::tick(), t.ink_primary);
    }
    let edge = if key == COLUMNS[COLUMNS.len() - 1].0 { EDGE } else { 0.0 };
    let inner = Rect::from_min_max(inner(r).min, inner(r).max - vec2(edge, 0.0));
    place(ui.painter(), inner, if right { Align2::RIGHT_CENTER } else { Align2::LEFT_CENTER }, spans);
    paint::hline(ui.painter(), r.left()..=r.right(), r.bottom() - 1.0, t.hairline);
    if response.clicked() {
        cx.scene.sort.click(key);
    }
}

fn inner(r: Rect) -> Rect {
    r.shrink2(vec2(size::PAD, 0.0))
}

fn checkbox(ui: &mut Ui, t: &WireframeTheme, on: bool) {
    let b = Rect::from_center_size(paint::snap(ui.painter(), ui.max_rect().center()), vec2(11.0, 11.0));
    ui.painter().rect_stroke(
        b,
        0.0,
        Stroke::new(1.0, if on { t.ink_primary } else { t.hairline_strong }),
        StrokeKind::Inside,
    );
    if on {
        ui.painter().rect_filled(b.shrink(3.0), 0.0, t.ink_primary);
    }
}

fn name(ui: &mut Ui, t: &WireframeTheme, table: &RunsTable, r: usize) {
    let rect = inner(ui.max_rect());
    // Aligned with or without the arrow.
    if table.parent[r] != NULL {
        place(ui.painter(), rect, Align2::LEFT_CENTER, Spans::new("↳", font::ui(), t.annotation_cyan));
    }
    let left = Rect::from_min_max(rect.min + vec2(14.0, 0.0), rect.max);
    let width =
        place(ui.painter(), left, Align2::LEFT_CENTER, Spans::new(table.name(r), font::mono(), t.ink_primary)).width();
    let about = [table.text("group", r), table.text("tags", r)];
    let about = about.into_iter().flatten().filter(|s| !s.is_empty()).collect::<Vec<_>>().join(" · ");
    let from = left.left() + (width + 16.0).max(300.0);
    if from < rect.right() - 40.0 {
        let at = Rect::from_min_max(pos2(from, rect.top()), rect.max);
        place(ui.painter(), at, Align2::LEFT_CENTER, Spans::new(about, font::small(), t.ink_muted));
    }
}

fn state(ui: &mut Ui, t: &WireframeTheme, table: &RunsTable, r: usize, now_ms: i64) {
    let rect = inner(ui.max_rect());
    let p = ui.painter();
    let (glyph, word, color) = match table.state[r] {
        RunState::Running if table.is_stale(r, now_ms) => ("", "stale", t.spike_amber),
        RunState::Running => ("●", "run", t.healthy_green),
        RunState::Created => ("○", "new", t.ink_muted),
        RunState::Finished => ("○", "fin", t.ink_muted),
        RunState::Failed => ("×", "fail", t.nan_vermilion),
        RunState::Crashed => ("×", "crash", t.nan_vermilion),
        RunState::Killed => ("×", "kill", t.ink_muted),
        RunState::Preempted => ("‖", "pre", t.spike_amber),
    };
    let mark = Rect::from_min_size(rect.min, vec2(10.0, rect.height()));
    if glyph.is_empty() {
        paint::half_disc(p, mark.center(), 3.5, color);
    } else {
        place(p, mark, Align2::CENTER_CENTER, Spans::new(glyph, font::mono(), color));
    }
    let text = Rect::from_min_max(pos2(mark.right() + 4.0, rect.top()), rect.max);
    place(p, text, Align2::LEFT_CENTER, Spans::new(word, font::mono(), color));
}

fn step(ui: &mut Ui, t: &WireframeTheme, table: &RunsTable, r: usize) {
    let s = table.step[r];
    let (text, ink) = if s == NULL { ("—".into(), t.ink_muted) } else { (format::steps(s), t.ink_primary) };
    place(ui.painter(), inner(ui.max_rect()), Align2::RIGHT_CENTER, Spans::new(text, font::mono(), ink));
}

fn number(ui: &mut Ui, t: &WireframeTheme, table: &RunsTable, key: &str, r: usize) {
    let (text, ink) = match table.number(key, r) {
        None => ("—".into(), t.ink_muted),
        Some(v) if v.is_nan() => ("NaN".into(), t.nan_vermilion),
        Some(v) if key == "lr" => (format::scientific(v, 2), t.ink_primary),
        // The largest gradient of a run with a spike is that spike.
        Some(v) if key == "grad_max" => {
            (format::fixed(v, 3), if table.spikes[r] > 0 { t.spike_amber } else { t.ink_primary })
        }
        Some(v) => (format::fixed(v, 4), t.ink_primary),
    };
    place(ui.painter(), inner(ui.max_rect()), Align2::RIGHT_CENTER, Spans::new(text, font::mono(), ink));
}

fn fleet_strip(t: &WireframeTheme, ui: &mut Ui, s: &fleet::FleetSummary, rect: Rect) {
    let p = ui.painter();
    let mut x = rect.left() + size::PAD;
    let y_mid = rect.center().y;
    let put = |x: &mut f32, spans: Spans| {
        let r = Rect::from_min_max(pos2(*x, rect.top()), rect.max);
        *x += place(p, r, Align2::LEFT_CENTER, spans).width();
    };
    let sep = |x: &mut f32| put(x, Spans::new(" · ", font::mono(), t.ink_muted));

    put(&mut x, Spans::new(format!("FLEET: {} active", s.active), font::mono(), t.ink_primary));
    sep(&mut x);
    put(
        &mut x,
        Spans::new("● ", font::mono(), t.healthy_green).then(
            format!("{} healthy", s.healthy),
            font::mono(),
            t.ink_secondary,
        ),
    );
    sep(&mut x);
    let stale_ink = if s.stale > 0 { t.spike_amber } else { t.ink_muted };
    paint::half_disc(p, pos2(x + 4.0, y_mid), 3.5, stale_ink);
    x += 12.0;
    put(&mut x, Spans::new(format!("{} stale (>30s)", s.stale), font::mono(), stale_ink));
    sep(&mut x);
    let spike_ink = if s.with_spikes > 0 { t.spike_amber } else { t.ink_muted };
    put(&mut x, Spans::new(format!("▲ {} spike", s.with_spikes), font::mono(), spike_ink));
    sep(&mut x);
    let nan_ink = if s.with_nans > 0 { t.nan_vermilion } else { t.ink_muted };
    put(&mut x, Spans::new(format!("⚠ {} NaN", s.with_nans), font::mono(), nan_ink));
    if let Some(avg) = s.avg_mfu {
        sep(&mut x);
        let mut mfu = Spans::new(format!("avg MFU {avg:.1}%"), font::mono(), t.ink_secondary);
        if let Some(delta) = s.delta_vs_peak_pp {
            let ink = if delta < -2.0 { t.spike_amber } else { t.ink_muted };
            mfu = mfu.then(format!(" ({delta:+.1} pp vs peak)"), font::mono(), ink);
        }
        put(&mut x, mfu);
    }
}

fn mfu_cell(ui: &mut Ui, t: &WireframeTheme, table: &RunsTable, r: usize) {
    let (text, ink) = match table.number("mfu", r) {
        None => ("—".into(), t.ink_muted),
        Some(v) if v.is_nan() => ("NaN".into(), t.nan_vermilion),
        Some(_) => {
            let pct = fleet::mfu_percent(table, r).unwrap_or(0.0);
            let dropped = fleet::mfu_drop_pct(table, r).is_some_and(|d| d > fleet::MFU_DROP_WARN);
            (format!("{pct:.1}%"), if dropped { t.spike_amber } else { t.ink_primary })
        }
    };
    place(ui.painter(), inner(ui.max_rect()), Align2::RIGHT_CENTER, Spans::new(text, font::mono(), ink));
}

fn hb_age_cell(ui: &mut Ui, t: &WireframeTheme, table: &RunsTable, r: usize, now_ms: i64) {
    let (text, ink) = match fleet::hb_age_ms(table, r, now_ms) {
        None => ("—".into(), t.ink_muted),
        Some(age_ms) => {
            let label = if age_ms < 10_000 { format!("{:.1}s", age_ms as f64 / 1000.0) } else { format::age(age_ms) };
            let ink = if age_ms > STALE_AFTER_MS { t.spike_amber } else { t.healthy_green };
            (label, ink)
        }
    };
    place(ui.painter(), inner(ui.max_rect()), Align2::RIGHT_CENTER, Spans::new(text, font::mono(), ink));
}

fn anomalies(ui: &mut Ui, t: &WireframeTheme, table: &RunsTable, r: usize) {
    let rect = inner(ui.max_rect());
    let hover = ui.input(|i| i.pointer.hover_pos()).filter(|p| ui.max_rect().contains(*p));
    let slot = |right: f32, glyph: &str, n: i32, color| {
        let at = Rect::from_min_max(pos2(right - 40.0, rect.top()), pos2(right, rect.bottom()));
        let ink = if n > 0 { color } else { t.ink_muted };
        let drawn = place(ui.painter(), at, Align2::RIGHT_CENTER, Spans::new(format!("{glyph}{n}"), font::mono(), ink));
        if hover.is_some_and(|p: Pos2| at.expand2(vec2(3.0, 0.0)).contains(p)) {
            paint::hline(ui.painter(), drawn.left()..=drawn.right(), drawn.bottom() - 1.0, ink);
        }
    };
    slot(rect.right() - EDGE - 44.0, "▲", table.spikes[r], t.spike_amber);
    slot(rect.right() - EDGE, "⚠", table.nans[r], t.nan_vermilion);
}
