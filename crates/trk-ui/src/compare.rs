//! Screen 4: what separates several runs, and where they part.

use crate::{
    app::Cx,
    gpu::curves::{Curves, Shape as CurveShape, Source, Stroke as Curve},
    paint::{self, Bar, Side, Spans, place, vline},
    plot::{self, Axes, Move, Slot},
    run::cell,
    theme::{WireframeTheme, font, size},
};
use eframe::{
    egui::{
        self, Align2, Area, Color32, CursorIcon, Frame, Id, Order, Pos2, Rect, Sense, Stroke, StrokeKind, Ui, pos2,
        vec2,
    },
    egui_wgpu::Callback,
};
use egui_extras::{Column, TableBuilder};
use std::sync::Arc;
use trk_core::filter;
use trk_viz_scene::{
    Scene, Session, Viewport,
    axis::tick_label,
    compare::{self, Axis, Delta, Diff, MOST, Pairs, Panel, letter},
    format,
    link::Align,
    panels::{Strip, YRange, center},
    session::Versus,
};

/// Share of the screen the configuration takes at most, and its whole-point `REM` limits.
const CONFIG: f32 = 0.22;
const CONFIG_HEIGHT: std::ops::RangeInclusive<f32> = 119.0..=206.0;
const TITLE: f32 = size::TREE_ROW;
const HEADER: f32 = size::TABLE_HEADER;
const ROW: f32 = size::TREE_ROW;
const KEY: f32 = 238.0;
/// Share of a cell's plots that the difference takes.
const DELTA: f32 = 0.26;
/// Where labels of vertical lines start below the plot's top, and how far a second one gives way.
const LABELS: f32 = 16.0;
const ASIDE: f32 = 14.0;
/// Lines closer together than this have labels that would touch.
const CLOSE: f32 = 40.0;

pub fn show(cx: &mut Cx<'_>, ui: &mut Ui) {
    let t = cx.t;
    let versus = cx.session.versus();
    egui::CentralPanel::default().frame(Frame::new().fill(t.bg_canvas)).show(ui, |ui| {
        let all = ui.max_rect();
        let bar = Rect::from_min_size(all.min, vec2(all.width(), size::TOOLBAR));
        ui.painter().rect_filled(bar, 0.0, t.bg_panel);
        paint::hline(ui.painter(), all.left()..=all.right(), bar.bottom() - 1.0, t.hairline);
        controls(cx, ui, versus.as_deref(), bar);
        let rest = Rect::from_min_max(pos2(all.left(), bar.bottom()), all.max);
        let Some(v) = versus else {
            let failed = cx.session.problem(cx.time).is_some();
            let note = match cx.session.runs().map(|r| r.len()) {
                Some(0 | 1) => "comparing takes two runs; this project has fewer",
                // The strip above says what is wrong.
                _ if failed => "",
                _ => "fetching runs…",
            };
            let line = Rect::from_min_size(rest.min + vec2(size::PAD, 0.0), vec2(rest.width(), HEADER));
            place(ui.painter(), line, Align2::LEFT_CENTER, Spans::new(note, font::mono(), t.ink_muted));
            return;
        };
        let rows = if cx.scene.compare.all_keys { v.diff.rows.len() } else { v.diff.changed.len() };
        let height = if cx.scene.compare.config {
            let wanted = TITLE + HEADER + ROW * rows.max(1) as f32 + 2.0;
            // Of the whole screen: the SQL drawer takes its room from the plots.
            let workspace = ui.ctx().content_rect().height() - cx.m.top_bar - crate::chrome::footer_height(cx);
            wanted.min(workspace * CONFIG).clamp(*CONFIG_HEIGHT.start(), *CONFIG_HEIGHT.end()).round()
        } else {
            TITLE
        };
        let top = Rect::from_min_size(rest.min, vec2(rest.width(), height));
        config(cx, ui, &v, top);
        paint::hline(ui.painter(), all.left()..=all.right(), top.bottom() - 1.0, t.hairline);
        grid(cx, ui, &v, Rect::from_min_max(pos2(all.left(), top.bottom()), all.max));
    });
}

// ------------------------------------------------------------------------------------ control bar

fn controls(cx: &mut Cx<'_>, ui: &mut Ui, versus: Option<&Versus>, r: Rect) {
    let t = cx.t;
    let mut bar = Bar::new(ui, t, r);
    let ink = |on: bool| if on { t.ink_primary } else { t.ink_secondary };

    // The right side first: names give way to it.
    let on = cx.scene.compare.delta;
    if bar.segments(Side::Right, "delta strips", &[((), Spans::new("Δ Strip", font::ui(), ink(on)))], |_| on).is_some()
    {
        cx.scene.compare.delta = !on;
    }
    bar.gap(Side::Right, 8.0);
    let all = cx.scene.compare.all_keys;
    let count = versus.map_or("…".into(), |v| v.diff.changed.len().to_string());
    let items = [
        (false, Spans::new(format!("Changed ({count})"), font::ui(), ink(!all))),
        (true, Spans::new("All", font::ui(), ink(all))),
    ];
    if let Some(v) = bar.segments(Side::Right, "keys", &items, |v| v == all) {
        cx.scene.compare.all_keys = v;
        cx.scene.compare.config = true;
    }
    bar.gap(Side::Right, 8.0);
    let runs = versus.map_or(&[][..], |v| &v.runs);
    let now = if runs.is_empty() { cx.scene.compare.align } else { Axis::new(cx.scene.compare.align, runs).align };
    let items = [(Align::Step, "Step"), (Align::Fork, "Fork Δ=0"), (Align::Tokens, "Tokens")].map(|(a, name)| {
        let possible = runs.is_empty() || compare::allows(a, runs);
        (a, Spans::new(name, font::ui(), if possible { ink(a == now) } else { t.ink_muted }))
    });
    if let Some(a) = bar.segments(Side::Right, "align", &items, |a| a == now) {
        align(cx, runs, a);
    }
    bar.gap(Side::Right, 6.0);
    bar.text(Side::Right, Spans::new("Align", font::small(), t.ink_muted));
    bar.gap(Side::Right, 10.0);

    let names = cx.scene.compare.runs.clone();
    let add = 46.0;
    let most = (bar.room() - if names.len() < MOST { add } else { 0.0 }) / names.len().max(1) as f32 - 6.0;
    let (mut promoted, mut removed) = (None, None);
    for (i, name) in names.iter().enumerate() {
        let text = Spans::new(format!("{}: ", letter(i)), font::mono(), t.ink_secondary).then(
            name,
            font::mono(),
            t.ink_primary,
        );
        let text = if i == 0 { text.then(" (base)", font::mono(), t.ink_muted) } else { text };
        let close = if names.len() > 2 { 14.0 } else { 0.0 };
        let around = 6.0 + 6.0 + 5.0 + 6.0 + close;
        let wanted = text.clone().galley(bar.ui.painter()).size().x.ceil() + around;
        let Some(r) = bar.take(Side::Left, wanted.min(most)) else { break };
        let face = Rect::from_min_max(pos2(r.left(), r.top() + 3.0), pos2(r.right(), r.bottom() - 4.0));
        let response = bar.ui.interact(face, bar.ui.scope_id().with(("run", i)), Sense::click());
        let p = bar.ui.painter();
        if response.hovered() && i > 0 {
            p.rect_filled(face, crate::theme::radius::CONTROL, t.bg_hover);
        }
        p.rect_stroke(face, crate::theme::radius::CONTROL, Stroke::new(1.0, t.hairline), StrokeKind::Inside);
        p.rect_filled(square(face.left() + 6.0, face.center().y), 0.0, t.series[i]);
        let inner = Rect::from_min_max(pos2(face.left() + 17.0, face.top()), face.max - vec2(5.0 + close, 0.0));
        place(p, inner, Align2::LEFT_CENTER, text);
        if close > 0.0 {
            let x = Rect::from_min_max(pos2(face.right() - 16.0, face.top()), face.max);
            let hit = bar.ui.interact(x, bar.ui.scope_id().with(("remove", i)), Sense::click());
            let ink = if hit.hovered() { t.ink_primary } else { t.ink_muted };
            place(bar.ui.painter(), x, Align2::CENTER_CENTER, Spans::new("×", font::mono(), ink));
            if hit.on_hover_cursor(CursorIcon::PointingHand).clicked() {
                removed = Some(i);
            }
        }
        let tip =
            if i == 0 { format!("{name}\nthe baseline") } else { format!("{name}\nclick: make it the baseline A") };
        let response = if i > 0 { response.on_hover_cursor(CursorIcon::PointingHand) } else { response };
        if response.on_hover_text(tip).clicked() && i > 0 {
            promoted = Some(i);
        }
        bar.gap(Side::Left, 6.0);
    }
    if let Some(i) = removed {
        cx.scene.compare.remove(i);
    } else if let Some(i) = promoted {
        cx.scene.compare.promote(i);
    }
    if names.len() >= MOST {
        cx.local.add_run = None;
        return;
    }
    let Some(button) =
        bar.chip(Side::Left, "add run", Spans::new("+Run", font::small(), t.ink_secondary), cx.local.add_run.is_some())
    else {
        return;
    };
    if button.clicked() {
        cx.local.add_run = if cx.local.add_run.is_some() { None } else { Some((String::new(), true)) };
    }
    if cx.local.add_run.is_some() {
        add_run(cx, ui, button.rect.left_bottom(), button.clicked());
    }
}

/// A filter field with the runs it finds.
fn add_run(cx: &mut Cx<'_>, ui: &Ui, at: Pos2, just_opened: bool) {
    let t = cx.t;
    let Some((mut text, fresh)) = cx.local.add_run.clone() else { return };
    let words: Vec<String> = text.split_whitespace().map(str::to_lowercase).collect();
    let mut found: Vec<(String, String)> = vec![];
    if let Some(table) = cx.session.runs() {
        let order = table.order(&Default::default()).unwrap_or_default().into_iter().map(|r| r as usize);
        let fits = |r: &usize| {
            let name = table.name(*r);
            words.iter().all(|w| filter::contains(name, w)) && !cx.scene.compare.runs.iter().any(|n| n == name)
        };
        let note = |r: usize| table.text("group", r).unwrap_or_default().to_owned();
        found.extend(order.filter(fits).take(8).map(|r| (table.name(r).to_owned(), note(r))));
    }
    let head_h = size::TOP_BAR + 4.0;
    let row_h = size::TREE_ROW;
    let screen = ui.ctx().content_rect();
    let fit = ((screen.bottom() - at.round().y - head_h - 4.0 - cx.m.pad_sm) / row_h).floor().max(1.0) as usize;
    found.truncate(8.min(fit));
    let r = Rect::from_min_size(at.round(), vec2(320.0, head_h + row_h * found.len().max(1) as f32 + 4.0));
    let mut picked = cx.keys.enter.then(|| found.first().map(|f| f.0.clone())).flatten();
    Area::new(Id::unique("add run")).order(Order::Foreground).fixed_pos(r.min).show(ui.ctx(), |ui| {
        ui.allocate_rect(r, Sense::click());
        paint::box_(ui.painter(), t, r);
        let field = Rect::from_min_size(r.min + vec2(5.0, 5.0), vec2(r.width() - 10.0, row_h));
        paint::input(ui, t, field, Id::unique("add run input"), &mut text, "run name…", fresh);
        for (i, (name, note)) in found.iter().enumerate() {
            let line = Rect::from_min_size(r.min + vec2(1.0, head_h + row_h * i as f32), vec2(r.width() - 2.0, row_h));
            let response =
                ui.interact(line, ui.scope_id().with(i), Sense::click()).on_hover_cursor(CursorIcon::PointingHand);
            if response.hovered() {
                ui.painter().rect_filled(line, 0.0, t.bg_hover);
            }
            let inner = line.shrink2(vec2(9.0, 0.0));
            place(ui.painter(), inner, Align2::LEFT_CENTER, Spans::new(name, font::mono(), t.ink_primary));
            place(ui.painter(), inner, Align2::RIGHT_CENTER, Spans::new(note, font::tick(), t.ink_secondary));
            if response.clicked() {
                picked = Some(name.clone());
            }
        }
        if found.is_empty() {
            let line = Rect::from_min_size(r.min + vec2(10.0, head_h), vec2(300.0, row_h));
            place(ui.painter(), line, Align2::LEFT_CENTER, Spans::new("nothing matches", font::mono(), t.ink_muted));
        }
    });
    let outside = ui.input(|i| i.pointer.any_click() && i.pointer.interact_pos().is_some_and(|p| !r.contains(p)));
    if let Some(name) = picked {
        cx.scene.compare.add(&name);
        cx.local.add_run = None;
    } else if outside && !just_opened {
        cx.local.add_run = None;
    } else {
        cx.local.add_run = Some((text, false));
    }
}

/// Lines the runs up another way, or says why not.
fn align(cx: &mut Cx<'_>, runs: &[Arc<trk_core::api::RunDetail>], a: Align) {
    if runs.is_empty() || compare::allows(a, runs) {
        cx.scene.compare.align = a;
    } else {
        let why = if a == Align::Fork { "these runs share no history" } else { "no token budget in the config" };
        cx.local.toast = Some((why.into(), cx.time + 2.5));
    }
}

/// The next alignment these runs allow.
pub fn cycle(scene: &mut Scene, session: &mut Session) {
    let Some(v) = session.versus() else { return };
    let c = &mut scene.compare;
    // From what is shown, which is not always what was asked for.
    c.align = Axis::new(c.align, &v.runs).align;
    for _ in 0..3 {
        c.cycle_align();
        if compare::allows(c.align, &v.runs) {
            return;
        }
    }
}

fn square(left: f32, middle: f32) -> Rect {
    Rect::from_center_size(pos2(left + 3.0, middle), vec2(6.0, 6.0))
}

// ----------------------------------------------------------------------------------------- config

fn config(cx: &mut Cx<'_>, ui: &mut Ui, v: &Versus, r: Rect) {
    let t = cx.t;
    let Diff { rows, changed } = &v.diff;
    let open = cx.scene.compare.config;
    let head = Rect::from_min_size(r.min, vec2(r.width(), TITLE));
    ui.painter().rect_filled(head, 0.0, t.bg_panel);
    let mut bar = Bar::new(ui, t, head);
    let count = format!(" ({} / {} keys differ)", changed.len(), format::steps(rows.len() as i64));
    let title = Spans::new("CONFIG DIFF", font::small(), t.ink_primary).then(count, font::footer(), t.ink_secondary);
    bar.text(Side::Left, title);
    let label = if open { "Hide (c)" } else { "Show (c)" };
    if bar
        .chip(Side::Right, "config", Spans::new(label, font::tick(), t.ink_secondary), open)
        .is_some_and(|r| r.clicked())
    {
        cx.scene.compare.config = !open;
    }
    if !open {
        return;
    }
    paint::hline(ui.painter(), r.left()..=r.right(), head.bottom() - 1.0, t.hairline);
    let shown: Vec<usize> = if cx.scene.compare.all_keys { (0..rows.len()).collect() } else { changed.clone() };
    let body = Rect::from_min_max(pos2(r.left(), head.bottom()), r.max - vec2(0.0, 1.0));
    let room = ((body.height() - HEADER + 0.5) / ROW).floor().max(1.0) * ROW;
    let mut inner = ui.new_child(egui::UiBuilder::new().max_rect(body));
    let mut builder = TableBuilder::new(&mut inner)
        .striped(true)
        .sense(Sense::hover())
        .auto_shrink(false)
        .min_scrolled_height(0.0)
        .max_scroll_height(room)
        .column(Column::exact(KEY));
    for _ in &v.runs {
        builder = builder.column(Column::remainder().at_least(120.0).clip(true));
    }
    let pad = |r: Rect| r.shrink2(vec2(size::PAD, 0.0));
    let mono = |s: &str, c| Spans::new(s, font::footer(), c);
    let mut edges = vec![];
    builder
        .header(HEADER, |mut row| {
            row.col(|ui| {
                let at = ui.max_rect();
                place(ui.painter(), pad(at), Align2::LEFT_CENTER, Spans::new("KEY", font::small(), t.ink_secondary));
                paint::hline(ui.painter(), body.left()..=body.right(), at.bottom() - 1.0, t.hairline);
            });
            for (i, d) in v.runs.iter().enumerate() {
                row.col(|ui| {
                    let at = ui.max_rect();
                    edges.push(at.left());
                    ui.painter().rect_filled(square(at.left() + 8.0, at.center().y), 0.0, t.series[i]);
                    let name = mono(&format!("{}: ", letter(i)), t.ink_secondary).then(
                        &d.run.name,
                        font::footer(),
                        t.ink_primary,
                    );
                    let name = if i == 0 { name.then(" (base)", font::footer(), t.ink_muted) } else { name };
                    let text = Rect::from_min_max(pos2(at.left() + 19.0, at.top()), at.max - vec2(size::PAD, 0.0));
                    place(ui.painter(), text, Align2::LEFT_CENTER, name);
                });
            }
        })
        .body(|b| {
            b.rows(ROW, shown.len(), |mut row| {
                let r = &rows[shown[row.index()]];
                row.col(|ui| {
                    let ink = if r.differs { t.ink_secondary } else { t.ink_muted };
                    place(ui.painter(), pad(ui.max_rect()), Align2::LEFT_CENTER, mono(&r.key, ink));
                })
                .1
                .on_hover_text(&r.key);
                for (i, c) in r.cells.iter().enumerate() {
                    let cell = row.col(|ui| {
                        let at = ui.max_rect();
                        if c.differs {
                            let tick = Rect::from_min_size(at.min + vec2(1.0, 3.0), vec2(2.0, at.height() - 6.0));
                            ui.painter().rect_filled(tick, 0.0, t.series[i]);
                        }
                        let ink = if c.differs { t.ink_primary } else { t.ink_secondary };
                        let mut text = mono(&c.text, ink);
                        if let Some(change) = &c.change {
                            text = text.then(format!("  {change}"), font::footer(), t.spike_amber);
                        }
                        let at = Rect::from_min_max(pos2(at.left() + 8.0, at.top()), at.max - vec2(size::PAD, 0.0));
                        place(ui.painter(), at, Align2::LEFT_CENTER, text);
                    });
                    if c.text.len() > 40 {
                        cell.1.on_hover_text(&c.text);
                    }
                }
            });
        });
    let bottom = body.top() + HEADER + (ROW * shown.len() as f32).min(room);
    for x in edges {
        vline(ui.painter(), x, body.top()..=bottom.min(body.bottom()), t.hairline);
    }
    if shown.is_empty() {
        let line = Rect::from_min_size(pos2(r.left(), body.top() + HEADER), vec2(r.width(), ROW));
        let text = format!("0 / {} config keys differ (identical config)", format::steps(rows.len() as i64));
        place(ui.painter(), line, Align2::CENTER_CENTER, mono(&text, t.ink_muted));
        paint::hline(ui.painter(), r.left()..=r.right(), line.bottom(), t.hairline);
    }
}

// ------------------------------------------------------------------------------------------- plots

/// A cell's plot and the strip of differences below it, which share the axis.
fn areas(cell: Rect, delta: bool) -> (Rect, Option<Rect>) {
    let all = plot::area(cell);
    if !delta {
        return (all, None);
    }
    let split = (all.bottom() - all.height() * DELTA).round();
    (
        Rect::from_min_max(all.min, pos2(all.right(), split)),
        Some(Rect::from_min_max(pos2(all.left(), split + 1.0), all.max)),
    )
}

fn grid(cx: &mut Cx<'_>, ui: &mut Ui, v: &Versus, grid: Rect) {
    let t = cx.t;
    let axis = Axis::new(cx.scene.compare.align, &v.runs);
    let view = cx.scene.compare.viewport(&axis);
    let cells: Vec<Rect> = (0..6).map(|i| cell(grid, i)).collect();
    // Before anything is drawn, so all plots show the same step in the same frame.
    let mut plots = cells.iter().take(v.panels.len()).map(|c| plot::area(*c));
    let over = plots.find(|a| ui.rect_contains_pointer(*a)).zip(ui.input(|i| i.pointer.interact_pos()));
    cx.scene.point_at(over.map(|(rect, p)| Axes { rect, v: view }.step(p.x)));
    let mut moves = vec![];
    for (i, (p, cell)) in v.panels.iter().zip(&cells).enumerate() {
        // Its own ids, by the place of the plot.
        let ui = &mut ui.new_child(egui::UiBuilder::new().id_salt(("plot", i)));
        moves.extend(panel(cx, ui, v, &axis, p, *cell));
    }
    for m in moves {
        match m {
            Move::Zoom(step, factor) => cx.scene.compare.zoom_at(step, factor, &axis),
            Move::Pan(steps) => cx.scene.compare.pan(steps, &axis),
            Move::To(v) => cx.scene.compare.zoom_to(v, &axis),
            Move::Reset => cx.scene.compare.reset_zoom(),
        }
    }
    if v.panels.is_empty() {
        let note = Spans::new("no scalar metrics logged yet", font::small(), t.ink_muted);
        place(ui.painter(), grid, Align2::CENTER_CENTER, note);
    }
    for x in [cells[1].left(), cells[2].left()] {
        vline(ui.painter(), x - 1.0, grid.y_range().into(), t.hairline);
    }
    paint::hline(ui.painter(), grid.left()..=grid.right(), cells[3].top() - 1.0, t.hairline);
}

/// A vertical line and what it marks.
struct Line {
    at: f64,
    text: String,
    /// Dash and gap; solid without.
    dash: Option<(f32, f32)>,
}

fn panel(cx: &mut Cx<'_>, ui: &mut Ui, v: &Versus, axis: &Axis, p: &Panel, cell: Rect) -> Vec<Move> {
    let t = cx.t;
    let view = cx.scene.compare.viewport(axis);
    let painter = ui.painter_at(cell);
    let (over, under) = areas(cell, cx.scene.compare.delta);
    let axes = Axes { rect: paint::snap_rect(&painter, over), v: view };
    let below = under.map(|r| Axes { rect: paint::snap_rect(&painter, r), v: view });
    let whole = Axes { rect: axes.rect.union(below.map_or(axes.rect, |b| b.rect)), v: view };
    let r = ui.interact(whole.rect, ui.scope_id().with(("compare", &p.name)), Sense::click_and_drag());

    paint::hline(&painter, cell.left()..=cell.right(), cell.top() + size::PLOT_HEADER, t.hairline);
    plot::x_ticks(&painter, t, whole, cell, 0.0, axis.ticks(view, 5));
    vline(&painter, whole.rect.left() - 1.0, whole.rect.y_range().into(), t.hairline);
    paint::hline(&painter, whole.rect.left()..=whole.rect.right(), whole.rect.bottom(), t.hairline);

    let strips: Vec<Option<Arc<Strip>>> = (0..v.runs.len()).map(|i| cx.session.side_strip(axis, i, p, view)).collect();
    let name = Spans::new(&p.name, font::mono(), t.ink_primary);
    if strips.iter().all(Option::is_none) {
        let note = if cx.session.is_loading() { "fetching…" } else { "no samples" };
        plot::title(&painter, t, cell, None, name, &[], Some(note));
        return plot::moves(cx, ui, &r, whole);
    }

    // One value axis for all runs.
    let mut range: Option<YRange> = None;
    for (i, s) in strips.iter().enumerate() {
        let Some(s) = s else { continue };
        let own = axis.own(i, view);
        if s.visible(own).is_empty() {
            continue;
        }
        let y = YRange::of(s, own, s.width == 1 || own.span() <= 2048.0, false);
        range = Some(match range {
            Some(r) => {
                YRange { lo: r.lo.min(y.lo), hi: r.hi.max(y.hi), nonnegative: r.nonnegative && y.nonnegative, ..r }
            }
            None => y,
        });
    }
    let range = range.unwrap_or(YRange { lo: 0.0, hi: 1.0, above: vec![], nonnegative: true });
    let y = |value: f64| axes.rect.bottom() - range.fraction(value) as f32 * axes.rect.height();
    let (values, apart) = range.ticks(4);
    plot::y_axis(&painter, t, axes.rect, cell.left(), values.into_iter().map(|v| (y(v), tick_label(v, apart))));

    // Vertical lines run through both panes: below the data, and labeled above it.
    let mut lines = vec![];
    if let Some(f) = axis.fork {
        let (text, dash) = match axis.align {
            Align::Fork => ("Δ=0".to_owned(), None),
            _ => (format!("fork@{}", axis.read(f as f64)), Some((2.0, 2.0))),
        };
        lines.push(Line { at: f as f64, text, dash });
    }
    let parted = cx.session.divergence(v, 1, p);
    if let Some(s) = parted {
        lines.push(Line { at: s as f64, text: format!("div@{}", axis.read(s as f64)), dash: Some((4.0, 3.0)) });
    }
    let plot = ui.painter_at(axes.rect);
    let both = ui.painter_at(whole.rect);
    for l in lines.iter().filter(|l| view.contains(l.at)) {
        let (x, y) = (whole.x(l.at), whole.rect.y_range().into());
        match l.dash {
            Some((dash, gap)) => paint::vdash(&both, x, y, dash, gap, t.annotation_cyan),
            None => vline(&both, x, y, t.annotation_cyan),
        }
    }

    for (i, s) in strips.iter().enumerate() {
        if let Some(s) = s {
            curve(cx, ui, axis, i, s, axes, &range);
        }
    }
    // Single samples as dots, once they are far enough apart to tell.
    for (i, s) in strips.iter().enumerate() {
        let Some(s) = s else { continue };
        let shown = s.visible(axis.own(i, view));
        if !shown.is_empty() && axes.rect.width() / shown.len() as f32 > 10.0 {
            for row in s.rows[shown].iter().filter(|r| !r.median.is_nan()) {
                let x = axes.x(axis.place(i, center(row.bucket, s.width)));
                plot.circle_filled(pos2(x, y(row.median)), 1.75, t.series[i]);
            }
        }
    }
    spikes(cx, &plot, axis, axes, p, v.runs.len(), &range);

    let deltas: Vec<Option<Arc<Delta>>> = (1..v.runs.len()).map(|i| cx.session.side_delta(axis, i, p, view)).collect();
    if let Some(b) = below {
        differences(cx, ui, &painter, cell, b, p, &deltas);
    }
    label_lines(&plot, t, axes, &lines, |r| {
        let r = r.expand(2.0);
        let part = Viewport::new(axes.step(r.left()), axes.step(r.right()));
        let under = |(i, s): (usize, &Option<Arc<Strip>>)| {
            let Some(s) = s else { return 0 };
            // With a neighbor on each side: a line crosses what none of its points is in.
            let inside = s.visible(axis.own(i, part));
            let rows = &s.rows[inside.start.saturating_sub(1)..(inside.end + 1).min(s.rows.len())];
            let points = rows.iter().filter(|r| !r.median.is_nan());
            let points = points.map(|r| pos2(axes.x(axis.place(i, center(r.bucket, s.width))), y(r.median)));
            crossings(r, points)
        };
        strips.iter().enumerate().map(under).sum()
    });
    plot::draw_brush(cx, &both, whole, r.dragged());

    let slots = readout(cx, axis, p, &strips, &deltas, view, &range);
    let slots = fit(&painter, cell, name.clone().galley(&painter).size().x, slots);
    plot::title(&painter, t, cell, None, name, &slots, None);
    plot::moves(cx, ui, &r, whole)
}

fn curve(cx: &Cx<'_>, ui: &Ui, axis: &Axis, run: usize, strip: &Arc<Strip>, axes: Axes, range: &YRange) {
    let t = cx.t;
    let ppp = ui.ctx().pixels_per_point();
    let color = t.series[run % 8];
    let stroke =
        |shape, color: Color32, width: f32| Curve { shape, vertices: None, color, spike: color, width: width * ppp };
    let fill = t.band_fill(run, true);
    let strokes = vec![stroke(CurveShape::Fill, fill, 0.0), stroke(CurveShape::Line, color, 1.5)];
    ui.painter().add(Callback::new_paint_callback(
        axes.rect,
        Curves {
            id: Curves::place(ui, ("side", run)),
            frame: cx.frame,
            policy: cx.scene.compute,
            repeat: cx.repeat,
            source: Source::Band(strip.clone()),
            viewport: axis.own(run, axes.v),
            range: (range.lo, range.hi),
            size: [axes.rect.width() * ppp, axes.rect.height() * ppp],
            strokes,
        },
    ));
}

/// `▲` along the top, once for runs that share a spike, and how high it goes beyond the axis.
fn spikes(cx: &Cx<'_>, plot: &egui::Painter, axis: &Axis, axes: Axes, p: &Panel, runs: usize, range: &YRange) {
    let t = cx.t;
    let mut seen: Vec<(f32, f64)> = vec![];
    debug_assert!(runs <= p.metrics.len());
    for (i, metric) in p.metrics.iter().copied().enumerate().take(runs) {
        let hits = cx.session.side_hits(i).iter().filter(|h| Some(h.metric) == metric && !h.is_nan);
        seen.extend(hits.map(|h| (axes.x(axis.place(i, h.step as f64)), h.value)));
    }
    seen.retain(|s| axes.rect.x_range().contains(s.0));
    seen.sort_by(|a, b| b.1.total_cmp(&a.1));
    let y = axes.rect.top() + 11.0;
    let mut placed: Vec<f32> = vec![];
    for (x, value) in seen {
        if placed.iter().any(|p| (p - x).abs() < 1.0) {
            continue;
        }
        paint::triangle(plot, pos2(x, y), 6.0, t.spike_amber);
        let galley = Spans::new(format::short(value), font::tick(), t.spike_amber).galley(plot);
        let left = if x - 6.0 - galley.size().x > axes.rect.left() { x - 6.0 - galley.size().x } else { x + 6.0 };
        if value > range.hi && !placed.iter().any(|p| (p - x).abs() < galley.size().x + 14.0) {
            plot.galley(paint::snap(plot, pos2(left, y - galley.size().y / 2.0)), galley, Color32::PLACEHOLDER);
        }
        placed.push(x);
    }
}

/// How many pieces of the line through `points` run through `r`.
fn crossings(r: Rect, points: impl Iterator<Item = Pos2>) -> usize {
    let mut before: Option<Pos2> = None;
    let mut n = 0;
    for b in points {
        let a = before.replace(b).unwrap_or(b);
        let at = |x: f32| a.y + (b.y - a.y) * (x - a.x) / (b.x - a.x);
        let (left, right) = (a.x.max(r.left()), b.x.min(r.right()));
        if left <= right {
            let (y0, y1) = if b.x > a.x { (at(left), at(right)) } else { (a.y, b.y) };
            n += usize::from(y0.min(y1) <= r.bottom() && y0.max(y1) >= r.top());
        }
    }
    n
}

/// The labels of the vertical lines, below the header and clear of each other: the fork's on the
/// left, where its history is, and the divergence's on the right, where it leads. Where a curve is
/// in the way they move down.
fn label_lines(
    plot: &egui::Painter,
    t: &WireframeTheme,
    axes: Axes,
    lines: &[Line],
    covers: impl Fn(Rect) -> usize + Copy,
) {
    let mut taken = vec![];
    let mut last: Option<f32> = None;
    for (i, l) in lines.iter().enumerate().filter(|(_, l)| axes.v.contains(l.at)) {
        let text = Spans::new(&l.text, font::tick(), t.annotation_cyan);
        let (x, w) = (axes.x(l.at), text.clone().galley(plot).size().x);
        let near = last.is_some_and(|other| (x - other).abs() < CLOSE);
        last = Some(x);
        let y = axes.rect.top() + LABELS + if near { ASIDE } else { 0.0 };
        let (left, right) = (x - 4.0 - w, x + 5.0);
        let inside = |at: &f32| *at >= axes.rect.left() + 1.0 && at + w <= axes.rect.right() - 1.0;
        let sides = if i == 0 { [left, right] } else { [right, left] };
        let rows = (0..).map(|i| y + ASIDE * i as f32).take_while(|y| y + ASIDE <= axes.rect.bottom());
        let spots = rows.flat_map(|y| sides.map(|x| pos2(x, y))).filter(|p| inside(&p.x));
        plot::label(plot, t, text, spots, &mut taken, |r| {
            let others = lines.iter().enumerate().filter(|(k, l)| *k != i && r.x_range().contains(axes.x(l.at)));
            covers(r) + others.count()
        });
    }
}

/// `B − A`, green where that is better. The curve and its area are the `compare_delta` kernel's.
fn differences(
    cx: &Cx<'_>,
    ui: &Ui,
    painter: &egui::Painter,
    cell: Rect,
    axes: Axes,
    p: &Panel,
    deltas: &[Option<Arc<Delta>>],
) {
    let t = cx.t;
    let ppp = ui.ctx().pixels_per_point();
    let pane = axes.rect;
    paint::hline(painter, cell.left()..=cell.right(), pane.top() - 1.0, t.hairline);
    let pixels = pane.width() as usize;
    let pairs: Vec<Option<&Arc<Pairs>>> = deltas.iter().map(|d| Some(d.as_ref()?.pairs(axes.v, pixels))).collect();
    let inside = || {
        let shown = pairs.iter().flatten().flat_map(|p| &p.points[p.visible(axes.v)]);
        shown.filter(|p| axes.v.contains(p.0)).map(|p| p.1)
    };
    let (lo, hi) = compare::delta_range(inside());
    let y = |v: f64| pane.bottom() - ((v - lo) / (hi - lo)) as f32 * pane.height();
    let zero = paint::snap(painter, pos2(pane.left(), y(0.0))).y;

    let plot = painter.with_clip_rect(pane);
    paint::hline(&plot, pane.left()..=pane.right(), zero, t.hairline);
    let flat = inside().all(|d| d == 0.0 || d.is_nan());
    let (mut values, apart) = trk_viz_scene::axis::ticks(lo, hi, 3);
    values.retain(|v| !flat && v.abs() > apart * 0.5);
    let label = |v: f64| format!("{}{}", if v > 0.0 { "+" } else { "" }, tick_label(v, apart));
    // Zero first: whatever else is too close to it goes without a label.
    let mut ticks = vec![(zero, "0".to_owned())];
    for v in values {
        if ticks.iter().all(|t| (t.0 - y(v)).abs() >= 12.0) {
            ticks.push((y(v), label(v)));
        }
    }
    plot::y_axis(painter, t, pane, cell.left(), ticks);

    let tint = |up: bool| match compare::improves(p.goal, if up { 1.0 } else { -1.0 }) {
        Some(true) => t.healthy_green,
        Some(false) => t.nan_vermilion,
        None => t.ink_secondary,
    };
    let stroke = |shape, color, width: f32| Curve { shape, vertices: None, color, spike: color, width: width * ppp };
    // The first row of pixels below zero.
    let row = ((zero - pane.top()) * ppp).round().max(0.0) as u32;
    for (i, pairs) in pairs.iter().enumerate().rev() {
        let Some(pairs) = pairs.filter(|p| !p.points.is_empty()) else { continue };
        // Only the first is about better or worse. The others keep their runs' colors.
        let strokes = if i > 0 {
            vec![stroke(CurveShape::Line, t.series[i + 1], 1.0)]
        } else {
            vec![
                stroke(CurveShape::Above(row), tint(true).gamma_multiply(0.16), 0.0),
                stroke(CurveShape::Below(row), tint(false).gamma_multiply(0.16), 0.0),
                stroke(CurveShape::Line, t.ink_secondary, 1.25),
            ]
        };
        plot.add(Callback::new_paint_callback(
            pane,
            Curves {
                id: Curves::place(ui, ("difference", i)),
                frame: cx.frame,
                policy: cx.scene.compute,
                repeat: cx.repeat,
                source: Source::Difference(Arc::clone(pairs), compare::direction(p.goal)),
                viewport: axes.v,
                range: (lo, hi),
                size: [pane.width() * ppp, pane.height() * ppp],
                strokes,
            },
        ));
    }
}

/// The numbers under the crosshair, or the last ones A and B both have.
fn readout(
    cx: &Cx<'_>,
    axis: &Axis,
    p: &Panel,
    strips: &[Option<Arc<Strip>>],
    deltas: &[Option<Arc<Delta>>],
    view: Viewport,
    range: &YRange,
) -> Vec<Slot> {
    let t = cx.t;
    let cursor = cx.scene.cursor.filter(|s| view.contains(*s));
    let end = |i: usize, s: &Strip| {
        let last = s.rows[s.visible(axis.own(i, view))].iter().rev().find(|r| !r.median.is_nan())?;
        Some(axis.place(i, (last.bucket + s.width - 1) as f64))
    };
    let ends = |n| strips.iter().enumerate().take(n).filter_map(|(i, s)| end(i, s.as_deref()?)).reduce(f64::min);
    // The runs after B may have ended long before: they give way.
    let Some(mut at) = cursor.or_else(|| ends(2)).or_else(|| ends(MOST)) else { return vec![] };
    // A, B and the difference are of one sample. Where B has nothing to put beside A there is none.
    let delta = deltas.first().and_then(|d| d.as_deref());
    let mut pair = delta.and_then(|d| d.at(axis.own_step(0, at)));
    if cursor.is_none()
        && pair.is_none()
        && let Some(s) = delta.and_then(|d| d.last(axis.own(0, view)))
    {
        (at, pair) = (axis.place(0, s.step), Some(s));
    }
    let digits = [range.lo, range.hi].map(|v| format::value(v).len()).into_iter().max().unwrap_or(6).clamp(6, 9);
    let slot = |label, text: String, chars: usize, color, swatch| Slot {
        label,
        chars: chars.max(text.chars().count()),
        text,
        color,
        swatch,
    };
    let mut out = vec![slot("", axis.read(at), axis.widest(), t.ink_primary, None)];
    for (i, s) in strips.iter().enumerate() {
        // The sample at or before the crosshair, as long as the run got that far.
        let own = axis.own_step(i, at);
        let row = s.as_deref().and_then(|s| {
            let r = s.at(own).filter(|r| r.bucket as f64 <= own)?;
            let done = s.rows.last().is_some_and(|l| r.bucket == l.bucket) && own >= (r.bucket + s.width) as f64;
            let sparse = s.rows.len() as i64 * s.width * 2 < s.rows.last()?.bucket - s.rows.first()?.bucket;
            (!done || sparse || cursor.is_none()).then_some(r.median)
        });
        if i == 0 && row.is_none() {
            pair = None;
        }
        let (row, mark) = match (i, pair) {
            (0, Some(p)) => (Some(p.a), ""),
            // Not a sample of B's own, but between two.
            (1, Some(p)) => (Some(p.b), if p.interpolated { "~" } else { "" }),
            _ => (row, ""),
        };
        let (text, ink) = match row {
            Some(v) if v.is_nan() => ("NaN".into(), t.nan_vermilion),
            Some(v) => (format!("{mark}{}", format::value(v)), t.ink_primary),
            None => ("—".into(), t.ink_muted),
        };
        out.push(slot(["A ", "B ", "C ", "D ", "E "][i], text, digits + usize::from(i == 1), ink, Some(t.series[i])));
    }
    let (text, ink) = match pair {
        Some(s) => {
            let ink = match compare::improves(p.goal, s.delta()) {
                Some(true) => t.healthy_green,
                Some(false) => t.nan_vermilion,
                None => t.ink_secondary,
            };
            (format::difference(s.delta(), s.a), ink)
        }
        None => ("—".into(), t.ink_muted),
    };
    out.push(slot("Δ ", text, digits + 1, ink, None));
    out
}

/// Leaves out the runs after B, last first, until the rest fits beside the name.
fn fit(painter: &egui::Painter, cell: Rect, name: f32, mut slots: Vec<Slot>) -> Vec<Slot> {
    let room = plot::room(cell, name) + 12.0;
    // Position, A, B and the difference always stay.
    while slots.len() > 4 && plot::width(painter, &slots) > room {
        slots.remove(slots.len() - 2);
    }
    slots
}

/// The left half of the footer: what is compared, how, and how many metrics part.
pub fn footer(cx: &mut Cx<'_>, bar: &mut Bar<'_>) {
    let t = cx.t;
    let mono = |s: String, c| Spans::new(s, font::footer(), c);
    let pair = |k: &str, v: String| mono(k.into(), t.ink_muted).then(v, font::footer(), t.ink_primary);
    bar.text(Side::Left, pair("compare=", format!("{} runs", cx.scene.compare.runs.len())));
    let Some(v) = cx.session.versus() else { return };
    let axis = Axis::new(cx.scene.compare.align, &v.runs);
    bar.separator(Side::Left);
    let mut label = pair("align=", axis.align.word().into());
    if let Some(f) = axis.fork.filter(|_| axis.align == Align::Fork) {
        label = label.then(format!(" (Δ=0@{})", format::steps(f)), font::footer(), t.annotation_cyan);
    }
    bar.text(Side::Left, label);
    bar.separator(Side::Left);
    let parted = v.panels.iter().filter(|p| cx.session.divergence(&v, 1, p).is_some()).count();
    let text = if v.forks.get(1).is_some_and(Option::is_some) {
        pair("div=", format!("{parted}/{}", v.panels.len()))
    } else {
        mono("div=— (no common history)".into(), t.ink_muted)
    };
    if let Some(r) = bar.text(Side::Left, text) {
        let id = bar.ui.scope_id().with("div");
        let tip = "metrics where B has left A: two stretches in a row beyond 2σ of A's noise";
        bar.ui.interact(r, id, Sense::hover()).on_hover_text(tip);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn overlay_and_difference_share_the_axis() {
        let cell = Rect::from_min_size(pos2(0.0, 200.0), vec2(479.0, 320.0));
        let (over, under) = areas(cell, true);
        let under = under.unwrap();
        assert_eq!((over.left(), over.right()), (under.left(), under.right()));
        assert_eq!(over.left(), cell.left() + size::GUTTER_LEFT);
        let share = under.height() / (over.height() + under.height());
        assert!((share - 0.26).abs() < 0.01, "{share}");
        assert_eq!(areas(cell, false), (plot::area(cell), None));
    }

    #[test]
    fn labels_know_the_lines_below_them() {
        let r = Rect::from_min_max(pos2(10.0, 10.0), pos2(50.0, 22.0));
        let line = |a: (f32, f32), b: (f32, f32)| crossings(r, [pos2(a.0, a.1), pos2(b.0, b.1)].into_iter());
        // Through it, with neither end in it.
        assert_eq!(line((0.0, 0.0), (60.0, 30.0)), 1);
        assert_eq!((line((0.0, 0.0), (60.0, 5.0)), line((0.0, 30.0), (60.0, 24.0))), (0, 0));
        assert_eq!((line((0.0, 15.0), (9.0, 15.0)), line((20.0, 0.0), (20.0, 40.0))), (0, 1));
        assert_eq!(crossings(r, [pos2(20.0, 15.0)].into_iter()), 1);
    }
}
