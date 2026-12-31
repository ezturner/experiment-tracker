//! One overview panel: curves from the GPU, and everything around and on top of them from the painter.

use crate::{
    app::Cx,
    gpu::curves::{Curves, Shape, Source, Stroke as Curve},
    paint::{self, Spans, place, vline},
    theme::{WireframeTheme, font, size},
};
use eframe::{
    egui::{self, Align2, Color32, PointerButton, Pos2, Rect, Response, Sense, Stroke, Ui, pos2, vec2},
    egui_wgpu::Callback,
};
use std::sync::Arc;
use trk_core::api::{RunDetail, ViewName};
use trk_shaders::FLAG_IS_SPIKE;
use trk_viz_data::series::Hit;
use trk_viz_scene::{
    Viewport, anomaly,
    axis::{step_ticks, tick_label},
    format,
    link::BandMode,
    moe::Epoch,
    panels::{Panel, Row, Strip, YRange, center},
    ranks::{Drawing, RankLines},
};

/// A plot area and the steps across it.
#[derive(Clone, Copy)]
pub struct Axes {
    pub rect: Rect,
    pub v: Viewport,
}

impl Axes {
    pub fn x(&self, step: f64) -> f32 {
        self.rect.left() + self.v.fraction(step) as f32 * self.rect.width()
    }
    pub fn step(&self, x: f32) -> f64 {
        self.v.step_at(f64::from((x - self.rect.left()) / self.rect.width()))
    }
}

/// A cut in the run's history.
pub struct Mark {
    /// First step after the cut.
    pub step: i64,
    pub label: String,
    pub kind: MarkKind,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum MarkKind {
    Fork,
    Rewind,
    Epoch,
}

pub fn marks(d: &RunDetail) -> Vec<Mark> {
    let fork = d.parent.as_ref().map(|p| Mark {
        step: p.link.fork_step + 1,
        label: format!("fork@{}", format::steps(p.link.fork_step)),
        kind: MarkKind::Fork,
    });
    let rewinds = d.attempts.iter().filter_map(|a| a.abandoned_from).map(|step| Mark {
        step,
        label: format!("rewind@{}", format::steps(step)),
        kind: MarkKind::Rewind,
    });
    // A fork past the parent's end cuts nothing; one before it abandons the parent's rest.
    let mut all: Vec<Mark> = rewinds.chain(fork).collect();
    all.sort_by_key(|m| (m.step, m.kind != MarkKind::Fork));
    all.dedup_by_key(|m| m.step);
    all
}

pub fn epoch_marks(epochs: &[Epoch]) -> Vec<Mark> {
    let changes = epochs.iter().enumerate().skip(1);
    changes.map(|(i, e)| Mark { step: e.first_step, label: format!("P{i}"), kind: MarkKind::Epoch }).collect()
}

/// The plot area inside a panel's cell.
pub fn area(cell: Rect) -> Rect {
    Rect::from_min_max(
        pos2(cell.left() + size::GUTTER_LEFT, cell.top() + size::PLOT_HEADER + 1.0),
        pos2(cell.right() - size::GUTTER_RIGHT, cell.bottom() - size::GUTTER_BOTTOM),
    )
}

/// The dashed lines, drawn below the data.
pub fn draw_marks(painter: &egui::Painter, t: &WireframeTheme, axes: Axes, marks: &[Mark]) {
    for m in marks.iter().filter(|m| axes.v.contains(m.step as f64)) {
        let (dash, gap) = if m.kind == MarkKind::Fork { (2.0, 2.0) } else { (4.0, 3.0) };
        paint::vdash(painter, axes.x(m.step as f64), axes.rect.y_range().into(), dash, gap, t.annotation_cyan);
    }
}

/// Distance between two rows of labels inside a plot.
const LABEL_ROW: f32 = 12.0;
/// Where labels start below the plot's top: under the row of spikes and their values.
const LABELS: f32 = 18.0;

/// Draws `text` at the first of `spots` that is free and covers the least of the curve.
pub fn label(
    painter: &egui::Painter,
    t: &WireframeTheme,
    text: Spans,
    spots: impl IntoIterator<Item = Pos2>,
    taken: &mut Vec<Rect>,
    covers: impl Fn(Rect) -> usize,
) {
    let galley = text.galley(painter);
    let ink = |at: Pos2| Rect::from_min_size(at, galley.size()).shrink2(vec2(0.0, 2.0));
    let free = |r: &Rect| !taken.iter().any(|x| x.intersects(*r));
    if let Some(r) = spots.into_iter().map(ink).filter(free).min_by_key(|r| covers(*r)) {
        painter.rect_filled(r.expand2(vec2(1.0, 0.0)), 0.0, t.bg_canvas.gamma_multiply(0.8));
        painter.galley(paint::snap(painter, r.min - vec2(0.0, 2.0)), galley, Color32::PLACEHOLDER);
        taken.push(r);
    }
}

/// The labels of `marks`, left of their lines: right of one is what came after it.
fn label_marks(
    painter: &egui::Painter,
    t: &WireframeTheme,
    axes: Axes,
    marks: &[Mark],
    taken: &mut Vec<Rect>,
    covers: impl Fn(Rect) -> usize,
) {
    for m in marks.iter().filter(|m| axes.v.contains(m.step as f64)) {
        let text = Spans::new(&m.label, font::tick(), t.annotation_cyan);
        let (x, size) = (axes.x(m.step as f64), text.clone().galley(painter).size());
        let left = if x - 4.0 - size.x >= axes.rect.left() { x - 4.0 - size.x } else { x + 5.0 };
        if left + size.x > axes.rect.right() {
            continue;
        }
        let row = |i: usize| axes.rect.top() + LABELS + i as f32 * LABEL_ROW;
        let below = |i: usize| axes.rect.bottom() - 8.0 - size.y - i as f32 * LABEL_ROW;
        // A fork has a row of its own, so it lines up from plot to plot whatever is beside it.
        let own = usize::from(m.kind == MarkKind::Fork);
        let rows = [own, 1 - own, 2, 3].map(row).into_iter().chain((0..4).map(below));
        label(painter, t, text, rows.map(|y| pos2(left, y)), taken, &covers);
    }
}

/// The parts of attempts that were rewound past, each up to the `×` where it ended.
fn draw_ghosts(
    painter: &egui::Painter,
    t: &WireframeTheme,
    axes: Axes,
    ghosts: &[(String, Vec<Pos2>)],
    taken: &mut Vec<Rect>,
    covers: impl Fn(Rect) -> usize,
) {
    for (name, points) in ghosts {
        painter.extend(egui::Shape::dashed_line(points, Stroke::new(1.5, t.ghost_attempt), 5.0, 3.0));
        let Some(end) = points.last().filter(|p| axes.rect.x_range().contains(p.x)) else { continue };
        // Below the row of spikes: a run that ends in an explosion ends right beside its spike.
        let (top, bottom) = (axes.rect.top() + LABELS + 7.0, axes.rect.bottom() - 8.0);
        let end = pos2(end.x, end.y.clamp(top, bottom));
        paint::cross(painter, end, 7.0, t.spike_amber);
        taken.push(Rect::from_center_size(end, vec2(8.0, 8.0)));
        let text = Spans::new(name, font::tick(), t.spike_amber);
        let size = text.clone().galley(painter).size();
        // Beside the cross, or a row above or below it where the curve runs through there.
        let sides = [end.x + 6.0, end.x - 6.0 - size.x];
        let rows = [0.0, -LABEL_ROW, LABEL_ROW].map(|dy| end.y - size.y / 2.0 + dy);
        let inside = |p: &Pos2| {
            let right = p.x + size.x;
            axes.rect.x_range().contains(p.x) && right <= axes.rect.right() && p.y >= axes.rect.top() + LABELS - 2.0
        };
        let spots = sides.into_iter().flat_map(|x| rows.map(|y| pos2(x, y.min(bottom - size.y + 2.0)))).filter(inside);
        label(painter, t, text, spots, taken, &covers);
    }
}

/// Step ticks `gap` below `axes`, never over the edge of `cell`.
pub fn x_axis(painter: &egui::Painter, t: &WireframeTheme, axes: Axes, cell: Rect, gap: f32, count: usize) {
    let steps = step_ticks(axes.v, count);
    let apart = steps.windows(2).map(|w| (w[1] - w[0]) as f64).next().unwrap_or(axes.v.span());
    // Thousands only where every tick is one: 352,320 must not read "352k".
    let text = |s: i64| if apart >= 1000.0 { tick_label(s as f64, apart) } else { format::steps(s) };
    x_ticks(painter, t, axes, cell, gap, steps.into_iter().map(|s| (s as f64, text(s))));
}

/// Ticks at the given positions, leaving out labels that would run into the one before.
pub fn x_ticks(
    painter: &egui::Painter,
    t: &WireframeTheme,
    axes: Axes,
    cell: Rect,
    gap: f32,
    ticks: impl IntoIterator<Item = (f64, String)>,
) {
    let mut free = f32::NEG_INFINITY;
    for (at, label) in ticks {
        let galley = Spans::new(label, font::tick(), t.ink_muted).galley(painter);
        let (x, w) = (axes.x(at), galley.size().x);
        let left = (x - w / 2.0).max(cell.left() + 2.0).min(cell.right() - 2.0 - w);
        if left < free {
            continue;
        }
        free = left + w + 10.0;
        vline(painter, x, axes.rect.bottom()..=axes.rect.bottom() + 3.0, t.hairline_strong);
        let y = axes.rect.bottom() + gap + (size::GUTTER_BOTTOM - galley.size().y) / 2.0 + 1.0;
        painter.galley(paint::snap(painter, pos2(left, y)), galley, Color32::PLACEHOLDER);
    }
}

/// Grid lines across `plot`, and their labels in the gutter left of it.
pub fn y_axis(
    painter: &egui::Painter,
    t: &WireframeTheme,
    plot: Rect,
    left: f32,
    ticks: impl IntoIterator<Item = (f32, String)>,
) {
    const HALF: f32 = 6.0;
    for (y, label) in ticks {
        paint::hline(&painter.with_clip_rect(plot), plot.left()..=plot.right(), y, t.grid_subtle);
        if y > plot.top() + HALF && y < plot.bottom() - HALF {
            let gutter = Rect::from_min_max(pos2(left + 2.0, y - HALF), pos2(plot.left() - 5.0, y + HALF));
            place(painter, gutter, Align2::RIGHT_CENTER, Spans::new(label, font::tick(), t.ink_muted));
        }
    }
}

/// What a gesture on a plot asks of its axis.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Move {
    /// Around a step, by a factor.
    Zoom(f64, f64),
    Pan(f64),
    To(Viewport),
    Reset,
}

/// Zoom, pan and brush, the same on every plot that has a step axis.
pub fn moves(cx: &mut Cx<'_>, ui: &Ui, r: &Response, axes: Axes) -> Vec<Move> {
    let mut out = vec![];
    if cx.scene.sweep_progress().is_some() {
        return out;
    }
    let (scroll, pinch, space) = ui.input(|i| (i.smooth_scroll_delta(), i.zoom_delta(), i.key_down(egui::Key::Space)));
    if let Some(p) = r.hover_pos() {
        let factor = 1.2f64.powf(f64::from(-scroll.y / 40.0)) / f64::from(pinch);
        if (factor - 1.0).abs() > 1e-4 {
            out.push(Move::Zoom(axes.step(p.x), factor));
        }
        if scroll.x != 0.0 {
            out.push(Move::Pan(f64::from(-scroll.x / axes.rect.width()) * axes.v.span()));
        }
    }
    if r.double_clicked() {
        out.push(Move::Reset);
    }
    if r.dragged_by(PointerButton::Middle) || (space && r.dragged()) {
        out.push(Move::Pan(f64::from(-r.drag_delta().x / axes.rect.width()) * axes.v.span()));
        cx.local.brush = None;
        return out;
    }
    let at = r.interact_pointer_pos().map(|p| axes.step(p.x).clamp(axes.v.start, axes.v.end));
    if r.drag_started_by(PointerButton::Primary)
        && let Some(origin) = ui.input(|i| i.pointer.press_origin())
    {
        let from = axes.step(origin.x);
        cx.local.brush = Some([from, from]);
    }
    if let (Some(b), Some(at)) = (&mut cx.local.brush, at.filter(|_| r.dragged())) {
        b[1] = at;
    }
    if r.drag_stopped()
        && let Some([a, b]) = cx.local.brush.take()
        && (b - a).abs() / axes.v.span() * f64::from(axes.rect.width()) > 4.0
    {
        out.push(Move::To(Viewport::new(a.min(b).floor(), a.max(b).ceil())));
    }
    out
}

/// [`moves`] on the open run's own axis.
pub fn gestures(cx: &mut Cx<'_>, ui: &Ui, r: &Response, axes: Axes, d: &RunDetail) {
    for m in moves(cx, ui, r, axes) {
        match m {
            Move::Zoom(step, factor) => cx.scene.zoom_at(step, factor, d),
            Move::Pan(steps) => cx.scene.pan(steps, d),
            Move::To(v) => cx.scene.zoom_to(v, d),
            Move::Reset => cx.scene.reset_zoom(),
        }
    }
}

/// The brushed steps, on every plot at once.
pub fn draw_brush(cx: &Cx<'_>, painter: &egui::Painter, axes: Axes, label: bool) {
    let Some([a, b]) = cx.local.brush else { return };
    let (x0, x1) = (axes.x(a.min(b)), axes.x(a.max(b)));
    let r = Rect::from_x_y_ranges(x0..=x1, axes.rect.y_range());
    painter.rect_filled(r, 0.0, cx.t.ink_primary.gamma_multiply(0.10));
    for x in [x0, x1] {
        vline(painter, x, r.y_range().into(), cx.t.hairline_strong);
    }
    if label {
        let text = format!("Δ {} steps", format::steps((b - a).abs().round() as i64));
        let galley = Spans::new(text, font::tick(), cx.t.ink_primary).galley(painter);
        let x = (r.center().x - galley.size().x / 2.0)
            .min(axes.rect.right() - galley.size().x - 2.0)
            .max(axes.rect.left() + 2.0);
        let at = Rect::from_min_size(pos2(x, axes.rect.center().y), galley.size());
        painter.rect_filled(at.expand(2.0), 0.0, cx.t.bg_panel);
        painter.galley(paint::snap(painter, at.min), galley, Color32::PLACEHOLDER);
    }
}

pub fn crosshair(cx: &Cx<'_>, painter: &egui::Painter, axes: Axes) {
    if let Some(s) = cx.scene.cursor.filter(|s| axes.v.contains(*s)) {
        vline(painter, axes.x(s), axes.rect.y_range().into(), cx.t.crosshair);
    }
}

/// One slot of the readout: its text, and the characters it keeps free for longer ones.
#[derive(Clone)]
pub struct Slot {
    pub label: &'static str,
    pub text: String,
    pub chars: usize,
    pub color: Color32,
    /// Color of the run it belongs to.
    pub swatch: Option<Color32>,
}

pub fn panel(cx: &mut Cx<'_>, ui: &mut Ui, d: &RunDetail, p: &Panel, cell: Rect, marks: &[Mark]) {
    let t = cx.t;
    let v = cx.scene.viewport(d);
    let painter = ui.painter_at(cell);
    let axes = Axes { rect: paint::snap_rect(&painter, area(cell)), v };
    let plot = ui.painter_at(axes.rect);
    let r = ui.interact(axes.rect, ui.scope_id().with(("plot", p.metric)), Sense::click_and_drag());

    let ghosts = cx.scene.view == ViewName::AllAttempts;
    let strip = cx.session.strip(p.metric, v);
    let ranks = (cx.scene.band == BandMode::Ranks).then(|| cx.session.rank_lines(p.metric, v)).flatten();
    let ranks = ranks.filter(|r| r.comparable());
    let drawn = ranks.as_ref().and_then(|_| cx.session.rank_drawing(p.metric, v, f64::from(axes.rect.width())));

    paint::hline(&painter, cell.left()..=cell.right(), cell.top() + size::PLOT_HEADER, t.hairline);
    x_axis(&painter, t, axes, cell, 0.0, 5);
    vline(&painter, axes.rect.left() - 1.0, axes.rect.y_range().into(), t.hairline);
    paint::hline(&painter, axes.rect.left()..=axes.rect.right(), axes.rect.bottom(), t.hairline);

    let Some(strip) = strip else {
        let state = if cx.session.is_loading() { "fetching…" } else { "no samples" };
        header(cx, &painter, cell, p, vec![], Some(state));
        gestures(cx, ui, &r, axes, d);
        return;
    };

    let exact = ranks.is_some() || strip.width == 1 || v.span() <= 2048.0;
    let mut range = YRange::of(&strip, v, exact, ghosts);
    if let Some((lo, hi)) = drawn.as_ref().and_then(|r| r.extent(v)) {
        range.include(lo, hi);
    }
    let y = |value: f64| axes.rect.bottom() - (range.fraction(value) as f32) * axes.rect.height();

    let (values, apart) = range.ticks(4);
    let ticks = values.into_iter().map(|value| (y(value), tick_label(value, apart)));
    y_axis(&painter, t, axes.rect, cell.left(), ticks);
    draw_marks(&plot, t, axes, marks);

    let color = t.series[p.color % 8];
    let outliers = ranks.as_ref().map(|r| r.outliers(v, cx.scene.writer)).unwrap_or_default();
    curves(cx, ui, d, p, &strip, drawn.as_ref(), &outliers, axes, &range);

    // Single samples as dots, once they are far enough apart to tell.
    let shown = strip.visible(v);
    if ranks.is_none() && !shown.is_empty() && axes.rect.width() / shown.len() as f32 > 10.0 {
        for row in strip.rows[shown.clone()].iter().filter(|r| !r.median.is_nan()) {
            plot.circle_filled(pos2(axes.x(center(row.bucket, strip.width)), y(row.median)), 1.75, color);
        }
    }

    let spike = rails(cx, ui, &plot, axes, &strip, &range, &r);
    // Lines of the curve behind a label. The fill between them is only a tint.
    let covers = |r: Rect| {
        let (a, b) = (axes.step(r.left() - 2.0), axes.step(r.right() + 2.0));
        let curve = strip.rows[strip.visible(Viewport::new(a, b))].iter().filter(|r| !r.all_nan());
        let hit = |v: f64| (r.top() - 2.0..r.bottom() + 2.0).contains(&y(v));
        let through = |row: &Row| y(row.max) < r.top() && y(row.median) > r.bottom() && row.max > row.median * 2.0;
        curve.filter(|row| hit(row.median) || hit(row.min) || hit(row.max) || through(row)).count()
    };
    let mut taken = vec![];
    if ranks.is_some() {
        taken.push(rank_key(&plot, t, d, axes, &outliers));
    }
    if ghosts {
        let name =
            |id: i32| d.attempts.iter().find(|a| a.record.id.0 == id).map(|a| format!("att#{}", a.record.number));
        let drawn = strip.ghosts.iter().map(|g| {
            let points = g.points.iter().map(|(s, value)| pos2(axes.x(*s), y(*value))).collect();
            (name(g.attempt).unwrap_or_default(), points)
        });
        draw_ghosts(&plot, t, axes, &drawn.collect::<Vec<_>>(), &mut taken, covers);
    }
    label_marks(&plot, t, axes, marks, &mut taken, covers);
    crosshair(cx, &plot, axes);
    draw_brush(cx, &plot, axes, r.dragged());

    let slots = readout(cx, d, &strip, ranks.as_deref(), &outliers, v, &range);
    header(cx, &painter, cell, p, slots, None);

    match spike.filter(|_| r.clicked()) {
        Some(h) => cx.scene.open_spike(&h, d),
        None => gestures(cx, ui, &r, axes, d),
    }
}

/// Hands the curves to the GPU.
#[expect(clippy::too_many_arguments, reason = "all of it describes one draw")]
fn curves(
    cx: &Cx<'_>,
    ui: &Ui,
    d: &RunDetail,
    p: &Panel,
    strip: &Arc<Strip>,
    ranks: Option<&Arc<Drawing>>,
    outliers: &[i32],
    axes: Axes,
    range: &YRange,
) {
    let t = cx.t;
    let ppp = ui.ctx().pixels_per_point();
    let color = t.series[p.color % 8];
    let stroke =
        |shape, color: Color32, width: f32| Curve { shape, vertices: None, color, spike: color, width: width * ppp };
    let (source, strokes) = match ranks {
        Some(r) => {
            // All ranks faintly in one draw, then the outliers over them, the worst on top.
            let mut all = vec![stroke(Shape::Line, t.muted_rank(), 1.0)];
            for (i, w) in outliers.iter().enumerate().rev() {
                all.extend(r.lines.iter().filter(|l| l.writer == *w).map(|l| Curve {
                    vertices: Some(l.start as u32..l.end as u32),
                    ..stroke(Shape::Line, t.series[i], 1.5)
                }));
            }
            (Source::Ranks(r.clone()), all)
        }
        None => {
            let writers = d.metrics.iter().find(|m| m.id.0 == p.metric).map_or(1, |m| m.writers);
            let mut all = vec![];
            if writers > 1 || strip.width > 1 {
                // Ranks that always lie far apart would paint the plot instead of a band in it.
                let wide = range.coverage(strip, axes.v) > 0.5;
                let (edge, fill) = (color.gamma_multiply(if wide { 0.35 } else { 0.55 }), t.band_fill(p.color, wide));
                all.push(Curve { spike: fill, ..stroke(Shape::Fill, fill, 0.0) });
                all.push(stroke(Shape::Lower, edge, 1.0));
                all.push(Curve { spike: t.spike_amber, ..stroke(Shape::Upper, edge, 1.0) });
            }
            all.push(stroke(Shape::Line, color, 1.5));
            (Source::Band(strip.clone()), all)
        }
    };
    ui.painter().add(Callback::new_paint_callback(
        axes.rect,
        Curves {
            id: ui.scope_id().with(("curves", p.metric)),
            frame: cx.frame,
            compute: cx.scene.compute(),
            repeat: cx.repeat,
            source,
            viewport: axes.v,
            range: (range.lo, range.hi),
            size: [axes.rect.width() * ppp, axes.rect.height() * ppp],
            strokes,
        },
    ));
}

/// Middle of the row of `▲`, below the plot's top: clear of the header above it.
const SPIKES: f32 = 11.0;

/// `▲` along the top and `|` along the bottom. Returns the spike under the pointer.
fn rails(
    cx: &Cx<'_>,
    ui: &Ui,
    plot: &egui::Painter,
    axes: Axes,
    strip: &Strip,
    range: &YRange,
    r: &Response,
) -> Option<Hit> {
    let t = cx.t;
    let top = axes.rect.top() + SPIKES;
    let pointer = r.hover_pos();
    let mut under: Option<(f32, Hit)> = None;
    let mut last = f32::NEG_INFINITY;
    let spikes = cx.session.hits().iter().filter(|h| h.metric == strip.metric && !h.is_nan);
    let mut spikes: Vec<&Hit> = spikes.filter(|h| axes.v.contains(h.step as f64)).collect();
    spikes.sort_by_key(|h| h.step);
    for h in &spikes {
        let x = axes.x(h.step as f64);
        if let Some(p) = pointer.filter(|p| p.y < axes.rect.top() + SPIKES * 2.0 && (p.x - x).abs() < 8.0)
            && under.is_none_or(|u| (p.x - x).abs() < u.0)
        {
            under = Some(((p.x - x).abs(), **h));
        }
        if x - last >= 1.0 {
            paint::triangle(plot, pos2(x, top), 6.0, t.spike_amber);
            last = x;
        }
    }
    // How far a spike goes that the axis leaves off, unless a higher one is right beside it.
    let mut placed: Vec<Rect> = vec![];
    let mut above: Vec<(i64, f64)> = range.above.clone();
    above.sort_by(|a, b| b.1.total_cmp(&a.1));
    for (step, value) in above {
        let x = axes.x(step as f64);
        let galley = Spans::new(format::short(value), font::tick(), t.spike_amber).galley(plot);
        let w = galley.size().x;
        // On the left: an abandoned attempt that ends up there has its cross on the right.
        let left = if x - 6.0 - w > axes.rect.left() { x - 6.0 - w } else { x + 6.0 };
        let at = Rect::from_min_size(pos2(left, top - galley.size().y / 2.0), galley.size());
        if !placed.iter().any(|p| p.expand2(vec2(6.0, 0.0)).intersects(at)) {
            plot.galley(paint::snap(plot, at.min), galley, Color32::PLACEHOLDER);
            placed.push(at);
        }
    }
    if let Some((_, h)) = under {
        paint::triangle(plot, pos2(axes.x(h.step as f64), top), 9.0, t.spike_amber);
        ui.ctx().set_cursor_icon(egui::CursorIcon::PointingHand);
    }

    let mut last = f32::NEG_INFINITY;
    for row in strip.rows[strip.visible(axes.v)].iter().filter(|r| r.nan_count > 0) {
        let x = axes.x(center(row.bucket, strip.width));
        if x - last >= 2.0 {
            let tick = Rect::from_min_size(pos2(x, axes.rect.bottom() - 6.0), vec2(2.0, 6.0));
            plot.rect_filled(paint::snap_rect(plot, tick), 0.0, t.nan_vermilion);
            last = x;
        }
    }
    under.map(|u| u.1)
}

/// Which color is which rank.
fn rank_key(plot: &egui::Painter, t: &WireframeTheme, d: &RunDetail, axes: Axes, outliers: &[i32]) -> Rect {
    let galleys: Vec<_> = outliers
        .iter()
        .map(|w| Spans::new(anomaly::rank_label(d, *w), font::readout(), t.ink_secondary).galley(plot))
        .collect();
    // Narrow enough to end before the middle, which is where a jump puts its spike.
    const SWATCH: f32 = 6.0;
    const APART: f32 = 5.0;
    let width: f32 = galleys.iter().map(|g| SWATCH + 2.0 + g.size().x + APART).sum();
    let r = Rect::from_min_size(axes.rect.min + vec2(4.0, LABELS), vec2(width, 13.0));
    plot.rect_filled(r, 0.0, t.bg_canvas.gamma_multiply(0.8));
    let mut x = r.left();
    for (i, g) in galleys.into_iter().enumerate() {
        let swatch = Rect::from_min_size(pos2(x, r.center().y - 1.0), vec2(SWATCH, 2.0));
        plot.rect_filled(swatch, 0.0, t.series[i]);
        let w = g.size().x;
        let at = pos2(x + SWATCH + 2.0, r.center().y - g.size().y / 2.0);
        plot.galley(paint::snap(plot, at), g, Color32::PLACEHOLDER);
        x += SWATCH + 2.0 + w + APART;
    }
    r
}

/// The numbers under the crosshair, or the latest in view.
fn readout(
    cx: &Cx<'_>,
    d: &RunDetail,
    strip: &Strip,
    ranks: Option<&RankLines>,
    outliers: &[i32],
    v: Viewport,
    range: &YRange,
) -> Vec<Slot> {
    let t = cx.t;
    let cursor = cx.scene.cursor.filter(|s| v.contains(*s));
    let row = cursor.map_or_else(|| strip.latest(v), |s| strip.at(s));
    let Some(row) = row else { return vec![] };
    let step = cursor.map_or(row.bucket + strip.width - 1, |s| s.floor() as i64);
    let step = step.min(trk_viz_scene::scene::last_step(d));
    let digits = |f: fn(f64) -> String, least: usize| f(range.lo.max(0.0)).len().max(f(range.hi).len()).max(least);
    let single =
        row.min == row.max && strip.width == 1 || d.metrics.iter().any(|m| m.id.0 == strip.metric && m.writers < 2);

    let last = format::steps(trk_viz_scene::scene::last_step(d)).len();
    let mut out = vec![Slot { label: "", text: format::steps(step), chars: last, color: t.ink_primary, swatch: None }];
    let mut push = |label, text: String, reserve: usize, color| {
        out.push(Slot { label, chars: reserve.max(text.chars().count()), text, color, swatch: None });
    };
    let nans = (row.nan_count > 0).then(|| format!("⚠ {} NaN", row.nan_count));
    let outlier = ranks.zip(outliers.first()).and_then(|(r, w)| Some((*w, r.at(*w, step as f64)?)));
    if let Some((writer, (value, median))) = outlier {
        let delta = value - median;
        let high = delta.abs() > median.abs() * 0.5;
        let name = anomaly::rank_label(d, writer);
        push("", format!("{name} {}", format::value(value)), 4 + digits(format::value, 6), t.ink_primary);
        push("med ", format::value(median), digits(format::value, 6), t.ink_primary);
        // A rank without a value has no distance, but a reason.
        let (label, text, ink) = match nans.filter(|_| value.is_nan()) {
            Some(n) => ("", n, t.nan_vermilion),
            None => ("Δ ", format::delta(delta, median), if high { t.spike_amber } else { t.ink_secondary }),
        };
        push(label, text, digits(format::signed, 6), ink);
    } else {
        push("med ", format::value(row.median), digits(format::value, 6), t.ink_primary);
        if !single {
            let delta = row.max - row.median;
            let bucket = strip.rows.partition_point(|r| r.bucket < row.bucket);
            let high = strip.gpu.get(bucket).is_some_and(|g| g.flags & FLAG_IS_SPIKE != 0) || delta > row.median.abs();
            // NaNs take the place of the range, which leaves them out. Nothing moves for them.
            let (text, ink) = match nans {
                Some(n) => (n, t.nan_vermilion),
                None => (format!("{}..{}", format::short(row.min), format::short(row.max)), t.ink_secondary),
            };
            push("", text, digits(format::short, 5) * 2 + 2, ink);
            let ink = if high { t.spike_amber } else { t.ink_secondary };
            push("Δ ", format::delta(delta, row.median), digits(format::signed, 6), ink);
        }
    }
    out
}

/// Name on the left, readout on the right. A narrow cell goes without the median's label first, then
/// without the range, then the step: the scrubber shows that one too.
fn header(cx: &Cx<'_>, painter: &egui::Painter, cell: Rect, p: &Panel, mut slots: Vec<Slot>, note: Option<&str>) {
    let name = Spans::new(&p.name, font::mono(), cx.t.ink_primary);
    let room = room(cell, name.clone().galley(painter).size().x);
    while width(painter, &slots) > room {
        if let Some(s) = slots.iter_mut().find(|s| s.label == "med ") {
            s.label = "";
        } else if let Some(i) = slots.iter().position(|s| s.text.contains("..")) {
            slots.remove(i);
        } else if slots.len() > 1 {
            slots.remove(0);
        } else {
            break;
        }
    }
    title(painter, cx.t, cell, Some(cx.t.series[p.color % 8]), name, &slots, note);
}

/// Space between two slots, with a hairline in its middle.
const APART: f32 = 8.0;
/// A run's color in front of its value.
const SWATCH: f32 = 8.0;

fn digit(painter: &egui::Painter) -> f32 {
    Spans::new("0", font::readout(), Color32::PLACEHOLDER).galley(painter).size().x
}
fn slot_width(s: &Slot, digit: f32) -> f32 {
    let swatch = if s.swatch.is_some() { SWATCH } else { 0.0 };
    (s.chars + s.label.chars().count()) as f32 * digit + swatch
}
/// What a readout needs.
pub fn width(painter: &egui::Painter, slots: &[Slot]) -> f32 {
    let digit = digit(painter);
    slots.iter().map(|s| slot_width(s, digit)).sum::<f32>() + APART * slots.len().saturating_sub(1) as f32
}
/// What a header has for it, beside a name `name` wide. A long one gives way.
pub fn room(cell: Rect, name: f32) -> f32 {
    cell.width() - 2.0 * size::PAD - 12.0 - name.min(150.0) - 6.0
}

/// The row above a plot.
pub fn title(
    painter: &egui::Painter,
    t: &WireframeTheme,
    cell: Rect,
    swatch: Option<Color32>,
    name: Spans,
    slots: &[Slot],
    note: Option<&str>,
) {
    let bar = Rect::from_min_size(cell.min, vec2(cell.width(), size::PLOT_HEADER)).shrink2(vec2(size::PAD, 0.0));
    let square = |x: f32| Rect::from_center_size(pos2(x + 3.0, bar.center().y), vec2(6.0, 6.0));
    let mut start = bar.left();
    if let Some(c) = swatch {
        painter.rect_filled(square(start), 0.0, c);
        start += 12.0;
    }
    let digit = digit(painter);
    let mut x = bar.right();
    for (i, s) in slots.iter().enumerate().rev() {
        let w = slot_width(s, digit);
        let r = Rect::from_min_max(pos2(x - w, bar.top()), pos2(x, bar.bottom()));
        let text = Spans::new(s.label, font::readout(), t.ink_muted).then(&s.text, font::readout(), s.color);
        let drawn = place(painter, r, Align2::RIGHT_CENTER, text);
        if let Some(c) = s.swatch {
            painter.rect_filled(square(drawn.left() - SWATCH), 0.0, c);
        }
        x -= w;
        if i > 0 && s.text.is_empty() {
            x -= APART;
        } else if i > 0 {
            vline(painter, x - APART / 2.0, bar.top() + 4.0..=bar.bottom() - 4.0, t.hairline_strong);
            x -= APART;
        }
    }
    if let Some(note) = note {
        place(painter, bar, Align2::RIGHT_CENTER, Spans::new(note, font::small(), t.ink_muted));
        x -= 60.0;
    }
    let left = Rect::from_min_max(pos2(start, bar.top()), pos2((x - 6.0).max(start), bar.bottom()));
    place(painter, left, Align2::LEFT_CENTER, name);
}
