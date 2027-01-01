//! The docked layer heatmap, on the same step axis as the panels above it.

use crate::{
    app::Cx,
    gpu::heat::{Heat, Source},
    paint::{self, Bar, Side, Spans, place},
    plot::{self, Axes, Mark},
    theme::{WireframeTheme, font, size},
};
use eframe::{
    egui::{Align2, Color32, Mesh, Rect, Sense, Stroke, StrokeKind, Ui, pos2, vec2},
    egui_wgpu::Callback,
};
use trk_core::api::RunDetail;
use trk_viz_data::series::LayerGrid;
use trk_viz_scene::{
    format,
    heat::{self, Scale},
    link::Colormap,
};

/// Marks over cells wear the dark theme's colors in both themes, because the color maps start dark.
pub const OVER: &WireframeTheme = &WireframeTheme::DARK;
/// Lines over cells: light in both, for the same reason.
pub const ON_CELLS: Color32 = Color32::from_rgba_premultiplied(0xB0, 0xB0, 0xB0, 0xB0);

/// What a heatmap says when nothing was logged in the steps it shows.
pub const NO_SAMPLES: &str = "no samples in this window";

/// Between a heatmap and the hairline above it, so the first layer's label has room.
const TOP: f32 = 5.0;
/// Between a heatmap and the labels below it, so the last layer's label and the first step's stay apart.
pub const AXIS_GAP: f32 = 6.0;

/// The plot area of a heatmap in `cell`: whole pixels per row, and room for the color bar.
pub fn area(ui: &Ui, cell: Rect, rows: usize) -> Rect {
    let ppp = ui.ctx().pixels_per_point();
    let full = Rect::from_min_max(
        pos2(cell.left() + size::GUTTER_LEFT, cell.top() + TOP),
        pos2(cell.right() - size::COLOR_BAR - 42.0, cell.bottom() - size::GUTTER_BOTTOM - AXIS_GAP),
    );
    let full = paint::snap_rect(ui.painter(), full);
    let each = (full.height() * ppp / rows.max(1) as f32).floor().max(1.0);
    Rect::from_min_size(full.min, vec2(full.width(), each * rows.max(1) as f32 / ppp))
}

/// The height nearest to `wanted` for the dock's header, axis, hairlines and whole pixels per row.
pub fn height(ui: &Ui, wanted: f32, rows: usize) -> f32 {
    let ppp = ui.ctx().pixels_per_point();
    let around = size::PLOT_HEADER + TOP + AXIS_GAP + size::GUTTER_BOTTOM + 2.0;
    let rows = rows.max(1) as f32;
    let each = ((wanted - around) * ppp / rows).round().max(1.0);
    // Few layers would leave rows as thick as bars; many must not push the panels out.
    around + (each * rows / ppp).ceil()
}

/// The least height that gives each row as many whole pixels as `wanted` does.
pub fn body_height(ui: &Ui, wanted: f32, rows: usize) -> f32 {
    let ppp = ui.ctx().pixels_per_point();
    let around = TOP + AXIS_GAP + size::GUTTER_BOTTOM;
    let rows = rows.max(1) as f32;
    let each = ((wanted - around) * ppp / rows).floor().max(1.0);
    around + (each * rows / ppp).ceil()
}

/// `L00 L15 L31 L47`: first, last, and thirds between.
pub fn layer_ticks(painter: &eframe::egui::Painter, cx: &Cx<'_>, rect: Rect, layers: &[i32], pinned: Option<i32>) {
    let n = layers.len();
    let each = rect.height() / n.max(1) as f32;
    let mut at: Vec<usize> = if n > 6 {
        [0.0, 1.0 / 3.0, 2.0 / 3.0, 1.0]
            .iter()
            .map(|f| ((n as f64 * f).round() as usize).saturating_sub(1).min(n - 1))
            .collect()
    } else {
        (0..n).collect()
    };
    if let Some(first) = at.first_mut() {
        *first = 0;
    }
    // The pinned layer takes the place of a tick it would touch.
    if let Some(p) = pinned.and_then(|p| layers.iter().position(|l| *l == p)) {
        at.retain(|i| (i.abs_diff(p) as f32) * each >= 13.0);
        at.push(p);
    }
    for i in at {
        // The digits stay beside the cells, however thin the first and last row are.
        let half = 4.0f32.min(rect.height() / 2.0);
        let y = paint::within(rect.top() + (i as f32 + 0.5) * each, rect.top() + half, rect.bottom() - half);
        let gutter = Rect::from_min_max(pos2(rect.left() - 40.0, y - 7.0), pos2(rect.left() - 5.0, y + 7.0));
        let ink = if pinned == Some(layers[i]) { cx.t.ink_primary } else { cx.t.ink_muted };
        place(painter, gutter, Align2::RIGHT_CENTER, Spans::new(format!("L{:02}", layers[i]), font::tick(), ink));
    }
}

/// The scale, right of the plot, in the exact colors of the cells.
pub fn color_bar(painter: &eframe::egui::Painter, cx: &Cx<'_>, plot: Rect, map: Colormap, marks: &[(f32, String)]) {
    let bar = Rect::from_min_size(pos2(plot.right() + 6.0, plot.top()), vec2(size::COLOR_BAR, plot.height()));
    let n = (bar.height() * painter.pixels_per_point()).round().max(2.0) as usize;
    let mut mesh = Mesh::default();
    for (i, c) in heat::ramp(map, n).iter().rev().enumerate() {
        let [r, g, b, _] = c.to_le_bytes();
        let y = bar.top() + i as f32 * bar.height() / n as f32;
        let line = Rect::from_min_size(pos2(bar.left(), y), vec2(bar.width(), bar.height() / n as f32));
        mesh.add_colored_rect(line, Color32::from_rgb(r, g, b));
    }
    painter.add(mesh);
    painter.rect_stroke(bar, 0.0, Stroke::new(1.0, cx.t.hairline), StrokeKind::Outside);
    for (fraction, label) in marks {
        let y = bar.bottom() - fraction * bar.height();
        let y = paint::within(y, bar.top() + 5.0, bar.bottom() - 5.0);
        let at = Rect::from_min_max(pos2(bar.right() + 3.0, y - 7.0), pos2(bar.right() + 40.0, y + 7.0));
        place(painter, at, Align2::LEFT_CENTER, Spans::new(label, font::tick(), cx.t.ink_muted));
    }
}

fn title(key: &str, layers: &[i32]) -> String {
    let range = match (layers.first(), layers.last()) {
        (Some(a), Some(b)) => format!("[{a}..{b}]"),
        _ => "N".into(),
    };
    // The key marks the folded index with a lone N.
    let mut out = String::new();
    let mut rest = key;
    while let Some(i) = rest.find('N') {
        let alone = |c: Option<char>| c.is_none_or(|c| !c.is_alphanumeric());
        let (before, after) = (rest[..i].chars().next_back(), rest[i + 1..].chars().next());
        out += &rest[..i];
        out += if alone(before) && alone(after) { &range } else { "N" };
        rest = &rest[i + 1..];
    }
    out + rest
}

pub fn show(cx: &mut Cx<'_>, ui: &mut Ui, d: &RunDetail, cell: Rect, marks: &[Mark]) {
    let t = cx.t;
    let v = cx.scene.viewport(d);
    let (grid, empty) = match cx.session.grid(cx.scene, v) {
        Some((g, _)) if g.layers.is_empty() => (None, true),
        g => (g.map(|g| g.0), false),
    };
    let head = Rect::from_min_size(cell.min, vec2(cell.width(), size::PLOT_HEADER));
    paint::hline(ui.painter(), cell.left()..=cell.right(), head.bottom(), t.hairline);

    let body = Rect::from_min_max(pos2(cell.left(), head.bottom() + 1.0), cell.max);
    let rows = grid.as_ref().map_or(48, |g| g.layers.len());
    let axes = Axes { rect: area(ui, body, rows), v };
    let painter = ui.painter_at(cell);
    plot::x_axis(&painter, t, axes, cell, AXIS_GAP, 12);

    let r = ui.interact(axes.rect, ui.scope_id().with("layers"), Sense::click_and_drag());
    let under = r.hover_pos().zip(grid.as_ref()).map(|(p, g)| row_at(axes.rect, g, p.y));
    header(cx, ui, d, head, grid.as_deref(), under);

    let Some(grid) = grid else {
        let loading = cx.scene.group.is_some() || !cx.session.hits_loaded();
        let note = match (empty, loading) {
            (true, _) => NO_SAMPLES,
            (_, true) => "fetching…",
            _ => "no layer group in this run",
        };
        place(&painter, axes.rect, Align2::CENTER_CENTER, Spans::new(note, font::small(), t.ink_muted));
        // The axis still works, which is the way back to where there is something.
        plot::draw_brush(cx, &painter, axes, r.dragged());
        plot::gestures(cx, ui, &r, axes, d);
        return;
    };
    let ppp = ui.ctx().pixels_per_point();
    let scale = Scale::new(cx.session.grid_range().unwrap_or((0.0, 1.0)));
    ui.painter().add(Callback::new_paint_callback(
        axes.rect,
        Heat {
            id: ui.scope_id().with("layers"),
            frame: cx.frame,
            policy: cx.scene.compute,
            repeat: cx.repeat,
            source: Source::Layers {
                grid: grid.clone(),
                viewport: v,
                columns: (axes.rect.width() * ppp).round() as usize,
                scale,
            },
            map: layer_map(cx.scene.colormap),
        },
    ));
    layer_ticks(&painter, cx, axes.rect, &grid.layers, cx.scene.layer);
    // Both ends, and the round values that keep clear of them.
    let mut marks_on_bar = vec![(0.0, format::brief(scale.lo)), (1.0, format::brief(scale.hi))];
    let clear = 14.0 / axes.rect.height();
    let round = scale.ticks().into_iter().map(|v| (scale.fraction(v) as f32, format::brief(v)));
    marks_on_bar.extend(round.filter(|(f, _)| *f > clear && *f < 1.0 - clear));
    color_bar(&painter, cx, axes.rect, layer_map(cx.scene.colormap), &marks_on_bar);

    let plot = ui.painter_at(axes.rect);
    plot::draw_marks(&plot, OVER, axes, marks);
    let each = axes.rect.height() / rows as f32;
    if let Some(row) = cx.scene.layer.and_then(|l| grid.layers.iter().position(|x| *x == l)) {
        // Around the row rather than through it: the row is what matters.
        for y in [row as f32 * each - 1.0, (row + 1) as f32 * each] {
            paint::hline(&plot, axes.rect.left()..=axes.rect.right(), axes.rect.top() + y, ON_CELLS);
        }
    }
    if let Some(p) = cx.session.grid_peak(cx.scene, v) {
        point_at(&plot, axes, &grid, &p);
    }
    if let Some(row) = under {
        let y = axes.rect.top() + (row as f32 + 0.5) * each;
        paint::hline(&plot, axes.rect.left()..=axes.rect.right(), y, ON_CELLS);
    }
    plot::draw_brush(cx, &plot, axes, r.dragged());

    if r.clicked()
        && let Some(row) = under
    {
        let layer = grid.layers[row];
        cx.scene.layer = if cx.scene.layer == Some(layer) { None } else { Some(layer) };
    }
    plot::gestures(cx, ui, &r, axes, d);
}

/// A ring around the layer that leaves the others behind, and how far it does.
fn point_at(plot: &eframe::egui::Painter, axes: Axes, g: &LayerGrid, p: &heat::Peak) {
    let each = axes.rect.height() / g.layers.len() as f32;
    let start = g.first + p.column as i64 * g.width;
    let (x0, x1) = (axes.x(start as f64), axes.x((start + g.width) as f64));
    let half = ((x1 - x0) / 2.0).max(3.0) + 3.0;
    let y = axes.rect.top() + (p.row as f32 + 0.5) * each;
    let ring = Rect::from_center_size(pos2((x0 + x1) / 2.0, y), vec2(2.0 * half, each + 6.0));
    plot.rect_stroke(paint::snap_rect(plot, ring), 0.0, Stroke::new(1.0, OVER.spike_amber), StrokeKind::Outside);

    let label = Spans::new(format!("L{:02} ", g.layers[p.row]), font::tick(), OVER.spike_amber)
        .then(format::brief(p.value), font::tick(), OVER.spike_amber)
        .then(format!(" · {}× med", format::brief(p.times)), font::tick(), OVER.spike_amber)
        .galley(plot);
    let size = label.size();
    let left =
        if ring.left() - 8.0 - size.x > axes.rect.left() { ring.left() - 8.0 - size.x } else { ring.right() + 8.0 };
    // Above the row, clear of the lines around a selected one.
    let above = ring.top() - 3.0 - size.y;
    let top = if above > axes.rect.top() { above } else { ring.bottom() + 3.0 };
    let at = Rect::from_min_size(paint::snap(plot, pos2(left, top)), size);
    plot.rect_filled(at.expand2(vec2(3.0, 0.0)), 0.0, Color32::from_black_alpha(0xB0));
    plot.galley(at.min, label, Color32::PLACEHOLDER);
}

/// A ratio scale makes no sense for a norm.
fn layer_map(map: Colormap) -> Colormap {
    if map == Colormap::Viridis { Colormap::Viridis } else { Colormap::Inferno }
}

fn row_at(rect: Rect, g: &LayerGrid, y: f32) -> usize {
    let f = ((y - rect.top()) / rect.height()).clamp(0.0, 0.9999);
    (f * g.layers.len() as f32) as usize
}

fn header(cx: &mut Cx<'_>, ui: &mut Ui, d: &RunDetail, head: Rect, grid: Option<&LayerGrid>, under: Option<usize>) {
    let t = cx.t;
    let mut bar = Bar::new(ui, t, head);
    if bar
        .button(Side::Right, "close heatmap", Spans::new("[×]", font::mono(), t.ink_secondary))
        .is_some_and(|r| r.clicked())
    {
        cx.scene.heatmap = false;
    }
    let map = layer_map(cx.scene.colormap);
    let label = Spans::new(format!("[{}]", map.name()), font::mono(), t.ink_secondary);
    if bar.button(Side::Right, "layer colors", label).is_some_and(|r| r.on_hover_text("switch colors").clicked()) {
        cx.scene.colormap = if map == Colormap::Inferno { Colormap::Viridis } else { Colormap::Inferno };
    }
    if let Some(layer) = cx.scene.layer {
        let pinned = cx.scene.pinned_metric.is_some();
        let text = if pinned { format!("[Unpin L{layer:02}]") } else { format!("[Pin L{layer:02}]") };
        let r = bar.button(Side::Right, "pin layer", Spans::new(text, font::mono(), t.ink_secondary));
        if r.is_some_and(|r| r.on_hover_text("this layer's curve in the last panel").clicked()) {
            cx.scene.pin_layer(d);
        }
    }
    bar.separator(Side::Right);

    if let Some(g) = grid.filter(|g| !g.layers.is_empty()) {
        let v = cx.scene.viewport(d);
        let row = under.or_else(|| cx.scene.layer.and_then(|l| g.layers.iter().position(|x| *x == l)));
        let cursor = cx.scene.cursor.filter(|s| v.contains(*s)).map(|s| s.floor() as i64);
        // Without a pointer, the cell that stands out, or the latest one in view.
        let peak = cx.session.grid_peak(cx.scene, v).filter(|p| cursor.is_none() && under.is_none_or(|r| r == p.row));
        let row = peak.map(|p| p.row).or(row).unwrap_or(0);
        let last = trk_viz_scene::scene::last_step(d).min(v.end.ceil() as i64 - 1);
        let step = cursor.or(peak.map(|p| g.first + p.column as i64 * g.width)).unwrap_or(last);
        let column = g.column(step).map(|c| g.shown(c));
        let cell = column.map(|c| g.cell(row, c));
        let value = cell.map_or(f64::NAN, |i| g.values[i]);
        let nan = cell.is_some_and(|i| g.nan_count[i] > 0);
        let cell = cell.filter(|i| g.count[*i] > 0);
        let times = column.and_then(|c| g.median(c)).map(|m| value / m).filter(|x| x.is_finite());
        let (value, ink) = match (cell, nan && peak.is_none()) {
            (None, _) => ("—".into(), t.ink_muted),
            (_, true) => ("NaN".into(), t.nan_vermilion),
            _ => (format::fixed(value, if value.abs() >= 0.1 { 2 } else { 4 }), t.ink_primary),
        };
        let mono = font::mono;
        let hot = times.is_some_and(|x| x > 2.5);
        let times = times.map_or("—".into(), |x| format!("{x:.1}×"));
        bar.fixed(
            Side::Right,
            92.0,
            Align2::RIGHT_CENTER,
            Spans::new(times, mono(), if hot { t.spike_amber } else { t.ink_primary }).then(
                " med",
                mono(),
                t.ink_muted,
            ),
        );
        bar.separator(Side::Right);
        bar.fixed(
            Side::Right,
            86.0,
            Align2::RIGHT_CENTER,
            Spans::new("val ", mono(), t.ink_muted).then(value, mono(), ink),
        );
        bar.separator(Side::Right);
        let at = Spans::new(format!("L{:02}", g.layers[row]), mono(), t.ink_primary);
        bar.fixed(
            Side::Right,
            132.0,
            Align2::RIGHT_CENTER,
            at.then(" · step ", mono(), t.ink_muted).then(format::steps(step), mono(), t.ink_primary),
        );
    }

    let group = cx.scene.group.clone().unwrap_or_default();
    let name = grid.map_or(group.clone(), |g| title(&group, &g.layers));
    let label = Spans::new("LAYER HEATMAP: ", font::small(), t.ink_secondary).then(name, font::mono(), t.ink_primary);
    let room = bar.room() - 8.0;
    if let Some(r) = bar.take(Side::Left, room.max(0.0)) {
        place(bar.ui.painter(), r, Align2::LEFT_CENTER, label);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn titles_show_which_layers() {
        let layers: Vec<i32> = (0..48).collect();
        assert_eq!(title("grad/norm/stacked_blocks.N.attn.w_o", &layers), "grad/norm/stacked_blocks.[0..47].attn.w_o");
        assert_eq!(title("NaN/layer_N/Norm", &layers), "NaN/layer_[0..47]/Norm");
        assert_eq!(title("N/x", &[3]), "[3..3]/x");
    }
}
