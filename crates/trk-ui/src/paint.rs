//! Small pieces of the wireframe: hairlines, mixed-style text, and one-row bars that never wrap.

use crate::theme::{WireframeTheme, font, radius};
use eframe::egui::{
    self, Align, Align2, Color32, FontId, Id, Mesh, Painter, Pos2, Rect, Response, Sense, Shape, Stroke, StrokeKind,
    Ui, Vec2, pos2,
    text::{LayoutJob, TextFormat},
    vec2,
};
use trk_viz_scene::{heat, link::Colormap};

/// One line of text in several fonts and colors.
#[derive(Clone, Default)]
pub struct Spans(LayoutJob);

impl Spans {
    pub fn new(text: impl AsRef<str>, font: FontId, color: Color32) -> Self {
        Self::default().then(text, font, color)
    }
    pub fn then(self, text: impl AsRef<str>, font: FontId, color: Color32) -> Self {
        self.after(0.0, text, font, color)
    }
    /// Like `then`, with space before it.
    pub fn after(mut self, space: f32, text: impl AsRef<str>, font: FontId, color: Color32) -> Self {
        let format = TextFormat { font_id: font, color, valign: Align::Center, ..TextFormat::default() };
        self.0.append(text.as_ref(), space, format);
        self
    }
    pub fn append(mut self, other: Self) -> Self {
        let base = self.0.text.len();
        self.0.text += &other.0.text;
        self.0.sections.extend(other.0.sections.into_iter().map(|mut s| {
            s.byte_range = (s.byte_range.start + base)..(s.byte_range.end + base);
            s
        }));
        self
    }
    pub fn galley(self, painter: &Painter) -> std::sync::Arc<egui::Galley> {
        painter.layout_job(self.0)
    }
    pub fn job(self) -> LayoutJob {
        self.0
    }
    /// Cut off with an ellipsis at `width`.
    pub fn clipped(mut self, painter: &Painter, width: f32) -> std::sync::Arc<egui::Galley> {
        self.0.wrap = egui::text::TextWrapping::truncate_at_width(width.max(0.0));
        painter.layout_job(self.0)
    }
}

/// Draws `spans` against `anchor` of `rect` and returns where they went.
pub fn place(painter: &Painter, rect: Rect, anchor: Align2, spans: Spans) -> Rect {
    let galley = spans.clipped(painter, rect.width());
    let at = anchor.align_size_within_rect(galley.size(), rect);
    // On whole pixels, so digits stay crisp.
    let at = Rect::from_min_size(snap(painter, at.min), at.size());
    painter.galley(at.min, galley, Color32::PLACEHOLDER);
    at
}

pub fn snap(painter: &Painter, p: Pos2) -> Pos2 {
    let ppp = painter.pixels_per_point();
    pos2((p.x * ppp).round() / ppp, (p.y * ppp).round() / ppp)
}

/// A rectangle on whole pixels.
pub fn snap_rect(painter: &Painter, r: Rect) -> Rect {
    Rect::from_min_max(snap(painter, r.min), snap(painter, r.max))
}

/// Exactly one physical pixel at 100 % scale, starting at `y`.
pub fn hline(painter: &Painter, x: std::ops::RangeInclusive<f32>, y: f32, color: Color32) {
    let y = snap(painter, pos2(0.0, y)).y;
    painter.rect_filled(Rect::from_min_max(pos2(*x.start(), y), pos2(*x.end(), y + thick(painter))), 0.0, color);
}
pub fn vline(painter: &Painter, x: f32, y: std::ops::RangeInclusive<f32>, color: Color32) {
    let x = snap(painter, pos2(x, 0.0)).x;
    painter.rect_filled(Rect::from_min_max(pos2(x, *y.start()), pos2(x + thick(painter), *y.end())), 0.0, color);
}
/// One point, rounded to whole pixels.
fn thick(painter: &Painter) -> f32 {
    painter.pixels_per_point().round().max(1.0) / painter.pixels_per_point()
}

/// `v` within `low..=high`, or the middle where a plot is too small for the two to be apart.
pub fn within(v: f32, low: f32, high: f32) -> f32 {
    if low <= high { v.clamp(low, high) } else { f32::midpoint(low, high) }
}

/// A dashed or dotted vertical line, one pixel wide.
pub fn vdash(painter: &Painter, x: f32, y: std::ops::RangeInclusive<f32>, dash: f32, gap: f32, color: Color32) {
    let mut at = snap(painter, pos2(0.0, *y.start())).y;
    while at < *y.end() {
        vline(painter, x, at..=(at + dash).min(*y.end()), color);
        at += dash + gap;
    }
}

pub fn triangle(painter: &Painter, center: Pos2, size: f32, color: Color32) {
    let (w, h) = (size * 0.62, size * 0.5);
    let points = vec![center + vec2(0.0, -h), center + vec2(w, h), center + vec2(-w, h)];
    painter.add(Shape::convex_polygon(points, color, Stroke::NONE));
}

pub fn cross(painter: &Painter, center: Pos2, size: f32, color: Color32) {
    let r = size / 2.0;
    for d in [vec2(r, r), vec2(r, -r)] {
        painter.line_segment([center - d, center + d], Stroke::new(1.25, color));
    }
}

/// A ring with its left half filled. Neither bundled font has the character.
pub fn half_disc(painter: &Painter, center: Pos2, radius: f32, color: Color32) {
    let arc = (0..=12).map(|i| {
        let a = std::f32::consts::FRAC_PI_2 + std::f32::consts::PI * i as f32 / 12.0;
        center + radius * vec2(a.cos(), a.sin())
    });
    painter.add(Shape::convex_polygon(arc.collect(), color, Stroke::NONE));
    painter.circle_stroke(center, radius, Stroke::new(1.0, color));
}

/// Geometric padlock icon (bundled fonts omit emoji `🔒`).
pub fn lock(painter: &Painter, center: Pos2, size: f32, color: Color32) {
    let body_w = (size * 0.72).max(5.0);
    let body_h = (size * 0.48).max(4.0);
    let body = Rect::from_center_size(center + vec2(0.0, size * 0.16), vec2(body_w, body_h));
    painter.rect_filled(body, 1.0, color);
    let arch_r = (body_w * 0.30).max(1.8);
    let arch_c = pos2(center.x, body.top() - arch_r * 0.35);
    let mut pts: Vec<Pos2> = Vec::with_capacity(11);
    pts.push(pos2(arch_c.x - arch_r, body.top()));
    for i in 0..=8 {
        let a = std::f32::consts::PI + std::f32::consts::PI * (i as f32 / 8.0);
        pts.push(arch_c + arch_r * vec2(a.cos(), a.sin()));
    }
    pts.push(pos2(arch_c.x + arch_r, body.top()));
    painter.add(Shape::line(pts, Stroke::new(1.2, color)));
}

/// Crisp filled diamond marker (`◆`), used for `11-avg` checkpoint-average points.
pub fn diamond(painter: &Painter, center: Pos2, size: f32, color: Color32) {
    let r = size * 0.5;
    let points = vec![center + vec2(0.0, -r), center + vec2(r, 0.0), center + vec2(0.0, r), center + vec2(-r, 0.0)];
    painter.add(Shape::convex_polygon(points, color, Stroke::NONE));
}

/// Crisp vector gear icon for the top-bar Settings button (bundled fonts omit `⚙`).
pub fn gear(painter: &Painter, center: Pos2, r: f32, color: Color32) {
    let inner = r * 0.36;
    let mid = r * 0.72;
    let outer = r;
    painter.circle_stroke(center, mid, Stroke::new(1.25, color));
    painter.circle_stroke(center, inner, Stroke::new(1.1, color));
    for i in 0..8 {
        let a = std::f32::consts::TAU * (i as f32 / 8.0);
        let dir = vec2(a.cos(), a.sin());
        painter.line_segment([center + dir * (mid - 0.3), center + dir * outer], Stroke::new(1.4, color));
    }
}

/// Crisp vector counter-clockwise reset arrow (bundled fonts omit `↺` U+21BA).
pub fn reset_arrow(painter: &Painter, center: Pos2, r: f32, color: Color32) {
    const SEGMENTS: usize = 12;
    let start = 0.65 * std::f32::consts::PI;
    let end = -0.85 * std::f32::consts::PI;
    let mut pts = Vec::with_capacity(SEGMENTS + 1);
    for i in 0..=SEGMENTS {
        let t = i as f32 / SEGMENTS as f32;
        let a = start + (end - start) * t;
        pts.push(center + r * vec2(a.cos(), a.sin()));
    }
    painter.add(Shape::line(pts, Stroke::new(1.25, color)));
    // Counter-clockwise tangent at `end` (decreasing angle in Y-down screen coordinates).
    let rad = vec2(end.cos(), end.sin());
    let fwd = vec2(end.sin(), -end.cos());
    let tip = center + rad * r;
    let head = vec![
        tip + fwd * (r * 0.50),
        tip - fwd * (r * 0.30) + rad * (r * 0.52),
        tip - fwd * (r * 0.30) - rad * (r * 0.48),
    ];
    painter.add(Shape::convex_polygon(head, color, Stroke::NONE));
}

/// Inline gradient swatch showing the exact shader LUT for `map`.
pub fn colormap_swatch(painter: &Painter, rect: Rect, map: Colormap, hairline: Color32) {
    const N: usize = 12;
    let ramp = heat::ramp(map, N);
    let mut mesh = Mesh::default();
    let step = rect.width() / N as f32;
    for (i, c) in ramp.iter().enumerate() {
        let [r, g, b, _] = c.to_le_bytes();
        let x = rect.left() + i as f32 * step;
        let cell = Rect::from_min_max(pos2(x, rect.top()), pos2((x + step).min(rect.right()), rect.bottom()));
        mesh.add_colored_rect(cell, Color32::from_rgb(r, g, b));
    }
    painter.add(mesh);
    if map == Colormap::LogRatio {
        // Subtle center tick denotes symmetric 1.0x zero-log midpoint.
        vline(
            painter,
            rect.center().x,
            rect.top()..=rect.bottom(),
            Color32::from_rgba_unmultiplied(255, 255, 255, 160),
        );
    }
    painter.rect_stroke(rect, 1.0, Stroke::new(1.0, hairline), StrokeKind::Outside);
}

/// Flat Zed-inspired toggle switch (`40x24` hit target, `12 px` pill radius).
pub fn toggle_switch(ui: &mut Ui, t: &WireframeTheme, rect: Rect, id: Id, on: bool) -> Response {
    let response = ui.interact(rect, id, Sense::click()).on_hover_cursor(egui::CursorIcon::PointingHand);
    let p = ui.painter();
    let track = Rect::from_center_size(rect.center(), vec2(36.0, 20.0));
    let (fill, border, knob_color) = if on {
        (t.accent_tint, t.accent_active, t.accent_active)
    } else if response.hovered() {
        (t.bg_hover, t.hairline_strong, t.ink_primary)
    } else {
        (t.bg_input, t.hairline_strong, t.ink_secondary)
    };
    p.rect_filled(track, radius::PILL, fill);
    p.rect_stroke(track, radius::PILL, Stroke::new(1.0, border), StrokeKind::Inside);
    let knob_x = if on { track.right() - 10.0 } else { track.left() + 10.0 };
    p.circle_filled(pos2(knob_x, track.center().y), 6.0, knob_color);
    response
}

/// Flat monospace keycap pill (`4 px` radius), returning its rendered width.
pub fn keycap(painter: &Painter, pos: Pos2, text: &str, t: &WireframeTheme) -> f32 {
    let galley = Spans::new(text, font::tick(), t.ink_secondary).galley(painter);
    let w = (galley.size().x + 10.0).max(20.0).ceil();
    let h = 18.0;
    let r = Rect::from_min_size(pos2(pos.x, (pos.y - h * 0.5).round()), vec2(w, h));
    painter.rect_filled(r, radius::CONTROL, t.bg_input);
    painter.rect_stroke(r, radius::CONTROL, Stroke::new(1.0, t.hairline_strong), StrokeKind::Inside);
    let at = r.center() - galley.size() * 0.5;
    painter.galley(snap(painter, at), galley, Color32::PLACEHOLDER);
    w
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Side {
    Left,
    Right,
}

/// A bar filled from both ends. What no longer fits is left out instead of wrapping or overlapping.
pub struct Bar<'a> {
    pub ui: &'a mut Ui,
    pub t: &'static WireframeTheme,
    pub rect: Rect,
    left: f32,
    right: f32,
    /// Separators waiting for something to separate.
    pending: [bool; 2],
    /// Space on each side of a separator.
    pub apart: f32,
}

impl<'a> Bar<'a> {
    pub fn new(ui: &'a mut Ui, t: &'static WireframeTheme, rect: Rect) -> Self {
        let pad = crate::theme::size::PAD;
        Self { ui, t, rect, left: rect.left() + pad, right: rect.right() - pad, pending: [false; 2], apart: 4.0 }
    }

    pub fn room(&self) -> f32 {
        (self.right - self.left).max(0.0)
    }
    /// How much of the bar the right side has used.
    pub fn room_taken(&self) -> f32 {
        self.rect.right() - crate::theme::size::PAD - self.right
    }
    /// Reserves `width` at one end.
    pub fn take(&mut self, side: Side, width: f32) -> Option<Rect> {
        let line = self.pending[side as usize];
        let around = 2.0 * self.apart + 1.0;
        if width + if line { around } else { 0.0 } > self.room() + 0.5 {
            return None;
        }
        self.pending[side as usize] = false;
        if line && let Some(r) = self.take(side, around) {
            let inset = (r.height() * 0.22).round();
            vline(self.ui.painter(), r.center().x, r.top() + inset..=r.bottom() - inset, self.t.hairline_strong);
        }
        let x = match side {
            Side::Left => {
                self.left += width;
                self.left - width
            }
            Side::Right => {
                self.right -= width;
                self.right
            }
        };
        Some(Rect::from_min_size(pos2(x, self.rect.top()), vec2(width, self.rect.height())))
    }
    pub fn gap(&mut self, side: Side, width: f32) {
        self.take(side, width);
    }
    /// `│` with `apart` on both sides, before the next thing on this side, if there is room for one.
    pub fn separator(&mut self, side: Side) {
        self.pending[side as usize] = true;
    }

    pub fn text(&mut self, side: Side, spans: Spans) -> Option<Rect> {
        let galley = spans.galley(self.ui.painter());
        let r = self.take(side, galley.size().x)?;
        self.draw(r, galley);
        Some(r)
    }
    /// Text that keeps `width` whatever it says, so nothing beside it moves.
    pub fn fixed(&mut self, side: Side, width: f32, anchor: Align2, spans: Spans) -> Option<Rect> {
        let r = self.take(side, width)?;
        place(self.ui.painter(), r, anchor, spans);
        Some(r)
    }
    fn draw(&self, r: Rect, galley: std::sync::Arc<egui::Galley>) {
        let y = r.center().y - galley.size().y / 2.0;
        self.ui.painter().galley(snap(self.ui.painter(), pos2(r.left(), y)), galley, Color32::PLACEHOLDER);
    }

    /// Clickable text.
    pub fn button(&mut self, side: Side, id: impl std::hash::Hash + std::fmt::Debug, spans: Spans) -> Option<Response> {
        let galley = spans.galley(self.ui.painter());
        let r = self.take(side, galley.size().x + 8.0)?;
        let response = self.click(r, id);
        self.draw(
            Rect::from_min_size(r.min + vec2(4.0, 0.0), galley.size() + vec2(0.0, r.height() - galley.size().y)),
            galley,
        );
        Some(response)
    }
    /// Bordered flat action chip (`4 px` radius); active chips carry `accent_tint` fill and a `2 px` bottom accent bar.
    pub fn chip(
        &mut self,
        side: Side,
        id: impl std::hash::Hash + std::fmt::Debug,
        spans: Spans,
        active: bool,
    ) -> Option<Response> {
        let galley = spans.galley(self.ui.painter());
        let r = self.take(side, galley.size().x.ceil() + 14.0)?;
        let face = r.shrink2(vec2(0.0, 3.0));
        let id = self.ui.scope_id().with(id);
        let response = self.ui.interact(r, id, Sense::click()).on_hover_cursor(egui::CursorIcon::PointingHand);
        let painter = self.ui.painter();
        let (fill, border) = if active {
            (self.t.accent_tint, self.t.accent_active)
        } else if response.hovered() {
            (self.t.bg_hover, self.t.hairline_strong)
        } else {
            (self.t.bg_canvas, self.t.hairline_strong)
        };
        painter.rect_filled(face, radius::CONTROL, fill);
        painter.rect_stroke(face, radius::CONTROL, Stroke::new(1.0, border), StrokeKind::Inside);
        if active {
            let line = Rect::from_min_max(
                pos2(face.left() + 2.0, face.bottom() - 2.0),
                pos2(face.right() - 2.0, face.bottom()),
            );
            painter.rect_filled(line, 0.0, self.t.accent_active);
        }
        if response.has_focus() {
            painter.rect_stroke(face, radius::CONTROL, Stroke::new(1.0, self.t.accent_active), StrokeKind::Inside);
        }
        let at = face.center() - galley.size() * 0.5;
        painter.galley(snap(painter, at), galley, Color32::PLACEHOLDER);
        Some(response)
    }

    /// The hit area and hover fill of a button.
    pub fn click(&mut self, r: Rect, id: impl std::hash::Hash + std::fmt::Debug) -> Response {
        let id = self.ui.scope_id().with(id);
        let response = self.ui.interact(r, id, Sense::click()).on_hover_cursor(egui::CursorIcon::PointingHand);
        let face = r.shrink2(vec2(0.0, 3.0));
        if response.hovered() {
            self.ui.painter().rect_filled(face, radius::CONTROL, self.t.bg_hover);
        }
        if response.has_focus() {
            self.ui.painter().rect_stroke(
                face,
                radius::CONTROL,
                Stroke::new(1.0, self.t.accent_active),
                StrokeKind::Inside,
            );
        }
        response
    }

    /// One choice out of a few. Returns the one just clicked.
    pub fn segments<T: Copy + PartialEq>(
        &mut self,
        side: Side,
        id: &str,
        items: &[(T, Spans)],
        active: impl Fn(T) -> bool,
    ) -> Option<T> {
        let galleys: Vec<_> = items.iter().map(|(_, s)| s.clone().galley(self.ui.painter())).collect();
        let widths: Vec<f32> = galleys.iter().map(|g| g.size().x.ceil() + 14.0).collect();
        let r = self.take(side, widths.iter().sum())?;
        let frame = r.shrink2(vec2(0.0, 3.0));
        self.ui.painter().rect_filled(frame, radius::CONTROL, self.t.bg_canvas);
        let (mut x, mut clicked) = (r.left(), None);
        for (i, ((value, _), (galley, width))) in items.iter().zip(galleys.into_iter().zip(widths)).enumerate() {
            let cell = Rect::from_min_size(pos2(x, frame.top()), vec2(width, frame.height()));
            let response = self.ui.interact(cell, self.ui.scope_id().with((id, i)), Sense::click());
            let response = response.on_hover_cursor(egui::CursorIcon::PointingHand);
            let painter = self.ui.painter();
            if active(*value) {
                painter.rect_filled(cell, radius::COMPACT, self.t.accent_tint);
                let line = Rect::from_min_max(
                    pos2(cell.left() + 1.0, cell.bottom() - 2.0),
                    pos2(cell.right() - 1.0, cell.bottom()),
                );
                painter.rect_filled(line, 0.0, self.t.accent_active);
            } else if response.hovered() {
                painter.rect_filled(cell, radius::COMPACT, self.t.bg_hover);
            }
            if i > 0 {
                vline(painter, x, frame.top()..=frame.bottom(), self.t.hairline);
            }
            let at = cell.center() - galley.size() / 2.0;
            painter.galley(snap(painter, at), galley, Color32::PLACEHOLDER);
            if response.clicked() {
                clicked = Some(*value);
            }
            x += width;
        }
        self.ui.painter().rect_stroke(
            frame,
            radius::CONTROL,
            Stroke::new(1.0, self.t.hairline_strong),
            StrokeKind::Inside,
        );
        clicked
    }

    /// A one-line text field. `focus` puts the cursor into it.
    pub fn input(
        &mut self,
        side: Side,
        id: Id,
        width: f32,
        text: &mut String,
        hint: &str,
        focus: bool,
    ) -> Option<Response> {
        let r = self.take(side, width)?;
        Some(input(self.ui, self.t, r.shrink2(vec2(0.0, 3.0)), id, text, hint, focus))
    }
}

pub fn input(ui: &mut Ui, t: &WireframeTheme, r: Rect, id: Id, text: &mut String, hint: &str, focus: bool) -> Response {
    let edit = egui::TextEdit::singleline(text)
        .id(id)
        .font(font::mono())
        .text_color(t.ink_primary)
        .frame(egui::Frame::NONE)
        .align(Align2::LEFT_CENTER)
        .hint_text(egui::RichText::new(hint).font(font::mono()).color(t.ink_muted))
        .desired_width(r.width() - 12.0);
    ui.painter().rect_filled(r, radius::CONTROL, t.bg_input);
    let response = ui.put(r.shrink2(vec2(6.0, 0.0)), edit);
    if focus {
        response.request_focus();
    }
    let line = if response.has_focus() { t.accent_active } else { t.hairline_strong };
    ui.painter().rect_stroke(r, radius::CONTROL, Stroke::new(1.0, line), StrokeKind::Inside);
    response
}

/// Lines in a flat box that follows the pointer or hangs below `at`.
pub fn popover(ui: &Ui, t: &WireframeTheme, id: Id, at: Pos2, size: Vec2, content: impl FnOnce(&mut Ui, Rect)) {
    let screen = ui.ctx().content_rect().shrink(4.0);
    let x = at.x.min(screen.right() - size.x).max(screen.left());
    let y = at.y.min(screen.bottom() - size.y).max(screen.top());
    let r = Rect::from_min_size(pos2(x.round(), y.round()), size);
    egui::Area::new(id).order(egui::Order::Foreground).fixed_pos(r.min).interactable(false).show(ui.ctx(), |ui| {
        ui.allocate_rect(r, Sense::hover());
        box_(ui.painter(), t, r);
        content(ui, r.shrink2(vec2(8.0, 6.0)));
    });
}

/// The part of `height` that table rows fill completely, so none is cut in half at rest.
pub fn whole_rows(height: f32) -> f32 {
    use crate::theme::size::TABLE_ROW;
    ((height + 0.5) / TABLE_ROW).floor().max(1.0) * TABLE_ROW
}

pub fn box_(painter: &Painter, t: &WireframeTheme, r: Rect) {
    painter.rect_filled(r, radius::CONTROL, t.bg_panel);
    painter.rect_stroke(r, radius::CONTROL, Stroke::new(1.0, t.hairline_strong), StrokeKind::Inside);
}
