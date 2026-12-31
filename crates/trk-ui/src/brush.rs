//! A window on a step track: drag its edges, its middle, or empty track for a new one.

use crate::{
    paint::{self, vline},
    theme::WireframeTheme,
};
use eframe::egui::{CursorIcon, Id, PointerButton, Rect, Sense, Ui};
use trk_viz_scene::Viewport;

#[derive(Clone, Copy, Debug, PartialEq)]
enum Grab {
    Start,
    End,
    /// Steps between the pointer and the window's start.
    Middle(f64),
    /// Where a new window began.
    New(f64),
}

/// What a press at `x` takes hold of. Edges win over the middle.
fn grab(x: f32, edges: [f32; 2], step: f64, start: f64) -> Grab {
    const REACH: f32 = 6.0;
    let near = |e: f32| (x - e).abs() <= REACH;
    match (near(edges[0]), near(edges[1])) {
        // A window narrower than the handles: outside of it still means the edge on that side.
        (true, true) if x > edges[1] => Grab::End,
        (true, true) if x >= edges[0] => Grab::Middle(step - start),
        (true, _) => Grab::Start,
        (_, true) => Grab::End,
        _ if x > edges[0] && x < edges[1] => Grab::Middle(step - start),
        _ => Grab::New(step),
    }
}

fn dragged(g: Grab, at: f64, [a, b]: [f64; 2], full: Viewport) -> [f64; 2] {
    match g {
        Grab::Start => [at.min(b - 1.0), b],
        Grab::End => [a, at.max(a + 1.0)],
        Grab::Middle(offset) => {
            let start = (at - offset).clamp(full.start, (full.end - (b - a)).max(full.start));
            [start, start + (b - a)]
        }
        Grab::New(from) => [at.min(from), at.max(from).max(at.min(from) + 1.0)],
    }
}

/// Draws the window over `track` and returns where the pointer moved it.
pub fn show(
    ui: &Ui,
    t: &WireframeTheme,
    id: Id,
    track: Rect,
    full: Viewport,
    window: [f64; 2],
) -> (Option<[f64; 2]>, bool) {
    let x = |s: f64| track.left() + full.fraction(s) as f32 * track.width();
    let edges = window.map(x);
    let r = ui.interact(track.expand2(eframe::egui::vec2(4.0, 0.0)), id, Sense::click_and_drag());
    let step = |x: f32| full.step_at(f64::from((x - track.left()) / track.width())).clamp(full.start, full.end);

    let body = Rect::from_x_y_ranges(edges[0]..=edges[1].max(edges[0] + 1.0), track.y_range());
    let painter = ui.painter();
    painter.rect_filled(body, 0.0, t.accent_active.gamma_multiply(0.12));
    for (i, e) in edges.into_iter().enumerate() {
        // Two points wide, inside the window.
        let e = if i == 0 { e } else { e - 2.0 };
        vline(painter, e, track.y_range().into(), t.accent_active);
        vline(painter, e + 1.0, track.y_range().into(), t.accent_active);
    }

    let hover = r.hover_pos().map(|p| grab(p.x, edges, step(p.x), window[0]));
    let cursor = match hover {
        Some(Grab::Start | Grab::End) => Some(CursorIcon::ResizeHorizontal),
        Some(Grab::Middle(_)) => Some(CursorIcon::Grab),
        Some(Grab::New(_)) => Some(CursorIcon::Crosshair),
        None => None,
    };
    if let Some(c) = cursor {
        ui.ctx().set_cursor_icon(c);
    }

    let origin = ui.input(|i| i.pointer.press_origin());
    if r.drag_started_by(PointerButton::Primary)
        && let Some(p) = origin
    {
        ui.data_mut(|d| d.insert_temp(id, grab(p.x, edges, step(p.x), window[0])));
    }
    let held: Option<Grab> = ui.data(|d| d.get_temp(id));
    let mut moved = None;
    if let (Some(g), Some(p), true) = (held, r.interact_pointer_pos(), r.dragged()) {
        moved = Some(dragged(g, step(p.x), window, full));
    }
    if r.drag_stopped() {
        ui.data_mut(|d| d.remove::<Grab>(id));
    }
    (moved, r.double_clicked())
}

/// A tick on the track.
pub fn event(ui: &Ui, track: Rect, full: Viewport, step: i64, color: eframe::egui::Color32) {
    let x = track.left() + full.fraction(step as f64) as f32 * track.width();
    paint::vline(ui.painter(), x, track.top()..=track.bottom(), color);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_press_takes_the_nearest_part() {
        let edges = [100.0, 200.0];
        assert_eq!(grab(97.0, edges, 0.0, 50.0), Grab::Start);
        assert_eq!(grab(203.0, edges, 0.0, 50.0), Grab::End);
        assert_eq!(grab(150.0, edges, 75.0, 50.0), Grab::Middle(25.0));
        assert_eq!(grab(300.0, edges, 150.0, 50.0), Grab::New(150.0));
        // A sliver can still be moved and widened both ways.
        let sliver = [100.0, 102.0];
        assert_eq!(grab(101.0, sliver, 50.5, 50.0), Grab::Middle(0.5));
        assert_eq!((grab(96.0, sliver, 0.0, 50.0), grab(106.0, sliver, 0.0, 50.0)), (Grab::Start, Grab::End));
    }

    #[test]
    fn a_window_never_turns_inside_out_or_leaves_the_run() {
        let full = Viewport::new(0.0, 1000.0);
        assert_eq!(dragged(Grab::Start, 900.0, [100.0, 200.0], full), [199.0, 200.0]);
        assert_eq!(dragged(Grab::End, 50.0, [100.0, 200.0], full), [100.0, 101.0]);
        assert_eq!(dragged(Grab::Middle(50.0), 1000.0, [100.0, 200.0], full), [900.0, 1000.0]);
        assert_eq!(dragged(Grab::Middle(50.0), 0.0, [100.0, 200.0], full), [0.0, 100.0]);
        assert_eq!(dragged(Grab::New(500.0), 300.0, [0.0, 1.0], full), [300.0, 500.0]);
    }
}
