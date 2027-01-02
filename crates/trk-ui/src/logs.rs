//! Compact console log tail drawer anchored below the Screen 2 run context bar.

use crate::{
    app::Cx,
    paint::{self, Bar, Side, Spans},
    theme::{font, size},
};
use eframe::egui::{Area, Id, Order, Pos2, Rect, ScrollArea, Sense, TextEdit, Ui, pos2, vec2};
use trk_core::console::ConsoleStream;

const WIDTH: f32 = 560.0;
const HEIGHT: f32 = 340.0;
const HEAD: f32 = 24.0;
const FILTER_H: f32 = 24.0;

pub fn show(cx: &mut Cx<'_>, ui: &Ui, at: Pos2) {
    let t = cx.t;
    let screen = ui.ctx().content_rect();
    let width = WIDTH.min((screen.width() - 16.0).max(280.0));
    let height = HEIGHT.min((screen.bottom() - at.y - 8.0).max(160.0));
    let x = at.x.min(screen.right() - width - 8.0).max(screen.left() + 8.0);
    let area = Area::new(Id::unique("trk_console_logs")).order(Order::Foreground).fixed_pos(pos2(x, at.y)).show(
        ui.ctx(),
        |ui| {
            let (rect, _) = ui.allocate_exact_size(vec2(width, height), Sense::click());
            paint::box_(ui.painter(), t, rect);

            let head = Rect::from_min_size(rect.min, vec2(width, HEAD));
            let mut bar = Bar::new(ui, t, head);
            let title = match cx.session.logs() {
                Ok(Some(p)) => format!("Console Logs ({} lines)", p.total_lines),
                _ => "Console Logs".into(),
            };
            bar.text(Side::Left, Spans::new(title, font::small(), t.ink_primary));
            if bar
                .button(Side::Right, "close_logs", Spans::new("×", font::small(), t.ink_secondary))
                .is_some_and(|b| b.clicked())
            {
                cx.scene.logs = false;
            }
            bar.gap(Side::Right, 6.0);
            if bar
                .button(Side::Right, "refresh_logs", Spans::new("↻ Refresh", font::tick(), t.ink_secondary))
                .is_some_and(|b| b.clicked())
            {
                cx.scene.logs_refresh = cx.scene.logs_refresh.wrapping_add(1);
            }
            paint::hline(ui.painter(), rect.left()..=rect.right(), head.bottom() - 1.0, t.hairline);

            let filter_rect = Rect::from_min_size(
                pos2(rect.left() + size::PAD, head.bottom() + 2.0),
                vec2(width - 2.0 * size::PAD, FILTER_H - 4.0),
            );
            ui.scope_builder(eframe::egui::UiBuilder::new().max_rect(filter_rect), |ui| {
                ui.add_sized(
                    filter_rect.size(),
                    TextEdit::singleline(&mut cx.scene.logs_filter)
                        .hint_text("Filter console output (case-insensitive)…")
                        .font(font::tick()),
                );
            });
            let body_top = head.bottom() + FILTER_H;
            paint::hline(ui.painter(), rect.left()..=rect.right(), body_top - 1.0, t.hairline);

            let body = Rect::from_min_max(
                pos2(rect.left() + size::PAD, body_top + 4.0),
                pos2(rect.right() - size::PAD, rect.bottom() - 4.0),
            );
            ui.scope_builder(eframe::egui::UiBuilder::new().max_rect(body), |ui| {
                ui.set_clip_rect(body);
                ScrollArea::both().auto_shrink([false, false]).stick_to_bottom(true).show(ui, |ui| {
                    match cx.session.logs() {
                        Err(f) => {
                            ui.colored_label(t.nan_vermilion, format!("{}: {}", f.title(), f.message));
                        }
                        Ok(None) => {
                            ui.colored_label(t.ink_muted, "Loading console logs…");
                        }
                        Ok(Some(page)) if page.lines.is_empty() => {
                            let msg = if !cx.scene.logs_filter.trim().is_empty() && page.total_lines > 0 {
                                "No lines match the current filter."
                            } else {
                                "No console logs captured for this run yet."
                            };
                            ui.colored_label(t.ink_muted, msg);
                        }
                        Ok(Some(page)) => {
                            for line in &page.lines {
                                let stream_col = match line.stream {
                                    ConsoleStream::Stderr => t.spike_amber,
                                    ConsoleStream::Stdout => t.healthy_green,
                                    ConsoleStream::Combined => t.ink_muted,
                                };
                                ui.horizontal(|ui| {
                                    ui.spacing_mut().item_spacing.x = 6.0;
                                    ui.label(
                                        eframe::egui::RichText::new(format!("{:>5}", line.line_no))
                                            .font(font::tick())
                                            .color(t.ink_muted),
                                    );
                                    ui.label(
                                        eframe::egui::RichText::new(match line.stream {
                                            ConsoleStream::Stderr => "err",
                                            ConsoleStream::Stdout => "out",
                                            ConsoleStream::Combined => "log",
                                        })
                                        .font(font::tick())
                                        .color(stream_col),
                                    );
                                    ui.label(
                                        eframe::egui::RichText::new(&line.text).font(font::tick()).color(t.ink_primary),
                                    );
                                });
                            }
                        }
                    }
                });
            });
        },
    );
    let _ = area;
}
