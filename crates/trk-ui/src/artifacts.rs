//! Compact read-only Artifacts & Media drawer anchored below the Screen 2 run context bar.

use crate::{
    app::Cx,
    paint::{self, Bar, Side, Spans},
    theme::{font, size},
};
use eframe::egui::{Align, Area, Id, Layout, Order, Pos2, Rect, RichText, ScrollArea, Sense, Ui, pos2, vec2};

const WIDTH: f32 = 600.0;
const HEIGHT: f32 = 380.0;
const HEAD: f32 = 24.0;
const ROW_H: f32 = 22.0;

fn fmt_bytes(bytes: u64) -> String {
    if bytes >= 1 << 30 {
        format!("{:.1} GiB", bytes as f64 / (1u64 << 30) as f64)
    } else if bytes >= 1 << 20 {
        format!("{:.1} MiB", bytes as f64 / (1u64 << 20) as f64)
    } else if bytes >= 1 << 10 {
        format!("{:.1} KiB", bytes as f64 / (1u64 << 10) as f64)
    } else {
        format!("{bytes} B")
    }
}

pub fn show(cx: &mut Cx<'_>, ui: &Ui, at: Pos2) {
    let t = cx.t;
    let screen = ui.ctx().content_rect();
    let width = WIDTH.min((screen.width() - 16.0).max(300.0));
    let height = HEIGHT.min((screen.bottom() - at.y - 8.0).max(180.0));
    let x = at.x.min(screen.right() - width - 8.0).max(screen.left() + 8.0);
    let area = Area::new(Id::unique("trk_artifacts_media")).order(Order::Foreground).fixed_pos(pos2(x, at.y)).show(
        ui.ctx(),
        |ui| {
            let (rect, _) = ui.allocate_exact_size(vec2(width, height), Sense::click());
            paint::box_(ui.painter(), t, rect);

            let head = Rect::from_min_size(rect.min, vec2(width, HEAD));
            let mut bar = Bar::new(ui, t, head);
            let media_count = cx.session.media().ok().flatten().map_or(0, |m| m.total.max(m.items.len()));
            let art_count = cx.session.artifacts().ok().flatten().map_or(0, |a| a.len());
            bar.text(
                Side::Left,
                Spans::new(format!("Artifacts ({art_count}) & Media ({media_count})"), font::small(), t.ink_primary),
            );
            if bar
                .button(Side::Right, "close_artifacts", Spans::new("×", font::small(), t.ink_secondary))
                .is_some_and(|b| b.clicked())
            {
                cx.scene.artifacts = false;
            }
            bar.gap(Side::Right, 6.0);
            if bar
                .button(Side::Right, "refresh_artifacts", Spans::new("↻ Refresh", font::tick(), t.ink_secondary))
                .is_some_and(|b| b.clicked())
            {
                cx.scene.artifacts_refresh = cx.scene.artifacts_refresh.wrapping_add(1);
            }
            paint::hline(ui.painter(), rect.left()..=rect.right(), head.bottom() - 1.0, t.hairline);

            let body = Rect::from_min_max(
                pos2(rect.left() + size::PAD, head.bottom() + 6.0),
                pos2(rect.right() - size::PAD, rect.bottom() - 6.0),
            );
            let split_y = body.top() + (body.height() * 0.56).max(80.0);
            let media_rect = Rect::from_min_max(body.min, pos2(body.right(), split_y - 4.0));
            let art_rect = Rect::from_min_max(pos2(body.left(), split_y + 4.0), body.max);

            ui.scope_builder(eframe::egui::UiBuilder::new().max_rect(media_rect), |ui| {
                ui.set_clip_rect(media_rect);
                ui.label(RichText::new("RUN MEDIA & FILES").font(font::tick()).color(t.ink_muted));
                ui.add_space(2.0);
                match cx.session.media() {
                    Err(f) => {
                        ui.colored_label(t.nan_vermilion, format!("{}: {}", f.title(), f.message));
                    }
                    Ok(None) => {
                        ui.colored_label(t.ink_muted, "Loading run media…");
                    }
                    Ok(Some(list)) if list.items.is_empty() => {
                        ui.colored_label(t.ink_muted, "No media, files, or logged artifact assets on this run.");
                    }
                    Ok(Some(list)) => {
                        if list.truncated {
                            ui.colored_label(
                                t.spike_amber,
                                format!("Showing first {} of {} media items.", list.items.len(), list.total),
                            );
                        }
                        ScrollArea::vertical().id_salt("trk_run_media_scroll").auto_shrink([false, false]).show_rows(
                            ui,
                            ROW_H,
                            list.items.len(),
                            |ui, range| {
                                for item in &list.items[range] {
                                    ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                                        let label = if item.url.starts_with('/') { "Copy Path" } else { "Copy URI" };
                                        let tip = if item.url.starts_with('/') {
                                            format!("Copy API path {} (prefix with your trk server URL)", item.url)
                                        } else {
                                            format!("Copy external URI {}", item.url)
                                        };
                                        if ui.small_button(label).on_hover_text(tip).clicked() {
                                            ui.ctx().copy_text(item.url.clone());
                                        }
                                        ui.with_layout(Layout::left_to_right(Align::Center), |ui| {
                                            ui.spacing_mut().item_spacing.x = 6.0;
                                            ui.label(
                                                RichText::new(format!("[{}]", item.kind))
                                                    .font(font::tick())
                                                    .color(t.annotation_cyan),
                                            );
                                            if let Some(step) = item.step {
                                                ui.label(
                                                    RichText::new(format!("s{step}"))
                                                        .font(font::tick())
                                                        .color(t.ink_muted),
                                                );
                                            }
                                            if item.bytes > 0 {
                                                ui.label(
                                                    RichText::new(fmt_bytes(item.bytes))
                                                        .font(font::tick())
                                                        .color(t.ink_muted),
                                                );
                                            }
                                            ui.add(
                                                eframe::egui::Label::new(
                                                    RichText::new(&item.path).font(font::tick()).color(t.ink_primary),
                                                )
                                                .truncate(),
                                            );
                                        });
                                    });
                                }
                            },
                        );
                    }
                }
            });

            paint::hline(ui.painter(), rect.left()..=rect.right(), split_y, t.hairline);

            ui.scope_builder(eframe::egui::UiBuilder::new().max_rect(art_rect), |ui| {
                ui.set_clip_rect(art_rect);
                ui.label(RichText::new("PROJECT ARTIFACTS").font(font::tick()).color(t.ink_muted));
                ui.add_space(2.0);
                match cx.session.artifacts() {
                    Err(f) => {
                        ui.colored_label(t.nan_vermilion, format!("{}: {}", f.title(), f.message));
                    }
                    Ok(None) => {
                        ui.colored_label(t.ink_muted, "Loading project artifacts…");
                    }
                    Ok(Some(arts)) if arts.is_empty() => {
                        ui.colored_label(t.ink_muted, "No artifacts registered in this project yet.");
                    }
                    Ok(Some(arts)) => {
                        ScrollArea::vertical()
                            .id_salt("trk_project_artifacts_scroll")
                            .auto_shrink([false, false])
                            .show_rows(ui, ROW_H, arts.len(), |ui, range| {
                                for summary in &arts[range] {
                                    let aliases: String = summary
                                        .aliases
                                        .iter()
                                        .map(|(a, v)| format!("{a}=v{v}"))
                                        .collect::<Vec<_>>()
                                        .join(", ");
                                    ui.horizontal(|ui| {
                                        ui.spacing_mut().item_spacing.x = 6.0;
                                        ui.label(
                                            RichText::new(format!("[{}]", summary.artifact.kind.as_str()))
                                                .font(font::tick())
                                                .color(t.accent_active),
                                        );
                                        ui.label(
                                            RichText::new(&summary.artifact.name)
                                                .font(font::tick())
                                                .color(t.ink_primary),
                                        );
                                        let latest =
                                            summary.latest_version.map_or_else(|| "—".into(), |v| format!("v{v}"));
                                        ui.label(
                                            RichText::new(format!("{latest} ({} ver)", summary.version_count))
                                                .font(font::tick())
                                                .color(t.ink_secondary),
                                        );
                                        if !aliases.is_empty() {
                                            ui.label(RichText::new(aliases).font(font::tick()).color(t.ink_muted));
                                        }
                                    });
                                }
                            });
                    }
                }
            });
        },
    );
    let _ = area;
}
