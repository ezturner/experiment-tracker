//! Screen 3: MoE Routing Matrix heatmap, KPI strip, colormap toggle, and Spike/NaN anomaly jump table.

use crate::state::AppState;
use crate::theme::{Colors, font, size};
use rune::{Align, El, ImageFilter, ScrollSpec, col, el, row, text, text_input};
use trk_viz_scene::{
    anomaly, format,
    link::{Colormap, Kinds},
    moe::{self, HIGH_IMBALANCE},
};

pub fn view(s: &AppState, c: &Colors) -> El {
    let Some(detail) = &s.derived.run.detail else {
        return col()
            .key("screen-routing-empty")
            .w_full()
            .grow(1.0)
            .min_h(0.0)
            .padding(16.0)
            .fill(c.bg_canvas)
            .child(text("Select a run to inspect MoE routing and anomalies.").font(font::MONO).color(c.ink_muted));
    };

    let mut root = col().key("screen-routing").w_full().grow(1.0).min_h(0.0).fill(c.bg_canvas);

    if s.derived.routing.has_counts_group {
        root = root.child(kpi_strip(s, c));
        root = root.child(matrix_panel(s, c));
    } else {
        root = root.child(
            row()
                .key("routing-no-counts")
                .w_full()
                .h(24.0)
                .px(8.0)
                .items_center()
                .fill(c.bg_panel)
                .border_sides([0.0, 0.0, 1.0, 0.0], c.hairline)
                .child(
                    text("No FixedCounts MoE routing series logged in this run — showing anomaly jump table.")
                        .font(font::MONO)
                        .color(c.ink_muted),
                ),
        );
    }

    root = root.child(anomaly_toolbar(s, c));
    root = root.child(anomaly_table(s, detail, c));
    root
}

fn kpi_strip(s: &AppState, c: &Colors) -> El {
    let win = s.derived.routing.window;
    let epoch_lbl = moe::epoch_label(&s.derived.run.epochs, win);
    let win_lbl = format!("steps {}..{} ({epoch_lbl})", format::steps(win[0]), format::steps(win[1]));

    let mut left = row()
        .items_center()
        .gap(10.0)
        .min_w(0.0)
        .shrink()
        .child(text("MoE ROUTING").font(font::MONO_BOLD).color(c.ink_primary))
        .child(text(win_lbl).font(font::TICK).color(c.annotation_cyan));

    if let Some(m) = &s.derived.routing.matrix {
        let imb_col = if m.kpi.imbalance >= HIGH_IMBALANCE { c.spike_amber } else { c.ink_primary };
        let dead_col = if m.kpi.dead > 0 { c.nan_vermilion } else { c.healthy_green };
        left = left
            .child(text(format!("imbalance {:.2}×", m.kpi.imbalance)).font(font::MONO).color(imb_col))
            .child(text(format!("dead {}", m.kpi.dead)).font(font::MONO).color(dead_col));
        if let Some((row_i, exp, ratio)) = m.kpi.hot {
            let layer = m.layers.get(row_i).copied().unwrap_or(row_i as i32);
            left = left
                .child(text(format!("hot L{layer:02}/E{exp:03} ({ratio:.2}×)")).font(font::MONO).color(c.spike_amber));
        }
    }
    if let Some(drop_f) = s.derived.routing.drop_fraction {
        left = left.child(text(format!("drop {:.2}%", drop_f * 100.0)).font(font::MONO).color(c.ink_secondary));
    }

    // Colormap selector: Inferno | Viridis | LogRatio.
    let mut cmaps = row().h(20.0).border(1.0, c.hairline).items_center();
    for map in Colormap::ALL {
        let active = s.scene.colormap == map;
        cmaps = cmaps.child(
            row()
                .key(format!("routing-cmap-{}", map.name()))
                .role("button")
                .h_full()
                .px(6.0)
                .items_center()
                .fill(if active { c.bg_selected } else { c.bg_canvas })
                .hover(c.bg_hover)
                .on_press(move |s: &mut AppState| {
                    s.scene.colormap = map;
                    s.mark_dirty();
                })
                .child(text(map.name()).font(font::READOUT).color(if active {
                    c.ink_primary
                } else {
                    c.ink_secondary
                })),
        );
    }

    row()
        .key("routing-kpi-strip")
        .w_full()
        .h(size::TOOLBAR)
        .px(8.0)
        .justify_between()
        .items_center()
        .fill(c.bg_panel)
        .border_sides([0.0, 0.0, 1.0, 0.0], c.hairline)
        .child(left)
        .child(
            row()
                .gap(8.0)
                .items_center()
                .child(
                    el().w(72.0)
                        .h(8.0)
                        .border(1.0, c.hairline)
                        .pixels(&s.derived.routing.ramp_pixels)
                        .image_filter(ImageFilter::Nearest),
                )
                .child(cmaps),
        )
}

fn matrix_panel(s: &AppState, c: &Colors) -> El {
    let Some(m) = &s.derived.routing.matrix else {
        return col()
            .w_full()
            .h(260.0)
            .center()
            .border_sides([0.0, 0.0, 1.0, 0.0], c.hairline)
            .child(text("fetching routing matrix…").font(font::MONO).color(c.ink_muted));
    };

    let first_l = m.layers.first().copied().unwrap_or(0);
    let mid_l = m.layers.get(m.layers.len() / 2).copied().unwrap_or(first_l);
    let last_l = m.layers.last().copied().unwrap_or(first_l);

    let y_gutter = col()
        .w(size::GUTTER_LEFT)
        .h_full()
        .py(4.0)
        .pr(5.0)
        .justify_between()
        .items_end()
        .border_sides([0.0, 1.0, 0.0, 0.0], c.hairline)
        .child(text(format!("L{first_l:02}")).font(font::READOUT).color(c.ink_muted))
        .child(text(format!("L{mid_l:02}")).font(font::READOUT).color(c.ink_muted))
        .child(text(format!("L{last_l:02}")).font(font::READOUT).color(c.ink_muted));

    let img = el()
        .key("routing-heatmap-img")
        .grow(1.0)
        .min_w(0.0)
        .h_full()
        .pixels(&s.derived.routing.matrix_pixels)
        .image_filter(ImageFilter::Nearest);

    // Expert axis ticks along bottom.
    let experts = m.experts.max(1);
    let mut x_axis = row()
        .w_full()
        .h(size::GUTTER_BOTTOM)
        .pl(size::GUTTER_LEFT + 4.0)
        .pr(8.0)
        .justify_between()
        .items_center()
        .border_sides([1.0, 0.0, 1.0, 0.0], c.hairline);
    for i in 0..=4 {
        let e = (experts * i / 4).min(experts - 1);
        x_axis = x_axis.child(text(format!("E{e:03}")).font(font::READOUT).color(c.ink_muted));
    }

    col()
        .key("routing-matrix-panel")
        .w_full()
        .h(280.0)
        .fill(c.bg_canvas)
        .child(row().w_full().grow(1.0).min_h(0.0).child(y_gutter).child(img))
        .child(x_axis)
}

fn anomaly_toolbar(s: &AppState, c: &Colors) -> El {
    let (all_n, sp_n, nn_n) = s.derived.run.hits_counts;
    let shown_n = s.derived.routing.filtered_anomalies.len();

    let kinds = [
        (Kinds::All, format!("All ({all_n})")),
        (Kinds::Spikes, format!("▲ Spikes ({sp_n})")),
        (Kinds::Nans, format!("⚠ NaNs ({nn_n})")),
    ];

    let mut seg = row().h(20.0).border(1.0, c.hairline).items_center();
    for (k, lbl) in kinds {
        let active = s.scene.kinds == k;
        let ink = match k {
            Kinds::Spikes if active => c.spike_amber,
            Kinds::Nans if active => c.nan_vermilion,
            _ if active => c.ink_primary,
            _ => c.ink_secondary,
        };
        seg = seg.child(
            row()
                .key(format!("anom-kind-{k:?}"))
                .role("button")
                .h_full()
                .px(7.0)
                .items_center()
                .fill(if active { c.bg_selected } else { c.bg_canvas })
                .hover(c.bg_hover)
                .on_press(move |s: &mut AppState| {
                    s.scene.kinds = k;
                    s.mark_dirty();
                })
                .child(text(lbl).font(font::SMALL).color(ink)),
        );
    }

    row()
        .key("anomaly-toolbar")
        .w_full()
        .h(size::TOOLBAR)
        .px(8.0)
        .gap(8.0)
        .items_center()
        .fill(c.bg_panel)
        .border_sides([0.0, 0.0, 1.0, 0.0], c.hairline)
        .child(text("ANOMALY JUMP TABLE").font(font::SMALL).color(c.ink_primary))
        .child(seg)
        .child(
            row().w(220.0).h(20.0).px(6.0).items_center().fill(c.bg_input).border(1.0, c.hairline).child(
                text_input(&s.anomaly_filter_edit, font::TICK)
                    .key("anomaly-filter-input")
                    .label("Filter anomalies")
                    .placeholder("metric or writer…", c.ink_muted)
                    .color(c.ink_primary)
                    .grow(1.0)
                    .on_edit(|s: &mut AppState| &mut s.anomaly_filter_edit)
                    .on_input_change(|s: &mut AppState, _| {
                        s.scene.anomaly_filter = s.anomaly_filter_edit.text.clone();
                        s.mark_dirty();
                    }),
            ),
        )
        .child(
            text(format!("{shown_n} shown · click any row to jump to step & layer"))
                .font(font::TICK)
                .color(c.ink_muted),
        )
}

fn anomaly_table(s: &AppState, detail: &trk_core::api::RunDetail, c: &Colors) -> El {
    let header = row()
        .w_full()
        .h(size::TABLE_HEADER)
        .px(8.0)
        .gap(8.0)
        .items_center()
        .fill(c.bg_panel)
        .border_sides([0.0, 0.0, 1.0, 0.0], c.hairline)
        .child(text("KIND").font(font::SMALL).color(c.ink_secondary).w(66.0))
        .child(text("STEP").font(font::SMALL).color(c.ink_secondary).w(86.0).align(Align::End))
        .child(text("METRIC").font(font::SMALL).color(c.ink_secondary).grow(1.0))
        .child(text("WRITER").font(font::SMALL).color(c.ink_secondary).w(96.0))
        .child(text("ATT").font(font::SMALL).color(c.ink_secondary).w(56.0).align(Align::End))
        .child(text("VALUE").font(font::SMALL).color(c.ink_secondary).w(90.0).align(Align::End));

    let mut list = col().key("anomaly-scroll").w_full().grow(1.0).min_h(0.0).scroll(ScrollSpec { stick_bottom: false });
    if s.derived.routing.filtered_anomalies.is_empty() {
        list = list
            .child(row().padding(10.0).child(text("No matching spikes or NaNs.").font(font::MONO).color(c.ink_muted)));
    } else {
        for (vi, &ri) in s.derived.routing.filtered_anomalies.iter().take(200).enumerate() {
            let row_data: anomaly::Row = s.derived.routing.anomaly_rows[ri].clone();
            let detail_clone = detail.clone();
            let (kind_lbl, kind_col) =
                if row_data.hit.is_nan { ("⚠ NaN", c.nan_vermilion) } else { ("▲ Spike", c.spike_amber) };
            let att_lbl =
                if row_data.rewound { format!("#{}*", row_data.attempt) } else { format!("#{}", row_data.attempt) };
            let val_lbl = if row_data.hit.is_nan { "NaN".to_owned() } else { format::value(row_data.hit.value) };
            let jump_row = row_data.clone();
            list = list.child(
                row()
                    .key(format!("anom-row-{ri}"))
                    .role("button")
                    .w_full()
                    .h(size::TABLE_ROW)
                    .px(8.0)
                    .gap(8.0)
                    .items_center()
                    .fill(if vi % 2 == 1 { c.bg_row_alt } else { c.bg_canvas })
                    .hover(c.bg_hover)
                    .on_press(move |s: &mut AppState| {
                        s.scene.jump(&jump_row, &detail_clone);
                        s.mark_dirty();
                    })
                    .child(text(kind_lbl).font(font::MONO).color(kind_col).w(66.0))
                    .child(
                        text(format::steps(row_data.hit.step))
                            .font(font::MONO)
                            .color(c.ink_primary)
                            .w(86.0)
                            .align(Align::End),
                    )
                    .child(text(row_data.metric).font(font::MONO).color(c.ink_primary).grow(1.0).truncate())
                    .child(text(row_data.writer).font(font::MONO).color(c.ink_secondary).w(96.0).truncate())
                    .child(
                        text(att_lbl)
                            .font(font::MONO)
                            .color(if row_data.rewound { c.ghost_attempt } else { c.ink_muted })
                            .w(56.0)
                            .align(Align::End),
                    )
                    .child(text(val_lbl).font(font::MONO).color(kind_col).w(90.0).align(Align::End)),
            );
        }
    }

    col().key("anomaly-table-wrap").w_full().grow(1.0).min_h(0.0).child(header).child(list)
}
