//! Screen 2: Single-run inspection — unified run context bar, metric tree sidebar, 6 overview plots with
//! rendered min-max bands & median curves, docked layer heatmap preview, and Run Integrity Ledger (`i`).

use crate::chart;
use crate::state::{AppState, PanelSnapshot};
use crate::theme::{Colors, font, radius, size};
use rune::{Align, El, ImageFilter, LineCap, ScrollSpec, Shape, canvas, col, el, row, text, text_input};
use trk_core::api::{RunDetail, Verdict, ViewName};
use trk_viz_scene::{
    Viewport, axis, format,
    ledger::{self, Ledger, Line, Tone},
    link::{Kinds, Screen},
    tree,
};

pub fn view(s: &AppState, c: &Colors) -> El {
    let Some(detail) = &s.derived.run.detail else {
        let note = if s.derived.status.is_loading {
            format!("loading run {}…", s.scene.run.as_deref().unwrap_or("…"))
        } else {
            "Select a run from 1:Runs to inspect its curves.".to_owned()
        };
        return col()
            .key("screen-run-empty")
            .w_full()
            .grow(1.0)
            .min_h(0.0)
            .padding(16.0)
            .fill(c.bg_canvas)
            .child(text(note).font(font::MONO).color(c.ink_muted));
    };

    let mut body = row().key("screen-run").w_full().grow(1.0).min_h(0.0).fill(c.bg_canvas);
    if s.scene.tree {
        body = body.child(metric_tree_sidebar(s, c));
    }

    let mut workspace = col().grow(1.0).min_w(0.0).min_h(0.0).h_full().fill(c.bg_canvas);
    workspace = workspace.child(scrubber_bar(s, detail, c));

    // Plots + optional Ledger side panel.
    let mut main_area = row().w_full().grow(1.0).min_h(0.0);
    let mut plot_and_dock = col().grow(1.0).min_w(0.0).h_full().min_h(0.0);
    plot_and_dock = plot_and_dock.child(overview_grid(s, c));
    if s.scene.heatmap && s.scene.group.is_some() {
        plot_and_dock = plot_and_dock.child(docked_heatmap(s, c));
    }
    main_area = main_area.child(plot_and_dock);

    if s.scene.ledger
        && let Some(ledger) = &s.derived.run.ledger
    {
        main_area = main_area.child(ledger_drawer(ledger, c));
    }

    workspace = workspace.child(main_area);
    body.child(workspace)
}

fn scrubber_bar(s: &AppState, detail: &RunDetail, c: &Colors) -> El {
    let full = s.derived.run.full;
    let vp = s.derived.run.viewport;
    let start_lbl = format::steps(vp.start.round() as i64);
    let end_lbl = format::steps((vp.end - 1.0).max(0.0).round() as i64);

    // Draw compact scrubber overview with spike/NaN tick marks + active viewport highlight.
    let vb_w = 400.0;
    let vb_h = 10.0;
    let mut shape = Shape::new();
    let v0 = full.fraction(vp.start).clamp(0.0, 1.0) as f32 * vb_w;
    let v1 = full.fraction(vp.end).clamp(0.0, 1.0) as f32 * vb_w;
    shape = shape.fill(vec![[v0, 0.0], [v1.max(v0 + 2.0), 0.0], [v1.max(v0 + 2.0), vb_h], [v0, vb_h]], c.bg_selected);
    for h in s.session.hits().iter().take(240) {
        let x = full.fraction(h.step as f64).clamp(0.0, 1.0) as f32 * vb_w;
        let col_mark = if h.is_nan { c.nan_vermilion } else { c.spike_amber };
        shape = shape.segment([x, 0.0], [x, vb_h], 1.2, LineCap::Butt, col_mark);
    }
    shape = shape.view_box(vb_w, vb_h);

    let mut bar = row()
        .key("run-scrubber")
        .w_full()
        .h(size::SCRUBBER)
        .px(8.0)
        .gap(6.0)
        .items_center()
        .fill(c.bg_panel)
        .border_sides([0.0, 0.0, 1.0, 0.0], c.hairline)
        .child(
            row()
                .key("btn-toggle-tree")
                .role("button")
                .px(6.0)
                .h(18.0)
                .items_center()
                .radius(radius::CONTROL)
                .fill(if s.scene.tree { c.accent_tint } else { c.bg_canvas })
                .border(1.0, if s.scene.tree { c.accent_active } else { c.hairline_strong })
                .hover(c.bg_hover)
                .on_press(|s: &mut AppState| {
                    s.scene.tree = !s.scene.tree;
                    s.mark_dirty();
                })
                .child(text(if s.scene.tree { "◧ Tree" } else { "▢ Tree" }).font(font::TICK).color(if s.scene.tree {
                    c.ink_primary
                } else {
                    c.ink_secondary
                })),
        )
        .child(text(start_lbl).font(font::TICK).color(c.ink_muted))
        .child(
            el().key("run-scrubber-track")
                .grow(1.0)
                .min_w(64.0)
                .h(10.0)
                .fill(c.bg_input)
                .border(1.0, c.hairline)
                .child(canvas(shape).w_full().h_full()),
        )
        .child(text(end_lbl).font(font::TICK).color(c.ink_muted));

    // Unified `28 px` context bar: Tree toggle + step scrubber + compact zoom controls +
    // shrinking/clipped optional marks & anomaly jumps + fixed Trust/Ledger pill (never pushed off-edge).
    let d_in = detail.clone();
    let d_out = detail.clone();
    bar = bar
        .child(
            row()
                .key("btn-zoom-out")
                .role("button")
                .px(6.0)
                .h(18.0)
                .items_center()
                .radius(radius::CONTROL)
                .fill(c.bg_canvas)
                .border(1.0, c.hairline_strong)
                .hover(c.bg_hover)
                .on_press(move |s: &mut AppState| {
                    let v = s.scene.viewport(&d_out);
                    let mid = (v.start + v.end) * 0.5;
                    s.scene.zoom_at(mid, 2.0, &d_out);
                    s.mark_dirty();
                })
                .child(text("−").font(font::TICK).color(c.ink_secondary)),
        )
        .child(
            row()
                .key("btn-zoom-in")
                .role("button")
                .px(6.0)
                .h(18.0)
                .items_center()
                .radius(radius::CONTROL)
                .fill(c.bg_canvas)
                .border(1.0, c.hairline_strong)
                .hover(c.bg_hover)
                .on_press(move |s: &mut AppState| {
                    let v = s.scene.viewport(&d_in);
                    let mid = (v.start + v.end) * 0.5;
                    s.scene.zoom_at(mid, 0.5, &d_in);
                    s.mark_dirty();
                })
                .child(text("+").font(font::TICK).color(c.ink_secondary)),
        );

    if s.scene.is_zoomed() {
        bar = bar.child(
            row()
                .key("btn-reset-zoom")
                .role("button")
                .px(7.0)
                .h(20.0)
                .items_center()
                .radius(radius::CONTROL)
                .border(1.0, c.hairline_strong)
                .fill(c.bg_canvas)
                .hover(c.bg_hover)
                .on_press(|s: &mut AppState| {
                    s.scene.reset_zoom();
                    s.mark_dirty();
                })
                .child(text("Reset").font(font::TICK).color(c.ink_primary)),
        );
    }

    let mut chips = row().key("run-context-chips").gap(6.0).items_center().min_w(0.0).shrink().clip_x();
    let mut has_chips = false;

    if let Some(parent) = &detail.parent {
        let d_fork = detail.clone();
        let fork_step = parent.link.fork_step;
        chips = chips.child(
            row()
                .key("btn-fork-mark")
                .role("button")
                .px(5.0)
                .h(18.0)
                .items_center()
                .hover(c.bg_hover)
                .on_press(move |s: &mut AppState| {
                    s.scene.zoom_to(Viewport::around(fork_step, 200), &d_fork);
                    s.mark_dirty();
                })
                .child(text(format!("fork@{}", format::steps(fork_step))).font(font::TICK).color(c.annotation_cyan)),
        );
        has_chips = true;
    }

    let rewinds: Vec<i64> = detail.attempts.iter().filter_map(|a| a.abandoned_from).collect();
    if !rewinds.is_empty() {
        let d_rew = detail.clone();
        let lbl = if rewinds.len() == 1 {
            format!("rewind@{}", format::steps(rewinds[0]))
        } else {
            format!("{} rewinds", rewinds.len())
        };
        chips = chips.child(
            row()
                .key("btn-rewind-mark-0")
                .role("button")
                .px(5.0)
                .h(18.0)
                .items_center()
                .hover(c.bg_hover)
                .on_press(move |s: &mut AppState| {
                    let step = rewinds[s.rewind_cycle % rewinds.len()];
                    s.rewind_cycle = s.rewind_cycle.wrapping_add(1);
                    s.scene.open_rewind(step, &d_rew);
                    s.mark_dirty();
                })
                .child(text(lbl).font(font::TICK).color(c.spike_amber)),
        );
        has_chips = true;
    }

    let (_, spikes, nans) = s.derived.run.hits_counts;
    let hits_loaded = s.session.hits_loaded();
    let more = if spikes + nans >= trk_viz_scene::anomaly::LIMIT { "+" } else { "" };
    if hits_loaded && spikes > 0 {
        chips = chips.child(
            row()
                .key("btn-anom-spikes")
                .role("button")
                .px(5.0)
                .h(18.0)
                .items_center()
                .hover(c.bg_hover)
                .on_press(|s: &mut AppState| {
                    s.scene.kinds = Kinds::Spikes;
                    s.scene.anomaly_filter.clear();
                    s.go(Screen::Routing);
                })
                .child(
                    text(format!(
                        "▲ {}{more} spike{}",
                        format::steps(spikes as i64),
                        if spikes == 1 { "" } else { "s" }
                    ))
                    .font(font::TICK)
                    .color(c.spike_amber),
                ),
        );
        has_chips = true;
    }
    if hits_loaded && nans > 0 {
        chips = chips.child(
            row()
                .key("btn-anom-nans")
                .role("button")
                .px(5.0)
                .h(18.0)
                .items_center()
                .hover(c.bg_hover)
                .on_press(|s: &mut AppState| {
                    s.scene.kinds = Kinds::Nans;
                    s.scene.anomaly_filter.clear();
                    s.go(Screen::Routing);
                })
                .child(
                    text(format!("⚠ {}{more} NaN{}", format::steps(nans as i64), if nans == 1 { "" } else { "s" }))
                        .font(font::TICK)
                        .color(c.nan_vermilion),
                ),
        );
        has_chips = true;
    }
    if has_chips {
        bar = bar.child(chips);
    }

    let health_arg = match s.session.health() {
        Ok(h) => Ok(h.map(std::sync::Arc::as_ref)),
        Err(_) => Err(()),
    };
    let pill = ledger::trust_pill(detail, health_arg, hits_loaded, spikes, nans, s.now_ms);
    let trust_col = match pill.tone {
        Tone::Good => c.healthy_green,
        Tone::Warn => c.spike_amber,
        Tone::Bad => c.nan_vermilion,
        Tone::Plain => c.ink_secondary,
        Tone::Quiet => c.ink_muted,
    };

    bar.child(
        row()
            .key("btn-ledger")
            .role("button")
            .h(20.0)
            .px(8.0)
            .items_center()
            .radius(radius::CONTROL)
            .fill(if s.scene.ledger { c.accent_tint } else { c.bg_canvas })
            .border(1.0, if s.scene.ledger { c.accent_active } else { c.hairline_strong })
            .hover(c.bg_hover)
            .on_press(|s: &mut AppState| {
                s.scene.ledger = !s.scene.ledger;
                s.mark_dirty();
            })
            .child(text(pill.label).font(font::TICK).color(trust_col)),
    )
}

fn metric_tree_sidebar(s: &AppState, c: &Colors) -> El {
    let search_bar = row()
        .w_full()
        .h(size::TOOLBAR)
        .px(6.0)
        .items_center()
        .fill(c.bg_panel)
        .border_sides([0.0, 0.0, 1.0, 0.0], c.hairline)
        .child(
            row()
                .w_full()
                .h(20.0)
                .px(5.0)
                .items_center()
                .radius(radius::CONTROL)
                .fill(c.bg_input)
                .border(1.0, c.hairline_strong)
                .child(
                    text_input(&s.tree_search_edit, font::TICK)
                        .key("tree-search")
                        .label("Search metrics")
                        .placeholder("Filter metrics…", c.ink_muted)
                        .color(c.ink_primary)
                        .grow(1.0)
                        .on_edit(|s: &mut AppState| &mut s.tree_search_edit)
                        .on_input_change(|s: &mut AppState, _| {
                            s.scene.tree_search = s.tree_search_edit.text.clone();
                            s.mark_dirty();
                        }),
                ),
        );

    let mut list =
        col().key("metric-tree-list").w_full().grow(1.0).min_h(0.0).scroll(ScrollSpec { stick_bottom: false });
    for (idx, r) in s.derived.run.tree_rows.iter().enumerate() {
        match r {
            tree::Row::Section { section, count, open } => {
                let sec = *section;
                let arrow = if *open { "▾" } else { "▸" };
                list = list.child(
                    row()
                        .key(format!("tree-sec-{idx}"))
                        .role("button")
                        .w_full()
                        .h(size::TREE_ROW)
                        .px(6.0)
                        .justify_between()
                        .items_center()
                        .fill(c.bg_panel)
                        .border_sides([0.0, 0.0, 1.0, 0.0], c.hairline)
                        .hover(c.bg_hover)
                        .on_press(move |s: &mut AppState| s.toggle_section(sec))
                        .child(text(format!("{arrow} {}", sec.name())).font(font::SMALL).color(c.ink_secondary))
                        .child(text(format!("{count}")).font(font::TICK).color(c.ink_muted)),
                );
            }
            tree::Row::Metric { metric, name, color, flags } => {
                let m_id = *metric;
                let pinned = s.scene.pinned_metric == Some(m_id);
                let dot_col = color.map_or(c.ink_muted, |ci| c.series_color(ci));
                let mut r_el = row()
                    .key(format!("tree-m-{m_id}-{idx}"))
                    .role("button")
                    .w_full()
                    .h(size::TREE_ROW)
                    .px(10.0)
                    .gap(5.0)
                    .items_center()
                    .fill(if pinned { c.bg_selected } else { c.bg_panel })
                    .hover(c.bg_hover)
                    .on_press(move |s: &mut AppState| {
                        s.scene.pinned_metric = if s.scene.pinned_metric == Some(m_id) { None } else { Some(m_id) };
                        s.mark_dirty();
                    })
                    .child(el().size(6.0, 6.0).fill(dot_col))
                    .child(text(name.as_str()).font(font::TICK).color(c.ink_primary).grow(1.0).truncate());
                if flags.nans > 0 {
                    r_el = r_el.child(text("⚠").font(font::TICK).color(c.nan_vermilion));
                } else if flags.spikes > 0 {
                    r_el = r_el.child(text("▲").font(font::TICK).color(c.spike_amber));
                }
                list = list.child(r_el);
            }
            tree::Row::Group { key, label, members, layers, flags } => {
                let gkey = key.clone();
                let is_layers = *layers;
                let active = s.scene.group.as_deref() == Some(key.as_str());
                let mut r_el = row()
                    .key(format!("tree-g-{idx}"))
                    .role("button")
                    .w_full()
                    .h(size::TREE_ROW)
                    .px(10.0)
                    .gap(5.0)
                    .items_center()
                    .fill(if active { c.bg_selected } else { c.bg_panel })
                    .hover(c.bg_hover)
                    .on_press(move |s: &mut AppState| {
                        if is_layers {
                            s.scene.group = Some(gkey.clone());
                            s.scene.heatmap = true;
                            s.mark_dirty();
                        }
                    })
                    .child(
                        text(tree::tail(label, 24))
                            .font(font::TICK)
                            .color(if active { c.ink_primary } else { c.ink_secondary })
                            .grow(1.0)
                            .truncate(),
                    )
                    .child(text(format!("×{members}")).font(font::READOUT).color(c.ink_muted));
                if flags.nans > 0 {
                    r_el = r_el.child(text("⚠").font(font::TICK).color(c.nan_vermilion));
                } else if flags.spikes > 0 {
                    r_el = r_el.child(text("▲").font(font::TICK).color(c.spike_amber));
                }
                list = list.child(r_el);
            }
        }
    }

    col()
        .key("metric-tree-sidebar")
        .w(232.0)
        .h_full()
        .min_h(0.0)
        .fill(c.bg_panel)
        .border_sides([0.0, 1.0, 0.0, 0.0], c.hairline)
        .child(search_bar)
        .child(list)
}

fn overview_grid(s: &AppState, c: &Colors) -> El {
    let panels = &s.derived.run.panels;
    if panels.is_empty() {
        return col()
            .w_full()
            .grow(1.0)
            .min_h(0.0)
            .center()
            .child(text("No scalar metrics logged yet").font(font::MONO).color(c.ink_muted));
    }

    let vp = s.derived.run.viewport;
    let show_ghosts = s.scene.view == ViewName::AllAttempts;

    let mut row_top = row().w_full().grow(1.0).min_h(120.0);
    let mut row_bot = row().w_full().grow(1.0).min_h(120.0);

    for slot in 0..6 {
        let right_border = if slot % 3 == 2 { 0.0 } else { 1.0 };
        let bottom_border = if slot < 3 { 1.0 } else { 0.0 };
        let cell = if let Some(snap) = panels.get(slot) {
            plot_panel_card(snap, vp, show_ghosts, right_border, bottom_border, c)
        } else {
            el().grow(1.0)
                .min_w(0.0)
                .h_full()
                .fill(c.bg_canvas)
                .border_sides([0.0, right_border, bottom_border, 0.0], c.hairline)
        };
        if slot < 3 {
            row_top = row_top.child(cell);
        } else {
            row_bot = row_bot.child(cell);
        }
    }

    col().key("overview-plot-grid").w_full().grow(1.0).min_h(240.0).child(row_top).child(row_bot)
}

fn plot_panel_card(
    snap: &PanelSnapshot,
    vp: Viewport,
    show_ghosts: bool,
    right_border: f32,
    bottom_border: f32,
    c: &Colors,
) -> El {
    let series_col = c.series_color(snap.panel.color);
    let val_str = snap.latest_val.map_or("—".to_owned(), format::value);

    // Header strip: swatch + metric name + spike/NaN badge + latest numeric readout.
    let mut hdr_right = row().items_center().gap(6.0);
    if snap.spike_count > 0 {
        hdr_right = hdr_right.child(text(format!("▲{}", snap.spike_count)).font(font::READOUT).color(c.spike_amber));
    }
    if snap.nan_count > 0 {
        hdr_right = hdr_right.child(text(format!("⚠{}", snap.nan_count)).font(font::READOUT).color(c.nan_vermilion));
    }
    hdr_right = hdr_right.child(text(val_str).font(font::MONO_BOLD).color(c.ink_primary));

    let header = row()
        .w_full()
        .h(size::PLOT_HEADER)
        .px(6.0)
        .justify_between()
        .items_center()
        .fill(c.bg_panel)
        .border_sides([0.0, 0.0, 1.0, 0.0], c.hairline)
        .child(
            row()
                .items_center()
                .gap(5.0)
                .min_w(0.0)
                .shrink()
                .child(el().size(7.0, 2.0).fill(series_col))
                .child(text(snap.panel.name.as_str()).font(font::MONO).color(c.ink_primary).truncate()),
        )
        .child(hdr_right);

    // Left Y-axis ticks (top / mid / bottom).
    let hi_lbl = format::brief(snap.yrange.hi);
    let mid_lbl = format::brief((snap.yrange.hi + snap.yrange.lo) * 0.5);
    let lo_lbl = format::brief(snap.yrange.lo);
    let y_gutter = col()
        .w(size::GUTTER_LEFT)
        .h_full()
        .py(3.0)
        .pr(4.0)
        .justify_between()
        .items_end()
        .border_sides([0.0, 1.0, 0.0, 0.0], c.hairline)
        .child(text(hi_lbl).font(font::READOUT).color(c.ink_muted).align(Align::End))
        .child(text(mid_lbl).font(font::READOUT).color(c.ink_muted).align(Align::End))
        .child(text(lo_lbl).font(font::READOUT).color(c.ink_muted).align(Align::End));

    // Vector canvas backed by trk-shaders CPU band/line vertices.
    let plot_area = if let Some(strip) = &snap.strip {
        let shape = chart::build_strip_shape(strip, vp, &snap.yrange, snap.panel.color, show_ghosts, c);
        el().grow(1.0).min_w(0.0).h_full().padding(2.0).child(canvas(shape).w_full().h_full())
    } else {
        el().grow(1.0).min_w(0.0).h_full().center().child(text("fetching…").font(font::TICK).color(c.ink_muted))
    };

    // Bottom X-axis ticks.
    let x_ticks = axis::step_ticks(vp, 4);
    let mut x_bar = row()
        .w_full()
        .h(size::GUTTER_BOTTOM)
        .pl(size::GUTTER_LEFT + 2.0)
        .pr(size::GUTTER_RIGHT)
        .justify_between()
        .items_center()
        .border_sides([1.0, 0.0, 0.0, 0.0], c.hairline);
    if x_ticks.is_empty() {
        x_bar = x_bar
            .child(text(format::steps(vp.start.round() as i64)).font(font::READOUT).color(c.ink_muted))
            .child(text(format::steps((vp.end - 1.0).max(0.0).round() as i64)).font(font::READOUT).color(c.ink_muted));
    } else {
        for st in x_ticks.iter().take(4) {
            x_bar = x_bar.child(text(format::brief(*st as f64)).font(font::READOUT).color(c.ink_muted));
        }
    }

    col()
        .key(format!("plot-panel-{}", snap.panel.metric))
        .grow(1.0)
        .min_w(0.0)
        .h_full()
        .min_h(0.0)
        .fill(c.bg_canvas)
        .border_sides([0.0, right_border, bottom_border, 0.0], c.hairline)
        .child(header)
        .child(row().w_full().grow(1.0).min_h(0.0).child(y_gutter).child(plot_area))
        .child(x_bar)
}

fn docked_heatmap(s: &AppState, c: &Colors) -> El {
    let group_name = s.scene.group.as_deref().unwrap_or("layers");
    let short_name = tree::label(group_name);
    let peak_note = s.derived.run.heatmap_peak.map(|pk| {
        let layer = s.derived.run.heatmap_layers.get(pk.row).copied().unwrap_or(pk.row as i32);
        format!("peak L{layer:02}: {} ({:.1}× med)", format::brief(pk.value), pk.times)
    });

    let mut header = row()
        .w_full()
        .h(size::PLOT_HEADER)
        .px(8.0)
        .justify_between()
        .items_center()
        .fill(c.bg_panel)
        .border_sides([1.0, 0.0, 1.0, 0.0], c.hairline)
        .child(
            row()
                .gap(8.0)
                .items_center()
                .child(text(format!("LAYER HEATMAP · {short_name}")).font(font::MONO_BOLD).color(c.ink_primary))
                .child(text(peak_note.unwrap_or_default()).font(font::TICK).color(c.spike_amber)),
        );

    // Legend ramp (colormap selection lives in Settings → Appearance & Display ▾).
    let (lo_s, hi_s) = s
        .derived
        .run
        .heatmap_range
        .map_or(("0".to_owned(), "1".to_owned()), |(lo, hi)| (format::brief(lo), format::brief(hi)));
    header = header.child(
        row()
            .gap(6.0)
            .items_center()
            .child(text(lo_s).font(font::READOUT).color(c.ink_muted))
            .child(
                el().w(72.0)
                    .h(8.0)
                    .border(1.0, c.hairline)
                    .pixels(&s.derived.run.ramp_pixels)
                    .image_filter(ImageFilter::Nearest),
            )
            .child(text(hi_s).font(font::READOUT).color(c.ink_muted)),
    );

    let layers = &s.derived.run.heatmap_layers;
    let first_l = layers.first().copied().unwrap_or(0);
    let mid_l = layers.get(layers.len() / 2).copied().unwrap_or(first_l);
    let last_l = layers.last().copied().unwrap_or(first_l);

    let layer_gutter = col()
        .w(size::GUTTER_LEFT)
        .h_full()
        .py(3.0)
        .pr(4.0)
        .justify_between()
        .items_end()
        .border_sides([0.0, 1.0, 0.0, 0.0], c.hairline)
        .child(text(format!("L{first_l:02}")).font(font::READOUT).color(c.ink_muted))
        .child(text(format!("L{mid_l:02}")).font(font::READOUT).color(c.ink_muted))
        .child(text(format!("L{last_l:02}")).font(font::READOUT).color(c.ink_muted));

    let img = if s.derived.run.heatmap_dims.0 > 0 && s.derived.run.heatmap_dims.1 > 0 {
        el().grow(1.0).min_w(0.0).h_full().pixels(&s.derived.run.heatmap_pixels).image_filter(ImageFilter::Nearest)
    } else {
        el().grow(1.0)
            .min_w(0.0)
            .h_full()
            .center()
            .child(text("quantizing layer heatmap…").font(font::TICK).color(c.ink_muted))
    };

    col()
        .key("docked-layer-heatmap")
        .w_full()
        .h(152.0)
        .fill(c.bg_canvas)
        .child(header)
        .child(row().w_full().grow(1.0).min_h(0.0).child(layer_gutter).child(img))
}

fn tone_color(t: Tone, c: &Colors) -> rune::Color {
    match t {
        Tone::Plain => c.ink_primary,
        Tone::Good => c.healthy_green,
        Tone::Warn => c.spike_amber,
        Tone::Bad => c.nan_vermilion,
        Tone::Quiet => c.ink_muted,
    }
}

fn ledger_drawer(l: &Ledger, c: &Colors) -> El {
    let (v_glyph, v_word, v_col) = match l.verdict {
        Some((Verdict::Verified, _)) => ("●", "VERIFIED", c.healthy_green),
        Some((Verdict::Warn, _)) => ("▲", "WARN", c.spike_amber),
        Some((Verdict::Anomaly, _)) => ("×", "ANOMALY", c.nan_vermilion),
        None => ("·", "checking…", c.ink_muted),
    };

    let head = row()
        .w_full()
        .h(26.0)
        .px(8.0)
        .justify_between()
        .items_center()
        .fill(c.bg_panel)
        .border_sides([0.0, 0.0, 1.0, 0.0], c.hairline)
        .child(text("RUN INTEGRITY LEDGER").font(font::SMALL).color(c.ink_primary))
        .child(
            row()
                .gap(8.0)
                .items_center()
                .child(text(format!("{v_glyph} {v_word}")).font(font::MONO_BOLD).color(v_col))
                .child(
                    row()
                        .key("btn-close-ledger")
                        .role("button")
                        .px(4.0)
                        .hover(c.bg_hover)
                        .on_press(|s: &mut AppState| {
                            s.scene.ledger = false;
                            s.mark_dirty();
                        })
                        .child(text("×").font(font::MONO).color(c.ink_secondary)),
                ),
        );

    let mut content = col().w_full().grow(1.0).min_h(0.0).scroll(ScrollSpec { stick_bottom: false });
    let add_section = |mut list: El, title: &str, lines: &[Line]| -> El {
        list = list.child(
            row()
                .w_full()
                .h(20.0)
                .px(8.0)
                .items_center()
                .fill(c.bg_panel)
                .border_sides([1.0, 0.0, 1.0, 0.0], c.hairline)
                .child(text(title).font(font::READOUT).color(c.ink_secondary)),
        );
        for (i, line) in lines.iter().enumerate() {
            let value_str = if line.label == "git_sha" {
                format!("{}  {}", line.note, line.text)
            } else {
                format!("{}{}", line.text, line.note)
            };
            let mut r = row()
                .key(format!("ledger-{title}-{i}"))
                .w_full()
                .h(20.0)
                .px(8.0)
                .gap(6.0)
                .items_center()
                .child(text(line.label).font(font::TICK).color(c.ink_secondary).w(118.0))
                .child(text(value_str).font(font::TICK).color(tone_color(line.tone, c)).grow(1.0).truncate());
            if let Some(kinds) = line.inspect {
                r = r.child(
                    row()
                        .key(format!("ledger-inspect-{i}"))
                        .role("button")
                        .px(4.0)
                        .hover(c.bg_hover)
                        .on_press(move |s: &mut AppState| {
                            s.scene.kinds = kinds;
                            s.scene.ledger = false;
                            s.go(trk_viz_scene::link::Screen::Routing);
                        })
                        .child(text("→").font(font::TICK).color(c.accent_active)),
                );
            }
            list = list.child(r);
        }
        list
    };

    content = add_section(content, "PROVENANCE", &l.provenance);
    content = add_section(content, "WRITERS & WATERMARKS", &l.writers);
    content = add_section(content, "SILENT-FAILURE CHECKS", &l.checks);

    // CLI verification command footer.
    let cli_copy = l.cli.clone();
    let cli_bar = col()
        .w_full()
        .padding(8.0)
        .gap(4.0)
        .fill(c.bg_panel)
        .border_sides([1.0, 0.0, 0.0, 0.0], c.hairline)
        .child(
            row()
                .w_full()
                .justify_between()
                .items_center()
                .child(text("VERIFY VIA CLI").font(font::READOUT).color(c.ink_muted))
                .child(
                    row()
                        .key("btn-copy-ledger-cli")
                        .role("button")
                        .px(7.0)
                        .h(18.0)
                        .items_center()
                        .radius(radius::CONTROL)
                        .fill(c.bg_canvas)
                        .border(1.0, c.hairline_strong)
                        .hover(c.bg_hover)
                        .on_press(move |s: &mut AppState, tx: &mut rune::Tx| {
                            tx.copy(cli_copy.clone());
                            s.set_toast("Copied CLI health command");
                        })
                        .child(text("Copy CLI").font(font::READOUT).color(c.ink_primary)),
                ),
        )
        .child(text(l.cli.as_str()).font(font::READOUT).color(c.ink_secondary).wrap());

    col()
        .key("ledger-drawer")
        .w(360.0)
        .h_full()
        .min_h(0.0)
        .fill(c.bg_canvas)
        .border_sides([0.0, 0.0, 0.0, 1.0], c.hairline_strong)
        .child(head)
        .child(content)
        .child(cli_bar)
}
