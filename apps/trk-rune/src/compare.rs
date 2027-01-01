//! Screen 4: Multi-run comparison — run chips, alignment toggle (`Step`/`Fork`/`Tokens`), config diff table,
//! and overlaid metric curves with `B - A` delta strips and readouts.

use crate::chart;
use crate::state::{AppState, ComparePanelSnapshot};
use crate::theme::{Colors, font, size};
use rune::{Align as TextAlign, El, ScrollSpec, canvas, col, el, row, text};
use trk_viz_scene::{
    Viewport,
    compare::{self, Axis, improves, letter},
    format,
    link::Align,
    session::Versus,
};

pub fn view(s: &AppState, c: &Colors) -> El {
    let Some(versus) = &s.derived.compare.versus else {
        let msg = if s.derived.status.is_loading {
            "loading runs for comparison…"
        } else {
            "Check 2 or more runs on 1:Runs (or wait for default pair) to compare."
        };
        return col()
            .key("screen-compare-empty")
            .w_full()
            .grow(1.0)
            .min_h(0.0)
            .padding(16.0)
            .fill(c.bg_canvas)
            .child(text(msg).font(font::MONO).color(c.ink_muted));
    };

    let Some(axis) = &s.derived.compare.axis else {
        return col().w_full().grow(1.0).fill(c.bg_canvas);
    };

    let mut root = col().key("screen-compare").w_full().grow(1.0).min_h(0.0).fill(c.bg_canvas);
    root = root.child(toolbar(s, versus, axis, c));
    if s.scene.compare.config {
        root = root.child(config_diff_table(s, versus, c));
    }
    root = root.child(compare_grid(s, axis, c));
    root
}

fn toolbar(s: &AppState, versus: &Versus, axis: &Axis, c: &Colors) -> El {
    let mut chips = row().items_center().gap(6.0).min_w(0.0).shrink();
    for (idx, run) in versus.runs.iter().enumerate() {
        let col_s = c.series_color(idx);
        let l = letter(idx);
        let mut chip = row()
            .key(format!("cmp-chip-{idx}"))
            .h(20.0)
            .px(6.0)
            .gap(5.0)
            .items_center()
            .fill(if idx == 0 { c.bg_selected } else { c.bg_canvas })
            .border(1.0, if idx == 0 { col_s } else { c.hairline })
            .child(el().size(7.0, 7.0).fill(col_s))
            .child(
                row()
                    .role("button")
                    .on_press(move |s: &mut AppState| {
                        s.scene.compare.promote(idx);
                        s.mark_dirty();
                    })
                    .child(text(format!("{l}: {}", run.run.name)).font(font::MONO).color(c.ink_primary)),
            );
        if versus.runs.len() > 2 {
            chip = chip.child(
                row()
                    .key(format!("cmp-rm-{idx}"))
                    .role("button")
                    .px(2.0)
                    .on_press(move |s: &mut AppState| {
                        s.scene.compare.remove(idx);
                        s.mark_dirty();
                    })
                    .child(text("×").font(font::MONO).color(c.ink_muted)),
            );
        }
        chips = chips.child(chip);
    }

    if let Some(fork) = axis.fork {
        chips = chips.child(text(format!("fork @ {}", format::steps(fork))).font(font::TICK).color(c.annotation_cyan));
    }

    // Alignment toggle: Step | Fork | Tokens
    let mut align_seg = row().h(20.0).border(1.0, c.hairline).items_center();
    for a in Align::ALL {
        let allowed = compare::allows(a, &versus.runs);
        let active = axis.align == a;
        let lbl = match a {
            Align::Step => "Step",
            Align::Fork => "Fork",
            Align::Tokens => "Tokens",
        };
        let ink = if active {
            c.ink_primary
        } else if allowed {
            c.ink_secondary
        } else {
            c.ink_muted
        };
        align_seg = align_seg.child(
            row()
                .key(format!("cmp-align-{}", a.word()))
                .role("button")
                .h_full()
                .px(6.0)
                .items_center()
                .fill(if active { c.bg_selected } else { c.bg_canvas })
                .hover(c.bg_hover)
                .on_press(move |s: &mut AppState| {
                    if allowed {
                        s.scene.compare.align = a;
                        s.scene.compare.reset_zoom();
                        s.mark_dirty();
                    }
                })
                .child(text(lbl).font(font::SMALL).color(ink)),
        );
    }

    let right = row()
        .items_center()
        .gap(6.0)
        .child(text("Align:").font(font::SMALL).color(c.ink_muted))
        .child(align_seg)
        .child(
            row()
                .key("btn-cmp-config")
                .role("button")
                .h(20.0)
                .px(6.0)
                .items_center()
                .fill(if s.scene.compare.config { c.bg_selected } else { c.bg_canvas })
                .border(1.0, c.hairline)
                .hover(c.bg_hover)
                .on_press(|s: &mut AppState| {
                    s.scene.compare.config = !s.scene.compare.config;
                    s.mark_dirty();
                })
                .child(text("[Config Diff]").font(font::SMALL).color(c.ink_primary)),
        )
        .child(
            row()
                .key("btn-cmp-delta")
                .role("button")
                .h(20.0)
                .px(6.0)
                .items_center()
                .fill(if s.scene.compare.delta { c.bg_selected } else { c.bg_canvas })
                .border(1.0, c.hairline)
                .hover(c.bg_hover)
                .on_press(|s: &mut AppState| {
                    s.scene.compare.delta = !s.scene.compare.delta;
                    s.mark_dirty();
                })
                .child(text("[B − A]").font(font::SMALL).color(c.ink_primary)),
        );

    row()
        .key("compare-toolbar")
        .w_full()
        .h(size::TOOLBAR)
        .px(8.0)
        .justify_between()
        .items_center()
        .fill(c.bg_panel)
        .border_sides([0.0, 0.0, 1.0, 0.0], c.hairline)
        .child(chips)
        .child(right)
}

fn config_diff_table(s: &AppState, versus: &Versus, c: &Colors) -> El {
    let diff = &versus.diff;
    let indices: Vec<usize> =
        if s.scene.compare.all_keys { (0..diff.rows.len()).collect() } else { diff.changed.clone() };

    let mut hdr = row()
        .w_full()
        .h(22.0)
        .px(8.0)
        .gap(8.0)
        .items_center()
        .fill(c.bg_panel)
        .border_sides([0.0, 0.0, 1.0, 0.0], c.hairline)
        .child(
            text(format!("CONFIG DIFF ({} changed / {} total)", diff.changed.len(), diff.rows.len()))
                .font(font::SMALL)
                .color(c.ink_secondary)
                .w(240.0),
        );
    for (i, r) in versus.runs.iter().enumerate() {
        hdr = hdr.child(
            text(format!("{}: {}", letter(i), r.run.name))
                .font(font::TICK)
                .color(c.series_color(i))
                .grow(1.0)
                .truncate(),
        );
    }
    hdr = hdr.child(
        row()
            .key("btn-cmp-all-keys")
            .role("button")
            .px(6.0)
            .h(16.0)
            .items_center()
            .border(1.0, c.hairline)
            .hover(c.bg_hover)
            .on_press(|s: &mut AppState| {
                s.scene.compare.all_keys = !s.scene.compare.all_keys;
                s.mark_dirty();
            })
            .child(
                text(if s.scene.compare.all_keys { "[Diff only]" } else { "[All keys]" })
                    .font(font::READOUT)
                    .color(c.ink_primary),
            ),
    );

    let mut rows_el = col().w_full().grow(1.0).min_h(0.0).scroll(ScrollSpec { stick_bottom: false });
    if indices.is_empty() {
        rows_el = rows_el.child(
            row()
                .padding(8.0)
                .child(text("Identical configurations across compared runs.").font(font::MONO).color(c.ink_muted)),
        );
    } else {
        for (vi, idx) in indices.into_iter().take(80).enumerate() {
            let r = &diff.rows[idx];
            let mut row_el = row()
                .key(format!("cfg-row-{idx}"))
                .w_full()
                .h(20.0)
                .px(8.0)
                .gap(8.0)
                .items_center()
                .fill(if vi % 2 == 1 { c.bg_row_alt } else { c.bg_canvas })
                .child(text(r.key.as_str()).font(font::TICK).color(c.ink_secondary).w(240.0).truncate());
            for cell in &r.cells {
                let txt = match &cell.change {
                    Some(ch) => format!("{} {ch}", cell.text),
                    None => cell.text.clone(),
                };
                let ink = if cell.differs { c.spike_amber } else { c.ink_primary };
                row_el = row_el.child(text(txt).font(font::TICK).color(ink).grow(1.0).truncate());
            }
            rows_el = rows_el.child(row_el);
        }
    }

    col()
        .key("compare-config-diff")
        .w_full()
        .h(128.0)
        .border_sides([0.0, 0.0, 1.0, 0.0], c.hairline_strong)
        .child(hdr)
        .child(rows_el)
}

fn compare_grid(s: &AppState, axis: &Axis, c: &Colors) -> El {
    let panels = &s.derived.compare.panels;
    if panels.is_empty() {
        return col()
            .w_full()
            .grow(1.0)
            .center()
            .child(text("No comparable scalar metrics found.").font(font::MONO).color(c.ink_muted));
    }

    let vp = s.derived.compare.viewport;
    let show_delta = s.scene.compare.delta;
    let mut top = row().w_full().grow(1.0).min_h(130.0);
    let mut bot = row().w_full().grow(1.0).min_h(130.0);

    for slot in 0..6 {
        let rb = if slot % 3 == 2 { 0.0 } else { 1.0 };
        let bb = if slot < 3 { 1.0 } else { 0.0 };
        let cell = if let Some(p) = panels.get(slot) {
            compare_panel_card(p, axis, vp, show_delta, rb, bb, c)
        } else {
            el().grow(1.0).min_w(0.0).h_full().fill(c.bg_canvas).border_sides([0.0, rb, bb, 0.0], c.hairline)
        };
        if slot < 3 {
            top = top.child(cell);
        } else {
            bot = bot.child(cell);
        }
    }

    col().key("compare-plot-grid").w_full().grow(1.0).min_h(0.0).child(top).child(bot)
}

fn compare_panel_card(
    snap: &ComparePanelSnapshot,
    axis: &Axis,
    vp: Viewport,
    show_delta: bool,
    right_border: f32,
    bottom_border: f32,
    c: &Colors,
) -> El {
    let mut readouts = row().items_center().gap(6.0);
    for (i, v) in snap.latest_values.iter().take(2).enumerate() {
        // B has no sample of its own there, but one on either side.
        let mark = if i == 1 && snap.latest.is_some_and(|s| s.interpolated) { "~" } else { "" };
        let txt = v.map_or("—".to_owned(), |v| format!("{mark}{}", format::short(v)));
        readouts = readouts.child(text(format!("{}:{txt}", letter(i))).font(font::READOUT).color(c.series_color(i)));
    }
    if let Some(s) = snap.latest {
        let (d, beside) = (s.delta(), s.a);
        let d_col = match improves(snap.panel.goal, d) {
            Some(true) => c.healthy_green,
            Some(false) => c.nan_vermilion,
            None => c.ink_secondary,
        };
        readouts =
            readouts.child(text(format!("Δ {}", format::difference(d, beside))).font(font::MONO_BOLD).color(d_col));
    }

    let hdr = row()
        .w_full()
        .h(size::PLOT_HEADER)
        .px(6.0)
        .justify_between()
        .items_center()
        .fill(c.bg_panel)
        .border_sides([0.0, 0.0, 1.0, 0.0], c.hairline)
        .child(text(snap.panel.name.as_str()).font(font::MONO).color(c.ink_primary).truncate())
        .child(readouts);

    let y_gutter = col()
        .w(size::GUTTER_LEFT)
        .h_full()
        .py(3.0)
        .pr(4.0)
        .justify_between()
        .items_end()
        .border_sides([0.0, 1.0, 0.0, 0.0], c.hairline)
        .child(text(format::brief(snap.yrange.hi)).font(font::READOUT).color(c.ink_muted).align(TextAlign::End))
        .child(text(format::brief(snap.yrange.lo)).font(font::READOUT).color(c.ink_muted).align(TextAlign::End));

    let overlay_shape = chart::build_compare_overlay_shape(&snap.strips, axis, vp, &snap.yrange, c);
    let main_plot = row()
        .w_full()
        .grow(1.0)
        .min_h(0.0)
        .child(y_gutter)
        .child(el().grow(1.0).min_w(0.0).h_full().padding(2.0).child(canvas(overlay_shape).w_full().h_full()));

    let mut card = col()
        .key(format!("cmp-panel-{}", snap.panel.name))
        .grow(1.0)
        .min_w(0.0)
        .h_full()
        .min_h(0.0)
        .fill(c.bg_canvas)
        .border_sides([0.0, right_border, bottom_border, 0.0], c.hairline)
        .child(hdr)
        .child(main_plot);

    if show_delta && let Some(delta) = &snap.delta {
        let delta_shape = chart::build_delta_shape(delta, vp, snap.panel.goal, c);
        let delta_strip = row()
            .w_full()
            .h(42.0)
            .border_sides([1.0, 0.0, 0.0, 0.0], c.hairline)
            .child(
                row()
                    .w(size::GUTTER_LEFT)
                    .h_full()
                    .pr(4.0)
                    .items_center()
                    .justify_end()
                    .border_sides([0.0, 1.0, 0.0, 0.0], c.hairline)
                    .child(text("B−A").font(font::READOUT).color(c.ink_muted)),
            )
            .child(el().grow(1.0).min_w(0.0).h_full().padding(2.0).child(canvas(delta_shape).w_full().h_full()));
        card = card.child(delta_strip);
    }

    // Bottom axis ticks.
    let ticks = axis.ticks(vp, 4);
    let mut x_bar = row()
        .w_full()
        .h(size::GUTTER_BOTTOM)
        .pl(size::GUTTER_LEFT + 2.0)
        .pr(size::GUTTER_RIGHT)
        .justify_between()
        .items_center()
        .border_sides([1.0, 0.0, 0.0, 0.0], c.hairline);
    for (_, lbl) in ticks.iter().take(4) {
        x_bar = x_bar.child(text(lbl.as_str()).font(font::READOUT).color(c.ink_muted));
    }
    card.child(x_bar)
}
