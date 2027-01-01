//! Screen 3: which experts get the tokens, and every spike and NaN of the run.

use crate::{
    app::Cx,
    brush, chrome, dock,
    gpu::heat::{Heat, Source},
    paint::{self, Bar, Side, Spans, place, vline},
    plot::Axes,
    theme::{font, size},
};
use eframe::{
    egui::{self, Align2, Color32, CursorIcon, Frame, Rect, Sense, Shape, Stroke, Ui, pos2, vec2},
    egui_wgpu::Callback,
};
use egui_extras::{Column, TableBuilder};
use trk_core::api::RunDetail;
use trk_viz_scene::{
    Viewport,
    anomaly::{self, Row},
    format,
    link::{Colormap, Kinds},
    moe::{self, Epoch, HIGH_IMBALANCE, Matrix, SCALE_TOP},
    session::{counts_group, drop_metric},
};

const BRUSH: f32 = 30.0;
const KPI: f32 = 20.0;
const HOVER: f32 = 18.0;
/// Share of what is left that the matrix takes; the table gets the rest.
const MATRIX: f32 = 0.58;
/// The table without its rows: two hairlines' worth of space, its toolbar and its header.
const TABLE_AROUND: f32 = 1.0 + size::TOOLBAR + size::TABLE_HEADER + 1.0;

pub fn show(cx: &mut Cx<'_>, ui: &mut Ui) {
    let t = cx.t;
    let Some(d) = cx.session.detail().cloned() else {
        return chrome::missing_run(cx, ui);
    };
    egui::CentralPanel::default().frame(Frame::new().fill(t.bg_canvas)).show(ui, |ui| {
        let all = ui.max_rect();
        let mut top = all.top();
        let mut slice = |height: f32| {
            top += height;
            Rect::from_min_max(pos2(all.left(), top - height), pos2(all.right(), top))
        };
        if counts_group(&d).is_some() {
            let epochs = cx.session.epochs();
            step_brush(cx, ui, &d, &epochs, slice(BRUSH));
            let (kpi, hover) = (slice(KPI), slice(HOVER));
            // Whole pixels per layer first, then as many whole table rows as fit below them.
            let rest = all.bottom() - hover.bottom();
            let layers = cx.session.matrix().map_or(48, |m| m.layers.len());
            let cells = dock::body_height(ui, rest * MATRIX, layers);
            let table = TABLE_AROUND + paint::whole_rows(rest - cells - TABLE_AROUND);
            matrix(cx, ui, &d, &epochs, kpi, hover, slice((rest - table).max(80.0)));
        } else {
            let r = slice(24.0);
            ui.painter().rect_filled(r, 0.0, t.bg_panel);
            let note = Spans::new("No FixedCounts MoE routing series logged in this run", font::mono(), t.ink_muted);
            place(ui.painter(), r.shrink2(vec2(size::PAD, 0.0)), Align2::LEFT_CENTER, note);
        }
        paint::hline(ui.painter(), all.left()..=all.right(), top, t.hairline);
        table(cx, ui, &d, Rect::from_min_max(pos2(all.left(), top + 1.0), all.max));
    });
}

fn step_brush(cx: &mut Cx<'_>, ui: &mut Ui, d: &RunDetail, epochs: &[Epoch], r: Rect) {
    let t = cx.t;
    ui.painter().rect_filled(r, 0.0, t.bg_panel);
    paint::hline(ui.painter(), r.left()..=r.right(), r.bottom() - 1.0, t.hairline);
    let full = Viewport::full(trk_viz_scene::scene::last_step(d));
    let track =
        Rect::from_min_max(pos2(r.left() + size::GUTTER_LEFT, r.top() + 3.0), pos2(r.right() - 62.0, r.bottom() - 4.0));
    let ends = |x0: f32, x1: f32, anchor, text: String| {
        let at = Rect::from_min_max(pos2(x0, r.top()), pos2(x1, r.bottom()));
        place(ui.painter(), at, anchor, Spans::new(text, font::tick(), t.ink_muted));
    };
    ends(r.left(), track.left() - 6.0, Align2::RIGHT_CENTER, "0".into());
    ends(track.right() + 6.0, r.right(), Align2::LEFT_CENTER, format::steps(full.end as i64 - 1));
    ui.painter().rect_filled(track, 0.0, t.bg_input);

    if let Some(strip) = drop_metric(d).and_then(|m| cx.session.strip(m, full)) {
        let axes = Axes { rect: track, v: full };
        let range = trk_viz_scene::panels::YRange::of(&strip, full, false, false);
        let points = strip.rows.iter().filter(|r| !r.median.is_nan()).map(|row| {
            let y = track.bottom() - 2.0 - range.fraction(row.median).clamp(0.0, 1.0) as f32 * (track.height() - 4.0);
            pos2(axes.x(trk_viz_scene::panels::center(row.bucket, strip.width)), y)
        });
        // One point per pixel is all the track can show.
        let mut line: Vec<egui::Pos2> = vec![];
        for p in points {
            if line.last().is_none_or(|l| p.x - l.x >= 1.0) {
                line.push(p);
            }
        }
        ui.painter().add(Shape::line(line, Stroke::new(1.0, t.ink_muted)));
    }
    let mut free = f32::NEG_INFINITY;
    for (i, e) in epochs.iter().enumerate() {
        let x = track.left() + full.fraction(e.first_step as f64) as f32 * track.width();
        paint::vdash(ui.painter(), x, track.y_range().into(), 4.0, 2.0, t.annotation_cyan);
        if x >= free {
            let at = Rect::from_min_size(pos2(x + 3.0, track.top()), vec2(40.0, 12.0));
            free = place(
                ui.painter(),
                at,
                Align2::LEFT_CENTER,
                Spans::new(format!("P{i}"), font::tick(), t.annotation_cyan),
            )
            .right()
                + 4.0;
        }
    }
    let [a, b] = cx.scene.window(d);
    let id = ui.scope_id().with("routing window");
    let (moved, reset) = brush::show(ui, t, id, track, full, [a as f64, b as f64]);
    if let Some([a, b]) = moved {
        cx.scene.set_window(a, b, d);
    }
    if reset {
        cx.scene.window = None;
    }
}

fn matrix(cx: &mut Cx<'_>, ui: &mut Ui, d: &RunDetail, epochs: &[Epoch], kpi: Rect, hover: Rect, body: Rect) {
    let t = cx.t;
    let m = cx.session.matrix();
    let window = cx.scene.window(d);
    ui.painter().rect_filled(kpi.union(hover), 0.0, t.bg_panel);
    paint::hline(ui.painter(), hover.left()..=hover.right(), hover.bottom() - 1.0, t.hairline);
    kpis(cx, ui, d, epochs, window, m.as_deref(), kpi);
    let (m, empty) = match m {
        Some(m) if m.layers.is_empty() || m.experts == 0 => (None, true),
        m => (m, false),
    };

    let (rows, experts) = m.as_ref().map_or((48, 384), |m| (m.layers.len().max(1), m.experts.max(1)));
    let plot = dock::area(ui, body, rows);
    let r = ui.interact(plot, ui.scope_id().with("matrix"), Sense::click());
    let under = r.hover_pos().map(|p| {
        let at = |f: f32, n: usize| ((f.clamp(0.0, 0.99999)) * n as f32) as usize;
        (at((p.y - plot.top()) / plot.height(), rows), at((p.x - plot.left()) / plot.width(), experts))
    });
    hover_row(cx, ui, epochs, window, m.as_deref(), under, hover);

    let painter = ui.painter_at(body);
    let Some(m) = m else {
        let note = if empty { dock::NO_SAMPLES } else { "fetching…" };
        place(&painter, plot, Align2::CENTER_CENTER, Spans::new(note, font::small(), t.ink_muted));
        return;
    };
    let map = cx.scene.colormap;
    ui.painter().add(Callback::new_paint_callback(
        plot,
        Heat {
            id: ui.scope_id().with("matrix"),
            frame: cx.frame,
            policy: cx.scene.compute,
            repeat: cx.repeat,
            source: Source::Experts(m.clone()),
            map,
        },
    ));
    dock::layer_ticks(&painter, cx, plot, &m.layers, None);
    let mut last = f32::NEG_INFINITY;
    for i in 0..=4 {
        let e = (experts * i / 4).min(experts - 1);
        let x = plot.left() + (e as f32 + 0.5) / experts as f32 * plot.width();
        let galley = Spans::new(format!("E{e:03}"), font::tick(), t.ink_muted).galley(&painter);
        let w = galley.size().x;
        let left = paint::within(x - w / 2.0, plot.left(), plot.right() - w);
        if left > last {
            vline(&painter, x, plot.bottom()..=plot.bottom() + 3.0, t.hairline_strong);
            painter.galley(
                paint::snap(&painter, pos2(left, plot.bottom() + dock::AXIS_GAP + 1.0)),
                galley,
                Color32::PLACEHOLDER,
            );
            last = left + w + 8.0;
        }
    }
    let (lo, hi) = moe::color_range(map);
    let marks: Vec<(f32, String)> = [0.0, 0.2, 1.0, 2.0, 3.0, 4.0, SCALE_TOP]
        .into_iter()
        .map(|ratio| (((moe::color_value(map, ratio) - lo) / (hi - lo)) as f32, format!("{ratio}×")))
        .filter(|(f, _)| (0.0..=1.0).contains(f))
        .collect();
    let mut kept: Vec<(f32, String)> = vec![];
    for m in marks {
        if kept.last().is_none_or(|k| (m.0 - k.0) * plot.height() >= 20.0) {
            kept.push(m);
        }
    }
    dock::color_bar(&painter, cx, plot, map, &kept);

    let on = ui.painter_at(plot);
    let cell = |row: usize, expert: usize| {
        let size = vec2(plot.width() / experts as f32, plot.height() / rows as f32);
        Rect::from_min_size(plot.min + vec2(expert as f32 * size.x, row as f32 * size.y), size)
    };
    if let Some((row, expert)) = under {
        let c = cell(row, expert);
        paint::hline(&on, plot.left()..=plot.right(), c.center().y, dock::ON_CELLS);
        vline(&on, c.center().x, plot.y_range().into(), dock::ON_CELLS);
    }
    if let Some((row, expert, _)) = m.kpi.hot {
        // Points at the hottest cell, which is three pixels wide.
        let c = cell(row, expert).expand(3.0);
        ui.painter_at(plot.expand(4.0)).rect_stroke(
            c,
            0.0,
            Stroke::new(1.0, dock::OVER.spike_amber),
            egui::StrokeKind::Outside,
        );
    }
}

fn kpis(cx: &Cx<'_>, ui: &mut Ui, d: &RunDetail, epochs: &[Epoch], window: [i64; 2], m: Option<&Matrix>, r: Rect) {
    let t = cx.t;
    let mut bar = Bar::new(ui, t, r);
    bar.apart = 6.0;
    let mono = |s: String, c| Spans::new(s, font::mono(), c);
    let item = |bar: &mut Bar<'_>, label: &str, value: String, warn: bool| {
        bar.separator(Side::Left);
        let ink = if warn { t.spike_amber } else { t.ink_primary };
        bar.text(Side::Left, mono(label.to_owned(), t.ink_muted).then(value, font::mono(), ink));
    };
    let size = m.map_or("…".into(), |m| format!("{}×{}", m.layers.len(), m.experts));
    bar.text(Side::Left, mono("MOE ".into(), t.ink_secondary).then(size, font::mono(), t.ink_primary));
    item(&mut bar, "win=", format!("[{}..{}]", format::steps(window[0]), format::steps(window[1] - 1)), false);
    let Some(m) = m.filter(|m| !m.layers.is_empty()) else { return };
    let k = &m.kpi;
    item(&mut bar, "obs=", format::steps(k.observed_steps), false);
    item(&mut bar, "dead=", format!("{} (<1%)", k.dead), k.dead > 0);
    // Each layer's busiest expert against its mean, averaged over the layers. `hot` is the worst of them.
    item(&mut bar, "avg_max=", format!("{:.2}×", k.imbalance), k.imbalance > HIGH_IMBALANCE);
    if let Some((row, expert, ratio)) = k.hot {
        let hot = format!("L{:02}:E{expert:03} ({ratio:.2}×)", m.layers[row]);
        item(&mut bar, "hot=", hot, ratio > HIGH_IMBALANCE);
    }
    if let Some(v) = cx.session.drop_fraction(d, window) {
        item(&mut bar, "drop=", format!("{:.2}%", v * 100.0), false);
    }
    if !epochs.is_empty() {
        bar.separator(Side::Left);
        let label = moe::epoch_label(epochs, window);
        bar.text(Side::Left, mono("epoch=".into(), t.ink_muted).then(label, font::mono(), t.annotation_cyan));
    }
}

fn hover_row(
    cx: &mut Cx<'_>,
    ui: &mut Ui,
    epochs: &[Epoch],
    window: [i64; 2],
    m: Option<&Matrix>,
    under: Option<(usize, usize)>,
    r: Rect,
) {
    let t = cx.t;
    let now = cx.scene.colormap;
    let label = |c: Colormap| Spans::new(c.name(), font::small(), if c == now { t.ink_primary } else { t.ink_muted });
    let maps = Colormap::ALL.map(|c| (c, label(c)));
    // The bar is lower than the others, so the frame gets all of it.
    let mut maps_bar = Bar::new(ui, t, r.expand2(vec2(0.0, 3.0)));
    if let Some(c) = maps_bar.segments(Side::Right, "colormap", &maps, |c| c == now) {
        cx.scene.colormap = c;
    }
    let mono = |s: &str, c| Spans::new(s, font::mono(), c);
    // Nothing under the pointer: the hottest cell is the one worth reading.
    let hot = m.and_then(|m| m.kpi.hot).map(|(row, e, _)| (row, e));
    let (word, at) = if under.is_some() { ("Hover: ", under) } else { ("Hot: ", hot) };
    let mut bar = Bar::new(ui, t, r);
    bar.apart = 6.0;
    let Some((m, (row, expert))) = m.zip(at) else { return };
    let Some((tokens, ratio)) = m.cell(row, expert) else { return };
    let slot = epochs.get(moe::epoch_at(epochs, window[1] - 1)).and_then(|e| moe::physical(e, expert));
    let phys = slot.map_or(String::new(), |p| format!(" (phys #{p:03})"));
    let name = mono(word, t.ink_muted)
        .then(format!("L{:02} · E{expert:03}", m.layers[row]), font::mono(), t.ink_primary)
        .then(phys, font::mono(), t.ink_secondary);
    bar.text(Side::Left, name);
    let warn = ratio > HIGH_IMBALANCE || ratio < moe::DEAD_BELOW;
    let ratio_ink = if warn { t.spike_amber } else { t.ink_primary };
    let item = |bar: &mut Bar<'_>, value: String, ink, unit: &str| {
        bar.separator(Side::Left);
        bar.text(Side::Left, mono(&value, ink).then(unit, font::mono(), t.ink_muted));
    };
    item(&mut bar, format!("{ratio:.2}×"), ratio_ink, " layer mean");
    item(&mut bar, format!("{:.2}%", m.share(ratio) * 100.0), t.ink_primary, " share");
    // Last, because its width changes from cell to cell.
    bar.separator(Side::Left);
    let tokens = format::steps(tokens as i64);
    bar.text(Side::Left, mono("tokens=", t.ink_muted).then(tokens, font::mono(), t.ink_primary));
}

/// `(title, width, right-aligned)`
const COLUMNS: [(&str, Option<f32>, bool); 7] = [
    ("KIND", Some(66.0), false),
    ("STEP", Some(86.0), true),
    ("ATTEMPT", Some(96.0), false),
    ("METRIC", None, false),
    ("WRITER", Some(96.0), false),
    ("VALUE", Some(96.0), true),
    ("ACTION", Some(70.0), true),
];

fn table(cx: &mut Cx<'_>, ui: &mut Ui, d: &RunDetail, area: Rect) {
    let t = cx.t;
    let rows = cx.session.rows();
    let (all, spikes, nans) = anomaly::counts(cx.session.hits());

    let head = Rect::from_min_size(area.min, vec2(area.width(), size::TOOLBAR));
    ui.painter().rect_filled(head, 0.0, t.bg_panel);
    paint::hline(ui.painter(), head.left()..=head.right(), head.bottom() - 1.0, t.hairline);
    let mut bar = Bar::new(ui, t, head);
    let kinds = cx.scene.kinds;
    let label = |k: Kinds, name: &str, n: usize, color: Color32| {
        let ink = if k == kinds { t.ink_primary } else { t.ink_secondary };
        let (word, glyph) = name.split_once(' ').unwrap_or((name, ""));
        let s = Spans::new(word, font::ui(), ink);
        let s = if glyph.is_empty() {
            s
        } else {
            s.then(format!(" {glyph}"), font::tick(), if n > 0 { color } else { t.ink_muted })
        };
        (k, s.then(format!(" ({})", format::steps(n as i64)), font::tick(), t.ink_muted))
    };
    let items = [
        label(Kinds::All, "All", all, t.ink_muted),
        label(Kinds::Spikes, "Spikes ▲", spikes, t.spike_amber),
        label(Kinds::Nans, "NaNs ⚠", nans, t.nan_vermilion),
    ];
    if let Some(k) = bar.segments(Side::Left, "kinds", &items, |k| k == kinds) {
        cx.scene.kinds = k;
        cx.local.anomaly_row = None;
    }
    bar.gap(Side::Left, 8.0);
    let focus = std::mem::take(&mut cx.local.focus_filter);
    let id = egui::Id::unique("anomaly filter");
    if bar
        .input(Side::Left, id, 260.0, &mut cx.scene.anomaly_filter, "/ filter metric or writer…", focus)
        .is_some_and(|r| r.changed())
    {
        cx.local.anomaly_row = None;
    }
    if all >= anomaly::LIMIT {
        bar.gap(Side::Left, 8.0);
        let text = format!("first {} shown; use Lineage or a filter for the rest", format::steps(all as i64));
        bar.text(Side::Left, Spans::new(text, font::small(), t.spike_amber));
    }

    let shown = anomaly::filter(&rows, cx.scene.kinds, &cx.scene.anomaly_filter);
    let last = shown.len().saturating_sub(1);
    let moved = match (cx.keys.down, cx.keys.up) {
        (true, _) => Some(cx.local.anomaly_row.map_or(0, |i| (i + 1).min(last))),
        (_, true) => Some(cx.local.anomaly_row.map_or(0, |i| i.saturating_sub(1))),
        _ => None,
    };
    cx.local.anomaly_row = moved.or(cx.local.anomaly_row).filter(|_| !shown.is_empty()).map(|i| i.min(last));
    let mut jump = cx.keys.enter.then_some(cx.local.anomaly_row).flatten();

    let body = Rect::from_min_max(pos2(area.left(), head.bottom()), area.max);
    let mut inner = ui.new_child(egui::UiBuilder::new().max_rect(body).id_salt("anomalies"));
    inner.shrink_clip_rect(body);
    let mut builder = TableBuilder::new(&mut inner)
        .striped(true)
        .sense(Sense::click())
        .auto_shrink(false)
        .min_scrolled_height(0.0)
        .max_scroll_height(paint::whole_rows(body.height() - size::TABLE_HEADER));
    for (_, width, _) in COLUMNS {
        builder = builder.column(match width {
            Some(w) => Column::exact(w),
            None => Column::remainder().at_least(220.0).clip(true),
        });
    }
    if let Some(i) = moved {
        builder = builder.scroll_to_row(i, None);
    }
    let mut pointing = false;
    builder
        .header(size::TABLE_HEADER, |mut row| {
            for (title, _, right) in COLUMNS {
                row.col(|ui| {
                    let r = ui.max_rect();
                    let anchor = if right { Align2::RIGHT_CENTER } else { Align2::LEFT_CENTER };
                    place(
                        ui.painter(),
                        r.shrink2(vec2(size::PAD, 0.0)),
                        anchor,
                        Spans::new(title, font::small(), t.ink_secondary),
                    );
                    paint::hline(ui.painter(), r.left()..=r.right(), r.bottom() - 1.0, t.hairline);
                });
            }
        })
        .body(|b| {
            b.rows(size::TABLE_ROW, shown.len(), |mut table_row| {
                let i = table_row.index();
                table_row.set_selected(cx.local.anomaly_row == Some(i));
                cells(cx, &mut table_row, &rows[shown[i]]);
                let r = table_row.response();
                pointing |= r.hovered();
                if r.clicked() {
                    jump = Some(i);
                }
            });
        });
    if pointing {
        ui.ctx().set_cursor_icon(CursorIcon::PointingHand);
    }
    if shown.is_empty() {
        let line = Rect::from_min_size(body.min + vec2(size::PAD, size::TABLE_HEADER), vec2(body.width(), 22.0));
        let note = match (cx.session.hits_loaded(), all) {
            (false, _) => "fetching…",
            (true, 0) => "No spikes or NaNs in this view.",
            _ => "No anomaly matches the filter.",
        };
        place(ui.painter(), line, Align2::LEFT_CENTER, Spans::new(note, font::mono(), t.ink_muted));
    }
    if let Some(i) = jump {
        cx.local.anomaly_row = Some(i);
        cx.scene.jump(&rows[shown[i]], d);
    }
}

fn cells(cx: &Cx<'_>, row: &mut egui_extras::TableRow<'_, '_>, a: &Row) {
    let t = cx.t;
    let cell = |ui: &mut Ui, right: bool, s: Spans| {
        let r = ui.max_rect().shrink2(vec2(size::PAD, 0.0));
        place(ui.painter(), r, if right { Align2::RIGHT_CENTER } else { Align2::LEFT_CENTER }, s);
    };
    let mono = |s: &str, c| Spans::new(s, font::mono(), c);
    let nan = a.hit.is_nan;
    row.col(|ui| cell(ui, false, if nan { mono("⚠ NaN", t.nan_vermilion) } else { mono("▲ Spk", t.spike_amber) }));
    row.col(|ui| cell(ui, true, mono(&format::steps(a.hit.step), t.ink_primary)));
    row.col(|ui| {
        let s = mono(&format!("att #{}", a.attempt), t.ink_primary);
        cell(ui, false, if a.rewound { s.then(" (rew)", font::tick(), t.annotation_cyan) } else { s });
    });
    row.col(|ui| cell(ui, false, mono(&a.metric, t.ink_primary)));
    row.col(|ui| cell(ui, false, mono(&a.writer, t.ink_primary)));
    row.col(|ui| {
        cell(
            ui,
            true,
            if nan { mono("NaN", t.nan_vermilion) } else { mono(&format::value(a.hit.value), t.ink_primary) },
        )
    });
    row.col(|ui| {
        let over = ui
            .input(|i| i.pointer.hover_pos())
            .is_some_and(|p| p.y >= ui.max_rect().top() && p.y < ui.max_rect().bottom());
        cell(ui, true, mono("[Jump →]", if over { t.accent_active } else { t.ink_muted }));
    });
}
