//! Screen 2: metric tree, trust strip, six overview panels and the docked layer heatmap.

use crate::{
    app::Cx,
    brush, dock,
    paint::{self, Bar, Side, Spans, place, vline},
    plot::{self, MarkKind},
    theme::{font, size},
};
use eframe::egui::{
    Align2, Color32, CornerRadius, CursorIcon, Frame, Key, Panel, Rect, ScrollArea, Sense, Ui, pos2, vec2,
};
use trk_core::{CheckpointRole, RunState, api::RunDetail, rollout::Status, trace::gpu};
use trk_viz_scene::{
    anomaly, format, ledger,
    link::{BandMode, Kinds, Screen},
    traces,
    tree::{self, Flags, Row},
};

/// Share of the workspace the open heatmap takes, before its rows are rounded to whole pixels.
const DOCK: f32 = 0.34;

pub fn show(cx: &mut Cx<'_>, ui: &mut Ui) {
    let t = cx.t;
    let Some(d) = cx.session.detail().cloned() else {
        return crate::chrome::missing_run(cx, ui);
    };
    if cx.scene.tree {
        let panel = Panel::left("trk_metrics").resizable(true).default_size(240.0).size_range(190.0..=320.0);
        panel.frame(Frame::new().fill(t.bg_panel)).show_separator_line(false).show(ui, |ui| {
            let r = ui.max_rect();
            vline(ui.painter(), r.right() - 1.0, r.y_range().into(), t.hairline);
            metric_tree(cx, ui, &d, Rect::from_min_max(r.min, r.max - vec2(1.0, 0.0)));
            ui.allocate_rect(r, Sense::hover());
        });
    }
    eframe::egui::CentralPanel::default().frame(Frame::new().fill(t.bg_canvas)).show(ui, |ui| {
        let all = ui.max_rect();
        let strip = Rect::from_min_size(all.min, vec2(all.width(), size::SCRUBBER + size::TRUST));
        ui.painter().rect_filled(strip, 0.0, t.bg_panel);
        let marks = plot::marks(&d);
        scrubber(cx, ui, &d, &marks, Rect::from_min_size(strip.min, vec2(strip.width(), size::SCRUBBER)));
        let row = Rect::from_min_size(strip.min + vec2(0.0, size::SCRUBBER), vec2(strip.width(), size::TRUST));
        let anchor = trust(cx, ui, &d, &marks, row);
        if cx.scene.ledger {
            crate::ledger::show(cx, ui, &d, pos2(anchor, row.bottom() + 4.0));
        }
        paint::hline(ui.painter(), all.left()..=all.right(), strip.bottom() - 1.0, t.hairline);

        let work = Rect::from_min_max(pos2(all.left(), strip.bottom()), all.max);
        // A run without layers gets the room for its panels.
        let docked = cx.scene.heatmap && (cx.scene.group.is_some() || !cx.session.hits_loaded());
        let split =
            if docked { work.bottom() - dock::height(ui, work.height() * DOCK, layers(cx, &d)) } else { work.bottom() };
        let grid = Rect::from_min_max(work.min, pos2(work.right(), split));
        let below = Rect::from_min_max(pos2(work.left(), split + 1.0), work.max);

        let panels = cx.session.panels();
        let cells: Vec<Rect> = (0..6).map(|i| cell(grid, i)).collect();
        // Before anything is drawn, so all plots show the same step in the same frame.
        let body = Rect::from_min_max(pos2(below.left(), below.top() + size::PLOT_HEADER + 1.0), below.max);
        let dock = dock::area(ui, body, layers(cx, &d));
        let areas = cells.iter().take(panels.len()).map(|c| plot::area(*c));
        let mut plots = areas.chain(docked.then_some(dock));
        let over = plots.find(|a| ui.rect_contains_pointer(*a)).zip(ui.input(|i| i.pointer.interact_pos()));
        let v = cx.scene.viewport(&d);
        cx.scene.point_at(over.map(|(rect, p)| plot::Axes { rect, v }.step(p.x)));

        let epochs = plot::epoch_marks(&cx.session.epochs());
        for (i, p) in panels.iter().enumerate() {
            let mut own: Vec<plot::Mark> = plot::marks(&d);
            if p.name.starts_with("moe/") {
                own.extend(epochs.iter().map(|m| plot::Mark { step: m.step, label: m.label.clone(), kind: m.kind }));
            }
            plot::panel(cx, ui, &d, p, cells[i], &own);
        }
        if panels.is_empty() {
            let note = Spans::new("no scalar metrics logged yet", font::small(), t.ink_muted);
            place(ui.painter(), grid, Align2::CENTER_CENTER, note);
        }
        for x in [cells[1].left(), cells[2].left()] {
            vline(ui.painter(), x - 1.0, grid.y_range().into(), t.hairline);
        }
        paint::hline(ui.painter(), grid.left()..=grid.right(), cells[3].top() - 1.0, t.hairline);
        if docked {
            paint::hline(ui.painter(), work.left()..=work.right(), split, t.hairline);
            dock::show(cx, ui, &d, below, &marks);
        }
    });
}

/// Rows of the heatmap, known before its data is here.
fn layers(cx: &Cx<'_>, d: &RunDetail) -> usize {
    let group = cx.scene.group.as_ref().and_then(|g| d.groups.iter().find(|x| x.key == *g));
    group.map_or(48, |g| g.metrics.len())
}

/// Six cells, three by two, on whole points, with one point between them for the hairline.
pub fn cell(grid: Rect, i: usize) -> Rect {
    let (column, row) = ((i % 3) as f32, (i / 3) as f32);
    let x = |c: f32| (grid.left() + grid.width() * c / 3.0).round();
    let y = |r: f32| (grid.top() + grid.height() * r / 2.0).round();
    let last = if i % 3 == 2 { 0.0 } else { 1.0 };
    Rect::from_min_max(
        pos2(x(column), y(row)),
        pos2(x(column + 1.0) - last, y(row + 1.0) - if row == 0.0 { 1.0 } else { 0.0 }),
    )
}

// ------------------------------------------------------------------------------------- trust strip

fn scrubber(cx: &mut Cx<'_>, ui: &mut Ui, d: &RunDetail, marks: &[plot::Mark], r: Rect) {
    let t = cx.t;
    let full = cx.scene.full(d);
    let v = cx.scene.viewport(d);
    let mut bar = Bar::new(ui, t, r);
    let mono = |s: String, c| Spans::new(s, font::tick(), c);
    if cx.scene.is_zoomed() {
        if bar.button(Side::Right, "reset zoom", mono("[0:Reset]".into(), t.ink_primary)).is_some_and(|r| r.clicked()) {
            cx.scene.reset_zoom();
        }
        let live = d.run.state == RunState::Running && cx.scene.snap.is_none() && v.end < full.end;
        if live && bar.button(Side::Right, "live", mono("[Live →]".into(), t.ink_primary)).is_some_and(|r| r.clicked())
        {
            let span = v.span();
            cx.scene.zoom_to(trk_viz_scene::Viewport::new(full.end - span, full.end), d);
        }
    }
    bar.text(Side::Right, mono("step".into(), t.ink_muted));
    if let Some(n) = cx.session.delta_bytes {
        bar.separator(Side::Right);
        bar.text(Side::Right, mono(format!("Δ {}", format::bytes(n)), t.ink_secondary));
    }
    bar.gap(Side::Right, 8.0);
    bar.text(Side::Right, mono(format::steps(full.end as i64 - 1), t.ink_muted));
    bar.gap(Side::Right, 6.0);
    // As wide as the longest step, so the track holds still.
    let digits = format::steps(full.end as i64).len() as f32 * 6.3;
    let window = format!("{} .. {}", format::steps(v.start.round() as i64), format::steps(v.end.round() as i64));
    if cx.scene.is_zoomed() {
        bar.fixed(Side::Left, digits * 2.0 + 26.0, Align2::LEFT_CENTER, mono(window, t.ink_primary));
    } else {
        bar.fixed(
            Side::Left,
            size::GUTTER_LEFT - size::PAD - 5.0,
            Align2::RIGHT_CENTER,
            mono(format::steps(full.start as i64), t.ink_muted),
        );
        bar.gap(Side::Left, 5.0);
    }
    let room = bar.room();
    let Some(track) = bar.take(Side::Left, room) else { return };
    let track = Rect::from_min_max(pos2(track.left(), r.top() + 6.0), pos2(track.right(), r.bottom() - 6.0));
    ui.painter().rect_filled(track, 0.0, t.bg_input);
    ui.painter().rect_stroke(track, 0.0, (1.0, t.hairline), eframe::egui::StrokeKind::Outside);
    let hits = cx.session.hits();
    for h in hits.iter().filter(|h| !h.is_nan) {
        brush::event(ui, track, full, h.step, t.spike_amber);
    }
    let mut last = f32::NEG_INFINITY;
    for h in hits.iter().filter(|h| h.is_nan) {
        let x = full.fraction(h.step as f64) as f32 * track.width();
        if (x - last).abs() >= 1.0 {
            brush::event(ui, track, full, h.step, t.nan_vermilion);
            last = x;
        }
    }
    for m in marks {
        brush::event(ui, track, full, m.step, t.annotation_cyan);
    }
    let logged = logged(d);
    for l in &logged {
        brush::event(ui, track, full, l.step, t.annotation_cyan);
    }
    let id = ui.scope_id().with("scrubber");
    let (moved, reset) = brush::show(ui, t, id, track, full, [v.start, v.end]);
    // On top of the brush, which still gets every drag.
    for (i, l) in logged.iter().enumerate() {
        let x = track.left() + full.fraction(l.step as f64) as f32 * track.width();
        let near = Rect::from_center_size(pos2(x, track.center().y), vec2(9.0, track.height() + 6.0));
        let hit = ui.interact(near.intersect(track.expand(6.0)), id.with(i), Sense::click());
        if hit.on_hover_cursor(CursorIcon::PointingHand).on_hover_text(l.tip.as_str()).clicked() {
            l.open(cx);
        }
    }
    if let Some([a, b]) = moved.filter(|_| cx.scene.sweep_progress().is_none()) {
        cx.scene.zoom_to(trk_viz_scene::Viewport::new(a, b), d);
    }
    if reset {
        cx.scene.reset_zoom();
    }
}

/// A step with a profile or with episodes: a way from the curves to what is behind them.
struct Logged {
    step: i64,
    rollouts: bool,
    label: String,
    /// Something stands out there.
    odd: bool,
    tip: String,
}

impl Logged {
    fn open(&self, cx: &mut Cx<'_>) {
        if self.rollouts {
            // Where something failed, that is what one comes to see.
            cx.scene.open_rollouts(self.step, self.odd.then_some(Status::Fail));
        } else {
            cx.scene.open_trace(self.step);
        }
    }
}

fn logged(d: &RunDetail) -> Vec<Logged> {
    let traces = d.traces.iter().map(|i| {
        let odd = traces::outlier(i.max_ms, i.p50_ms) != traces::Outlier::No;
        let (step, rank) = (format::steps(i.step), gpu(i.straggler_rank));
        Logged {
            step: i.step,
            rollouts: false,
            label: format!("trace@{step}"),
            odd,
            tip: format!("profile of step {step}: {rank} {:+.1}% against the median · open (5)", traces::spread(i)),
        }
    });
    let share = |n: usize, all: usize| 100.0 * n as f64 / all.max(1) as f64;
    let best = d.rollouts.iter().map(|r| share(r.counts.pass, r.counts.all)).fold(0.0, f64::max);
    let rollouts = d.rollouts.iter().map(|r| {
        let c = r.counts;
        let pass = share(c.pass, c.all);
        let step = format::steps(r.step);
        Logged {
            step: r.step,
            rollouts: true,
            label: format!("rollouts@{step}"),
            odd: pass < 0.8 * best,
            tip: format!("{} episodes at step {step}: {pass:.1}% pass, {} truncated · open (6)", c.all, c.trunc),
        }
    });
    traces.chain(rollouts).collect()
}

/// Returns where its own ledger hangs from: the left edge of `git:`.
fn trust(cx: &mut Cx<'_>, ui: &mut Ui, d: &RunDetail, marks: &[plot::Mark], r: Rect) -> f32 {
    let t = cx.t;
    let mono = |s: &str, c| Spans::new(s, font::mono(), c);
    let mut bar = Bar::new(ui, t, r);

    // The right side first: the toggles must stay reachable when space runs out.
    let h = if cx.scene.heatmap && cx.scene.group.is_some() { t.ink_primary } else { t.ink_muted };
    let label = mono("[h] ", t.ink_muted).then("Heatmap", font::ui(), h);
    if bar.button(Side::Right, "toggle heatmap", label).is_some_and(|r| r.clicked()) {
        cx.scene.heatmap = !cx.scene.heatmap;
    }
    bar.separator(Side::Right);
    let ranks = cx.scene.band == BandMode::Ranks;
    let ink = |on: bool| if on { t.ink_primary } else { t.ink_muted };
    let label = mono("[b] ", t.ink_muted)
        .then("Bands", font::ui(), ink(!ranks))
        .then(" / ", font::ui(), t.ink_muted)
        .then("Top-5 Ranks", font::ui(), ink(ranks));
    if bar.button(Side::Right, "toggle ranks", label).is_some_and(|r| r.clicked()) {
        cx.scene.toggle_band();
    }

    let mut first = true;
    for m in marks {
        if !std::mem::take(&mut first) {
            bar.separator(Side::Left);
        }
        let Some(r) = bar.button(
            Side::Left,
            ("mark", m.step),
            mono("┆ ", t.annotation_cyan).then(&m.label, font::mono(), t.annotation_cyan),
        ) else {
            continue;
        };
        match m.kind {
            MarkKind::Fork => {
                // `ProvenancePopover`: a link or test can hold it open.
                if r.hovered() || cx.local.provenance {
                    provenance(cx, bar.ui, d, r.rect.left_bottom() + vec2(0.0, 2.0));
                }
                if r.clicked() {
                    cx.scene.zoom_to(trk_viz_scene::Viewport::around(m.step, 200), d);
                }
            }
            _ => {
                if r.on_hover_text("show the abandoned attempt around this rewind").clicked() {
                    cx.scene.open_rewind(m.step, d);
                }
            }
        }
    }
    // Of each kind the newest, and before it the newest that stands out.
    let logged = logged(d);
    for rollouts in [false, true] {
        let mut of = logged.iter().filter(|l| l.rollouts == rollouts).rev();
        let newest = of.next();
        let odd = of.find(|l| l.odd).filter(|_| newest.is_some_and(|l| !l.odd));
        for l in [odd, newest].into_iter().flatten() {
            if !std::mem::take(&mut first) {
                bar.separator(Side::Left);
            }
            let mut label = mono("┆ ", t.annotation_cyan).then(&l.label, font::mono(), t.annotation_cyan);
            if l.odd {
                label = label.then(" ▲", font::mono(), t.spike_amber);
            }
            let button = bar.button(Side::Left, ("logged", rollouts, l.step), label);
            if button.is_some_and(|r| r.on_hover_text(l.tip.as_str()).clicked()) {
                l.open(cx);
            }
        }
    }
    let (_, spikes, nans) = anomaly::counts(cx.session.hits());
    let limit = spikes + nans >= anomaly::LIMIT;
    for (glyph, n, unit, kinds, color) in
        [("▲", spikes, "spike", Kinds::Spikes, t.spike_amber), ("⚠", nans, "NaN", Kinds::Nans, t.nan_vermilion)]
    {
        if !std::mem::take(&mut first) {
            bar.separator(Side::Left);
        }
        let plural = if n == 1 { "" } else { "s" };
        let more = if limit { "+" } else { "" };
        let text = if cx.session.hits_loaded() {
            format!("{glyph} {}{more} {unit}{plural}", format::steps(n as i64))
        } else {
            format!("{glyph} …")
        };
        let label = mono(&text, if n > 0 { color } else { t.ink_muted });
        if bar.button(Side::Left, unit, label).is_some_and(|r| r.on_hover_text("open the anomaly table").clicked()) {
            cx.scene.kinds = kinds;
            cx.scene.anomaly_filter.clear();
            cx.scene.go(Screen::Routing);
        }
    }
    let mut anchor = r.left() + size::PAD;
    let mut ledger = false;
    const OPEN: &str = "click for the integrity ledger (i)";
    if let Some(sha) = &d.run.git_sha {
        bar.separator(Side::Left);
        let short: String = sha.chars().take(7).collect();
        let mut label = mono("git:", t.ink_muted).then(short, font::mono(), t.ink_secondary);
        if d.run.git_dirty {
            label = label.then("*", font::mono(), t.spike_amber);
        }
        let state = if d.run.git_dirty { "uncommitted changes at launch" } else { "clean tree" };
        if let Some(r) = bar.button(Side::Left, "git", label) {
            anchor = r.rect.left();
            ledger |= r.on_hover_text(format!("{sha}\n{state}\n{OPEN}")).clicked();
        }
    }
    bar.separator(Side::Left);
    let text = mono("writers:", t.ink_muted);
    let (text, tip) = match ledger::alive(d, cx.now_ms) {
        (Some(live), all) => {
            let color = if live == all { t.healthy_green } else { t.spike_amber };
            let seconds = ledger::SILENT_AFTER_MS / 1000;
            let tip = format!("{live} of {all} ranks sent a heartbeat in the last {seconds} s\n{OPEN}");
            (text.then(format!("{live}/{all}"), font::mono(), color), tip)
        }
        // A client may log without ever sending heartbeats. That says nothing about its ranks.
        (None, all) => (text.then(all.to_string(), font::mono(), t.ink_secondary), OPEN.to_owned()),
    };
    if let Some(r) = bar.button(Side::Left, "writers", text) {
        ledger |= r.on_hover_text(tip).clicked();
    }
    if ledger {
        cx.scene.ledger = !cx.scene.ledger;
    }
    anchor
}

/// Where the weights came from: parent run, fork point, and every blended checkpoint.
fn provenance(cx: &Cx<'_>, ui: &Ui, d: &RunDetail, at: eframe::egui::Pos2) {
    let t = cx.t;
    let Some(p) = &d.parent else { return };
    let inputs = &d.run.checkpoint_inputs;
    let role = |r: CheckpointRole| match r {
        CheckpointRole::Weights => "weights",
        CheckpointRole::Optimizer => "optimizer",
        CheckpointRole::Dataloader => "dataloader",
        CheckpointRole::EnvState => "env state",
    };
    const ROW: f32 = 15.0;
    let height = 12.0 + ROW * (5 + inputs.len().max(1)) as f32 + 6.0;
    paint::popover(ui, t, ui.scope_id().with("provenance"), at, vec2(340.0, height), |ui, r| {
        let painter = ui.painter();
        let mut y = r.top();
        let mut line = |cells: &[(f32, Align2, Spans)]| {
            for (x, anchor, s) in cells {
                let from = if *anchor == Align2::RIGHT_CENTER { pos2(r.left(), y) } else { pos2(r.left() + x, y) };
                let to = if *anchor == Align2::RIGHT_CENTER { r.left() + x } else { r.right() };
                place(painter, Rect::from_min_max(from, pos2(to, y + ROW)), *anchor, s.clone());
            }
            y += ROW;
        };
        let mono = |s: &str| Spans::new(s, font::mono(), t.ink_primary);
        let label = |s: &str| Spans::new(s, font::small(), t.ink_secondary);
        let optimizer = inputs.iter().find(|c| c.role == CheckpointRole::Optimizer);
        let mut title = if p.weights_averaged > 1 {
            format!("{} averaged weights", p.weights_averaged)
        } else {
            "checkpoint".into()
        };
        if let Some(o) = optimizer {
            title += &o.source_step.map_or(" + optimizer".into(), |s| format!(" + optimizer@{}", format::steps(s)));
        }
        line(&[(0.0, Align2::LEFT_CENTER, mono(&title))]);
        line(&[(0.0, Align2::LEFT_CENTER, label("parent_run_id")), (110.0, Align2::LEFT_CENTER, mono(&p.name))]);
        line(&[
            (0.0, Align2::LEFT_CENTER, label("fork_step")),
            (110.0, Align2::LEFT_CENTER, mono(&format::steps(p.link.fork_step))),
        ]);
        line(&[
            (0.0, Align2::LEFT_CENTER, label("pinned_snapshot")),
            (110.0, Align2::LEFT_CENTER, mono(&p.link.pinned_snapshot.to_string())),
        ]);
        let head = |s| Spans::new(s, font::small(), t.ink_muted);
        line(&[
            (0.0, Align2::LEFT_CENTER, head("role")),
            (98.0, Align2::RIGHT_CENTER, head("weight")),
            (172.0, Align2::RIGHT_CENTER, head("source_step")),
            (184.0, Align2::LEFT_CENTER, head("uri")),
        ]);
        paint::hline(painter, r.left()..=r.right(), r.top() + 5.0 * ROW, t.hairline);
        if inputs.is_empty() {
            line(&[(0.0, Align2::LEFT_CENTER, label("none recorded"))]);
        }
        for c in inputs {
            let tick = |s: String| Spans::new(s, font::tick(), t.ink_primary);
            line(&[
                (0.0, Align2::LEFT_CENTER, tick(role(c.role).into())),
                (98.0, Align2::RIGHT_CENTER, tick(c.weight.map_or("—".into(), |w| format!("{w:.4}")))),
                (172.0, Align2::RIGHT_CENTER, tick(c.source_step.map_or("—".into(), format::steps))),
                (184.0, Align2::LEFT_CENTER, Spans::new(tree::tail(&c.uri, 22), font::tick(), t.ink_secondary)),
            ]);
        }
    });
}

// ------------------------------------------------------------------------------------- metric tree

fn metric_tree(cx: &mut Cx<'_>, ui: &mut Ui, d: &RunDetail, r: Rect) {
    let t = cx.t;
    let mut head = Bar::new(ui, t, Rect::from_min_size(r.min, vec2(r.width(), 24.0)));
    let counts = format!("({} → {} grp)", format::steps(d.metrics.len() as i64), d.groups.len());
    head.text(
        Side::Left,
        Spans::new("METRICS ", font::small(), t.ink_secondary).then(counts, font::tick(), t.ink_muted),
    );
    if head
        .button(Side::Right, "collapse", Spans::new("[", font::mono(), t.ink_muted))
        .is_some_and(|r| r.on_hover_text("hide the tree").clicked())
    {
        cx.scene.tree = false;
    }
    let field = Rect::from_min_size(r.min + vec2(size::PAD, 24.0), vec2(r.width() - 2.0 * size::PAD, 22.0));
    let focus = std::mem::take(&mut cx.local.focus_filter);
    let id = ui.scope_id().with("tree filter");
    let search =
        paint::input(ui, t, field.shrink2(vec2(0.0, 1.0)), id, &mut cx.scene.tree_search, "/ filter metrics…", focus);
    if search.changed() {
        cx.local.tree_row = None;
    }

    let open = cx.scene.sections.clone();
    let rows = tree::rows(d, &cx.session.panels(), cx.session.hits(), &cx.scene.tree_search, |s| open.contains(&s));
    let list = Rect::from_min_max(pos2(r.left(), field.bottom() + 4.0), r.max);
    paint::hline(ui.painter(), r.left()..=r.right(), list.top() - 1.0, t.hairline);

    // Highlight with j and k, open with Enter.
    let step = |by: isize| {
        let at = cx.local.tree_row.map_or(if by > 0 { 0 } else { rows.len() as isize - 1 }, |i| i as isize + by);
        Some(at.clamp(0, rows.len().max(1) as isize - 1) as usize)
    };
    let moved = match (cx.keys.down, cx.keys.up) {
        (true, _) => step(1),
        (_, true) => step(-1),
        _ => None,
    };
    if moved.is_some() {
        cx.local.tree_row = moved;
    }
    let mut chosen = cx.keys.enter.then_some(cx.local.tree_row).flatten();

    let mut inner = ui.new_child(eframe::egui::UiBuilder::new().max_rect(list));
    let mut area = ScrollArea::vertical().auto_shrink(false);
    if let Some(i) = moved {
        let (top, shown) = (i as f32 * size::TREE_ROW, list.height());
        let offset = cx.local.tree_offset;
        area = area.vertical_scroll_offset(offset.min(top).max(top + size::TREE_ROW - shown));
    }
    let out = area.show_rows(&mut inner, size::TREE_ROW, rows.len(), |ui, range| {
        for i in range {
            let (rect, response) = ui.allocate_exact_size(vec2(ui.available_width(), size::TREE_ROW), Sense::click());
            let response = response.on_hover_cursor(CursorIcon::PointingHand);
            let active = matches!(&rows[i], Row::Group { key, .. } if cx.scene.group.as_ref() == Some(key));
            let fill = if active {
                Some(t.bg_selected)
            } else if response.hovered() || cx.local.tree_row == Some(i) {
                Some(t.bg_hover)
            } else {
                None
            };
            if let Some(c) = fill {
                ui.painter().rect_filled(rect, 0.0, c);
            }
            if active {
                let edge = Rect::from_min_size(rect.min, vec2(2.0, rect.height()));
                ui.painter().rect_filled(edge, CornerRadius::ZERO, t.accent_active);
            }
            tree_row(cx, ui, rect, &rows[i]);
            if response.clicked() {
                chosen = Some(i);
            }
        }
    });
    cx.local.tree_offset = out.state.clamped_offset().y;
    if let Some(row) = chosen.and_then(|i| rows.get(i)) {
        cx.local.tree_row = chosen;
        match row {
            Row::Section { section, open, .. } => {
                if *open {
                    cx.scene.sections.retain(|s| s != section);
                } else {
                    cx.scene.sections.push(*section);
                }
            }
            Row::Group { key, layers: true, .. } => {
                cx.scene.group = Some(key.clone());
                cx.scene.heatmap = true;
            }
            Row::Group { key, .. } => {
                let first = d.groups.iter().find(|g| g.key == *key).and_then(|g| g.metrics.first());
                cx.scene.pinned_metric = first.map(|m| m.0);
            }
            Row::Metric { metric, color: None, .. } => {
                cx.scene.pinned_metric = if cx.scene.pinned_metric == Some(*metric) { None } else { Some(*metric) };
            }
            // An overview panel is on screen already; a pinned one goes back.
            Row::Metric { metric, .. } => {
                if cx.scene.pinned_metric == Some(*metric) {
                    cx.scene.pinned_metric = None;
                }
            }
        }
    }
    if ui.input(|i| i.key_pressed(Key::Escape)) && search.has_focus() {
        cx.scene.tree_search.clear();
    }
}

fn tree_row(cx: &Cx<'_>, ui: &Ui, rect: Rect, row: &Row) {
    let t = cx.t;
    let painter = ui.painter();
    let inner = Rect::from_min_max(rect.min + vec2(size::PAD, 0.0), rect.max - vec2(size::PAD + 4.0, 0.0));
    let flags = |f: &Flags| -> f32 {
        let mut x = inner.right();
        for (glyph, n, color) in [("⚠", f.nans, t.nan_vermilion), ("▲", f.spikes, t.spike_amber)] {
            if n > 0 {
                let r = Rect::from_min_max(pos2(x - 12.0, inner.top()), pos2(x, inner.bottom()));
                place(painter, r, Align2::CENTER_CENTER, Spans::new(glyph, font::tick(), color));
                x -= 13.0;
            }
        }
        x
    };
    let text = |left: f32, right: f32, s: Spans| {
        place(
            painter,
            Rect::from_min_max(pos2(left, inner.top()), pos2(right, inner.bottom())),
            Align2::LEFT_CENTER,
            s,
        );
    };
    match row {
        Row::Section { section, count, open } => {
            let arrow = if *open { "▾ " } else { "▸ " };
            let s = Spans::new(arrow, font::mono(), t.ink_muted).then(section.name(), font::ui(), t.ink_primary).then(
                format!(" ({count})"),
                font::tick(),
                t.ink_muted,
            );
            text(inner.left(), inner.right(), s);
        }
        Row::Metric { name, color, flags: f, .. } => {
            if let Some(c) = color {
                let dot = Rect::from_center_size(pos2(inner.left() + 14.0, inner.center().y), vec2(6.0, 6.0));
                painter.rect_filled(dot, 0.0, t.series[c % 8]);
            }
            let ink = if color.is_some() { t.ink_primary } else { t.ink_secondary };
            text(
                inner.left() + if color.is_some() { 22.0 } else { 12.0 },
                flags(f) - 4.0,
                Spans::new(name, font::mono(), ink),
            );
        }
        Row::Group { label, members, layers, flags: f, .. } => {
            // The end of a name tells groups apart, so the count and it stay and the start gives way.
            let right = flags(f) - 4.0;
            let count = format!(" [{members}]");
            let digit = 6.9;
            let room = ((right - inner.left() - 12.0 - count.len() as f32 * 6.3) / digit) as usize;
            let ink: Color32 = if *layers { t.ink_secondary } else { t.ink_muted };
            let s = Spans::new(tree::tail(label, room), font::mono(), ink).then(count, font::tick(), t.ink_muted);
            text(inner.left() + 12.0, right, s);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn six_cells_tile_the_grid() {
        let grid = Rect::from_min_size(pos2(240.0, 70.0), vec2(1200.0, 533.0));
        for i in 0..6 {
            let c = cell(grid, i);
            assert!(grid.contains_rect(c) && c.width() >= 398.0 && c.height() >= 265.0, "{c:?}");
            assert!((0..i).all(|j| !cell(grid, j).shrink(0.1).intersects(c)));
            assert_eq!((c.min.x.fract(), c.max.y.fract()), (0.0, 0.0));
        }
    }
}
