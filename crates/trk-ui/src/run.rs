//! Screen 2: metric tree, run context bar, six overview panels and the docked layer heatmap.

use crate::{
    app::{Cx, Menu},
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
    anomaly, format,
    ledger::{self, Tone},
    link::{Kinds, Screen},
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
        let default_w = (cx.m.rem * 20.0).round();
        let min_w = (cx.m.rem * 15.5).round();
        let max_w = (cx.m.rem * 28.0).round();
        let panel = Panel::left("trk_metrics").resizable(true).default_size(default_w).size_range(min_w..=max_w);
        panel.frame(Frame::new().fill(t.bg_panel)).show_separator_line(false).show(ui, |ui| {
            let r = ui.max_rect();
            vline(ui.painter(), r.right() - 1.0, r.y_range().into(), t.hairline);
            metric_tree(cx, ui, &d, Rect::from_min_max(r.min, r.max - vec2(1.0, 0.0)));
            ui.allocate_rect(r, Sense::hover());
        });
    }
    eframe::egui::CentralPanel::default().frame(Frame::new().fill(t.bg_canvas)).show(ui, |ui| {
        let all = ui.max_rect();
        // Unified `28 px` context bar (replaces stacked Scrubber + Trust strips; Bands/Heatmap live in Display ▾).
        let strip = Rect::from_min_size(all.min, vec2(all.width(), size::SCRUBBER));
        ui.painter().rect_filled(strip, 0.0, t.bg_panel);
        let marks = plot::marks(&d);
        let (anchor, _) = scrubber(cx, ui, &d, &marks, strip);
        if cx.scene.ledger {
            crate::ledger::show(cx, ui, &d, pos2(anchor, strip.bottom() + 4.0));
        }
        if cx.scene.logs {
            crate::logs::show(cx, ui, pos2(anchor, strip.bottom() + 4.0));
        }
        if cx.scene.artifacts {
            crate::artifacts::show(cx, ui, pos2(anchor, strip.bottom() + 4.0));
        }
        if cx.scene.tables {
            crate::tables::show(cx, ui, pos2(anchor, strip.bottom() + 4.0));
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

/// Minimum width reserved for the interactive scrubber track before optional chips are placed.
const MIN_TRACK: f32 = 110.0;

/// Unified `28 px` run context bar: sidebar toggle, interactive scrubber, and clickable trust/ledger pill.
/// Returns the x-anchor for the integrity ledger drawer and the laid-out scrubber track rect (if any).
fn scrubber(cx: &mut Cx<'_>, ui: &mut Ui, d: &RunDetail, marks: &[plot::Mark], r: Rect) -> (f32, Option<Rect>) {
    let t = cx.t;
    let full = cx.scene.full(d);
    let v = cx.scene.viewport(d);
    let mut bar = Bar::new(ui, t, r);
    let mono = |s: String, c| Spans::new(s, font::tick(), c);

    // Priority 1 (Left): Tree toggle + step start / active zoom window.
    let tree_lbl = if cx.scene.tree { "◧ Tree" } else { "▢ Tree" };
    if bar
        .button(Side::Left, "toggle_tree", Spans::new(tree_lbl, font::tick(), t.ink_secondary))
        .is_some_and(|b| b.on_hover_text("Toggle metric tree sidebar ([)").clicked())
    {
        cx.scene.tree = !cx.scene.tree;
    }
    bar.separator(Side::Left);
    // As wide as the longest step, so the track holds still.
    let digits = format::steps(full.end as i64).len() as f32 * 6.3;
    let window = format!("{} .. {}", format::steps(v.start.round() as i64), format::steps(v.end.round() as i64));
    if cx.scene.is_zoomed() {
        bar.fixed(Side::Left, digits * 2.0 + 26.0, Align2::LEFT_CENTER, mono(window, t.ink_primary));
    } else {
        bar.text(Side::Left, mono(format::steps(full.start as i64), t.ink_muted));
        bar.gap(Side::Left, 6.0);
    }

    // Priority 1 (Right): clickable Trust / Ledger pill (derived strictly from `Health::verdict` + loaded hits),
    // plus `Reset` / `Live →` when zoomed.
    let (_, spikes, nans) = anomaly::counts(cx.session.hits());
    let hits_loaded = cx.session.hits_loaded();
    let health_arg = match cx.session.health() {
        Ok(h) => Ok(h.map(std::sync::Arc::as_ref)),
        Err(_) => Err(()),
    };
    let pill = ledger::trust_pill(d, health_arg, hits_loaded, spikes, nans, cx.now_ms);
    let pill_ink = match pill.tone {
        Tone::Good => t.healthy_green,
        Tone::Warn => t.spike_amber,
        Tone::Bad => t.nan_vermilion,
        Tone::Plain => t.ink_secondary,
        Tone::Quiet => t.ink_muted,
    };
    let mut tip = String::from("Click for Integrity Ledger (i)");
    if let Some(sha) = &d.run.git_sha {
        let short: String = sha.chars().take(7).collect();
        let dirty = if d.run.git_dirty { "*" } else { "" };
        tip.push_str(&format!("\ngit: {short}{dirty}"));
    }
    if let (Some(live), all) = ledger::alive(d, cx.now_ms) {
        tip.push_str(&format!(" · writers: {live}/{all} alive"));
    }
    let mut anchor = (r.right() - 360.0).max(r.left() + size::PAD);
    if let Some(btn) = bar.button(Side::Right, "trust_ledger", Spans::new(&pill.label, font::mono(), pill_ink)) {
        anchor = (btn.rect.right() - 360.0).max(r.left() + size::PAD);
        if btn.on_hover_text(tip).clicked() {
            cx.scene.ledger = !cx.scene.ledger;
            if cx.scene.ledger {
                cx.scene.logs = false;
                cx.scene.artifacts = false;
                cx.scene.tables = false;
            }
        }
    }
    bar.separator(Side::Right);
    let logs_ink = if cx.scene.logs { t.accent_active } else { t.ink_secondary };
    if let Some(btn) = bar.button(Side::Right, "toggle_logs", Spans::new("Logs", font::tick(), logs_ink))
        && btn.on_hover_text("Toggle console log tail drawer").clicked()
    {
        cx.scene.logs = !cx.scene.logs;
        if cx.scene.logs {
            cx.scene.ledger = false;
            cx.scene.artifacts = false;
            cx.scene.tables = false;
        }
    }
    if cx.scene.is_zoomed() {
        bar.separator(Side::Right);
        if bar.button(Side::Right, "reset zoom", mono("Reset".into(), t.ink_primary)).is_some_and(|r| r.clicked()) {
            cx.scene.reset_zoom();
        }
        let live = d.run.state == RunState::Running && cx.scene.snap.is_none() && v.end < full.end;
        if live && bar.button(Side::Right, "live", mono("Live →".into(), t.ink_primary)).is_some_and(|r| r.clicked())
        {
            let span = v.span();
            cx.scene.zoom_to(trk_viz_scene::Viewport::new(full.end - span, full.end), d);
        }
    }

    // Reserve guaranteed room for `end_lbl` + at least `MIN_TRACK` pixels before placing optional chips.
    let end_lbl = mono(format::steps(full.end as i64 - 1), t.ink_muted);
    let end_w = end_lbl.clone().galley(bar.ui.painter()).size().x.ceil() + 14.0;
    let min_keep = MIN_TRACK + end_w;
    let fits = |bar: &Bar<'_>, label: &Spans| {
        let w = label.clone().galley(bar.ui.painter()).size().x.ceil() + 20.0;
        bar.room() >= w + min_keep
    };

    // Priority 1.5 (Right, optional when narrow): Table Inspector and Artifacts & Media drawers.
    let tables_ink = if cx.scene.tables { t.accent_active } else { t.ink_secondary };
    let tables_spans = Spans::new("Tables", font::tick(), tables_ink);
    if fits(&bar, &tables_spans) {
        bar.separator(Side::Right);
        if let Some(btn) = bar.button(Side::Right, "toggle_tables", tables_spans)
            && btn.on_hover_text("Toggle paginated Table Inspector drawer (with 1-click SQL handoff)").clicked()
        {
            cx.scene.tables = !cx.scene.tables;
            if cx.scene.tables {
                cx.scene.ledger = false;
                cx.scene.logs = false;
                cx.scene.artifacts = false;
            }
        }
    }
    let art_ink = if cx.scene.artifacts { t.accent_active } else { t.ink_secondary };
    let art_spans = Spans::new("Artifacts", font::tick(), art_ink);
    if fits(&bar, &art_spans) {
        bar.separator(Side::Right);
        if let Some(btn) = bar.button(Side::Right, "toggle_artifacts", art_spans)
            && btn.on_hover_text("Toggle Artifacts & Media drawer").clicked()
        {
            cx.scene.artifacts = !cx.scene.artifacts;
            if cx.scene.artifacts {
                cx.scene.ledger = false;
                cx.scene.logs = false;
                cx.scene.tables = false;
            }
        }
    }

    // Priority 2 (Right, optional): clickable anomaly counts jumping straight to filtered Screen 3.
    if hits_loaded && (spikes > 0 || nans > 0) {
        let more = if spikes + nans >= anomaly::LIMIT { "+" } else { "" };
        for (glyph, n, unit, kinds, color) in
            [("⚠", nans, "NaN", Kinds::Nans, t.nan_vermilion), ("▲", spikes, "spike", Kinds::Spikes, t.spike_amber)]
        {
            if n == 0 {
                continue;
            }
            let plural = if n == 1 { "" } else { "s" };
            let spans =
                Spans::new(format!("{glyph} {}{more} {unit}{plural}", format::steps(n as i64)), font::mono(), color);
            if !fits(&bar, &spans) {
                continue;
            }
            bar.separator(Side::Right);
            if bar
                .button(Side::Right, ("anom_jump", unit), spans)
                .is_some_and(|b| b.on_hover_text("Open filtered anomaly table (3)").clicked())
            {
                cx.scene.kinds = kinds;
                cx.scene.anomaly_filter.clear();
                cx.scene.go(Screen::Routing);
            }
        }
    }

    // Priority 3 (Right, optional): collapsed rewind control + fork chip (never pushes scrubber off-bar).
    let rewinds: Vec<&plot::Mark> = marks.iter().filter(|m| !matches!(m.kind, MarkKind::Fork)).collect();
    let mut open_rewinds = None;
    if rewinds.len() == 1 {
        let m = rewinds[0];
        let spans = Spans::new(&m.label, font::mono(), t.spike_amber);
        if fits(&bar, &spans) {
            bar.separator(Side::Right);
            if bar
                .button(Side::Right, ("mark", m.step), spans)
                .is_some_and(|b| b.on_hover_text("Show the abandoned attempt around this rewind").clicked())
            {
                cx.scene.open_rewind(m.step, d);
            }
        }
    } else if rewinds.len() > 1 {
        let spans = Spans::new(format!("{} rewinds ▾", rewinds.len()), font::mono(), t.spike_amber);
        if fits(&bar, &spans) {
            bar.separator(Side::Right);
            if let Some(btn) = bar.button(Side::Right, "rewinds_menu", spans) {
                let at = btn.rect.left_bottom();
                if btn.on_hover_text("Choose a rewind step to inspect its abandoned attempt").clicked() {
                    open_rewinds = Some(at);
                }
            }
        }
    }
    if let Some(fork) = marks.iter().find(|m| matches!(m.kind, MarkKind::Fork)) {
        let spans = Spans::new(&fork.label, font::mono(), t.annotation_cyan);
        if fits(&bar, &spans) {
            bar.separator(Side::Right);
            if let Some(btn) = bar.button(Side::Right, ("mark", fork.step), spans) {
                if btn.hovered() || cx.local.provenance {
                    provenance(cx, bar.ui, d, btn.rect.left_bottom() + vec2(0.0, 2.0));
                }
                if btn.clicked() {
                    cx.scene.zoom_to(trk_viz_scene::Viewport::around(fork.step, 200), d);
                }
            }
        }
    }

    bar.gap(Side::Right, 8.0);
    bar.text(Side::Right, end_lbl);
    bar.gap(Side::Right, 6.0);

    let room = bar.room();
    let Some(track) = bar.take(Side::Left, room) else { return (anchor, None) };
    let track = Rect::from_min_max(pos2(track.left(), r.top() + 8.0), pos2(track.right(), r.bottom() - 8.0));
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
        let col = match m.kind {
            MarkKind::Fork => t.annotation_cyan,
            _ => t.ghost_attempt,
        };
        brush::event(ui, track, full, m.step, col);
    }
    let logged = logged(d);
    for l in &logged {
        let col = if l.odd { t.spike_amber } else { t.accent_active };
        brush::event(ui, track, full, l.step, col);
    }
    let id = ui.scope_id().with("scrubber");
    let (moved, reset) = brush::show(ui, t, id, track, full, [v.start, v.end]);
    // On top of the brush, which still gets every drag.
    let logged_xs: Vec<f32> =
        logged.iter().map(|l| track.left() + full.fraction(l.step as f64) as f32 * track.width()).collect();
    for (i, l) in logged.iter().enumerate() {
        let x = logged_xs[i];
        let near = Rect::from_center_size(pos2(x, track.center().y), vec2(9.0, track.height() + 6.0));
        let hit = ui.interact(near.intersect(track.expand(6.0)), id.with(i), Sense::click());
        if hit.on_hover_cursor(CursorIcon::PointingHand).on_hover_text(l.tip.as_str()).clicked() {
            l.open(cx);
        }
    }
    for (i, m) in rewinds.iter().enumerate() {
        let x = track.left() + full.fraction(m.step as f64) as f32 * track.width();
        if logged_xs.iter().any(|lx| (lx - x).abs() < 5.0) {
            continue;
        }
        let near = Rect::from_center_size(pos2(x, track.center().y), vec2(9.0, track.height() + 6.0));
        let hit = ui.interact(near.intersect(track.expand(6.0)), id.with(("rew", i)), Sense::click());
        if hit
            .on_hover_cursor(CursorIcon::PointingHand)
            .on_hover_text(format!("{} · show abandoned attempt", m.label))
            .clicked()
        {
            cx.scene.open_rewind(m.step, d);
        }
    }
    if let Some([a, b]) = moved.filter(|_| cx.scene.sweep_progress().is_none()) {
        cx.scene.zoom_to(trk_viz_scene::Viewport::new(a, b), d);
    }
    if reset {
        cx.scene.reset_zoom();
    }
    if let Some(at) = open_rewinds {
        cx.local.open_menu(Menu::Rewinds, at);
    }
    if let Some((Menu::Rewinds, at)) = cx.local.menu
        && !rewinds.is_empty()
    {
        let items: Vec<(String, String)> =
            rewinds.iter().map(|m| (m.label.clone(), "abandoned attempt".to_owned())).collect();
        if let Some(idx) = cx.menu(ui, at, 190.0, &items) {
            cx.scene.open_rewind(rewinds[idx].step, d);
        }
    }
    (anchor, Some(track))
}

/// A step with a profile or with episodes: a way from the curves to what is behind them.
struct Logged {
    step: i64,
    rollouts: bool,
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
            odd: pass < 0.8 * best,
            tip: format!("{} episodes at step {step}: {pass:.1}% pass, {} truncated · open (6)", c.all, c.trunc),
        }
    });
    traces.chain(rollouts).collect()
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
    let m = cx.m;
    let head_h = (m.rem * 2.1).round();
    let field_h = (m.rem * 2.0).round();
    let mut head = Bar::new(ui, t, Rect::from_min_size(r.min, vec2(r.width(), head_h)));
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
    let field = Rect::from_min_size(r.min + vec2(size::PAD, head_h), vec2(r.width() - 2.0 * size::PAD, field_h));
    let focus = std::mem::take(&mut cx.local.focus_filter);
    let id = ui.scope_id().with("tree filter");
    let search =
        paint::input(ui, t, field.shrink2(vec2(0.0, 1.0)), id, &mut cx.scene.tree_search, "/ filter metrics…", focus);
    if search.changed() {
        cx.local.tree_row = None;
    }

    let open = cx.scene.sections.clone();
    let rows = tree::rows(d, &cx.session.panels(), cx.session.hits(), &cx.scene.tree_search, |s| open.contains(&s));
    let list = Rect::from_min_max(pos2(r.left(), field.bottom() + m.pad_xs), r.max);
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
            Row::Group { key, layers: true, .. } => cx.open_group(d, key),
            Row::Group { key, .. } => {
                if let Some(m) = d.groups.iter().find(|g| g.key == *key).and_then(|g| g.metrics.first()) {
                    cx.open_metric(d, m.0);
                }
            }
            Row::Metric { metric, color: None, .. } => {
                if cx.scene.pinned_metric.take_if(|m| *m == *metric).is_none() {
                    cx.open_metric(d, *metric);
                }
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

    #[test]
    fn scrubber_preserves_tree_reset_and_track_at_960px_with_many_rewinds() {
        use crate::{app::Local, gpu::Gpu};
        use eframe::egui;
        use std::sync::Arc;
        use trk_core::{
            AttemptRecord, GlobalAttemptId, RunId, RunRecordV4, Watermarks,
            api::{AttemptInfo, RunDetail},
        };
        use trk_viz_data::Client;
        use trk_viz_scene::{Link, Scene, Session, Viewport};

        let ctx = egui::Context::default();
        let mut detail = RunDetail {
            run: RunRecordV4 { name: "many-rewinds".into(), last_step: Some(120_000), ..RunRecordV4::default() },
            snapshot: 1,
            lineage_epoch: 1,
            watermarks: Watermarks::default(),
            parent: None,
            attempts: Vec::new(),
            writers: Vec::new(),
            pieces: Vec::new(),
            metrics: Vec::new(),
            groups: Vec::new(),
            schemas: Vec::new(),
            events: Vec::new(),
            traces: Vec::new(),
            rollouts: Vec::new(),
        };
        for i in 1..=12i64 {
            detail.attempts.push(AttemptInfo {
                record: AttemptRecord {
                    id: GlobalAttemptId(i as i32),
                    run: RunId(1),
                    number: i as i32,
                    client_token: None,
                    resume_step: Some(i * 5_000),
                    created_rev: i,
                    started_at: 0,
                    ended_at: None,
                    exit_reason: None,
                    deleted: false,
                    checkpoint_inputs: Vec::new(),
                },
                run_name: "many-rewinds".into(),
                inherited: false,
                steps: Some([i * 5_000, i * 5_000 + 200]),
                abandoned_from: Some(i * 5_000),
            });
        }
        let mut marks = plot::marks(&detail);
        marks.push(plot::Mark { step: 50_000, label: "fork@50,000".into(), kind: MarkKind::Fork });

        let mut scene = Scene::open(Link::parse("run=many-rewinds"));
        scene.tree = true;
        scene.zoom_to(Viewport::new(58_520.0, 58_920.0), &detail);
        let mut session = Session::new(Client::http("http://127.0.0.1:1", None, || ()));
        let gpu = Gpu {
            backend: "Vulkan",
            adapter: "headless".into(),
            compute: true,
            timestamps: false,
            meter: Arc::default(),
        };
        let mut local = Local::for_test();

        // 720 px workspace = 960 px minimum window minus 240 px metric tree sidebar.
        let strip = Rect::from_min_size(pos2(240.0, 32.0), vec2(720.0, size::SCRUBBER));
        let input = egui::RawInput {
            screen_rect: Some(Rect::from_min_size(pos2(0.0, 0.0), vec2(960.0, 600.0))),
            ..Default::default()
        };
        let mut track_out = None;
        let mut out = ctx.run_ui(input, |ui| {
            let mut cx = Cx {
                t: &crate::theme::WireframeTheme::DARK,
                m: crate::theme::Metrics::for_viewport(960.0),
                scene: &mut scene,
                session: &mut session,
                gpu: &gpu,
                local: &mut local,
                keys: Default::default(),
                frame: 1,
                repeat: None,
                now_ms: 0,
                time: 0.0,
            };
            let (_, track) = scrubber(&mut cx, ui, &detail, &marks, strip);
            track_out = track;
        });
        out.textures_delta.clear();
        let track = track_out.expect("scrubber track must remain visible at 960 px even zoomed with 12 rewinds");
        assert!(track.width() >= MIN_TRACK - 1.0, "track too narrow: {} px", track.width());
    }
}
