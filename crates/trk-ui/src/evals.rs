//! Screen 7 (`7:Evals`): Checkpoint Eval Matrix and docked progression drawer.

use crate::{
    app::Cx,
    gpu::curves::{Curves, Shape as CurveShape, Source, Stroke as Curve},
    paint::{self, Bar, Side, Spans, place, vline},
    plot::{self, Axes, Move, Slot},
    theme::{WireframeTheme, font, size},
};
use eframe::{
    egui::{
        self, Align2, Area, Color32, CursorIcon, Frame, Id, Order, Pos2, Rect, ScrollArea, Sense, Stroke, StrokeKind,
        Ui, pos2, vec2,
    },
    egui_wgpu::Callback,
};
use std::sync::Arc;
use trk_core::{Goal, api::RunDetail, filter, rollout::Status};
use trk_viz_scene::{
    axis::tick_label,
    compare::{self, Axis, letter},
    evals::{
        self, ColumnMeta, EvalGroup, EvalMatrix, EvalMode, EvalRow, EvalSort, HashStatus, HeldoutStatus, MOST, RunRef,
        format_delta, format_score, format_z,
    },
    link::{Align, Screen},
    panels::{Strip, YRange, center},
};

const CONTROL_TOP: f32 = size::TOOLBAR; // 26 px
const CONTROL_SUB: f32 = 22.0; // 22 px -> total 48 px control strip
const HEADER_H: f32 = size::TABLE_HEADER; // 24 px
const SCORECARD_H: f32 = size::TABLE_ROW; // 22 px
const GROUP_H: f32 = size::TREE_ROW; // 20 px
const ROW_H: f32 = size::TABLE_ROW; // 22 px
const DRAWER_RATIO: f32 = 0.28;
const DRAWER_MIN: f32 = 132.0;
const DRAWER_HEADER: f32 = 20.0;

const COL_BENCH: f32 = 240.0;
const COL_HASH: f32 = 76.0;
const COL_BASE: f32 = 140.0;
const COL_RUN: f32 = 164.0;

pub fn show(cx: &mut Cx<'_>, ui: &mut Ui) {
    let t = cx.t;
    let matrix = cx.session.eval_matrix(cx.scene);
    let runs = cx.session.eval_runs(cx.scene);

    egui::CentralPanel::default().frame(Frame::new().fill(t.bg_canvas)).show(ui, |ui| {
        let all = ui.max_rect();
        // Top 48 px control strip: 26 px checkpoint columns + 22 px domain filter & mode strip.
        let top_row = Rect::from_min_size(all.min, vec2(all.width(), CONTROL_TOP));
        let sub_row = Rect::from_min_size(pos2(all.left(), top_row.bottom()), vec2(all.width(), CONTROL_SUB));
        ui.painter().rect_filled(top_row, 0.0, t.bg_panel);
        ui.painter().rect_filled(sub_row, 0.0, t.bg_panel);
        paint::hline(ui.painter(), all.left()..=all.right(), top_row.bottom() - 1.0, t.hairline);
        paint::hline(ui.painter(), all.left()..=all.right(), sub_row.bottom() - 1.0, t.hairline);

        column_bar(cx, ui, matrix.as_deref(), top_row);
        filter_bar(cx, ui, matrix.as_deref(), sub_row);

        let rest = Rect::from_min_max(pos2(all.left(), sub_row.bottom()), all.max);
        let errors = cx.session.evals_errors(cx.scene);
        if !errors.is_empty() {
            for (idx, msg) in errors.iter().enumerate() {
                let line = Rect::from_min_size(
                    rest.min + vec2(size::PAD, 4.0 + idx as f32 * ROW_H),
                    vec2(rest.width() - size::PAD * 2.0, ROW_H),
                );
                place(ui.painter(), line, Align2::LEFT_CENTER, Spans::new(msg, font::mono(), t.nan_vermilion));
            }
            return;
        }
        let Some(m) = matrix else {
            let note = if cx.session.problem(cx.time).is_some() {
                ""
            } else if cx.session.runs().is_some_and(|r| r.len() < 2) {
                "eval matrix needs at least two runs; this project has fewer"
            } else {
                "fetching eval benchmarks…"
            };
            let line = Rect::from_min_size(rest.min + vec2(size::PAD, 4.0), vec2(rest.width(), ROW_H));
            place(ui.painter(), line, Align2::LEFT_CENTER, Spans::new(note, font::mono(), t.ink_muted));
            return;
        };

        if m.columns.len() < 2 {
            let line = Rect::from_min_size(rest.min + vec2(size::PAD, 4.0), vec2(rest.width(), ROW_H));
            place(
                ui.painter(),
                line,
                Align2::LEFT_CENTER,
                Spans::new(
                    "eval matrix needs at least two runs to compare — use [+Ckpt] to add another",
                    font::mono(),
                    t.ink_muted,
                ),
            );
            return;
        }

        if m.rows.is_empty() {
            let line = Rect::from_min_size(rest.min + vec2(size::PAD, 4.0), vec2(rest.width(), ROW_H));
            place(
                ui.painter(),
                line,
                Align2::LEFT_CENTER,
                Spans::new("no eval metrics logged in the compared runs", font::mono(), t.ink_muted),
            );
            return;
        }

        let drawer_h = if cx.scene.evals.drawer && rest.height() > DRAWER_MIN + 140.0 {
            (rest.height() * DRAWER_RATIO).max(DRAWER_MIN).round()
        } else {
            0.0
        };
        let matrix_rect = Rect::from_min_max(rest.min, pos2(rest.right(), rest.bottom() - drawer_h));
        draw_matrix(cx, ui, &m, matrix_rect);

        if drawer_h > 0.0 {
            let drawer_rect = Rect::from_min_max(pos2(rest.left(), matrix_rect.bottom()), rest.max);
            paint::hline(ui.painter(), all.left()..=all.right(), drawer_rect.top(), t.hairline_strong);
            draw_drawer(cx, ui, &m, runs.as_deref().unwrap_or(&[]), drawer_rect);
        }
    });
}

// ------------------------------------------------------------------------------------ control bar

fn column_bar(cx: &mut Cx<'_>, ui: &mut Ui, matrix: Option<&EvalMatrix>, r: Rect) {
    let t = cx.t;
    let mut bar = Bar::new(ui, t, r);

    // Right side first: export actions (always reachable even when developer telemetry footer is hidden).
    if let Some(m) = matrix {
        if bar
            .button(Side::Right, "eval_copy_mcp", Spans::new("Copy MCP", font::small(), t.ink_secondary))
            .is_some_and(|b| b.on_hover_text("Copy MCP eval comparison call").clicked())
        {
            let snaps = cx.session.eval_snapshots(cx.scene);
            bar.ui.ctx().copy_text(m.mcp_command(cx.scene.project.as_deref(), snaps.as_deref()));
            cx.local.toast = Some(("MCP call copied".into(), cx.time + 1.5));
        }
        bar.separator(Side::Right);
        if bar
            .button(Side::Right, "eval_copy_tsv", Spans::new("Copy TSV", font::small(), t.ink_secondary))
            .is_some_and(|b| b.on_hover_text("Copy eval matrix as TSV").clicked())
        {
            bar.ui.ctx().copy_text(m.to_tsv());
            cx.local.toast = Some(("TSV copied".into(), cx.time + 1.5));
        }
        bar.separator(Side::Right);
        let (label, ink, tip) = if cx.scene.is_pinned() {
            ("Unpin", t.spike_amber, "Follow the runs again")
        } else {
            ("Pin", t.ink_secondary, "Pin these snapshots: every score and link stays reproducible")
        };
        if bar
            .button(Side::Right, "eval_pin", Spans::new(label, font::small(), ink))
            .is_some_and(|b| b.on_hover_text(tip).clicked())
        {
            cx.session.toggle_pin(cx.scene);
        }
        bar.gap(Side::Right, 8.0);
    }

    bar.text(Side::Left, Spans::new("Columns: ", font::small(), t.ink_muted));

    let refs = cx.scene.evals.runs.clone();
    let add_w = if refs.len() < MOST { 56.0 } else { 0.0 };
    let most = ((bar.room() - add_w) / refs.len().max(1) as f32 - 6.0).max(96.0);
    let (mut promoted, mut removed) = (None, None);

    for (i, rref) in refs.iter().enumerate() {
        let meta = matrix.and_then(|m| m.columns.get(i));
        let label_name = meta.map_or_else(|| rref.format(), |c| c.tag.clone());
        let mut text = Spans::new(format!("{}: ", letter(i)), font::mono(), t.ink_secondary).then(
            &label_name,
            font::mono(),
            t.ink_primary,
        );
        if i == 0 {
            text = text.then(" (base)", font::mono(), t.ink_muted);
        }
        if let Some(c) = meta
            && c.dirty
        {
            text = text.then(" dirty*", font::tick(), t.spike_amber);
        }
        if let Some(s) = rref.snapshot {
            text = text.then(format!(" snap={s}"), font::tick(), t.spike_amber);
        }
        let close = if refs.len() > 2 { 14.0 } else { 0.0 };
        let around = 6.0 + 6.0 + 5.0 + 6.0 + close;
        let wanted = text.clone().galley(bar.ui.painter()).size().x.ceil() + around;
        let Some(slot) = bar.take(Side::Left, wanted.min(most)) else { break };
        let face = Rect::from_min_max(pos2(slot.left(), slot.top() + 3.0), pos2(slot.right(), slot.bottom() - 4.0));
        let resp = bar.ui.interact(face, bar.ui.scope_id().with(("eval_col", i)), Sense::click());
        let p = bar.ui.painter();
        if resp.hovered() && i > 0 {
            p.rect_filled(face, crate::theme::radius::CONTROL, t.bg_hover);
        }
        p.rect_stroke(face, crate::theme::radius::CONTROL, Stroke::new(1.0, t.hairline), StrokeKind::Inside);
        p.rect_filled(square(face.left() + 6.0, face.center().y), 0.0, t.series[i % 8]);
        let inner = Rect::from_min_max(pos2(face.left() + 17.0, face.top()), face.max - vec2(5.0 + close, 0.0));
        place(p, inner, Align2::LEFT_CENTER, text);
        if close > 0.0 {
            let x = Rect::from_min_max(pos2(face.right() - 16.0, face.top()), face.max);
            let hit = bar.ui.interact(x, bar.ui.scope_id().with(("eval_rm", i)), Sense::click());
            let ink = if hit.hovered() { t.ink_primary } else { t.ink_muted };
            place(bar.ui.painter(), x, Align2::CENTER_CENTER, Spans::new("×", font::mono(), ink));
            if hit.on_hover_cursor(CursorIcon::PointingHand).clicked() {
                removed = Some(i);
            }
        }
        let prov = meta.map_or("ckpt", |c| c.provenance.as_str());
        let tip = if i == 0 {
            format!("{} ({prov})\nbaseline A", rref.format())
        } else {
            format!("{} ({prov})\nclick: promote to baseline A", rref.format())
        };
        let resp = if i > 0 { resp.on_hover_cursor(CursorIcon::PointingHand) } else { resp };
        if resp.on_hover_text(tip).clicked() && i > 0 {
            promoted = Some(i);
        }
        bar.gap(Side::Left, 6.0);
    }

    if let Some(i) = removed {
        cx.scene.evals.remove(i);
    } else if let Some(i) = promoted {
        cx.scene.evals.promote(i);
    }

    if refs.len() >= MOST {
        cx.local.add_ckpt = None;
        return;
    }
    let Some(button) = bar.chip(
        Side::Left,
        "add ckpt",
        Spans::new("+Ckpt", font::small(), t.ink_secondary),
        cx.local.add_ckpt.is_some(),
    ) else {
        return;
    };
    if button.clicked() {
        cx.local.add_ckpt = if cx.local.add_ckpt.is_some() { None } else { Some((String::new(), true)) };
    }
    if cx.local.add_ckpt.is_some() {
        add_ckpt_popover(cx, ui, button.rect.left_bottom(), button.clicked());
    }
}

fn add_ckpt_popover(cx: &mut Cx<'_>, ui: &Ui, at: Pos2, just_opened: bool) {
    let t = cx.t;
    let Some((mut text, fresh)) = cx.local.add_ckpt.clone() else { return };
    // Allow optional `@step` suffix while filtering run names.
    let (name_query, step_suffix) = match text.rsplit_once('@') {
        Some((n, s)) => (n.to_owned(), Some(s.to_owned())),
        None => (text.clone(), None),
    };
    let words: Vec<String> = name_query.split_whitespace().map(str::to_lowercase).collect();
    let mut found: Vec<(String, String)> = vec![];
    if let Some(table) = cx.session.runs() {
        let order = table.order(&Default::default()).unwrap_or_default().into_iter().map(|r| r as usize);
        let fits = |r: &usize| {
            let name = table.name(*r);
            words.iter().all(|w| filter::contains(name, w))
        };
        let note = |r: usize| {
            table.number("step", r).map(|s| format!("@{}", evals::compact_step(s as i64))).unwrap_or_default()
        };
        found.extend(order.filter(fits).take(8).map(|r| (table.name(r).to_owned(), note(r))));
    }
    let r = Rect::from_min_size(at.round(), vec2(340.0, 30.0 + 20.0 * found.len().max(1) as f32 + 4.0));
    let mut picked: Option<RunRef> = cx
        .keys
        .enter
        .then(|| {
            if let Some(rref) = RunRef::parse(&text)
                && cx.session.runs().is_some_and(|tb| tb.find(&rref.name).is_some())
            {
                return Some(rref);
            }
            found.first().and_then(|(name, _)| {
                let raw = match step_suffix.as_deref() {
                    Some(s) if !s.is_empty() => format!("{name}@{s}"),
                    _ => name.clone(),
                };
                RunRef::parse(&raw)
            })
        })
        .flatten();

    Area::new(Id::unique("add ckpt")).order(Order::Foreground).fixed_pos(r.min).show(ui.ctx(), |ui| {
        ui.allocate_rect(r, Sense::click());
        paint::box_(ui.painter(), t, r);
        let field = Rect::from_min_size(r.min + vec2(4.0, 4.0), vec2(r.width() - 8.0, 22.0));
        paint::input(ui, t, field, Id::unique("add ckpt input"), &mut text, "run or run@step…", fresh);
        for (i, (name, note)) in found.iter().enumerate() {
            let line = Rect::from_min_size(r.min + vec2(1.0, 30.0 + 20.0 * i as f32), vec2(r.width() - 2.0, 20.0));
            let resp =
                ui.interact(line, ui.scope_id().with(i), Sense::click()).on_hover_cursor(CursorIcon::PointingHand);
            if resp.hovered() {
                ui.painter().rect_filled(line, 0.0, t.bg_hover);
            }
            let inner = line.shrink2(vec2(9.0, 0.0));
            place(ui.painter(), inner, Align2::LEFT_CENTER, Spans::new(name, font::mono(), t.ink_primary));
            place(ui.painter(), inner, Align2::RIGHT_CENTER, Spans::new(note, font::tick(), t.ink_muted));
            if resp.clicked() {
                let raw = match step_suffix.as_deref() {
                    Some(s) if !s.is_empty() => format!("{name}@{s}"),
                    _ => name.clone(),
                };
                picked = RunRef::parse(&raw);
            }
        }
        if found.is_empty() {
            let line = Rect::from_min_size(r.min + vec2(10.0, 30.0), vec2(320.0, 20.0));
            place(ui.painter(), line, Align2::LEFT_CENTER, Spans::new("nothing matches", font::mono(), t.ink_muted));
        }
    });
    let outside = ui.input(|i| i.pointer.any_click() && i.pointer.interact_pos().is_some_and(|p| !r.contains(p)));
    if let Some(rref) = picked {
        cx.scene.evals.add(rref);
        cx.local.add_ckpt = None;
    } else if outside && !just_opened {
        cx.local.add_ckpt = None;
    } else {
        cx.local.add_ckpt = Some((text, false));
    }
}

fn filter_bar(cx: &mut Cx<'_>, ui: &mut Ui, matrix: Option<&EvalMatrix>, r: Rect) {
    let t = cx.t;
    let mut bar = Bar::new(ui, t, r);
    let ink = |on: bool| if on { t.ink_primary } else { t.ink_secondary };

    // Right side first: Sort and Mode segmented toggles.
    let sort_now = cx.scene.evals.sort;
    let sort_items = EvalSort::ALL.map(|s| (s, Spans::new(s.label(), font::small(), ink(s == sort_now))));
    if let Some(s) = bar.segments(Side::Right, "eval_sort", &sort_items, |s| s == sort_now) {
        cx.scene.evals.sort = s;
    }
    bar.gap(Side::Right, 8.0);
    let mode_now = cx.scene.evals.mode;
    let mode_items = EvalMode::ALL.map(|m| (m, Spans::new(m.label(), font::small(), ink(m == mode_now))));
    if let Some(m) = bar.segments(Side::Right, "eval_mode", &mode_items, |m| m == mode_now) {
        cx.scene.evals.mode = m;
    }
    bar.gap(Side::Right, 8.0);

    // Left side: domain filter chips with counts + geometric padlock on Held-Out.
    bar.text(Side::Left, Spans::new("Filter: ", font::small(), t.ink_muted));
    let counts = matrix.map_or([0; 5], EvalMatrix::group_counts);
    let active_g = cx.scene.evals.group;
    for g in EvalGroup::ALL {
        let on = active_g == g;
        let label_text = format!("{}({})", g.label(), counts[g as usize]);
        let galley = Spans::new(&label_text, font::small(), ink(on)).galley(bar.ui.painter());
        let icon_w = if g == EvalGroup::HeldOut { 12.0 } else { 0.0 };
        let Some(slot) = bar.take(Side::Left, galley.size().x.ceil() + 12.0 + icon_w) else { break };
        let face = slot.shrink2(vec2(1.0, 2.0));
        let resp = bar
            .ui
            .interact(face, bar.ui.scope_id().with(("eval_grp", g as usize)), Sense::click())
            .on_hover_cursor(CursorIcon::PointingHand);
        let p = bar.ui.painter();
        if on {
            p.rect_filled(face, crate::theme::radius::CONTROL, t.accent_tint);
            p.rect_stroke(face, crate::theme::radius::CONTROL, Stroke::new(1.0, t.hairline_strong), StrokeKind::Inside);
            p.rect_filled(
                Rect::from_min_max(
                    pos2(face.left() + 1.0, face.bottom() - 2.0),
                    pos2(face.right() - 1.0, face.bottom()),
                ),
                0.0,
                t.accent_active,
            );
        } else if resp.hovered() {
            p.rect_filled(face, crate::theme::radius::CONTROL, t.bg_hover);
            p.rect_stroke(face, crate::theme::radius::CONTROL, Stroke::new(1.0, t.hairline), StrokeKind::Inside);
        }
        let mut text_x = face.left() + 5.0;
        if g == EvalGroup::HeldOut {
            paint::lock(p, pos2(text_x + 4.5, face.center().y), 9.0, t.annotation_cyan);
            text_x += icon_w;
        }
        let y = face.center().y - galley.size().y / 2.0;
        p.galley(paint::snap(p, pos2(text_x, y)), galley, Color32::PLACEHOLDER);
        if resp.clicked() {
            cx.scene.evals.group = g;
        }
        bar.gap(Side::Left, 3.0);
    }
}

// ----------------------------------------------------------------------------------------- matrix

struct Layout {
    bench: f32,
    hash: f32,
    base: f32,
    run: f32,
    total: f32,
}

impl Layout {
    fn compute(avail: f32, cols: usize) -> Self {
        let others = cols.saturating_sub(1);
        let min_total = COL_BENCH + COL_HASH + COL_BASE + COL_RUN * others as f32;
        if avail <= min_total {
            return Self { bench: COL_BENCH, hash: COL_HASH, base: COL_BASE, run: COL_RUN, total: min_total };
        }
        let extra = avail - min_total;
        let bench_extra = (extra * 0.25).min(60.0);
        let rem = extra - bench_extra;
        let per_col = (rem / cols.max(1) as f32).min(56.0);
        let bench = (COL_BENCH + bench_extra).round();
        let base = (COL_BASE + per_col).round();
        let run = (COL_RUN + per_col).round();
        let total = (bench + COL_HASH + base + run * others as f32).max(avail);
        Self { bench, hash: COL_HASH, base, run, total }
    }

    fn col_rect(&self, left: f32, top: f32, height: f32, col: usize) -> Rect {
        let x = match col {
            0 => left,
            1 => left + self.bench,
            2 => left + self.bench + self.hash,
            k => left + self.bench + self.hash + self.base + (k - 3) as f32 * self.run,
        };
        let w = match col {
            0 => self.bench,
            1 => self.hash,
            2 => self.base,
            _ => self.run,
        };
        Rect::from_min_size(pos2(x, top), vec2(w, height))
    }
}

#[derive(Clone, Copy)]
enum DisplayRow {
    Group(EvalGroup, usize),
    Bench(usize),
}

fn build_display_rows(m: &EvalMatrix, group: EvalGroup, sort: EvalSort, collapsed: &[EvalGroup]) -> Vec<DisplayRow> {
    let visible = m.visible_rows(group, sort);
    if sort != EvalSort::Grouped {
        return visible.into_iter().map(DisplayRow::Bench).collect();
    }
    let sections: &[EvalGroup] =
        if group == EvalGroup::All { &EvalGroup::SECTIONS } else { std::slice::from_ref(&group) };
    let mut out = Vec::with_capacity(visible.len() + sections.len());
    for &g in sections {
        let members: Vec<usize> = visible.iter().copied().filter(|&i| m.rows[i].group == g).collect();
        if members.is_empty() {
            continue;
        }
        out.push(DisplayRow::Group(g, members.len()));
        if !collapsed.contains(&g) {
            out.extend(members.into_iter().map(DisplayRow::Bench));
        }
    }
    out
}

fn draw_matrix(cx: &mut Cx<'_>, ui: &mut Ui, m: &EvalMatrix, r: Rect) {
    let t = cx.t;
    let layout = Layout::compute(r.width(), m.columns.len());
    let display = build_display_rows(m, cx.scene.evals.group, cx.scene.evals.sort, &cx.scene.evals.collapsed);

    // Keyboard row navigation (`j` / `k`).
    let bench_indices: Vec<usize> = display
        .iter()
        .filter_map(|d| match d {
            DisplayRow::Bench(idx) => Some(*idx),
            DisplayRow::Group(..) => None,
        })
        .collect();
    if (cx.keys.down || cx.keys.up) && !bench_indices.is_empty() {
        let cur = cx
            .scene
            .evals
            .selected
            .as_deref()
            .and_then(|sel| bench_indices.iter().position(|&idx| m.rows[idx].metric == sel));
        let next = match (cur, cx.keys.down) {
            (Some(i), true) => (i + 1).min(bench_indices.len() - 1),
            (Some(i), false) => i.saturating_sub(1),
            (None, _) => 0,
        };
        cx.scene.evals.selected = Some(m.rows[bench_indices[next]].metric.clone());
    }

    let mut child = ui.new_child(egui::UiBuilder::new().max_rect(r));
    ScrollArea::horizontal().id_salt("evals_hscroll").auto_shrink([false, false]).show(&mut child, |ui| {
        let width = layout.total.max(r.width());
        let left = ui.max_rect().left();
        let top = ui.max_rect().top();

        // 1. Sticky column header (24 px).
        let hdr_rect = Rect::from_min_size(pos2(left, top), vec2(width, HEADER_H));
        draw_header(cx, ui, m, &layout, hdr_rect);

        // 2. Sticky Summary Scorecard row (22 px) immediately under header — zero scroll to verdict.
        let score_rect = Rect::from_min_size(pos2(left, hdr_rect.bottom()), vec2(width, SCORECARD_H));
        draw_scorecard(ui, t, m, &layout, score_rect);

        // 3. Scrollable matrix body.
        let body_rect = Rect::from_min_max(pos2(left, score_rect.bottom()), pos2(left + width, r.bottom()));
        let mut body_ui = ui.new_child(egui::UiBuilder::new().max_rect(body_rect));
        ScrollArea::vertical().id_salt("evals_vscroll").auto_shrink([false, false]).show(&mut body_ui, |ui| {
            let mut alt = 0usize;
            for item in &display {
                match *item {
                    DisplayRow::Group(g, count) => {
                        let (row_rect, resp) = ui.allocate_exact_size(vec2(width, GROUP_H), Sense::click());
                        let p = ui.painter();
                        p.rect_filled(row_rect, 0.0, t.bg_panel);
                        if resp.hovered() {
                            p.rect_filled(row_rect, 0.0, t.bg_hover);
                        }
                        paint::hline(p, row_rect.left()..=row_rect.right(), row_rect.bottom() - 1.0, t.hairline);
                        let collapsed = cx.scene.evals.is_collapsed(g);
                        let caret = if collapsed { "▸ " } else { "▾ " };
                        let mut x = row_rect.left() + size::PAD;
                        let caret_g = Spans::new(caret, font::small(), t.ink_muted).galley(p);
                        p.galley(
                            paint::snap(p, pos2(x, row_rect.center().y - caret_g.size().y / 2.0)),
                            caret_g.clone(),
                            Color32::PLACEHOLDER,
                        );
                        x += caret_g.size().x;
                        if g == EvalGroup::HeldOut {
                            paint::lock(p, pos2(x + 4.5, row_rect.center().y), 9.0, t.annotation_cyan);
                            x += 13.0;
                        }
                        let heading = Spans::new(g.heading(), font::small(), t.ink_secondary).then(
                            format!(" ({count})"),
                            font::tick(),
                            t.ink_muted,
                        );
                        place(
                            p,
                            Rect::from_min_max(pos2(x, row_rect.top()), row_rect.max),
                            Align2::LEFT_CENTER,
                            heading,
                        );
                        if resp.on_hover_cursor(CursorIcon::PointingHand).clicked() {
                            cx.scene.evals.toggle_group(g);
                        }
                        alt = 0;
                    }
                    DisplayRow::Bench(idx) => {
                        let row = &m.rows[idx];
                        let selected = cx.scene.evals.selected.as_deref() == Some(row.metric.as_str());
                        let (row_rect, resp) = ui.allocate_exact_size(vec2(width, ROW_H), Sense::click());
                        draw_bench_row(
                            cx,
                            ui,
                            row,
                            &m.columns,
                            &layout,
                            row_rect,
                            alt % 2 == 1,
                            selected,
                            resp.hovered(),
                        );
                        if resp.on_hover_cursor(CursorIcon::PointingHand).clicked() {
                            cx.scene.evals.selected = Some(row.metric.clone());
                            cx.scene.evals.drawer = true;
                        }
                        alt += 1;
                    }
                }
            }
        });
    });
}

fn draw_header(cx: &mut Cx<'_>, ui: &mut Ui, m: &EvalMatrix, layout: &Layout, r: Rect) {
    let t = cx.t;
    let p = ui.painter();
    p.rect_filled(r, 0.0, t.bg_panel);
    paint::hline(p, r.left()..=r.right(), r.bottom() - 1.0, t.hairline);

    let pad = |c: Rect| c.shrink2(vec2(size::PAD, 0.0));
    let c0 = layout.col_rect(r.left(), r.top(), r.height(), 0);
    place(p, pad(c0), Align2::LEFT_CENTER, Spans::new("BENCHMARK (goal)", font::small(), t.ink_secondary));

    let c1 = layout.col_rect(r.left(), r.top(), r.height(), 1);
    vline(p, c1.left(), r.top()..=r.bottom(), t.hairline);
    place(p, pad(c1), Align2::LEFT_CENTER, Spans::new("HASH", font::small(), t.ink_secondary));

    for (i, col) in m.columns.iter().enumerate() {
        let cell = layout.col_rect(r.left(), r.top(), r.height(), i + 2);
        vline(p, cell.left(), r.top()..=r.bottom(), t.hairline);
        let resp = ui
            .interact(cell, ui.scope_id().with(("eval_hdr", i)), Sense::click())
            .on_hover_cursor(CursorIcon::PointingHand);
        if resp.hovered() {
            p.rect_filled(cell, 0.0, t.bg_hover);
        }
        p.rect_filled(square(cell.left() + 6.0, cell.center().y), 0.0, t.series[i % 8]);
        let label = Spans::new(format!("{}: ", letter(i)), font::small(), t.ink_secondary).then(
            &col.tag,
            font::footer(),
            t.ink_primary,
        );
        let inner = Rect::from_min_max(pos2(cell.left() + 16.0, cell.top()), cell.max - vec2(size::PAD, 0.0));
        place(p, inner, Align2::RIGHT_CENTER, label);
        if resp.on_hover_text("click to cycle sort (s)").clicked() {
            cx.scene.evals.cycle_sort();
        }
    }
}

fn draw_scorecard(ui: &Ui, t: &WireframeTheme, m: &EvalMatrix, layout: &Layout, r: Rect) {
    let p = ui.painter();
    p.rect_filled(r, 0.0, t.bg_panel);
    paint::hline(p, r.left()..=r.right(), r.bottom() - 1.0, t.hairline_strong);

    let pad = |c: Rect| c.shrink2(vec2(size::PAD, 0.0));
    let c0 = layout.col_rect(r.left(), r.top(), r.height(), 0);
    place(p, pad(c0), Align2::LEFT_CENTER, Spans::new("[SUMMARY SCORECARD]", font::footer(), t.ink_primary));

    let c1 = layout.col_rect(r.left(), r.top(), r.height(), 1);
    vline(p, c1.left(), r.top()..=r.bottom(), t.hairline);
    let total = m.rows.len();
    let hash_span = if m.total_hash_drifts > 0 {
        Spans::new(format!("⚠ {} drift", m.total_hash_drifts), font::footer(), t.nan_vermilion)
    } else if total > 0 && m.verified_hashes == total {
        Spans::new(format!("{}/{total} ✓", m.verified_hashes), font::footer(), t.healthy_green)
    } else {
        Spans::new(format!("{}/{total} ?", m.verified_hashes), font::footer(), t.spike_amber)
    };
    place(p, pad(c1), Align2::LEFT_CENTER, hash_span);

    for (i, col) in m.columns.iter().enumerate() {
        let cell = layout.col_rect(r.left(), r.top(), r.height(), i + 2);
        vline(p, cell.left(), r.top()..=r.bottom(), t.hairline);
        if i == 0 {
            let base = Spans::new(format!("BASELINE ({})", col.provenance), font::footer(), t.ink_muted);
            place(p, pad(cell), Align2::RIGHT_CENTER, base);
            continue;
        }
        let sc = &m.scorecards[i];
        let z_color = if sc.mean_z_delta > 0.2 {
            t.healthy_green
        } else if sc.mean_z_delta < -0.2 {
            t.nan_vermilion
        } else {
            t.ink_secondary
        };
        let loss_color = if sc.losses > 0 { t.nan_vermilion } else { t.ink_muted };
        let (ho_str, ho_color) = match sc.heldout {
            HeldoutStatus::Ok => (" HO✓", t.healthy_green),
            HeldoutStatus::Failed => (" HO×", t.nan_vermilion),
            HeldoutStatus::Missing | HeldoutStatus::Unverified => (" HO?", t.spike_amber),
        };
        let mut spans = Spans::new(format!("{}W", sc.wins), font::footer(), t.healthy_green)
            .then("·", font::footer(), t.ink_muted)
            .then(format!("{}T", sc.ties), font::footer(), t.ink_muted)
            .then("·", font::footer(), t.ink_muted)
            .then(format!("{}L", sc.losses), font::footer(), loss_color);
        if sc.missing > 0 {
            spans = spans.then(format!("·{}?", sc.missing), font::footer(), t.spike_amber);
        }
        if sc.unscored > 0 {
            spans = spans.then(format!("·{}u", sc.unscored), font::footer(), t.ink_muted);
        }
        spans = spans.then(format!(" {}", format_z(sc.mean_z_delta)), font::footer(), z_color).then(
            ho_str,
            font::footer(),
            ho_color,
        );
        place(p, pad(cell), Align2::RIGHT_CENTER, spans);
    }
}

#[expect(clippy::too_many_arguments, reason = "row paint parameters for tabular cells")]
fn draw_bench_row(
    cx: &Cx<'_>,
    ui: &mut Ui,
    row: &EvalRow,
    columns: &[ColumnMeta],
    layout: &Layout,
    r: Rect,
    alt: bool,
    selected: bool,
    hovered: bool,
) {
    let t = cx.t;
    let p = ui.painter();
    let bg = if selected {
        t.bg_selected
    } else if hovered {
        t.bg_hover
    } else if alt {
        t.bg_row_alt
    } else {
        t.bg_canvas
    };
    p.rect_filled(r, 0.0, bg);
    if selected {
        p.rect_filled(Rect::from_min_size(r.min, vec2(2.0, r.height())), 0.0, t.accent_active);
    }

    let pad = |c: Rect| c.shrink2(vec2(size::PAD, 0.0));

    // Col 0: BENCHMARK (goal)
    let c0 = layout.col_rect(r.left(), r.top(), r.height(), 0);
    let mut name_left = c0.left() + size::PAD + 4.0;
    if row.locked {
        paint::lock(p, pos2(name_left + 4.0, c0.center().y), 9.0, t.annotation_cyan);
        name_left += 13.0;
    }
    let goal_str = match row.goal {
        Some(Goal::Maximize) => "(↑)",
        Some(Goal::Minimize) => "(↓)",
        None => "(?)",
    };
    let goal_w = 24.0;
    let name_rect = Rect::from_min_max(pos2(name_left, c0.top()), pos2(c0.right() - goal_w - 4.0, c0.bottom()));
    place(p, name_rect, Align2::LEFT_CENTER, Spans::new(&row.short_name, font::mono(), t.ink_primary));
    let goal_rect = Rect::from_min_max(pos2(c0.right() - goal_w - 4.0, c0.top()), pos2(c0.right() - 4.0, c0.bottom()));
    place(p, goal_rect, Align2::RIGHT_CENTER, Spans::new(goal_str, font::tick(), t.ink_muted));
    ui.interact(c0, ui.scope_id().with(("bench_tip", &row.metric)), Sense::hover())
        .on_hover_text(format!("{}\nnoise floor σ = {:.4}", row.metric, row.sigma));

    // Col 1: HASH
    let c1 = layout.col_rect(r.left(), r.top(), r.height(), 1);
    vline(p, c1.left(), r.top()..=r.bottom(), t.hairline);
    match row.hash_status {
        HashStatus::Drift => {
            place(p, pad(c1), Align2::LEFT_CENTER, Spans::new("⚠ drift", font::mono(), t.nan_vermilion));
            let detail = columns
                .iter()
                .zip(&row.cells)
                .map(|(col, cell)| format!("{}: {}", col.name, cell.hash.as_deref().unwrap_or("—")))
                .collect::<Vec<_>>()
                .join("\n");
            ui.interact(c1, ui.scope_id().with(("drift_tip", &row.metric)), Sense::hover())
                .on_hover_text(format!("Eval harness hash mismatch:\n{detail}"));
        }
        HashStatus::Verified if row.locked => {
            paint::lock(p, pos2(c1.left() + size::PAD + 4.0, c1.center().y), 8.5, t.annotation_cyan);
            let text_r =
                Rect::from_min_max(pos2(c1.left() + size::PAD + 13.0, c1.top()), c1.max - vec2(size::PAD, 0.0));
            place(p, text_r, Align2::LEFT_CENTER, Spans::new(&row.hash, font::mono(), t.ink_muted));
        }
        HashStatus::Verified => {
            place(p, pad(c1), Align2::LEFT_CENTER, Spans::new(format!("✓ {}", row.hash), font::mono(), t.ink_muted));
        }
        HashStatus::Unverified => {
            place(p, pad(c1), Align2::LEFT_CENTER, Spans::new(format!("? {}", row.hash), font::mono(), t.spike_amber));
            ui.interact(c1, ui.scope_id().with(("unver_tip", &row.metric)), Sense::hover())
                .on_hover_text("One or more compared runs did not record an eval harness hash");
        }
    }

    // Col 2..: Baseline & Compared Columns
    let mode = cx.scene.evals.mode;
    let base_val = row.cells.first().and_then(|c| c.value);
    for (i, cell) in row.cells.iter().enumerate() {
        let rect = layout.col_rect(r.left(), r.top(), r.height(), i + 2);
        vline(p, rect.left(), r.top()..=r.bottom(), t.hairline);

        if i == 0 {
            let val = cell.value.map_or_else(|| "—".into(), |v| format_score(v, row.goal));
            let ink = if cell.value.is_some() { t.ink_primary } else { t.ink_muted };
            place(p, pad(rect), Align2::RIGHT_CENTER, Spans::new(val, font::mono(), ink));
            continue;
        }

        // Goal-aware heatmap tint capped at <= 22% alpha.
        if !selected
            && let Some(z) = cell.z_delta
            && let Some(tint) = t.eval_tint(z)
        {
            p.rect_filled(Rect::from_min_max(pos2(rect.left() + 1.0, rect.top()), rect.max), 0.0, tint);
        }

        let val_str = cell.value.map_or_else(|| "—".into(), |v| format_score(v, row.goal));
        let delta_ink = t.eval_delta_ink(cell.verdict);

        let inner = pad(rect);
        match mode {
            EvalMode::Raw => {
                let ink = if cell.value.is_some() { t.ink_primary } else { t.ink_muted };
                place(p, inner, Align2::RIGHT_CENTER, Spans::new(val_str, font::mono(), ink));
            }
            EvalMode::Delta | EvalMode::ZScore => {
                // Two fixed tabular slots inside one cell so decimals always line up cleanly.
                let split = (inner.left() + inner.width() * 0.48).round();
                let left_slot = Rect::from_min_max(inner.min, pos2(split, inner.bottom()));
                let right_slot = Rect::from_min_max(pos2(split + 4.0, inner.top()), inner.max);
                let val_ink = if mode == EvalMode::Delta || cell.z_delta.is_some_and(|z| z.abs() > evals::TIE_SIGMA) {
                    t.ink_primary
                } else {
                    t.ink_secondary
                };
                place(p, left_slot, Align2::RIGHT_CENTER, Spans::new(val_str, font::mono(), val_ink));
                let diff_str = match mode {
                    EvalMode::Delta => cell.delta.map_or_else(|| "—".into(), |d| format_delta(d, base_val, row.goal)),
                    EvalMode::ZScore => cell.z_delta.map_or_else(|| "—".into(), format_z),
                    EvalMode::Raw => unreachable!(),
                };
                place(p, right_slot, Align2::RIGHT_CENTER, Spans::new(diff_str, font::mono(), delta_ink));
            }
        }
    }
}

// ------------------------------------------------------------------------------ progression drawer

fn draw_drawer(cx: &mut Cx<'_>, ui: &mut Ui, m: &EvalMatrix, runs: &[Arc<RunDetail>], r: Rect) {
    let t = cx.t;
    let head = Rect::from_min_size(r.min, vec2(r.width(), DRAWER_HEADER));
    ui.painter().rect_filled(head, 0.0, t.bg_panel);
    paint::hline(ui.painter(), r.left()..=r.right(), head.bottom() - 1.0, t.hairline);

    let selected_row = cx
        .scene
        .evals
        .selected
        .as_deref()
        .and_then(|sel| m.rows.iter().find(|row| row.metric == sel))
        .or_else(|| m.rows.first());
    let Some(row) = selected_row else { return };

    let env_filter = rollout_env_filter(&row.metric);
    let rollout_target = (!env_filter.is_empty())
        .then(|| {
            cx.session
                .runs_with(Screen::Rollouts)
                .iter()
                .find(|entry| m.columns.iter().any(|c| c.name == entry.run))
                .cloned()
        })
        .flatten();

    let mut bar = Bar::new(ui, t, head);
    let goal_str = match row.goal {
        Some(Goal::Maximize) => "(↑)",
        Some(Goal::Minimize) => "(↓)",
        None => "(?)",
    };
    let title = Spans::new("BENCHMARK PROGRESSION: ", font::small(), t.ink_secondary)
        .then(&row.short_name, font::footer(), t.ink_primary)
        .then(format!(" {goal_str}"), font::tick(), t.ink_muted);
    bar.text(Side::Left, title);
    bar.gap(Side::Left, 10.0);

    // Align toggle (`Step` | `Fork Δ=0`).
    let can_fork = compare::allows(Align::Fork, runs);
    let align_now = if can_fork { cx.scene.evals.align } else { Align::Step };
    let ink = |on: bool| if on { t.ink_primary } else { t.ink_secondary };
    let align_items = [
        (Align::Step, Spans::new("Step", font::tick(), ink(align_now == Align::Step))),
        (
            Align::Fork,
            Spans::new("Fork Δ=0", font::tick(), if can_fork { ink(align_now == Align::Fork) } else { t.ink_muted }),
        ),
    ];
    if let Some(a) = bar.segments(Side::Left, "eval_align", &align_items, |a| a == align_now)
        && (a == Align::Step || can_fork)
    {
        cx.scene.evals.align = a;
        cx.scene.evals.zoom = None;
    }

    // Right side actions: Hide, Open in Compare, Inspect Failed Rollouts.
    if bar
        .chip(Side::Right, "eval_hide", Spans::new("Hide (h)", font::tick(), t.ink_secondary), false)
        .is_some_and(|b| b.clicked())
    {
        cx.scene.evals.drawer = false;
    }
    bar.gap(Side::Right, 6.0);
    if bar
        .chip(Side::Right, "eval_compare", Spans::new("Open in Compare →", font::tick(), t.ink_primary), false)
        .is_some_and(|b| b.clicked())
    {
        let mut names = vec![];
        for rref in &cx.scene.evals.runs {
            if !names.contains(&rref.name) && names.len() < compare::MOST {
                names.push(rref.name.clone());
            }
        }
        if names.len() >= 2 {
            cx.scene.compare.runs = names;
            cx.scene.compare.align = align_now;
            cx.scene.compare.reset_zoom();
        }
        cx.go(Screen::Compare);
        return;
    }
    if let Some(rl) = rollout_target {
        bar.gap(Side::Right, 6.0);
        if bar
            .chip(
                Side::Right,
                "eval_rollouts",
                Spans::new("Inspect Failed Rollouts →", font::tick(), t.accent_active),
                false,
            )
            .is_some_and(|b| b.clicked())
        {
            cx.scene.select_run(&rl.run);
            if let Some(s) = rl.steps.last().copied() {
                cx.scene.rollouts.open(s);
            }
            cx.scene.rollouts.filter_by(Some(Status::Fail));
            cx.scene.rollouts.filter = env_filter.to_owned();
            cx.go(Screen::Rollouts);
            return;
        }
    }

    let plot_cell = Rect::from_min_max(pos2(r.left(), head.bottom()), r.max);
    draw_progression_plot(cx, ui, m, row, runs, plot_cell);
}

fn rollout_env_filter(metric: &str) -> &'static str {
    let lower = metric.to_ascii_lowercase();
    if lower.contains("math_500") {
        "math-500"
    } else if lower.contains("gsm8k") {
        "gsm-hard"
    } else if lower.contains("humaneval") || lower.contains("mbpp") || lower.contains("programing_languages") {
        "code_v2"
    } else {
        ""
    }
}

fn draw_progression_plot(
    cx: &mut Cx<'_>,
    ui: &mut Ui,
    m: &EvalMatrix,
    row: &EvalRow,
    runs: &[Arc<RunDetail>],
    cell: Rect,
) {
    let t = cx.t;
    let axis = Axis::new(cx.scene.evals.align, runs);
    let view = cx.scene.evals.zoom.map(|v| v.clamp(axis.full)).unwrap_or(axis.home);
    let painter = ui.painter_at(cell);
    let axes = Axes { rect: paint::snap_rect(&painter, plot::area(cell)), v: view };
    let resp = ui.interact(axes.rect, ui.scope_id().with(("eval_prog", &row.metric)), Sense::click_and_drag());

    let hover = ui.rect_contains_pointer(axes.rect).then(|| ui.input(|i| i.pointer.interact_pos())).flatten();
    cx.scene.point_at(hover.map(|p| axes.step(p.x)));

    paint::hline(&painter, cell.left()..=cell.right(), cell.top() + size::PLOT_HEADER, t.hairline);
    plot::x_ticks(&painter, t, axes, cell, 0.0, axis.ticks(view, 6));
    vline(&painter, axes.rect.left() - 1.0, axes.rect.y_range().into(), t.hairline);
    paint::hline(&painter, axes.rect.left()..=axes.rect.right(), axes.rect.bottom(), t.hairline);

    let strips: Vec<Option<Arc<Strip>>> =
        (0..m.columns.len()).map(|i| cx.session.eval_focus_strip(cx.scene, i, &row.metric)).collect();
    let name = Spans::new(&row.metric, font::mono(), t.ink_primary);
    if strips.iter().all(Option::is_none) {
        let note = if cx.session.is_loading() { "fetching…" } else { "no step history" };
        plot::title(&painter, t, cell, None, name, &[], Some(note));
        return;
    }

    let mut range: Option<YRange> = None;
    for (i, s) in strips.iter().enumerate() {
        let Some(s) = s else { continue };
        let own = axis.own(i, view);
        if s.visible(own).is_empty() {
            continue;
        }
        let y = YRange::of(s, own, true, false);
        range = Some(match range {
            Some(r) => {
                YRange { lo: r.lo.min(y.lo), hi: r.hi.max(y.hi), nonnegative: r.nonnegative && y.nonnegative, ..r }
            }
            None => y,
        });
    }
    let range = range.unwrap_or(YRange { lo: 0.0, hi: 1.0, above: vec![], nonnegative: true });
    let y = |v: f64| axes.rect.bottom() - range.fraction(v) as f32 * axes.rect.height();
    let (values, apart) = range.ticks(4);
    plot::y_axis(&painter, t, axes.rect, cell.left(), values.into_iter().map(|v| (y(v), tick_label(v, apart))));

    let plot_p = ui.painter_at(axes.rect);
    if let Some(f) = axis.fork
        && view.contains(f as f64)
    {
        let x = axes.x(f as f64);
        let yr = axes.rect.y_range().into();
        if axis.align == Align::Fork {
            vline(&plot_p, x, yr, t.annotation_cyan);
        } else {
            paint::vdash(&plot_p, x, yr, 2.0, 2.0, t.annotation_cyan);
        }
        let lbl = if axis.align == Align::Fork { "Δ=0".into() } else { format!("fork@{}", axis.read(f as f64)) };
        place(
            &plot_p,
            Rect::from_min_size(pos2(x + 4.0, axes.rect.top() + 3.0), vec2(80.0, 12.0)),
            Align2::LEFT_TOP,
            Spans::new(lbl, font::tick(), t.annotation_cyan),
        );
    }

    let ppp = ui.ctx().pixels_per_point();
    for (i, s) in strips.iter().enumerate() {
        let Some(s) = s else { continue };
        let color = t.series[i % 8];
        let strokes = vec![
            Curve { shape: CurveShape::Fill, vertices: None, color: t.band_fill(i, true), spike: color, width: 0.0 },
            Curve { shape: CurveShape::Line, vertices: None, color, spike: color, width: 1.5 * ppp },
        ];
        ui.painter().add(Callback::new_paint_callback(
            axes.rect,
            Curves {
                id: Curves::place(ui, ("eval_curve", i)),
                frame: cx.frame,
                policy: cx.scene.compute,
                repeat: cx.repeat,
                source: Source::Band(s.clone()),
                viewport: axis.own(i, view),
                range: (range.lo, range.hi),
                size: [axes.rect.width() * ppp, axes.rect.height() * ppp],
                strokes,
            },
        ));
    }

    // Draw point dots + cyan ◆ diamonds for `11-avg` checkpoint-average columns.
    for (i, s) in strips.iter().enumerate() {
        let Some(s) = s else { continue };
        let shown = s.visible(axis.own(i, view));
        if !shown.is_empty() && axes.rect.width() / shown.len() as f32 > 12.0 {
            for pt in s.rows[shown].iter().filter(|r| r.median.is_finite()) {
                let x = axes.x(axis.place(i, center(pt.bucket, s.width)));
                plot_p.circle_filled(pos2(x, y(pt.median)), 1.75, t.series[i % 8]);
            }
        }
        if let Some(col) = m.columns.get(i)
            && let Some(avg_step) = col.avg_step
            && view.contains(axis.place(i, avg_step as f64))
            && let Some(val) = s.at(avg_step as f64).map(|r| r.median).filter(|v| v.is_finite())
        {
            let px = axes.x(axis.place(i, avg_step as f64));
            let py = y(val);
            paint::diamond(&plot_p, pos2(px, py), 8.0, t.annotation_cyan);
        }
    }

    plot::draw_brush(cx, &plot_p, axes, resp.dragged());

    // Header readout with A/B/C values + B−A delta.
    let mut slots = vec![];
    let at = cx
        .scene
        .cursor
        .filter(|s| view.contains(*s))
        .or_else(|| m.columns.first().and_then(|c| c.step).map(|s| axis.place(0, s as f64)));
    if let Some(at) = at {
        slots.push(Slot { label: "", chars: axis.widest(), text: axis.read(at), color: t.ink_primary, swatch: None });
        let mut vals: Vec<Option<f64>> = Vec::with_capacity(strips.len());
        for (i, s) in strips.iter().enumerate() {
            let v = s.as_deref().and_then(|s| s.at(axis.own_step(i, at))).map(|r| r.median).filter(|v| v.is_finite());
            vals.push(v);
            let txt = v.map_or_else(|| "—".into(), |v| format_score(v, row.goal));
            slots.push(Slot {
                label: ["A ", "B ", "C ", "D ", "E ", "F "][i % 6],
                chars: txt.len().max(6),
                text: txt,
                color: if v.is_some() { t.ink_primary } else { t.ink_muted },
                swatch: Some(t.series[i % 8]),
            });
        }
        if let (Some(Some(a)), Some(Some(b))) = (vals.first(), vals.get(1)) {
            let d = b - a;
            let ink = match compare::improves(row.goal, d) {
                Some(true) => t.healthy_green,
                Some(false) => t.nan_vermilion,
                None => t.ink_secondary,
            };
            let txt = format_delta(d, Some(*a), row.goal);
            slots.push(Slot { label: "B−A ", chars: txt.len().max(6), text: txt, color: ink, swatch: None });
        }
    }
    plot::title(&painter, t, cell, None, name, &slots, None);

    for mv in plot::moves(cx, ui, &resp, axes) {
        match mv {
            Move::Zoom(step, factor) => cx.scene.evals.zoom = Some(view.zoom(step, factor, axis.full)),
            Move::Pan(steps) => cx.scene.evals.zoom = Some(view.pan(steps, axis.full)),
            Move::To(v) => cx.scene.evals.zoom = Some(v.clamp(axis.full)),
            Move::Reset => cx.scene.evals.reset_zoom(),
        }
    }
}

// ----------------------------------------------------------------------------------------- footer

pub fn footer(cx: &mut Cx<'_>, bar: &mut Bar<'_>) {
    let t = cx.t;
    let mono = |s: String, c| Spans::new(s, font::footer(), c);
    let pair = |k: &str, v: String| mono(k.into(), t.ink_muted).then(v, font::footer(), t.ink_primary);
    let Some(m) = cx.session.eval_matrix(cx.scene) else {
        bar.text(Side::Left, mono("evals=…".into(), t.ink_muted));
        return;
    };
    bar.text(Side::Left, pair("evals=", m.rows.len().to_string()));
    if let Some(base) = m.columns.first() {
        bar.separator(Side::Left);
        bar.text(Side::Left, pair("base=", base.tag.clone()));
    }
    if let Some(best_i) = m.best_column() {
        bar.separator(Side::Left);
        let col = &m.columns[best_i];
        let sc = &m.scorecards[best_i];
        let mut s = pair("best=", col.tag.clone()).then(
            format!(" ({}", format_z(sc.mean_z_delta)),
            font::footer(),
            if sc.mean_z_delta >= 0.0 { t.healthy_green } else { t.nan_vermilion },
        );
        if sc.hash_drifts > 0 {
            s = s.then(format!(", {} hash drift ⚠", sc.hash_drifts), font::footer(), t.nan_vermilion);
        }
        s = s.then(")", font::footer(), t.ink_muted);
        bar.text(Side::Left, s);
    }
    bar.separator(Side::Left);
    if bar
        .chip(Side::Left, "copy_eval_tsv", Spans::new("Copy TSV", font::footer(), t.ink_secondary), false)
        .is_some_and(|b| b.clicked())
    {
        bar.ui.ctx().copy_text(m.to_tsv());
        cx.local.toast = Some(("TSV copied".into(), cx.time + 1.5));
    }
    bar.gap(Side::Left, 4.0);
    if bar
        .chip(Side::Left, "copy_eval_mcp", Spans::new("Copy MCP", font::footer(), t.ink_secondary), false)
        .is_some_and(|b| b.clicked())
    {
        let snaps = cx.session.eval_snapshots(cx.scene);
        bar.ui.ctx().copy_text(m.mcp_command(cx.scene.project.as_deref(), snaps.as_deref()));
        cx.local.toast = Some(("MCP call copied".into(), cx.time + 1.5));
    }
}

fn square(left: f32, middle: f32) -> Rect {
    Rect::from_center_size(pos2(left + 3.0, middle), vec2(6.0, 6.0))
}
