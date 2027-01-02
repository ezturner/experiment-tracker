//! Screen 5: how long every rank took for a step, in one strip, and what the slowest one did differently.

use crate::{
    app::{Cx, Menu},
    chrome,
    paint::{self, Bar, Side, Spans, place},
    theme::{WireframeTheme, font, size},
};
use eframe::egui::{
    self, Align2, Color32, CursorIcon, Frame, Mesh, Rect, Sense, Shape, Stroke, StrokeKind, Ui, pos2, vec2,
};
use egui_extras::{Column, TableBuilder};
use trk_core::trace::{Category, Flame, FlameNode, Pick, TraceSummary, gpu};
use trk_viz_data::{Of, encode};
use trk_viz_scene::{
    format,
    link::Screen,
    traces::{self, Heat, Lane, Outlier},
};
use web_time::Instant;

const SELECTORS: f32 = 26.0;
const DIAGNOSIS: f32 = 22.0;
const TITLE: f32 = 18.0;
const LEGEND: f32 = 16.0;
/// Room for `T g07` left of the bars.
const GUTTER: f32 = 44.0;
/// Room for `▲ 842ms (+36.2%)` right of the longest bar.
const MARGIN: f32 = 124.0;
/// Height of one level of the flame graph. A tall one has more lines: the difference, then both times.
const LEVEL: [f32; 2] = [20.0, 56.0];
const TWO_LINES: f32 = 32.0;
const THREE_LINES: f32 = 48.0;

pub fn show(cx: &mut Cx<'_>, ui: &mut Ui) {
    let t = cx.t;
    if cx.session.detail().is_none() {
        return chrome::missing_run(cx, ui);
    }
    chrome::stand_in(cx, ui, "profiles");
    egui::CentralPanel::default().frame(Frame::new().fill(t.bg_canvas)).show(ui, |ui| {
        let all = ui.max_rect();
        let top = Rect::from_min_size(all.min, vec2(all.width(), SELECTORS + DIAGNOSIS));
        ui.painter().rect_filled(top, 0.0, t.bg_panel);
        let row = |y: f32, h: f32| Rect::from_min_size(all.min + vec2(0.0, y), vec2(all.width(), h));
        let s = cx.session.profile().cloned();
        let f = cx.session.flame().cloned();
        selectors(cx, ui, s.as_deref(), row(0.0, SELECTORS));
        paint::hline(ui.painter(), all.x_range().into(), top.bottom() - 1.0, t.hairline);
        let (Some(s), Some(f)) = (s, f) else {
            return chrome::missing_files(cx, ui, Rect::from_min_max(row(SELECTORS, 0.0).min, all.max));
        };
        diagnosis(cx, ui, &s, &f, row(SELECTORS, DIAGNOSIS));

        let start = Instant::now();
        let height = (0.24 * all.height()).clamp(130.0, 180.0).round();
        let strip_area = row(top.height(), height);
        strip(cx, ui, &s, strip_area);
        paint::hline(ui.painter(), all.x_range().into(), strip_area.bottom() - 1.0, t.hairline);
        let below = Rect::from_min_max(pos2(all.left(), strip_area.bottom()), all.max);
        let side = if cx.scene.traces.table { (0.28 * all.width()).clamp(260.0, 360.0).round() } else { 0.0 };
        flame(cx, ui, &f, Rect::from_min_max(below.min, pos2(below.right() - side, below.bottom())));
        if side > 0.0 {
            let r = Rect::from_min_max(pos2(below.right() - side, below.top()), below.max);
            table(cx, ui, &f, r);
            paint::vline(ui.painter(), r.left(), r.y_range().into(), t.hairline);
        }
        cx.local.laid_out(start, cx.time);
    });
}

/// Keys of this screen.
pub fn keys(cx: &mut Cx<'_>, ctx: &egui::Context) {
    let pressed = |k| ctx.input_mut(|i| i.consume_key(egui::Modifiers::NONE, k));
    let s = &mut cx.scene.traces;
    if pressed(egui::Key::F) {
        s.absolute = !s.absolute;
    }
    if pressed(egui::Key::CloseBracket) {
        s.table = !s.table;
    }
    if pressed(egui::Key::P) {
        perfetto(cx);
    }
}

/// Step and rank of the target.
fn target(cx: &Cx<'_>) -> Option<(i64, i32)> {
    let s = cx.session.profile()?;
    Some((s.step, traces::rank_of(cx.scene.traces.target, s)?))
}

/// Opens the target's calls in Perfetto, through a page of the server that fetches them.
pub fn perfetto(cx: &mut Cx<'_>) {
    let Some((step, rank)) = target(cx) else { return };
    let (Some(project), Some(run)) = (&cx.scene.project, &cx.scene.run) else { return };
    if (cx.local.page)(&format!("/perfetto?project={}&run={}&step={step}&rank={rank}", encode(project), encode(run))) {
        cx.toast(format!("{} opens in a new tab", gpu(rank)));
    } else {
        save(cx);
    }
}

/// Saves the target's calls as a file that Perfetto and chrome://tracing open.
pub fn save(cx: &mut Cx<'_>) {
    if let Some((step, rank)) = target(cx) {
        cx.session.fetch(cx.scene, Of::Perfetto { step, rank });
    }
}

// ------------------------------------------------------------------------------------ the top rows

fn selectors(cx: &mut Cx<'_>, ui: &mut Ui, s: Option<&TraceSummary>, r: Rect) {
    let t = cx.t;
    let Some(d) = cx.session.detail().cloned() else { return };
    let mut bar = Bar::new(ui, t, r);
    let word = |s: &str| Spans::new(s, font::ui(), t.ink_muted);
    let choice = |s: String| Spans::new(s, font::mono(), t.ink_primary).then(" ▾", font::mono(), t.ink_muted);
    let focus = std::mem::take(&mut cx.local.focus_filter);
    let id = egui::Id::unique("span filter");
    if bar.room() > 760.0 {
        bar.input(Side::Right, id, 190.0, &mut cx.scene.traces.filter, "/ filter spans…", focus);
    }
    let step = cx.scene.traces.step_of(&d.traces);
    let info = d.traces.iter().find(|x| Some(x.step) == step);
    let title = match (info, step) {
        (Some(i), _) => traces::title(i),
        (None, Some(s)) => format!("step {}", format::steps(s)),
        _ => "—".into(),
    };
    bar.text(Side::Left, word("Trace: "));
    let mut open = None;
    if let Some(b) = bar.chip(Side::Left, "trace", choice(title), cx.local.menu.is_some_and(|m| m.0 == Menu::Step)) {
        open = open.or(b.clicked().then_some((Menu::Step, b.rect.left_bottom())));
    }
    let ms = |label: &str, ms: Option<f64>| ms.map_or(label.to_owned(), |v| format!("{label} {v:.0}ms"));
    let label = |p: Pick| match (p, s) {
        (Pick::Rank(r), _) => gpu(r),
        (Pick::Slowest, Some(s)) => gpu(s.straggler_rank),
        (Pick::Slowest, None) => "slowest".into(),
        (Pick::Median, _) => "median".into(),
    };
    let took = |p: Pick| {
        let s = s?;
        let Some(rank) = traces::rank_of(p, s) else { return Some(s.p50_ms) };
        s.ranks.iter().find(|r| r.facts.rank == rank).map(|r| r.took_ms())
    };
    let eff_ref_step = step.and_then(|st| cx.scene.traces.effective_ref_step(st));
    let (ref_label, ref_value) = match eff_ref_step {
        Some(rs) => {
            let v = if cx.scene.traces.reference == Pick::Median {
                d.traces.iter().find(|t| t.step == rs).map(|t| t.p50_ms)
            } else {
                cx.session.flame().map(|f| f.ref_ms)
            };
            (format!("{}@{}", label(cx.scene.traces.reference), format::steps(rs)), v)
        }
        None => (label(cx.scene.traces.reference), took(cx.scene.traces.reference)),
    };
    for (name, id, text_label, value, menu) in [
        ("Tgt: ", "target", label(cx.scene.traces.target), took(cx.scene.traces.target), Menu::Target),
        ("Ref: ", "ref", ref_label, ref_value, Menu::Reference),
    ] {
        bar.gap(Side::Left, 10.0);
        bar.text(Side::Left, word(name));
        if let Some(b) =
            bar.chip(Side::Left, id, choice(ms(&text_label, value)), cx.local.menu.is_some_and(|m| m.0 == menu))
        {
            open = open.or(b.clicked().then_some((menu, b.rect.left_bottom())));
        }
    }
    if let Some((menu, at)) = open {
        cx.local.open_menu(menu, at);
    }

    // The list below whichever of the three is open.
    let Some((menu, at)) = cx.local.menu else { return };
    let row = |r: &trk_core::trace::RankTime, p50: f64| {
        (format!("{}  {:.1}ms", r.label, r.took_ms()), format!("{:+.1}%", 100.0 * (r.took_ms() / p50 - 1.0)))
    };
    type MenuRow = (String, String);
    type RefChoice = (Pick, Option<i64>);
    let (items, picks): (Vec<MenuRow>, Vec<RefChoice>) = match (menu, s) {
        (Menu::Step, _) => {
            let line = |i: &trk_core::trace::TraceInfo| {
                let note = format!("{} {:+.1}%", gpu(i.straggler_rank), traces::spread(i));
                let from = if i.run == d.run.name { String::new() } else { format!("  ({})", i.run) };
                (format!("{}{from}", traces::title(i)), note)
            };
            let items: Vec<_> = d.traces.iter().rev().take(20).map(line).collect();
            if let Some(i) = cx.menu(ui, at, 470.0, &items) {
                cx.scene.traces.open(d.traces[d.traces.len() - 1 - i].step);
            }
            return;
        }
        (Menu::Target, Some(s)) => {
            let order = traces::order(s, true);
            let slowest = order
                .iter()
                .take(12)
                .map(|i| (row(&s.ranks[*i], s.p50_ms), (Pick::Rank(s.ranks[*i].facts.rank), None)));
            let auto = (("slowest rank".into(), "auto".into()), (Pick::Slowest, None));
            std::iter::once(auto).chain(slowest).unzip()
        }
        (Menu::Reference, Some(s)) => {
            let order = traces::order(s, true);
            let mut pairs: Vec<(MenuRow, RefChoice)> =
                vec![(("median of all ranks".into(), "same step".into()), (Pick::Median, None))];
            // Cross-step baselines (median at other profiled steps).
            for info in d.traces.iter().rev().filter(|t| t.step != s.step).take(12) {
                let lbl = format!("median @ step {}", format::steps(info.step));
                let note = format!("p50 {:.0}ms", info.p50_ms);
                pairs.push(((lbl, note), (Pick::Median, Some(info.step))));
            }
            for i in order.iter().rev().take(12) {
                pairs.push((row(&s.ranks[*i], s.p50_ms), (Pick::Rank(s.ranks[*i].facts.rank), None)));
            }
            pairs.into_iter().unzip()
        }
        _ => return,
    };
    if let Some(i) = cx.menu(ui, at, 270.0, &items) {
        let now = &mut cx.scene.traces;
        match menu {
            Menu::Target => now.compare(picks[i].0, now.reference),
            _ => now.compare_step(now.target, picks[i].0, picks[i].1),
        }
    }
}

fn diagnosis(cx: &mut Cx<'_>, ui: &mut Ui, s: &TraceSummary, f: &Flame, r: Rect) {
    let t = cx.t;
    let mono = |s: &str, c| Spans::new(s, font::mono(), c);
    let mut bar = Bar::new(ui, t, r.expand2(vec2(0.0, 2.0)));
    // The hand-off first: it is there however little room there is.
    let button = mono("Open ", t.ink_secondary).then(&f.target, font::mono(), t.ink_primary).then(
        " in Perfetto →",
        font::mono(),
        t.ink_secondary,
    );
    if bar.chip(Side::Right, "perfetto", button, false).is_some_and(|b| {
        b.on_hover_text("open this rank's calls in ui.perfetto.dev; they stay on this computer (p)").clicked()
    }) {
        perfetto(cx);
    }
    bar.gap(Side::Right, 6.0);
    if bar.chip(Side::Right, "json", mono("↓ JSON", t.ink_secondary), false).is_some_and(|b| {
        b.on_hover_text("save this rank's calls as Chrome Trace Event JSON, which Perfetto opens").clicked()
    }) {
        save(cx);
    }
    bar.gap(Side::Right, 6.0);
    let now = cx.scene.traces.absolute;
    let label = |on: bool, name: &str| {
        (on, Spans::new(name, font::small(), if on == now { t.ink_primary } else { t.ink_secondary }))
    };
    if let Some(v) = bar.segments(Side::Right, "coloring", &[label(false, "Diff"), label(true, "Abs")], |v| v == now) {
        cx.scene.traces.absolute = v;
    }
    bar.gap(Side::Right, 10.0);
    bar.apart = 6.0;
    let d = traces::diagnose(f);
    bar.text(
        Side::Left,
        mono("Δ work ", t.ink_muted).then(&d.delta, font::mono(), if d.slow { t.spike_amber } else { t.ink_primary }),
    );
    bar.separator(Side::Left);
    let target = traces::rank_of(cx.scene.traces.target, s).and_then(|r| s.ranks.iter().find(|x| x.facts.rank == r));
    if d.causes.is_empty() {
        let calm = (s.p99_ms - s.p50_ms).abs();
        let text = if d.slow {
            "spread over many calls".into()
        } else if target.is_some_and(|r| traces::outlier(r.took_ms(), s.p50_ms) != Outlier::No) {
            "slow without more work: it waited, or did less at once".into()
        } else {
            format!("balanced: p99 is {calm:.1}ms from the median")
        };
        bar.text(Side::Left, mono(&text, t.ink_secondary));
    } else {
        bar.text(Side::Left, mono(&d.causes.join(" · "), t.spike_amber));
    }
    if let Some(heat) = target.and_then(traces::heat) {
        bar.separator(Side::Left);
        bar.text(Side::Left, mono(&heat, t.nan_vermilion));
    }
    // A calm step on screen, and one that was not: say where to look.
    let detail = cx.session.detail().cloned();
    if let Some(i) = detail.as_ref().and_then(|d| traces::suspicious(d, s.step)) {
        bar.separator(Side::Left);
        let text = format!("step {}: {} {:+.0}% →", format::steps(i.step), gpu(i.straggler_rank), traces::spread(i));
        if bar.button(Side::Left, "suspicious", mono(&text, t.annotation_cyan)).is_some_and(|b| b.clicked()) {
            cx.scene.traces.open(i.step);
        }
    }
}

// ------------------------------------------------------------------------------------- rank strip

fn color(t: &WireframeTheme, c: Category) -> Color32 {
    let share = match c {
        Category::Compute => 0.65,
        Category::Comm | Category::Io => 0.80,
        Category::Ckpt => 0.50,
    };
    t.alpha(traces::series(c).map_or(t.ink_muted, |i| t.series[i]), share)
}

fn cap(t: &WireframeTheme, o: Outlier) -> Option<Color32> {
    match o {
        Outlier::No => None,
        Outlier::Slow => Some(t.spike_amber),
        Outlier::Bad => Some(t.nan_vermilion),
    }
}

fn strip(cx: &mut Cx<'_>, ui: &mut Ui, s: &TraceSummary, r: Rect) {
    let t = cx.t;
    let head = Rect::from_min_size(r.min, vec2(r.width(), TITLE));
    let slowest = s.ranks.iter().find(|x| x.facts.rank == s.straggler_rank);
    let mut bar = Bar::new(ui, t, head.expand2(vec2(0.0, 2.0)));
    let by = cx.scene.traces.slowest_first;
    let item = |v: bool, name: &str| {
        (v, Spans::new(name, font::small(), if v == by { t.ink_primary } else { t.ink_secondary }))
    };
    if let Some(v) = bar.segments(Side::Right, "order", &[item(false, "Rank"), item(true, "Slowest ↓")], |v| v == by)
    {
        cx.scene.traces.slowest_first = v;
    }
    bar.text(Side::Right, Spans::new("Sort: ", font::small(), t.ink_muted));
    let mut bar = Bar::new(ui, t, Rect::from_min_max(head.min, pos2(head.right() - 160.0, head.bottom())));
    bar.text(Side::Left, Spans::new("RANK DURATION STRIP", font::small(), t.ink_primary));
    bar.gap(Side::Left, 6.0);
    bar.text(Side::Left, Spans::new(traces::measure(s.ranked_by), font::tick(), t.ink_secondary));
    bar.gap(Side::Left, 8.0);
    let facts = [("p50=", s.p50_ms, None), ("p99=", s.p99_ms, None), ("max=", 0.0, slowest)];
    for (name, ms, rank) in facts {
        let value = rank.map_or(format!("{ms:.0}ms"), |r| r.label.clone());
        let ink = rank.and_then(|r| cap(t, traces::outlier(r.took_ms(), s.p50_ms))).unwrap_or(t.ink_primary);
        bar.text(Side::Left, Spans::new(name, font::tick(), t.ink_muted).then(value, font::tick(), ink));
        bar.gap(Side::Left, 8.0);
    }
    let hint = format!("{} GPUs · click = Target, Shift+click = Ref", format::steps(s.ranks.len() as i64));
    bar.text(Side::Left, Spans::new(hint, font::small(), t.ink_muted));

    let legend = Rect::from_min_size(pos2(r.left() + GUTTER, head.bottom()), vec2(r.width() - GUTTER, LEGEND));
    let mut x = legend.left();
    for (c, name) in Category::ALL.into_iter().zip(["Compute", "NCCL Comm", "Dataloader/H2D", "Ckpt/Idle"]) {
        let swatch = Rect::from_min_size(pos2(x, legend.center().y - 4.0), vec2(8.0, 8.0));
        ui.painter().rect_filled(swatch, 0.0, color(t, c));
        let text = Rect::from_min_max(pos2(x + 12.0, legend.top()), legend.max);
        x = place(ui.painter(), text, Align2::LEFT_CENTER, Spans::new(name, font::tick(), t.ink_secondary)).right()
            + 12.0;
    }
    let area = Rect::from_min_max(pos2(r.left() + GUTTER, legend.bottom()), r.max - vec2(0.0, 2.0));
    let order = traces::order(s, by);
    let at = |p: Pick| traces::rank_of(p, s).and_then(|r| s.ranks.iter().position(|x| x.facts.rank == r));
    let chosen = [at(cx.scene.traces.target), at(cx.scene.traces.reference)];
    let wanted: Vec<usize> = chosen.into_iter().flatten().collect();
    let max = s.ranks.iter().map(|x| x.took_ms()).fold(1e-9, f64::max);
    let hover = match traces::bars(&order, s, &wanted, area.height()) {
        Some(lanes) => bars(cx, ui, s, &lanes, chosen, area, x, max),
        None => columns(cx, ui, s, &traces::columns(&order, s, !by, area.width() - 70.0), chosen, area, max),
    };
    let Some(rank) = hover else { return };
    ui.ctx().set_cursor_icon(CursorIcon::PointingHand);
    let text = Spans::new(traces::describe(&s.ranks[rank], s.p50_ms), font::mono(), t.ink_primary);
    let width = text.clone().galley(ui.painter()).size().x + 18.0;
    if let Some(p) = ui.input(|i| i.pointer.hover_pos()) {
        let at = pos2(p.x + 14.0, if p.y + 40.0 > area.bottom() { p.y - 34.0 } else { p.y + 12.0 });
        paint::popover(ui, t, ui.scope_id().with("rank"), at, vec2(width, 22.0), |ui, r| {
            place(ui.painter(), r.expand2(vec2(2.0, 4.0)), Align2::LEFT_CENTER, text);
        });
    }
    if ui.input(|i| i.pointer.primary_clicked()) {
        let pick = Pick::Rank(s.ranks[rank].facts.rank);
        let now = &mut cx.scene.traces;
        if ui.input(|i| i.modifiers.shift) {
            now.compare(now.target, pick);
        } else {
            now.compare(pick, now.reference);
        }
    }
}

/// `g07`, or `g007` where ranks have three digits.
fn short(rank: i32, ranks: usize) -> String {
    if ranks > 100 { format!("g{rank:03}") } else { format!("g{rank:02}") }
}

/// Returns the rank under the pointer.
#[expect(clippy::too_many_arguments)]
fn bars(
    cx: &Cx<'_>,
    ui: &Ui,
    s: &TraceSummary,
    lanes: &[Lane],
    chosen: [Option<usize>; 2],
    r: Rect,
    legend: f32,
    max: f64,
) -> Option<usize> {
    let t = cx.t;
    let p = ui.painter();
    let over = pointer(ui, Rect::from_min_max(pos2(r.left() - GUTTER, r.top()), r.max));
    let hover = over.and_then(|at| traces::lane_at(lanes, at.y - r.top()));
    let x = |ms: f64| r.left() + (r.width() - MARGIN) * (ms / max) as f32;
    let mut mesh = Mesh::default();
    for (i, l) in lanes.iter().enumerate() {
        let rank = &s.ranks[l.rank];
        // Too many for gaps between them: every other one a little fainter, and they stay 64 bars.
        let shade = if lanes.len() > 32 && i % 2 == 1 { 0.84 } else { 1.0 };
        let (top, bottom) = (r.top() + l.at, r.top() + l.at + l.thick);
        let rect = |a: f32, b: f32| paint::snap_rect(p, Rect::from_min_max(pos2(a, top), pos2(b, bottom)));
        if hover == Some(l.rank) || chosen.contains(&Some(l.rank)) {
            mesh.add_colored_rect(rect(r.left(), r.right()).expand2(vec2(0.0, 1.0)), t.bg_selected);
        }
        let mut from = 0.0;
        for (c, ms) in Category::ALL.into_iter().zip(rank.bar()) {
            mesh.add_colored_rect(rect(x(from), x(from + ms)), t.alpha(color(t, c), shade));
            from += ms;
        }
        if let Some(c) = cap(t, traces::outlier(rank.took_ms(), s.p50_ms)) {
            mesh.add_colored_rect(rect(x(from), x(from) + 2.0), c);
        }
    }
    p.add(Shape::mesh(mesh));
    // Each label on the outer side of its line, so the two never meet.
    let line = r.top() - LEGEND;
    for (name, ms, side, ink) in [
        ("p50", s.p50_ms, Align2::RIGHT_CENTER, t.ink_primary),
        ("p99", s.p99_ms, Align2::LEFT_CENTER, t.ink_secondary),
    ] {
        let at = x(ms);
        paint::vdash(p, at, line + 2.0..=r.bottom(), 3.0, 2.0, t.alpha(ink, 0.75));
        let text = Spans::new(format!("{name} {ms:.0}ms"), font::tick(), ink);
        let room = if side == Align2::RIGHT_CENTER {
            Rect::from_min_max(pos2(legend, line), pos2(at - 4.0, r.top()))
        } else {
            Rect::from_min_max(pos2(at + 4.0, line), pos2(r.right(), r.top()))
        };
        if room.width() > 62.0 {
            place(p, room, side, text);
        }
    }
    // Names of the two chosen ranks, then of the outliers, then as many others as fit.
    let mut taken: Vec<f32> = vec![];
    let mut free = |y: f32| {
        let ok = taken.iter().all(|t| (t - y).abs() >= 11.0);
        if ok {
            taken.push(y);
        }
        ok
    };
    let first = |l: &&Lane| {
        let rank = s.ranks[l.rank].facts.rank;
        let slow = traces::outlier(s.ranks[l.rank].took_ms(), s.p50_ms) != Outlier::No;
        match chosen.iter().position(|c| *c == Some(l.rank)) {
            Some(i) => i,
            None if hover == Some(l.rank) => 2,
            None if slow => 3,
            None if rank % 8 == 0 => 4,
            None => 5,
        }
    };
    let mut names: Vec<&Lane> = lanes.iter().filter(|l| l.thick >= 11.0 || first(l) < 5).collect();
    names.sort_by_key(first);
    for l in names {
        let rank = &s.ranks[l.rank];
        let y = r.top() + l.at + l.thick / 2.0;
        if !free(y) {
            continue;
        }
        let role = chosen.iter().position(|c| *c == Some(l.rank));
        let slow = cap(t, traces::outlier(rank.took_ms(), s.p50_ms));
        let ink = slow.unwrap_or(if role.is_some() || hover == Some(l.rank) { t.ink_primary } else { t.ink_muted });
        let sign = match role {
            Some(0) => Spans::new("T ", font::tick(), t.accent_active),
            Some(_) => Spans::new("R ", font::tick(), t.annotation_cyan),
            None => Spans::default(),
        };
        let name = Rect::from_min_max(pos2(r.left() - GUTTER, y - 7.0), pos2(r.left() - 5.0, y + 7.0));
        place(p, name, Align2::RIGHT_CENTER, sign.then(short(rank.facts.rank, s.ranks.len()), font::tick(), ink));
        if let Some(c) = slow.or(role.filter(|i| *i == 0).map(|_| t.ink_primary)) {
            let sign = if slow.is_some() { "▲ " } else { "" };
            let text = format!("{sign}{:.0}ms ({:+.1}%)", rank.took_ms(), 100.0 * (rank.took_ms() / s.p50_ms - 1.0));
            // Past the line of the 99th percentile, which often ends where the bar does.
            let from = x(rank.took_ms()).max(x(s.p99_ms)) + 7.0;
            let at = Rect::from_min_max(pos2(from, y - 7.0), pos2(r.right(), y + 7.0));
            place(p, at, Align2::LEFT_CENTER, Spans::new(text, font::tick(), c));
        }
    }
    hover
}

fn columns(
    cx: &Cx<'_>,
    ui: &Ui,
    s: &TraceSummary,
    c: &traces::Columns,
    chosen: [Option<usize>; 2],
    r: Rect,
    max: f64,
) -> Option<usize> {
    let t = cx.t;
    let p = ui.painter();
    // Ticks below, and a line for the marks of the chosen ranks between them and the columns.
    let plot = Rect::from_min_max(r.min, pos2(r.left() + c.width, r.bottom() - 17.0));
    let over = pointer(ui, Rect::from_min_max(plot.min, pos2(plot.right(), r.bottom())));
    let hover = over.and_then(|at| traces::lane_at(&c.lanes, at.x - plot.left()));
    let y = |ms: f64| plot.bottom() - (plot.height() - 4.0) * (ms / max) as f32;
    let mut mesh = Mesh::default();
    for l in &c.lanes {
        let rank = &s.ranks[l.rank];
        let (left, right) = (plot.left() + l.at, plot.left() + l.at + l.thick);
        let rect = |a: f32, b: f32| paint::snap_rect(p, Rect::from_min_max(pos2(left, a), pos2(right, b)));
        if hover == Some(l.rank) {
            mesh.add_colored_rect(rect(plot.top(), plot.bottom()).expand2(vec2(1.0, 0.0)), t.hairline_strong);
        }
        let mut from = 0.0;
        for (c, ms) in Category::ALL.into_iter().zip(rank.bar()) {
            mesh.add_colored_rect(rect(y(from + ms), y(from)), color(t, c));
            from += ms;
        }
        if let Some(c) = cap(t, traces::outlier(rank.took_ms(), s.p50_ms)) {
            mesh.add_colored_rect(rect(y(from) - 2.0, y(from)), c);
        }
        if let Some(i) = chosen.iter().position(|c| *c == Some(l.rank)) {
            let c = [t.accent_active, t.annotation_cyan][i];
            mesh.add_colored_rect(rect(plot.bottom() + 1.0, plot.bottom() + 4.0).expand2(vec2(1.0, 0.0)), c);
        }
    }
    p.add(Shape::mesh(mesh));
    for x in &c.nodes {
        paint::vline(p, plot.left() + x, plot.y_range().into(), t.hairline);
    }
    let end = plot.right() + 4.0;
    let (low, high) = (y(s.p50_ms), y(s.p99_ms).min(y(s.p50_ms) - 12.0));
    for (name, ms, at, ink) in [("p50", s.p50_ms, low, t.ink_primary), ("p99", s.p99_ms, high, t.ink_secondary)] {
        let line = y(ms);
        let mut x = plot.left();
        while x < end {
            paint::hline(p, x..=(x + 4.0).min(end), line, t.alpha(ink, 0.75));
            x += 7.0;
        }
        let text = Rect::from_min_max(pos2(end + 2.0, at - 7.0), pos2(r.right(), at + 7.0));
        place(p, text, Align2::LEFT_CENTER, Spans::new(format!("{name} {ms:.0}ms"), font::tick(), ink));
    }
    // One tick per 48 points at least: names of 704 ranks would be a gray smear.
    let mut last = f32::NEG_INFINITY;
    for (i, l) in c.lanes.iter().enumerate() {
        let x = plot.left() + l.at;
        let round = s.ranks[l.rank].facts.rank % 16 == 0 || c.nodes.is_empty();
        if round && x - last >= 48.0 && x + 30.0 < r.right() {
            let at = Rect::from_min_size(pos2(x, plot.bottom() + 4.0), vec2(40.0, 13.0));
            let name = if c.nodes.is_empty() && i > 0 { continue } else { short(s.ranks[l.rank].facts.rank, 1000) };
            place(p, at, Align2::LEFT_CENTER, Spans::new(name, font::tick(), t.ink_muted));
            last = x;
        }
    }
    // The worst one by name, beside its column and above the others.
    if let Some(l) = c.lanes.iter().find(|l| s.ranks[l.rank].facts.rank == s.straggler_rank)
        && let rank = &s.ranks[l.rank]
        && let Some(ink) = cap(t, traces::outlier(rank.took_ms(), s.p50_ms))
    {
        let text =
            format!("▲ {} {:.0}ms ({:+.1}%)", rank.label, rank.took_ms(), 100.0 * (rank.took_ms() / s.p50_ms - 1.0));
        let text = Spans::new(text, font::tick(), ink);
        let width = text.clone().galley(p).size().x + 4.0;
        // Clear of the other slow ranks of its node.
        let slow = |l: &&Lane| y(s.ranks[l.rank].took_ms()) < y(rank.took_ms()) + 14.0;
        let group: Vec<f32> = c.lanes.iter().filter(slow).map(|l| plot.left() + l.at).collect();
        let near = |x: f32| group.iter().any(|g| *g >= x - 3.0 && *g <= x + width);
        let mut x = plot.left() + l.at + l.thick + 5.0;
        while near(x) && x + width < plot.right() {
            x += 3.0;
        }
        if x + width > r.right() || near(x) {
            x = plot.left() + l.at - width - 4.0;
        }
        let y = y(rank.took_ms());
        // The dashed line of the 99th percentile may run right behind it.
        let at = Rect::from_min_size(pos2(x, y - 3.0), vec2(width, 14.0));
        p.rect_filled(at.expand2(vec2(2.0, 0.0)), 0.0, t.bg_canvas);
        place(p, at, Align2::LEFT_CENTER, text);
    }
    hover
}

fn pointer(ui: &Ui, r: Rect) -> Option<egui::Pos2> {
    ui.rect_contains_pointer(r).then(|| ui.input(|i| i.pointer.interact_pos())).flatten()
}

// ------------------------------------------------------------------------------------ flame graph

/// Fill and border of a block in the difference.
fn fill(t: &WireframeTheme, heat: Heat) -> (Color32, Option<Color32>) {
    let between = |[a, b]: [f32; 2], s: f32| a + (b - a) * s;
    match heat {
        Heat::Same => (t.bg_hover, Some(t.hairline)),
        Heat::Slower(s) => (t.alpha(t.spike_amber, between(t.flame_slower, s)), None),
        Heat::Hot(s) => {
            (t.alpha(t.nan_vermilion, between(t.flame_hot, s)), t.flame_hot_border.then_some(t.nan_vermilion))
        }
        Heat::Faster => (t.alpha(t.healthy_green, 0.35), None),
    }
}

fn flame(cx: &mut Cx<'_>, ui: &mut Ui, f: &Flame, r: Rect) {
    let t = cx.t;
    let head = Rect::from_min_size(r.min, vec2(r.width(), TITLE));
    let body = Rect::from_min_max(pos2(r.left() + 4.0, head.bottom() + 1.0), r.max - vec2(4.0, 4.0));
    let state = cx.scene.traces.clone();
    let levels = traces::levels(f);
    let level = (body.height() / (levels as f32 + 0.5)).floor().clamp(LEVEL[0], LEVEL[1]);
    let blocks = traces::blocks(f, state.zoom);
    let rect = |b: &traces::Block| {
        let x = |share: f32| body.left() + share * body.width();
        let y = body.top() + level * b.depth as f32;
        let right = x(b.left + b.width).max(x(b.left) + 1.0);
        let gap = if right - x(b.left) > 3.0 { 1.0 } else { 0.0 };
        paint::snap_rect(ui.painter(), Rect::from_min_max(pos2(x(b.left), y), pos2(right - gap, y + level - 1.0)))
    };
    let over = pointer(ui, body);
    let hover = over.and_then(|p| blocks.iter().find(|b| rect(b).expand2(vec2(0.5, 0.5)).contains(p)));

    let p = ui.painter().with_clip_rect(r);
    let mut mesh = Mesh::default();
    // Each block's lines, top to bottom, with a shorter form where there is one.
    // Half a number is worse than none, so only a name may be cut off.
    let mut texts: Vec<(Rect, Vec<[Option<Spans>; 2]>)> = vec![];
    let mut notes: Vec<(Rect, [Spans; 2])> = vec![];
    for b in &blocks {
        let n = &f.nodes[b.node];
        let at = rect(b);
        let seen = traces::matches(&n.name, &state.filter);
        let dim = |c: Color32| if seen { c } else { t.alpha(c, 0.15) };
        let heat = traces::heat_of(n);
        let flat = !state.absolute && heat == Heat::Same;
        let (inside, border) = if state.absolute { (t.alpha(color(t, n.category), 0.75), None) } else { fill(t, heat) };
        if let Some(border) = border.filter(|_| at.width() > 2.0) {
            mesh.add_colored_rect(at, dim(border));
            mesh.add_colored_rect(at.shrink(1.0), t.bg_canvas);
            mesh.add_colored_rect(at.shrink(1.0), dim(inside));
        } else {
            mesh.add_colored_rect(at, dim(inside));
        }
        if at.width() < 26.0 {
            continue;
        }
        let text = Rect::from_min_max(at.min + vec2(5.0, 0.0), at.max - vec2(3.0, 0.0));
        // On a strong fill the text needs the strongest ink; on a flat one only the slower paths do.
        let slower = n.delta_ms > 0.01 * f.ref_ms;
        let ink = dim(if flat && !slower { t.ink_secondary } else { t.ink_primary });
        let name = Spans::new(&n.name, font::footer(), ink);
        let note = if state.absolute {
            format!("{:.1}ms ({:.1}%)", n.target_ms, 100.0 * n.target_ms / f.target_ms)
        } else if flat {
            format!("{}ms", traces::signed(n.delta_ms))
        } else {
            traces::delta(n.delta_ms, n.delta_pct)
        };
        let note_ink =
            if flat && !state.absolute { if slower { t.spike_amber } else { t.ink_muted } } else { t.ink_primary };
        let brief =
            if state.absolute { format!("{:.1}ms", n.target_ms) } else { format!("{}ms", traces::signed(n.delta_ms)) };
        let [note, brief] = [note, brief].map(|s| Spans::new(s, font::tick(), dim(note_ink)));
        if level >= TWO_LINES {
            let mut lines = vec![[Some(name), None], [Some(note), Some(brief)]];
            if level >= THREE_LINES && !state.absolute {
                let both = format!("{:.1} vs {:.1}ms", n.target_ms, n.ref_ms);
                let both = Spans::new(both, font::tick(), dim(if flat { t.ink_muted } else { t.ink_primary }));
                lines.push([Some(both), None]);
            }
            texts.push((text, lines));
        } else {
            let name = name.then("  ", font::tick(), ink);
            let used = name.clone().galley(&p).size().x;
            let room = Rect::from_min_max(pos2(text.left() + used, text.top()), text.max);
            texts.push((text, vec![[Some(name), None]]));
            notes.push((room, [note, brief]));
        }
    }
    p.add(Shape::mesh(mesh));
    const LINE: f32 = 15.0;
    let fits = |s: &Spans, width: f32| s.clone().galley(&p).size().x <= width;
    for (at, lines) in texts {
        let mut y = at.center().y - LINE * lines.len() as f32 / 2.0;
        for (i, forms) in lines.into_iter().enumerate() {
            if let Some(s) = forms.into_iter().flatten().find(|s| i == 0 || fits(s, at.width())) {
                let line = Rect::from_min_size(pos2(at.left(), y), vec2(at.width(), LINE));
                place(&p, line, Align2::LEFT_CENTER, s);
            }
            y += LINE;
        }
    }
    for (at, forms) in notes {
        if let Some(s) = forms.into_iter().find(|s| fits(s, at.width())) {
            place(&p, at, Align2::LEFT_CENTER, s);
        }
    }
    let outline =
        |b: &traces::Block, c: Color32, w: f32| p.rect_stroke(rect(b), 0.0, Stroke::new(w, c), StrokeKind::Inside);
    if let Some(name) = &state.pinned {
        blocks.iter().filter(|b| f.nodes[b.node].name == *name).for_each(|b| _ = outline(b, t.accent_active, 2.0));
    }
    if let Some(b) = hover {
        outline(b, t.ink_primary, 1.0);
    }

    // ------------------------------------------------------------------------------- the title row
    let mut bar = Bar::new(ui, t, head);
    let small = |s: &str, c| Spans::new(s, font::tick(), c);
    if state.zoom.is_some()
        && bar.chip(Side::Right, "reset", small("Reset (0)", t.ink_primary), false).is_some_and(|b| b.clicked())
    {
        cx.scene.traces.zoom = None;
    }
    if state.absolute {
        bar.text(Side::Right, small("width and color: what the target did", t.ink_muted));
    } else if r.width() > 640.0 {
        // Right to left.
        let same = (t.hairline_strong, None);
        for ((c, border), name) in [
            (fill(t, Heat::Faster), "faster"),
            (fill(t, Heat::Hot(0.8)), ">+20%"),
            (fill(t, Heat::Slower(0.6)), "+2..20%"),
            (same, "same"),
        ] {
            bar.text(Side::Right, small(name, t.ink_muted));
            bar.gap(Side::Right, 3.0);
            if let Some(at) = bar.take(Side::Right, 8.0) {
                let swatch = Rect::from_center_size(at.center(), vec2(8.0, 8.0));
                let border = border.map_or(Stroke::NONE, |b| Stroke::new(1.0, b));
                bar.ui.painter().rect(swatch, 0.0, c, border, StrokeKind::Inside);
            }
            bar.gap(Side::Right, 8.0);
        }
    }
    let title = if state.absolute { "FLAME GRAPH: " } else { "DIFF FLAME GRAPH: " };
    let pair = if state.absolute { f.target.clone() } else { format!("{} − {}", f.target, f.reference) };
    bar.text(Side::Left, Spans::new(title, font::small(), t.ink_primary).then(pair, font::tick(), t.ink_primary));
    if let Some(b) = hover {
        let n = &f.nodes[b.node];
        bar.gap(Side::Left, 10.0);
        let room = bar.room();
        if let Some(at) = bar.take(Side::Left, room) {
            let text = small("hover: ", t.ink_muted).then(&n.name, font::tick(), t.ink_primary).then(
                format!(" {}ms", traces::signed(n.delta_ms)),
                font::tick(),
                ink_of(t, n.delta_ms, n.delta_pct),
            );
            place(bar.ui.painter(), at, Align2::LEFT_CENTER, text);
        }
    }

    // ---------------------------------------------------------------------------------- the pointer
    let response = ui.interact(body, ui.scope_id().with("flame"), Sense::click());
    if response.double_clicked() {
        cx.scene.traces.zoom = None;
    } else if response.clicked()
        && let Some(b) = hover
    {
        let id = f.nodes[b.node].id;
        // The root is the whole step.
        cx.scene.traces.zoom = Some(id).filter(|id| *id != 0);
    }
    if let Some((b, at)) = hover.zip(over) {
        ui.ctx().set_cursor_icon(CursorIcon::PointingHand);
        hud(cx, ui, f, &f.nodes[b.node], at);
    }
}

/// A difference in the color of its block.
fn ink_of(t: &WireframeTheme, delta_ms: f64, delta_pct: Option<f64>) -> Color32 {
    match delta_pct {
        Some(p) if p > 20.0 => t.nan_vermilion,
        None if delta_ms > 0.0 => t.nan_vermilion,
        Some(p) if p >= 2.0 => t.spike_amber,
        Some(p) if p < -5.0 => t.healthy_green,
        _ => t.ink_primary,
    }
}

/// Target against reference in numbers: with and without what it called.
fn hud(cx: &Cx<'_>, ui: &Ui, f: &Flame, n: &FlameNode, at: egui::Pos2) {
    let t = cx.t;
    let leaf = !f.nodes.iter().any(|x| x.parent_id == Some(n.id));
    let mut rows = vec![("total", n.target_ms, n.ref_ms, n.delta_ms, n.delta_pct)];
    if !leaf {
        rows.push(("self", n.self_target_ms, n.self_ref_ms, n.self_delta_ms, n.self_delta_pct));
    }
    let name = Spans::new(&n.name, font::mono(), t.ink_primary).then(
        format!("  {} · {} calls", n.category.short(), format::steps(i64::from(n.calls))),
        font::tick(),
        t.ink_muted,
    );
    // As wide as the longest name needs, so nothing is ever cut off.
    let width = name.clone().galley(ui.painter()).size().x.max(330.0) + 18.0;
    let height = 12.0 + 16.0 * (2 + rows.len()) as f32;
    paint::popover(ui, t, ui.scope_id().with("span"), at + vec2(14.0, 12.0), vec2(width, height), |ui, r| {
        let p = ui.painter();
        let line = |i: usize| Rect::from_min_size(r.min + vec2(0.0, 16.0 * i as f32), vec2(r.width(), 16.0));
        place(p, line(0), Align2::LEFT_CENTER, name);
        let right = |i: usize, x: f32, s: Spans| {
            let l = line(i);
            place(p, Rect::from_min_max(l.min, pos2(l.left() + x, l.bottom())), Align2::RIGHT_CENTER, s);
        };
        let muted = |s: &str| Spans::new(s, font::tick(), t.ink_muted);
        right(1, 118.0, muted(&f.target));
        right(1, 196.0, muted(&f.reference));
        right(1, 330.0, muted("Δ"));
        for (i, (name, a, b, delta, pct)) in rows.into_iter().enumerate() {
            let i = i + 2;
            place(p, line(i), Align2::LEFT_CENTER, muted(name));
            let ms = |v: f64| Spans::new(format!("{v:.1}ms"), font::mono(), t.ink_primary);
            right(i, 118.0, ms(a));
            right(i, 196.0, ms(b));
            right(i, 330.0, Spans::new(traces::delta(delta, pct), font::mono(), ink_of(t, delta, pct)));
        }
    });
}

// ------------------------------------------------------------------------------- top stragglers

fn table(cx: &mut Cx<'_>, ui: &mut Ui, f: &Flame, r: Rect) {
    let t = cx.t;
    let head = Rect::from_min_size(r.min, vec2(r.width(), TITLE));
    let mut bar = Bar::new(ui, t, head);
    if bar
        .button(Side::Right, "hide", Spans::new("]", font::mono(), t.ink_muted))
        .is_some_and(|b| b.on_hover_text("hide this table (])").clicked())
    {
        cx.scene.traces.table = false;
    }
    bar.text(Side::Left, Spans::new("TOP STRAGGLER SPANS", font::small(), t.ink_primary));
    let shown: Vec<usize> =
        (0..f.top.len()).filter(|i| traces::matches(&f.top[*i].name, &cx.scene.traces.filter)).collect();
    let now = cx.scene.traces.pinned.as_ref().and_then(|n| shown.iter().position(|i| f.top[*i].name == *n));
    let last = shown.len().saturating_sub(1);
    let moved = match (cx.keys.down, cx.keys.up) {
        (true, _) => Some(now.map_or(0, |i| (i + 1).min(last))),
        (_, true) => Some(now.map_or(0, |i| i.saturating_sub(1))),
        _ => None,
    }
    .filter(|_| !shown.is_empty());
    let mut pick = moved;

    let body = Rect::from_min_max(pos2(r.left() + 1.0, head.bottom()), r.max);
    let mut inner = ui.new_child(egui::UiBuilder::new().max_rect(body).id_salt("stragglers"));
    inner.shrink_clip_rect(body);
    let mut builder = TableBuilder::new(&mut inner)
        .striped(true)
        .sense(Sense::click())
        .auto_shrink(false)
        .min_scrolled_height(0.0)
        .max_scroll_height(paint::whole_rows(body.height() - size::TABLE_ROW))
        .column(Column::remainder().at_least(120.0).clip(true))
        .column(Column::exact(64.0))
        .column(Column::exact(46.0));
    if let Some(i) = moved {
        builder = builder.scroll_to_row(i, None);
    }
    let cell = |ui: &Ui, right: bool, s: Spans| {
        let r = ui.max_rect().shrink2(vec2(size::PAD, 0.0));
        place(ui.painter(), r, if right { Align2::RIGHT_CENTER } else { Align2::LEFT_CENTER }, s);
    };
    builder
        .header(size::TABLE_ROW, |mut row| {
            for (name, right) in [("SPAN", false), ("Δ ms", true), ("CAT", false)] {
                row.col(|ui| {
                    cell(ui, right, Spans::new(name, font::small(), t.ink_secondary));
                    let r = ui.max_rect();
                    paint::hline(ui.painter(), r.x_range().into(), r.bottom() - 1.0, t.hairline);
                });
            }
        })
        .body(|b| {
            b.rows(size::TABLE_ROW, shown.len(), |mut row| {
                let i = row.index();
                let s = &f.top[shown[i]];
                row.set_selected(now == Some(i));
                let slow = s.delta_ms > 0.001 * f.ref_ms && s.delta_pct.is_none_or(|p| p >= 2.0);
                let hot = s.delta_pct.is_none_or(|p| p > 20.0);
                let ink = match (slow, hot) {
                    (true, true) => t.nan_vermilion,
                    (true, false) => t.spike_amber,
                    _ => t.ink_muted,
                };
                row.col(|ui| {
                    cell(
                        ui,
                        false,
                        Spans::new(&s.name, font::mono(), if slow { t.ink_primary } else { t.ink_secondary }),
                    );
                });
                row.col(|ui| cell(ui, true, Spans::new(traces::signed(s.delta_ms), font::mono(), ink)));
                row.col(|ui| cell(ui, false, Spans::new(s.category.short(), font::tick(), t.ink_secondary)));
                let response = row.response();
                let text = format!(
                    "{}\n{:.1}ms vs {:.1}ms  {}",
                    s.name,
                    s.target_ms,
                    s.ref_ms,
                    traces::delta(s.delta_ms, s.delta_pct)
                );
                if response.on_hover_text(text).clicked() {
                    pick = Some(i);
                }
            });
        });
    if shown.is_empty() {
        let line =
            Rect::from_min_size(body.min + vec2(size::PAD, size::TABLE_ROW), vec2(body.width(), size::TABLE_ROW));
        let note = Spans::new("no span matches the filter", font::mono(), t.ink_muted);
        place(ui.painter(), line, Align2::LEFT_CENTER, note);
    }
    if let Some(i) = pick {
        let name = f.top[shown[i]].name.clone();
        let again = moved.is_none() && cx.scene.traces.pinned.as_ref() == Some(&name);
        // The pinned frames may be outside the part zoomed into.
        cx.scene.traces.zoom = None;
        cx.scene.traces.pinned = (!again).then_some(name);
    }
}

/// The left side of the footer.
pub fn footer(cx: &Cx<'_>, bar: &mut Bar<'_>) {
    let t = cx.t;
    let Some(s) = cx.session.profile().filter(|_| cx.scene.screen == Screen::Traces) else { return };
    let item = |k: &str, v: String| Spans::new(k, font::footer(), t.ink_muted).then(v, font::footer(), t.ink_primary);
    bar.text(Side::Left, item("trace=", format!("step_{}", s.step)));
    bar.separator(Side::Left);
    bar.text(Side::Left, item("gpus=", format::steps(s.ranks.len() as i64)));
    bar.separator(Side::Left);
    bar.text(Side::Left, item("spans=", format::brief(s.spans as f64)));
    if s.run != cx.scene.run.clone().unwrap_or_default() {
        bar.separator(Side::Left);
        bar.text(Side::Left, item("recorded by ", s.run.clone()));
    }
}
