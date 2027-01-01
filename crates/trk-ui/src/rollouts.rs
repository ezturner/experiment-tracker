//! Screen 6: the episodes of a step, and one of them as plain numbered text.

use crate::{
    app::{Cx, Menu},
    chrome,
    paint::{self, Bar, Side, Spans, place},
    theme::{WireframeTheme, font, size},
};
use eframe::egui::{self, Align2, Color32, CursorIcon, Frame, Mesh, Rect, ScrollArea, Sense, Shape, Ui, pos2, vec2};
use egui_extras::{Column, TableBuilder};
use std::{ops::Range, sync::Arc};
use trk_core::rollout::{Episode, Healthy, RolloutPage, Status};
use trk_viz_data::Of;
use trk_viz_scene::{
    format,
    rollouts::{self, Ink, KL_HIGH, Kind, Row, Transcript},
};
use web_time::Instant;

const CONTROLS: f32 = 26.0;
const FILTER: f32 = 22.0;
const METRICS: f32 = 22.0;
const VERIFIER: f32 = 20.0;
const SPARK: f32 = 28.0;
const NUMBERS: f32 = 38.0;
const LINE: f32 = 16.0;

/// What a laid-out transcript was made from. Another run, or a later upload, may have an episode of the
/// same step and number.
#[derive(Clone)]
struct Key {
    episode: Arc<Episode>,
    /// The counterpart, in a comparison.
    against: Option<Arc<Healthy>>,
    columns: usize,
}

impl Key {
    /// Whether only the width may differ.
    fn same_texts(&self, other: &Self) -> bool {
        let same = match (&self.against, &other.against) {
            (Some(a), Some(b)) => Arc::ptr_eq(a, b),
            (a, b) => a.is_none() && b.is_none(),
        };
        same && Arc::ptr_eq(&self.episode, &other.episode)
    }
}

/// What this screen keeps between frames.
#[derive(Default)]
pub struct View {
    open: Option<(Key, Arc<Transcript>)>,
    /// Lines on screen, and where to scroll next.
    lines: Range<usize>,
    scroll_to: Option<usize>,
}

pub fn show(cx: &mut Cx<'_>, ui: &mut Ui) {
    let t = cx.t;
    if cx.session.detail().is_none() {
        return chrome::missing_run(cx, ui);
    }
    chrome::stand_in(cx, ui, "rollouts");
    egui::CentralPanel::default().frame(Frame::new().fill(t.bg_canvas)).show(ui, |ui| {
        let all = ui.max_rect();
        let head = Rect::from_min_size(all.min, vec2(all.width(), CONTROLS + FILTER));
        ui.painter().rect_filled(head, 0.0, t.bg_panel);
        paint::hline(ui.painter(), all.x_range().into(), head.bottom() - 1.0, t.hairline);
        let page = cx.session.page().cloned();
        controls(cx, ui, page.as_deref(), Rect::from_min_size(all.min, vec2(all.width(), CONTROLS)));
        let below = Rect::from_min_max(pos2(all.left(), head.bottom()), all.max);
        let Some(page) = page.filter(|p| p.step.is_some()) else {
            return chrome::missing_files(cx, ui, below);
        };
        filter(cx, ui, &page, Rect::from_min_max(pos2(all.left(), all.top() + CONTROLS), head.max));

        let rows = cx.session.rollout_rows(cx.scene);
        let left = (0.42 * all.width()).clamp(380.0, 540.0).round();
        let start = Instant::now();
        table(cx, ui, &page, &rows, Rect::from_min_size(below.min, vec2(left, below.height())));
        let right = Rect::from_min_max(pos2(below.left() + left + 1.0, below.top()), below.max);
        paint::vline(ui.painter(), below.left() + left, below.y_range().into(), t.hairline);
        match cx.scene.rollouts.row(&page, &rows) {
            Some(row) => inspector(cx, ui, &page, &page.episodes[rows[row] as usize], right),
            None => {
                let line = Rect::from_min_size(right.min + vec2(size::PAD, 0.0), vec2(right.width(), 22.0));
                let note = Spans::new("no episode matches the filter", font::mono(), t.ink_muted);
                place(ui.painter(), line, Align2::LEFT_CENTER, note);
            }
        }
        cx.local.laid_out(start, cx.time);
    });
}

/// Keys of this screen. `4` and up still switch screens; `0` to `3` filter.
pub fn keys(cx: &mut Cx<'_>, ctx: &egui::Context) {
    use egui::Key as K;
    let pressed = |k| ctx.input_mut(|i| i.consume_key(egui::Modifiers::NONE, k));
    for (key, status) in
        [(K::Num0, None), (K::Num1, Some(Status::Pass)), (K::Num2, Some(Status::Fail)), (K::Num3, Some(Status::Trunc))]
    {
        if pressed(key) {
            cx.scene.rollouts.filter_by(status);
        }
    }
    if pressed(K::D) {
        cx.scene.rollouts.diff = !cx.scene.rollouts.diff;
    }
    if pressed(K::OpenBracket) {
        turn(cx, false);
    }
    if pressed(K::CloseBracket) {
        turn(cx, true);
    }
    if pressed(K::E) {
        export(cx);
    }
    if pressed(K::X)
        && let Some((step, id)) = selected(cx)
    {
        cx.scene.rollouts.mark(step, id);
    }
}

/// Step and number of the episode on screen.
fn selected(cx: &mut Cx<'_>) -> Option<(i64, i64)> {
    let page = cx.session.page().cloned()?;
    let rows = cx.session.rollout_rows(cx.scene);
    let row = cx.scene.rollouts.row(&page, &rows)?;
    Some((page.step?, page.episodes[rows[row] as usize].rollout.episode_id))
}

fn turn(cx: &mut Cx<'_>, forward: bool) {
    let next = cx.session.detail().and_then(|d| cx.scene.rollouts.neighbor(d, forward));
    if let Some(step) = next {
        cx.scene.rollouts.open(step);
    }
}

/// Saves the marked episodes, or without any the rows of the list, as a Parquet file.
pub fn export(cx: &mut Cx<'_>) {
    let Some(step) = cx.session.page().and_then(|p| p.step) else { return };
    let query = cx.scene.rollouts.export(step);
    cx.session.fetch(cx.scene, Of::Export { step, query });
    cx.toast("exporting…");
}

/// The whole episode, transcript included.
pub fn copy_json(cx: &mut Cx<'_>, ctx: &egui::Context) {
    let Some((step, id)) = selected(cx) else { return };
    let Some(e) = cx.session.transcript(step, id) else { return };
    let Ok(text) = serde_json::to_string_pretty(&**e) else { return };
    ctx.copy_text(text);
    cx.toast(format!("#{id} copied as JSON"));
}

// ------------------------------------------------------------------------------------ the top rows

fn status_ink(t: &WireframeTheme, s: Option<Status>) -> Color32 {
    match s {
        Some(Status::Pass) => t.healthy_green,
        Some(Status::Trunc) => t.spike_amber,
        _ => t.nan_vermilion,
    }
}

fn controls(cx: &mut Cx<'_>, ui: &mut Ui, page: Option<&RolloutPage>, r: Rect) {
    let t = cx.t;
    let Some(d) = cx.session.detail().cloned() else { return };
    let mono = |s: &str, c| Spans::new(s, font::mono(), c);
    let mut bar = Bar::new(ui, t, r);
    let step = cx.scene.rollouts.step_of(&d);
    bar.text(Side::Left, Spans::new("Step: ", font::ui(), t.ink_muted));
    let mut menu = None;
    for (glyph, forward) in [("◀", false), ("▶", true)] {
        if forward {
            let label = step.map_or("—".into(), format::steps);
            let label =
                mono("[", t.ink_muted).then(label, font::mono(), t.ink_primary).then(" ▾]", font::mono(), t.ink_muted);
            if let Some(b) = bar.button(Side::Left, "step", label)
                && b.clicked()
            {
                menu = Some((Menu::Step, b.rect.left_bottom()));
            }
        }
        let there = cx.scene.rollouts.neighbor(&d, forward).is_some();
        let ink = if there { t.ink_primary } else { t.ink_muted };
        let tip = if forward { "next logged step (])" } else { "previous logged step ([)" };
        if bar.button(Side::Left, ("turn", forward), mono(glyph, ink)).is_some_and(|b| b.on_hover_text(tip).clicked()) {
            turn(cx, forward);
        }
    }
    bar.separator(Side::Left);
    let now = cx.scene.rollouts.status;
    let counts = page.map(|p| p.counts).unwrap_or_default();
    let item = |s: Option<Status>, key: &str, name: &str| {
        let on = s == now;
        let n = counts.of(s);
        let ink = if on { t.ink_primary } else { t.ink_secondary };
        let glyph = match s {
            None => Spans::default(),
            s => Spans::new(
                format!(" {}", rollouts::glyph(s)),
                font::tick(),
                if n > 0 { status_ink(t, s) } else { t.ink_muted },
            ),
        };
        let text = Spans::new(key, font::tick(), t.ink_muted).then(name, font::ui(), ink);
        (
            s,
            text.append(glyph).then(
                format!(" {}", format::steps(n as i64)),
                font::tick(),
                if on { t.ink_primary } else { t.ink_muted },
            ),
        )
    };
    let items = [
        item(None, "0:", "All"),
        item(Some(Status::Pass), "1:", "Pass"),
        item(Some(Status::Fail), "2:", "Fail"),
        item(Some(Status::Trunc), "3:", "Trunc"),
    ];
    if let Some(s) = bar.segments(Side::Left, "status", &items, |s| s == now) {
        cx.scene.rollouts.filter_by(s);
    }
    bar.separator(Side::Left);
    bar.text(Side::Left, Spans::new("Sort: ", font::ui(), t.ink_muted));
    let label = mono("[", t.ink_muted)
        .then(rollouts::sort_label(cx.scene.rollouts.sort), font::mono(), t.ink_primary)
        .then(" ▾]", font::mono(), t.ink_muted);
    if let Some(b) = bar.button(Side::Left, "sort", label)
        && b.clicked()
    {
        menu = Some((Menu::Sort, b.rect.left_bottom()));
    }
    if let Some((menu, at)) = menu {
        cx.local.open_menu(menu, at);
    }

    let Some((menu, at)) = cx.local.menu else { return };
    match menu {
        Menu::Step => {
            let line = |i: &trk_core::rollout::RolloutInfo| {
                let c = i.counts;
                let pass = 100.0 * c.pass as f64 / c.all.max(1) as f64;
                (format::steps(i.step), format!("pass {pass:.1}% · {} trunc", c.trunc))
            };
            let items: Vec<_> = d.rollouts.iter().rev().take(24).map(line).collect();
            if let Some(i) = cx.menu(ui, at, 250.0, &items) {
                cx.scene.rollouts.open(d.rollouts[d.rollouts.len() - 1 - i].step);
            }
        }
        Menu::Sort => {
            let items: Vec<_> = rollouts::SORTS.iter().map(|s| (rollouts::sort_label(*s), String::new())).collect();
            if let Some(i) = cx.menu(ui, at, 110.0, &items) {
                cx.scene.rollouts.sort = rollouts::SORTS[i];
            }
        }
        _ => {}
    }
}

fn filter(cx: &mut Cx<'_>, ui: &mut Ui, page: &RolloutPage, r: Rect) {
    let t = cx.t;
    let mut bar = Bar::new(ui, t, Rect::from_min_max(r.min - vec2(0.0, 1.0), r.max));
    let marked = page.step.map_or(0, |s| cx.scene.rollouts.marks(s).len());
    let label = if marked > 0 { format!("[e: Export {marked} Marked]") } else { "[e: Export Parquet]".into() };
    let tip = if marked > 0 {
        "save the marked episodes, transcripts included, as Parquet"
    } else {
        "save the rows of this list, transcripts included, as Parquet"
    };
    if bar
        .button(Side::Right, "copy json top", Spans::new("Copy JSON", font::ui(), t.ink_secondary))
        .is_some_and(|b| b.on_hover_text("copy the open episode with its transcript").clicked())
    {
        let ctx = bar.ui.ctx().clone();
        copy_json(cx, &ctx);
    }
    bar.separator(Side::Right);
    if bar
        .button(Side::Right, "export", Spans::new(label, font::ui(), t.ink_primary))
        .is_some_and(|b| b.on_hover_text(tip).clicked())
    {
        export(cx);
    }
    if marked > 0
        && let Some(step) = page.step
        && bar
            .button(Side::Right, "sql marks", Spans::new("[SQL]", font::ui(), t.ink_secondary))
            .is_some_and(|b| b.on_hover_text("ask about the marked episodes in SQL").clicked())
    {
        let text = cx.scene.rollouts.sql(step);
        cx.scene.sql.show(text);
        cx.scene.sql.ask = true;
    }
    let focus = std::mem::take(&mut cx.local.focus_filter);
    let id = egui::Id::unique("episode filter");
    let width = 280.0_f32.min(bar.room() * 0.4);
    bar.input(Side::Left, id, width, &mut cx.scene.rollouts.filter, "/ filter env, verifier, text…", focus);
    bar.gap(Side::Left, 10.0);
    bar.text(Side::Left, Spans::new(rollouts::aggregates(page), font::mono(), t.ink_secondary));
    if page.run != cx.scene.run.clone().unwrap_or_default() {
        bar.separator(Side::Left);
        bar.text(Side::Left, Spans::new(format!("logged by {}", page.run), font::mono(), t.ink_muted));
    }
}

// ------------------------------------------------------------------------------------------- table

/// `(title, width, right-aligned)`. The last one takes what is left.
const COLUMNS: [(&str, f32, bool); 7] = [
    ("ST", 24.0, false),
    ("EP", 56.0, true),
    ("ENV", 82.0, false),
    ("REW", 54.0, true),
    ("KL", 54.0, true),
    ("LEN", 54.0, true),
    ("VERIFIER", f32::INFINITY, false),
];

/// Draws one text per column. The columns are laid out here and not as widgets: seven of those in every
/// row would cost more than everything else on this screen.
fn cells(ui: &Ui, r: Rect, texts: [Spans; 7]) {
    let mut x = r.left();
    for ((_, width, right), text) in COLUMNS.into_iter().zip(texts) {
        let end = (x + width).min(r.right());
        // Only what is set against the right edge needs space there.
        let (inside, anchor) = if right {
            (Rect::from_min_max(pos2(x, r.top()), pos2(end - size::PAD, r.bottom())), Align2::RIGHT_CENTER)
        } else {
            (Rect::from_min_max(pos2(x + size::PAD, r.top()), pos2(end, r.bottom())), Align2::LEFT_CENTER)
        };
        place(ui.painter(), inside, anchor, text);
        x = end;
    }
}

fn table(cx: &mut Cx<'_>, ui: &mut Ui, page: &RolloutPage, rows: &[u32], body: Rect) {
    let t = cx.t;
    let step = page.step.unwrap_or(0);
    let now = cx.scene.rollouts.row(page, rows);
    let last = rows.len().saturating_sub(1);
    let id = |i: usize| page.episodes[rows[i] as usize].rollout.episode_id;
    let moved = match (cx.keys.down, cx.keys.up) {
        (true, _) => now.map(|i| (i + 1).min(last)),
        (_, true) => now.map(|i| i.saturating_sub(1)),
        _ => None,
    };
    let now = moved.or(now);
    if let Some(i) = moved {
        cx.scene.rollouts.episode = Some(id(i));
    }
    let mut inner = ui.new_child(egui::UiBuilder::new().max_rect(body).id_salt("episodes"));
    inner.shrink_clip_rect(body);
    let mut builder = TableBuilder::new(&mut inner)
        .striped(true)
        .sense(Sense::click())
        .auto_shrink(false)
        .min_scrolled_height(0.0)
        .max_scroll_height(paint::whole_rows(body.height() - size::TABLE_HEADER))
        .column(Column::remainder().clip(true));
    // A link may name an episode far down the list.
    let first = cx.local.rollouts.open.is_none();
    if let Some(i) = moved.or(now.filter(|_| first)) {
        builder = builder.scroll_to_row(i, None);
    }
    let max = page.max_tokens.unwrap_or(i64::MAX);
    let mut pick = None;
    let mut pointing = false;
    builder
        .header(size::TABLE_HEADER, |mut row| {
            row.col(|ui| {
                let r = ui.max_rect();
                cells(ui, r, COLUMNS.map(|(title, ..)| Spans::new(title, font::small(), t.ink_secondary)));
                paint::hline(ui.painter(), r.left()..=r.right(), r.bottom() - 1.0, t.hairline);
            });
        })
        .body(|b| {
            b.rows(size::TABLE_ROW, rows.len(), |mut row| {
                let i = row.index();
                let r = &page.episodes[rows[i] as usize].rollout;
                row.set_selected(now == Some(i));
                let marked = cx.scene.rollouts.marked.contains(&(step, r.episode_id));
                let mono = |s: String, ink| Spans::new(s, font::mono(), ink);
                let (kl, high) = (r.kl_mean, r.kl_mean.is_some_and(|k| k > KL_HIGH));
                let ok = r.status == Some(Status::Pass);
                let texts = [
                    // The sign says the most and is the smallest.
                    Spans::new(rollouts::glyph(r.status), egui::FontId::monospace(14.0), status_ink(t, r.status)),
                    mono(format!("#{}", r.episode_id), if marked { t.accent_active } else { t.ink_primary }),
                    mono(r.env_id.clone(), t.ink_secondary),
                    mono(format!("{:.2}", r.reward), t.ink_primary),
                    mono(
                        kl.map_or("—".into(), |k| format!("{k:.3}")),
                        if high { t.spike_amber } else { t.ink_primary },
                    ),
                    mono(format::steps(r.tokens), if r.tokens >= max { t.spike_amber } else { t.ink_primary }),
                    mono(r.verifier.clone(), if ok { t.ink_secondary } else { t.ink_primary }),
                ];
                row.col(|ui| {
                    let r = ui.max_rect();
                    if marked {
                        ui.painter().rect_filled(
                            Rect::from_min_size(r.min, vec2(3.0, r.height())),
                            0.0,
                            t.accent_active,
                        );
                    }
                    cells(ui, r, texts);
                });
                let response = row.response();
                pointing |= response.hovered();
                if response.clicked() {
                    pick = Some(i);
                }
                // The word may be longer than what is left of a narrow window.
                if body.width() < 470.0 {
                    response.on_hover_text(format!("#{} · verifier: {}", r.episode_id, r.verifier));
                }
            });
        });
    if pointing {
        ui.ctx().set_cursor_icon(CursorIcon::PointingHand);
    }
    if let Some(i) = pick {
        cx.scene.rollouts.episode = Some(id(i));
    }
    if rows.is_empty() {
        let line = Rect::from_min_size(body.min + vec2(size::PAD, size::TABLE_HEADER), vec2(body.width(), 22.0));
        place(ui.painter(), line, Align2::LEFT_CENTER, Spans::new("no episode matches", font::mono(), t.ink_muted));
    }
}

// --------------------------------------------------------------------------------------- inspector

fn inspector(cx: &mut Cx<'_>, ui: &mut Ui, page: &RolloutPage, e: &Episode, r: Rect) {
    let t = cx.t;
    let (step, id) = (e.step, e.rollout.episode_id);
    let healthy = cx.session.counterpart(step, id).map(Option::<&Arc<Healthy>>::cloned);
    let head = Rect::from_min_size(r.min, vec2(r.width(), METRICS + VERIFIER));
    ui.painter().rect_filled(head, 0.0, t.bg_panel);
    metrics(ui, t, page, e, Rect::from_min_size(r.min, vec2(r.width(), METRICS)));
    verdict(cx, ui, e, healthy.as_ref(), Rect::from_min_max(pos2(r.left(), r.top() + METRICS), head.max));
    paint::hline(ui.painter(), r.x_range().into(), head.bottom() - 1.0, t.hairline);

    let full = cx.session.transcript(step, id).cloned();
    let mut top = head.bottom();
    // Only what was logged takes room.
    if let Some(full) = full.as_ref().filter(|f| !f.rollout.token_kl.is_empty()) {
        let strip = Rect::from_min_size(pos2(r.left(), top), vec2(r.width(), SPARK));
        spark(cx, ui, full, strip);
        paint::hline(ui.painter(), r.x_range().into(), strip.bottom() - 1.0, t.hairline);
        top = strip.bottom();
    }
    let body = Rect::from_min_max(pos2(r.left(), top), r.max);
    let Some(full) = full else {
        let line = Rect::from_min_size(body.min + vec2(size::PAD, 0.0), vec2(body.width(), 22.0));
        let note = Spans::new(format!("fetching #{id}…"), font::mono(), t.ink_muted);
        place(ui.painter(), line, Align2::LEFT_CENTER, note);
        return;
    };
    let advance = ui.ctx().fonts_mut(|f| f.glyph_width(&font::mono(), '0'));
    let columns = ((body.width() - NUMBERS - 24.0) / advance).floor().max(8.0) as usize;
    let against = healthy.flatten().filter(|_| cx.scene.rollouts.diff);
    let comparing = against.is_some();
    let key = Key { episode: full, against, columns };
    let open = cx.local.rollouts.open.as_ref().filter(|(k, _)| k.same_texts(&key));
    let resized = open.is_some();
    let known = open.filter(|(k, _)| k.columns == columns).map(|(_, t)| t.clone());
    let transcript = known.unwrap_or_else(|| {
        let made = Arc::new(match &key.against {
            Some(h) => Transcript::compare(&key.episode, h, page.max_tokens, columns),
            None => Transcript::read(&key.episode, page.max_tokens, columns),
        });
        let view = &mut cx.local.rollouts;
        if !resized {
            // A comparison opens where the first change is on screen, at the top if it is there anyway.
            let shown = (body.height() / LINE) as usize;
            let change = made.first_change().filter(|c| comparing && *c + 6 > shown);
            view.scroll_to = Some(change.map_or(0, |c| c.saturating_sub(shown / 3)));
        }
        view.open = Some((key, made.clone()));
        made
    });
    text(cx, ui, &transcript, comparing, body);
}

fn metrics(ui: &mut Ui, t: &'static WireframeTheme, page: &RolloutPage, e: &Episode, r: Rect) {
    let x = &e.rollout;
    let mut bar = Bar::new(ui, t, r);
    bar.apart = 6.0;
    let item = |k: &str, v: String, ink| Spans::new(k, font::mono(), t.ink_muted).then(v, font::mono(), ink);
    // As wide as the widest sign, so that nothing moves from one episode to the next.
    let sign = Spans::new(rollouts::glyph(x.status), egui::FontId::monospace(13.0), status_ink(t, x.status));
    bar.fixed(Side::Left, 20.0, Align2::LEFT_CENTER, sign);
    bar.text(Side::Left, item("ep=", format!("#{}", x.episode_id), t.ink_primary));
    bar.separator(Side::Left);
    bar.text(Side::Left, item("step ", format::steps(e.step), t.ink_primary));
    bar.separator(Side::Left);
    bar.text(Side::Left, item("rew=", format!("{:.2}", x.reward), t.ink_primary));
    if let Some(k) = x.kl_mean {
        bar.separator(Side::Left);
        let high = k > KL_HIGH;
        let ink = if high { t.spike_amber } else { t.ink_primary };
        bar.text(Side::Left, item("kl=", format!("{k:.3}{}", if high { "▲" } else { "" }), ink));
    }
    bar.separator(Side::Left);
    let cut = x.status == Some(Status::Trunc) || page.max_tokens.is_some_and(|m| x.tokens >= m);
    let ink = if cut { t.spike_amber } else { t.ink_primary };
    bar.text(Side::Left, item("len=", format!("{}{}", format::steps(x.tokens), if cut { " ✂" } else { "" }), ink));
    bar.separator(Side::Left);
    bar.text(Side::Left, item("env=", x.env_id.clone(), t.ink_primary));
    bar.separator(Side::Left);
    bar.text(Side::Left, item("prompt=", x.prompt_hash.clone(), t.ink_primary));
}

fn verdict(cx: &mut Cx<'_>, ui: &mut Ui, e: &Episode, healthy: Option<&Option<Arc<Healthy>>>, r: Rect) {
    let t = cx.t;
    let mut bar = Bar::new(ui, t, Rect::from_min_max(r.min - vec2(0.0, 2.0), r.max + vec2(0.0, 1.0)));
    let on = cx.scene.rollouts.diff;
    let ink = if on { t.accent_active } else { t.ink_primary };
    let (label, tip) = match healthy {
        None => {
            (Spans::new("[d: Diff Healthy]", font::mono(), t.ink_muted), "looking for an earlier episode that passed")
        }
        Some(None) => (
            Spans::new("[d: no earlier pass to compare with]", font::mono(), t.ink_muted),
            "no episode of this prompt or environment passed at an earlier step",
        ),
        Some(Some(h)) => {
            let same = h.matched_by == "prompt_hash";
            let label = Spans::new("[d: Diff vs step ", font::mono(), ink)
                .then(
                    format!("{} #{} ", format::steps(h.episode.step), h.episode.rollout.episode_id),
                    font::mono(),
                    ink,
                )
                .then("✓", font::mono(), t.healthy_green)
                .then(if same { "]" } else { " same env]" }, font::mono(), ink);
            (
                label,
                if same {
                    "the nearest earlier pass on the same prompt (d)"
                } else {
                    "this prompt never passed; the nearest earlier pass in its environment (d)"
                },
            )
        }
    };
    if let Some(b) = bar.button(Side::Right, "diff", label) {
        if on && matches!(healthy, Some(Some(_))) {
            let line = Rect::from_min_max(
                pos2(b.rect.left() + 4.0, r.bottom() - 3.0),
                pos2(b.rect.right() - 4.0, r.bottom() - 1.0),
            );
            bar.ui.painter().rect_filled(line, 0.0, t.accent_active);
        }
        if b.on_hover_text(tip).clicked() {
            cx.scene.rollouts.diff = !on;
        }
    }
    let ok = e.rollout.status == Some(Status::Pass);
    let word = Spans::new("verifier=", font::mono(), t.ink_muted).then(
        &e.rollout.verifier,
        font::mono(),
        if ok { t.healthy_green } else { t.nan_vermilion },
    );
    bar.text(Side::Left, word);
    // Counted once the comparison is laid out.
    if let Some((k, made)) = &cx.local.rollouts.open
        && k.against.is_some()
        && cx.session.transcript(e.step, e.rollout.episode_id).is_some_and(|e| Arc::ptr_eq(e, &k.episode))
    {
        let (gone, new) = made.changes;
        bar.gap(Side::Left, 12.0);
        let text = Spans::new(format!("−{gone}"), font::mono(), t.healthy_green).then("  ", font::mono(), t.ink_muted);
        bar.text(
            Side::Left,
            text.then(format!("+{new}"), font::mono(), t.nan_vermilion).then(" lines", font::mono(), t.ink_muted),
        );
    }
}

fn spark(cx: &mut Cx<'_>, ui: &mut Ui, e: &Episode, r: Rect) {
    let t = cx.t;
    let kl = &e.rollout.token_kl;
    let p = ui.painter();
    let tokens = format::steps(kl.len() as i64);
    let name = Rect::from_min_size(r.min + vec2(size::PAD, 0.0), vec2(62.0, SPARK));
    place(p, name, Align2::LEFT_CENTER, Spans::new("TOKEN KL", font::small(), t.ink_secondary));
    let end = Rect::from_min_max(pos2(r.right() - 48.0, r.top()), pos2(r.right() - size::PAD, r.bottom()));
    place(p, end, Align2::RIGHT_CENTER, Spans::new(tokens, font::tick(), t.ink_muted));
    let plot = Rect::from_min_max(pos2(name.right() + 6.0, r.top() + 3.0), pos2(end.left() - 2.0, r.bottom() - 4.0));
    // The part of the completion that is on screen.
    if let Some((_, made)) = &cx.local.rollouts.open {
        let shown = made.rows.get(cx.local.rollouts.lines.clone()).unwrap_or(&[]);
        let mut bytes = shown.iter().filter_map(|r| r.byte);
        if let Some(a) = bytes.next() {
            let b = bytes.next_back().unwrap_or(a) + 1;
            let x =
                |byte: usize| plot.left() + plot.width() * e.rollout.token(byte).unwrap_or(0) as f32 / kl.len() as f32;
            let seen = Rect::from_min_max(pos2(x(a), r.top() + 1.0), pos2(x(b).max(x(a) + 2.0), r.bottom() - 2.0));
            p.rect_filled(seen, 0.0, t.bg_selected);
        }
    }
    let bars = rollouts::spark(kl, (plot.width() / 2.0) as usize);
    let max = bars.iter().copied().fold(0.5, f32::max);
    let step = plot.width() / bars.len().max(1) as f32;
    let mut mesh = Mesh::default();
    for (i, v) in bars.iter().enumerate() {
        let x = plot.left() + step * i as f32;
        let height = (plot.height() * v / max).max(1.0);
        let at = Rect::from_min_max(pos2(x, plot.bottom() - height), pos2(x + step.max(1.0), plot.bottom()));
        let ink = if f64::from(*v) > KL_HIGH { t.spike_amber } else { t.alpha(t.series[0], 0.6) };
        mesh.add_colored_rect(paint::snap_rect(p, at), ink);
    }
    p.add(Shape::mesh(mesh));

    let response = ui.interact(plot, ui.scope_id().with("spark"), Sense::click());
    let Some(at) = response.hover_pos() else { return };
    ui.ctx().set_cursor_icon(CursorIcon::PointingHand);
    let token = (((at.x - plot.left()) / plot.width()).clamp(0.0, 1.0) * kl.len() as f32) as usize;
    // The strongest token of the column under the pointer, which is the one that is seen.
    let wide = (kl.len() as f32 / bars.len().max(1) as f32).ceil() as usize;
    let near = token.saturating_sub(wide)..(token + wide + 1).min(kl.len());
    let token = near.max_by(|a, b| kl[*a].total_cmp(&kl[*b])).unwrap_or(0);
    let tip = format!("tok {} · kl {:.3}", format::steps(token as i64), kl[token]);
    paint::popover(
        ui,
        t,
        ui.scope_id().with("token"),
        pos2(at.x + 12.0, r.bottom() + 2.0),
        vec2(150.0, 22.0),
        |ui, r| {
            let text = Spans::new(tip, font::mono(), t.ink_primary);
            place(ui.painter(), r.expand2(vec2(2.0, 4.0)), Align2::LEFT_CENTER, text);
        },
    );
    if response.clicked()
        && let Some((_, made)) = &cx.local.rollouts.open
        && let Some(row) = made.row_at(e.rollout.byte(token))
    {
        cx.local.rollouts.scroll_to = Some(row.saturating_sub(3));
    }
}

fn text(cx: &mut Cx<'_>, ui: &mut Ui, transcript: &Transcript, comparing: bool, body: Rect) {
    let t = cx.t;
    let mut inner = ui.new_child(egui::UiBuilder::new().max_rect(body).id_salt("transcript"));
    inner.shrink_clip_rect(body);
    inner.spacing_mut().item_spacing = vec2(0.0, 0.0);
    let mut area = ScrollArea::vertical().id_salt("transcript lines").auto_shrink(false);
    if let Some(line) = cx.local.rollouts.scroll_to.take() {
        area = area.vertical_scroll_offset(line as f32 * LINE);
    }
    let shown = area.show_rows(&mut inner, LINE, transcript.rows.len(), |ui, lines| {
        for i in lines.clone() {
            let r = ui.allocate_space(vec2(ui.available_width(), LINE)).1;
            line(
                ui,
                t,
                &transcript.rows[i],
                comparing,
                Rect::from_min_max(pos2(body.left(), r.top()), pos2(body.right() - 10.0, r.bottom())),
            );
        }
        lines
    });
    cx.local.rollouts.lines = shown.inner;
}

fn line(ui: &Ui, t: &WireframeTheme, row: &Row, comparing: bool, r: Rect) {
    let p = ui.painter();
    let mono = |s: &str, c| Spans::new(s, font::mono(), c);
    if row.kind == Kind::Head {
        paint::hline(p, r.left()..=r.left() + 10.0, r.center().y, t.hairline_strong);
        let at = Rect::from_min_max(pos2(r.left() + 16.0, r.top()), r.max);
        let end = place(p, at, Align2::LEFT_CENTER, colored(t, row, t.ink_secondary, font::tick())).right();
        paint::hline(p, end + 6.0..=ui.clip_rect().right(), r.center().y, t.hairline_strong);
        return;
    }
    // A comparison colors whole lines; otherwise only what is wrong gets a mark in the gutter.
    let (ink, sign) = match row.kind {
        Kind::Gone => (t.alpha(t.healthy_green, 0.9), "−"),
        Kind::New => (t.nan_vermilion, "+"),
        Kind::Note => (t.spike_amber, ""),
        Kind::Fold => (t.ink_muted, ""),
        _ => (t.ink_primary, ""),
    };
    match row.kind {
        Kind::Gone => _ = p.rect_filled(r, 0.0, t.alpha(t.healthy_green, 0.07)),
        Kind::New => _ = p.rect_filled(r, 0.0, t.alpha(t.nan_vermilion, 0.08)),
        _ => {}
    }
    if row.bad {
        p.rect_filled(Rect::from_min_size(r.min, vec2(2.0, r.height())), 0.0, t.nan_vermilion);
    }
    let gutter = Rect::from_min_max(r.min, pos2(r.left() + NUMBERS - 8.0, r.bottom()));
    if let Some(n) = row.number {
        let number =
            Spans::new(format!("{n:03}"), font::tick(), if sign.is_empty() { t.ink_muted } else { t.alpha(ink, 0.8) });
        place(p, gutter, Align2::RIGHT_CENTER, number);
    }
    paint::vline(p, r.left() + NUMBERS - 4.0, r.y_range().into(), t.hairline);
    let mut at = Rect::from_min_max(pos2(r.left() + NUMBERS + 2.0, r.top()), r.max);
    if comparing {
        if row.number.is_some() && !sign.is_empty() {
            place(p, at, Align2::LEFT_CENTER, mono(sign, ink));
        }
        at.min.x += 14.0;
    }
    place(p, at, Align2::LEFT_CENTER, colored(t, row, ink, font::mono()));
}

/// The text of a row with its marks on top of `ink`.
fn colored(t: &WireframeTheme, row: &Row, ink: Color32, font: egui::FontId) -> Spans {
    let mut out = Spans::default();
    let mut at = 0;
    for (range, mark) in &row.inks {
        out = out.then(&row.text[at..range.start], font.clone(), ink);
        let color = match mark {
            Ink::Tag => t.annotation_cyan,
            Ink::Loop => t.spike_amber,
            Ink::Bad => t.nan_vermilion,
            Ink::Good => t.healthy_green,
        };
        out = out.then(&row.text[range.clone()], font.clone(), color);
        at = range.end;
    }
    out.then(&row.text[at..], font, ink)
}

/// The left side of the footer.
pub fn footer(cx: &mut Cx<'_>, bar: &mut Bar<'_>) {
    let t = cx.t;
    let Some(page) = cx.session.page().cloned() else { return };
    let Some(step) = page.step else { return };
    let shown = cx.session.rollout_rows(cx.scene).len() as i64;
    let item = |k: &str, v: String| Spans::new(k, font::footer(), t.ink_muted).then(v, font::footer(), t.ink_primary);
    bar.text(Side::Left, item("table=", "rollouts".into()));
    bar.separator(Side::Left);
    bar.text(Side::Left, item("step=", format::steps(step)));
    bar.separator(Side::Left);
    let all = format::steps(page.total.all as i64);
    bar.text(
        Side::Left,
        item("", format!("{}/{all}", format::steps(shown))).then(" shown", font::footer(), t.ink_muted),
    );
    bar.separator(Side::Left);
    let button = |s: &str| Spans::new(s, font::footer(), t.ink_secondary);
    if bar.button(Side::Left, "export below", button("[Export Parquet]")).is_some_and(|b| b.clicked()) {
        export(cx);
    }
    if bar
        .button(Side::Left, "copy json", button("[Copy JSON]"))
        .is_some_and(|b| b.on_hover_text("copy the open episode with its transcript").clicked())
    {
        let ctx = bar.ui.ctx().clone();
        copy_json(cx, &ctx);
    }
}
