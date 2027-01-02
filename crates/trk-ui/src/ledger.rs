//! Run integrity ledger drawer, anchored below the run context bar.

use crate::{
    app::Cx,
    paint::{self, Bar, Side, Spans, place},
    theme::{WireframeTheme, font, size},
};
use eframe::egui::{Align2, Area, Color32, FontId, Id, Order, Pos2, Rect, Sense, Ui, pos2, vec2};
use trk_core::api::{RunDetail, Verdict};
use trk_viz_scene::{
    ledger::{self, CHECK, Ledger, Line, Place, Tone},
    tree::tail,
};

const WIDTH: f32 = 380.0;
/// Never taller than this.
const MOST: f32 = 460.0;
const HEAD: f32 = 24.0;
const ROW: f32 = 18.0;
/// The last two rows: buttons, and the command they copy.
const ACTIONS: f32 = 20.0;
const COMMAND: f32 = 22.0;
/// What each further line of the command adds.
const LINE: f32 = 14.0;
/// Where values start.
const FACTS: f32 = 88.0;
const CHECKS: f32 = 136.0;
/// Where labels do.
const LABELS: f32 = 9.0;

fn tone(t: &WireframeTheme, tone: Tone) -> Color32 {
    match tone {
        Tone::Plain => t.ink_primary,
        Tone::Good => t.healthy_green,
        Tone::Warn => t.spike_amber,
        Tone::Bad => t.nan_vermilion,
        Tone::Quiet => t.ink_muted,
    }
}

/// Section titles, lines and blended checkpoints with the header above them.
fn height(l: &Ledger, command: usize) -> f32 {
    let lines = l.provenance.len() + l.writers.len() + l.checks.len() + l.blend.len().max(1);
    let sections = 5.0;
    HEAD + ROW * (lines as f32 + 4.0 + 1.0) + sections + ACTIONS + COMMAND + LINE * (command - 1) as f32 + 6.0
}

pub fn show(cx: &mut Cx<'_>, ui: &Ui, d: &RunDetail, at: Pos2) {
    let t = cx.t;
    let (health, failure) = match cx.session.health() {
        Ok(h) => (h.cloned(), None),
        Err(f) => (None, Some(format!("{}: {}", f.title(), f.message))),
    };
    let snapshot = cx.session.snapshot(cx.scene).unwrap_or(d.snapshot);
    let projects = cx.session.projects();
    let several = projects.is_some_and(|p| p.projects.len() > 1);
    let mode = projects.map_or("local".to_owned(), |p| p.mode.clone());
    let place_ = Place {
        snapshot,
        live: cx.scene.snap.is_none(),
        mode: &mode,
        data_dir: cx.local.data_dir.as_deref(),
        project: cx.scene.project.as_deref().unwrap_or_default(),
        several,
        now_ms: cx.now_ms,
    };
    let l = ledger::build(d, health.as_deref(), place_);

    let mono = |s: &str, c| Spans::new(s, font::tick(), c);
    // Whole on one line if a smaller font does it. Otherwise a second line takes the rest.
    let fits = |f: &FontId| {
        let text = Spans::new(&l.cli, f.clone(), t.ink_primary).galley(ui.painter());
        text.size().x <= WIDTH - 2.0 - 2.0 * size::PAD - 10.0
    };
    let small = [font::tick(), font::readout()].into_iter().find(fits);
    let command = match l.cli.split_once(" --snap=") {
        Some((a, b)) if small.is_none() => vec![a.to_owned(), format!("    --snap={b}")],
        _ => vec![l.cli.clone()],
    };
    let command_font = small.unwrap_or(font::tick());

    let screen = ui.ctx().content_rect().shrink(4.0);
    let x = at.x.min(screen.right() - WIDTH).max(screen.left()).round();
    let r = Rect::from_min_size(pos2(x, at.y.round()), vec2(WIDTH, height(&l, command.len()).min(MOST)));
    let (mut close, mut inspect, mut copy) = (false, None, None);
    Area::new(Id::unique("ledger")).order(Order::Foreground).fixed_pos(r.min).show(ui.ctx(), |ui| {
        ui.allocate_rect(r, Sense::click());
        paint::box_(ui.painter(), t, r);
        let mut y = r.top();
        let mut row = |height: f32| {
            y += height;
            Rect::from_min_max(pos2(r.left() + 1.0, y - height), pos2(r.right() - 1.0, y))
        };

        let mut head = Bar::new(ui, t, row(HEAD));
        head.text(Side::Left, Spans::new("RUN INTEGRITY LEDGER", font::small(), t.ink_primary));
        close |= head
            .button(Side::Right, "close ledger", Spans::new("×", font::mono(), t.ink_secondary))
            .is_some_and(|r| r.clicked());
        head.gap(Side::Right, 6.0);
        let (glyph, word, ink) = match l.verdict {
            None if failure.is_some() => ("×", "NOT CHECKED", t.nan_vermilion),
            None => ("·", "checking…", t.ink_muted),
            Some((Verdict::Verified, _)) => ("●", "VERIFIED", t.healthy_green),
            Some((Verdict::Warn, _)) => ("▲", "WARN", t.spike_amber),
            Some((Verdict::Anomaly, _)) => ("×", "ANOMALY", t.nan_vermilion),
        };
        let count = l.verdict.filter(|v| v.1 > 0).map_or(String::new(), |v| format!(" ({})", v.1));
        head.text(Side::Right, Spans::new(format!("{glyph} {word}{count}"), font::mono(), ink));

        let section = |ui: &Ui, title: &str, r: Rect| {
            paint::hline(ui.painter(), r.left()..=r.right(), r.top(), t.hairline);
            let at = r.shrink2(vec2(size::PAD, 0.0));
            place(ui.painter(), at, Align2::LEFT_CENTER, Spans::new(title, font::small(), t.ink_secondary))
        };
        let line = |ui: &mut Ui, l: &Line, value: f32, r: Rect| {
            let from = |x: f32| Rect::from_min_max(pos2(r.left() + x, r.top()), r.max - vec2(size::PAD, 0.0));
            place(ui.painter(), from(LABELS), Align2::LEFT_CENTER, Spans::new(l.label, font::small(), t.ink_secondary));
            let mut clicked = false;
            let mut room = from(value);
            if l.inspect.is_some() {
                let mut bar = Bar::new(ui, t, r);
                let button = bar.chip(Side::Right, l.label, mono("Inspect →", t.ink_primary), false);
                if let Some(b) = button {
                    room.max.x = b.rect.left();
                    clicked = b.on_hover_text("open these in the anomaly table").clicked();
                }
            }
            // The commit comes before what is said about it, a count before its details.
            let first = l.label == "git_sha";
            let value = if first {
                mono(&l.note, t.ink_primary).then("  ", font::tick(), t.ink_muted).then(
                    &l.text,
                    font::tick(),
                    tone(t, l.tone),
                )
            } else {
                mono(&l.text, tone(t, l.tone)).then(&l.note, font::tick(), t.ink_secondary)
            };
            let wanted = value.clone().galley(ui.painter()).size().x;
            place(ui.painter(), room, Align2::LEFT_CENTER, value);
            if wanted > room.width() {
                let id = ui.scope_id().with((l.label, "whole"));
                ui.interact(room, id, Sense::hover()).on_hover_text(format!("{}{}", l.text, l.note));
            }
            clicked
        };
        for (title, lines, value) in [
            ("PROVENANCE", &l.provenance, FACTS),
            ("WRITERS & WATERMARKS", &l.writers, FACTS),
            ("SILENT-FAILURE CHECKS", &l.checks, CHECKS),
        ] {
            section(ui, title, row(ROW + 1.0));
            for l in lines {
                if line(ui, l, value, row(ROW)) {
                    inspect = l.inspect;
                }
            }
        }

        let at = row(ROW + 1.0);
        let title = section(ui, "CHECKPOINT BLEND DAG", at);
        if let Some(f) = &l.fork {
            let rest = Rect::from_min_max(pos2(title.right() + 6.0, at.top()), at.max - vec2(size::PAD, 0.0));
            // A long name loses its beginning and not the step.
            let digit = mono("0", t.ink_muted).galley(ui.painter()).size().x;
            let chars = (rest.width() / digit) as usize;
            let whole = format!("(fork_from: {f})");
            let text = if whole.chars().count() <= chars { whole } else { format!("({})", tail(f, chars.max(4) - 2)) };
            place(ui.painter(), rest, Align2::RIGHT_CENTER, mono(&text, t.annotation_cyan));
        }
        let cells = |ui: &Ui, r: Rect, texts: [(&str, Color32); 4]| {
            let at = |a: f32, b: f32| Rect::from_min_max(pos2(r.left() + a, r.top()), pos2(r.left() + b, r.bottom()));
            let spots = [
                (at(LABELS, 86.0), Align2::LEFT_CENTER),
                (at(84.0, 130.0), Align2::RIGHT_CENTER),
                (at(136.0, 188.0), Align2::RIGHT_CENTER),
                (at(200.0, WIDTH - 2.0 - size::PAD), Align2::LEFT_CENTER),
            ];
            for ((at, anchor), (text, ink)) in spots.into_iter().zip(texts) {
                place(ui.painter(), at, anchor, mono(text, ink));
            }
        };
        let head = ["ROLE", "WEIGHT", "STEP", "URI"].map(|s| (s, t.ink_muted));
        if l.blend.is_empty() {
            line(
                ui,
                &Line { text: "none recorded: trained from scratch".into(), tone: Tone::Quiet, ..Line::default() },
                LABELS,
                row(ROW),
            );
        } else {
            cells(ui, row(ROW), head);
        }
        for (i, b) in l.blend.iter().enumerate() {
            let at = row(ROW);
            // The end of a path says which checkpoint it is.
            let uri = tail(&b.uri, 26);
            let texts = [(b.role, t.ink_primary), (&b.weight, t.ink_primary), (&b.step, t.ink_primary)];
            cells(ui, at, [texts[0], texts[1], texts[2], (&uri, t.ink_secondary)]);
            ui.interact(at, ui.scope_id().with(("blend", i)), Sense::hover()).on_hover_text(&b.uri);
        }

        let at = row(ACTIONS + 1.0);
        section(ui, "AGENT / CLI VERIFICATION", at);
        let mut bar = Bar::new(ui, t, at);
        // Right to left.
        for (name, text) in [("Copy SQL", CHECK), ("Copy CLI", &l.cli), ("Copy MCP", &l.mcp)] {
            if let Some(b) = bar.chip(Side::Right, name, mono(name, t.ink_primary), false)
                && b.on_hover_text(text).clicked()
            {
                copy = Some((text.to_owned(), name == "Copy SQL"));
            }
            bar.gap(Side::Right, 4.0);
        }
        let at = row(COMMAND + LINE * (command.len() - 1) as f32).shrink2(vec2(size::PAD, 1.0));
        ui.painter().rect_filled(at, 0.0, t.bg_input);
        let inner = at.shrink2(vec2(5.0, 3.0));
        let high = inner.height() / command.len() as f32;
        for (i, s) in command.iter().enumerate() {
            let line = Rect::from_min_size(inner.min + vec2(0.0, high * i as f32), vec2(inner.width(), high));
            place(ui.painter(), line, Align2::LEFT_CENTER, Spans::new(s, command_font.clone(), t.ink_primary));
        }
        ui.interact(at, ui.scope_id().with("cli"), Sense::hover()).on_hover_text(&l.cli);
        if let Some(f) = &failure {
            let at = Rect::from_min_size(r.min + vec2(size::PAD, HEAD - 6.0), vec2(WIDTH - 12.0, 12.0));
            ui.interact(at, ui.scope_id().with("failure"), Sense::hover()).on_hover_text(f);
        }
    });

    if let Some((text, sql)) = copy {
        ui.ctx().copy_text(text);
        cx.local.toast = Some(("copied".into(), cx.time + 1.5));
        if sql {
            cx.scene.sql.show(CHECK.into());
            cx.scene.sql.ask = true;
        }
    }
    if let Some(kinds) = inspect
        && let Some(run) = cx.scene.run.clone()
    {
        cx.scene.open_anomalies(&run, kinds);
    }
    if close {
        cx.scene.ledger = false;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use trk_viz_scene::ledger::Blend;

    #[test]
    fn a_full_ledger_stays_below_its_limit() {
        let line = Line::default();
        let row = Blend { role: "weights", weight: String::new(), step: String::new(), uri: String::new() };
        let l = Ledger {
            provenance: vec![line.clone(); 3],
            writers: vec![line.clone(); 2],
            checks: vec![line; 5],
            blend: vec![row; 4],
            ..Ledger::default()
        };
        assert!(height(&l, 2) <= MOST, "{}", height(&l, 2));
    }
}
