//! The read-only SQL drawer, docked above the footer of any screen.

use crate::{
    app::{Cx, Local},
    paint::{self, Bar, Side, Spans, place, vline},
    theme::{WireframeTheme, font, size},
};
use arrow_array::RecordBatch;
use eframe::egui::{self, Align2, Color32, Frame, Id, Panel, Rect, ScrollArea, Sense, Ui, pos2, vec2};
use egui_extras::{Column, TableBuilder};
use std::sync::Arc;
use trk_core::{
    Error,
    api::{MAX_SQL_ROWS, SQL_PRESETS},
    table::{self, Cell, cell},
};
use trk_viz_data::Rows;
use trk_viz_scene::{Scene, format};

/// Share of the window it opens with, and how far it can be dragged.
const SHARE: f32 = 0.36;
const HEIGHT: std::ops::RangeInclusive<f32> = 220.0..=380.0;
const INPUT: f32 = 26.0;
const ROW: f32 = 22.0;

/// How a result's columns are drawn, worked out once per result.
#[derive(Default)]
pub struct View {
    version: u64,
    columns: Vec<Look>,
}

#[derive(Clone, Debug, PartialEq)]
struct Look {
    name: String,
    number: bool,
    digits: Digits,
    width: f32,
}

/// One format for a whole column, so its digits line up.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Digits {
    Fixed(usize),
    Scientific,
}

fn number(c: &Cell<'_>) -> Option<f64> {
    match c {
        Cell::Float(v) => Some(*v),
        Cell::Single(v) => Some(f64::from(*v)),
        _ => None,
    }
}

fn digits(values: impl Iterator<Item = f64>) -> Digits {
    let (mut most, mut least) = (0f64, f64::INFINITY);
    let mut whole = true;
    for v in values.filter(|v| v.is_finite() && *v != 0.0) {
        (most, least) = (most.max(v.abs()), least.min(v.abs()));
        whole &= v.fract() == 0.0;
    }
    match most {
        0.0 => Digits::Fixed(0),
        m if m >= 1e9 || m < 1e-2 && least < 1e-3 => Digits::Scientific,
        _ if whole => Digits::Fixed(0),
        m if m >= 1000.0 => Digits::Fixed(1),
        m if m >= 10.0 => Digits::Fixed(3),
        _ => Digits::Fixed(4),
    }
}

fn text(c: &Cell<'_>, d: Digits) -> String {
    if let Some(v) = number(c).filter(|v| v.is_finite()) {
        return match d {
            Digits::Scientific if v != 0.0 => format!("{v:.3e}"),
            // Rounded to nothing is not nothing.
            Digits::Fixed(n) if v != 0.0 && v.abs() < 0.5 * 10f64.powi(-(n as i32)) => format!("{v:.1e}"),
            Digits::Fixed(0) if v.abs() < 9e15 => format::steps(v as i64),
            Digits::Fixed(n) => format!("{v:.n$}"),
            Digits::Scientific => "0".into(),
        };
    }
    match c {
        Cell::Null => "—".into(),
        Cell::Int(v) => format::steps(*v),
        c => c.to_string().replace(['\n', '\r', '\t'], " "),
    }
}

fn look(b: &RecordBatch, char_w: f32) -> Vec<Look> {
    /// Enough to know how wide the rest is.
    const SEEN: usize = 200;
    let schema = b.schema();
    let of = |(f, a): (&Arc<arrow_schema::Field>, &arrow_array::ArrayRef)| {
        let rows = || (0..b.num_rows()).map(|r| cell(a, r));
        // All of them count here: a fraction only the last row has must not be rounded away.
        let digits = digits(rows().filter_map(|c| number(&c)));
        let size = |c: &Cell<'_>| number(c).filter(|v| v.is_finite()).map_or(0.0, f64::abs);
        let largest = rows().max_by(|a, b| size(a).total_cmp(&size(b)));
        let longest = rows().take(SEEN).chain(largest).map(|c| text(&c, digits).chars().count()).max().unwrap_or(0);
        let chars = longest.max(f.name().chars().count()) as f32;
        let width = (chars * char_w + 2.0 * size::PAD + 6.0).clamp(64.0, 420.0).ceil();
        Look { name: f.name().clone(), number: table::is_number(f.data_type()), digits, width }
    };
    schema.fields().iter().zip(b.columns()).map(of).collect()
}

/// The error as one line: `403 Forbidden: read-only SQL engine rejects write statements`.
fn complaint(f: &trk_viz_data::Failure) -> String {
    format!("{}: {}", f.title(), Error::plain(&f.message))
}

/// Opens the drawer, with a question in it the first time, or closes it.
pub fn toggle(scene: &mut Scene, local: &mut Local) {
    let d = &mut scene.sql;
    d.open = !d.open;
    if d.open {
        local.focus_sql = true;
        if d.text.trim().is_empty() {
            d.choose(0);
        }
    }
}

/// From Settings: close Settings and ensure SQL is open (never toggling an already-open drawer off).
/// From any other screen: toggle SQL normally.
pub fn open_or_toggle(scene: &mut Scene, local: &mut Local) {
    if scene.settings {
        scene.close_settings();
        if !scene.sql.open {
            toggle(scene, local);
        } else {
            local.focus_sql = true;
        }
    } else {
        toggle(scene, local);
    }
}

pub fn show(cx: &mut Cx<'_>, ui: &mut Ui) {
    let t = cx.t;
    let window = ui.ctx().content_rect().height();
    let panel = Panel::bottom("trk_sql_drawer")
        .resizable(true)
        .default_size((window * SHARE).clamp(*HEIGHT.start(), *HEIGHT.end()).round())
        .size_range(HEIGHT);
    panel.frame(Frame::new().fill(t.bg_canvas)).show_separator_line(false).show(ui, |ui| {
        let all = ui.max_rect();
        ui.allocate_rect(all, Sense::hover());
        paint::hline(ui.painter(), all.left()..=all.right(), all.top(), t.hairline_strong);
        let mut y = all.top() + 1.0;
        let mut row = |height: f32| {
            y += height;
            Rect::from_min_max(pos2(all.left(), y - height), pos2(all.right(), y))
        };

        let mut run = ui.input_mut(|i| i.consume_key(egui::Modifiers::COMMAND, egui::Key::Enter));
        let mut bar = Bar::new(ui, t, row(INPUT));
        bar.text(Side::Left, Spans::new("SQL>", font::mono(), t.ink_secondary));
        bar.gap(Side::Left, 6.0);
        let id = Id::unique("sql input");
        let focus = std::mem::take(&mut cx.local.focus_sql);
        let room = bar.room();
        let hint = "SELECT … FROM runs | anomalies | routing | metrics";
        if let Some(r) = bar.input(Side::Left, id, room, &mut cx.scene.sql.text, hint, focus) {
            if r.changed() {
                cx.scene.sql.preset = None;
            }
            // What is typed here is not meant for the lists on the screen above.
            if r.has_focus() {
                run |= cx.keys.enter;
                cx.keys = Default::default();
            }
        }

        let answer = cx.session.sql().map(|a| a.map(|(r, m)| (r.clone(), m.clone())).map_err(complaint));
        let running = cx.session.sql_running() || cx.scene.sql.ask;
        let run_label = format!("Run ({})", crate::chrome::cmd_key(ui.ctx(), "Enter"));
        let mut bar = Bar::new(ui, t, row(ROW));
        let ink = if cx.scene.sql.text.trim().is_empty() { t.ink_muted } else { t.ink_primary };
        run |= bar
            .chip(
                Side::Left,
                "run sql",
                Spans::new(run_label, font::small(), ink),
                !cx.scene.sql.text.trim().is_empty(),
            )
            .is_some_and(|r| r.clicked());
        if bar
            .button(Side::Right, "close sql", Spans::new("×", font::mono(), t.ink_secondary))
            .is_some_and(|r| r.on_hover_text("close (Esc)").clicked())
        {
            cx.scene.sql.open = false;
        }
        bar.gap(Side::Right, 8.0);
        if let Some(Ok((rows, _))) = &answer {
            let copy =
                bar.chip(Side::Right, "copy sql tsv", Spans::new("Copy TSV", font::small(), t.ink_primary), false);
            if copy.is_some_and(|r| r.clicked()) {
                bar.ui.ctx().copy_text(table::tsv(&rows.batch));
                cx.local.toast =
                    Some((format!("{} rows copied", format::steps(rows.batch.num_rows() as i64)), cx.time + 1.5));
            }
        }
        bar.gap(Side::Left, 10.0);
        status(&mut bar, t, answer.as_ref(), running);

        let line = row(ROW);
        paint::hline(ui.painter(), all.left()..=all.right(), line.top(), t.hairline);
        let mut bar = Bar::new(ui, t, line);
        bar.text(Side::Left, Spans::new("Presets", font::small(), t.ink_muted));
        bar.gap(Side::Left, 6.0);
        for (i, p) in SQL_PRESETS.iter().enumerate() {
            let on = cx.scene.sql.preset == Some(i);
            let ink = if on { t.ink_primary } else { t.ink_secondary };
            let label = Spans::new(format!("{}: {}", i + 1, p.name), font::small(), ink);
            if let Some(r) = bar.chip(Side::Left, ("preset", i), label, on)
                && r.on_hover_text(p.sql).clicked()
            {
                cx.scene.sql.choose(i);
            }
            bar.gap(Side::Left, 4.0);
        }
        if run && !cx.scene.sql.text.trim().is_empty() {
            cx.scene.sql.ask = true;
        }

        if let Some(Err(e)) = &answer {
            let line = row(ROW);
            ui.painter().rect_filled(line, 0.0, t.nan_vermilion.gamma_multiply(0.12));
            let at = line.shrink2(vec2(size::PAD, 0.0));
            place(ui.painter(), at, Align2::LEFT_CENTER, Spans::new(e, font::mono(), t.nan_vermilion));
            ui.interact(line, ui.scope_id().with("sql error"), Sense::hover()).on_hover_text(e);
        }
        let from = row(0.0).bottom();
        let body = Rect::from_min_max(pos2(all.left(), from), all.max);
        paint::hline(ui.painter(), all.left()..=all.right(), body.top(), t.hairline);
        if let Some(Ok((rows, _))) = &answer {
            results(cx, ui, rows, Rect::from_min_max(body.min + vec2(0.0, 1.0), body.max));
        }
    });
}

fn status(
    bar: &mut Bar<'_>,
    t: &WireframeTheme,
    answer: Option<&Result<(Arc<Rows>, trk_viz_data::Meta), String>>,
    running: bool,
) {
    let mono = |s: String, c| Spans::new(s, font::footer(), c);
    let cap = format!("RO (cap {}k)", MAX_SQL_ROWS / 1000);
    let text = match answer {
        _ if running => mono(format!("running… · {cap}"), t.ink_muted),
        Some(Ok((rows, meta))) => {
            let n = format!("{} rows", format::steps(rows.batch.num_rows() as i64));
            let more = if rows.truncated { " (capped)" } else { "" };
            let ms = meta.server_us.map_or("—".into(), |us| format::millis(us as f64 / 1e3));
            let snap = match meta.snapshot {
                Some(s) if rows.live.is_empty() => format!(" · snap={s}"),
                Some(s) => format!(" · snap={s} ({} live)", rows.live.replace(',', ", ")),
                None => String::new(),
            };
            mono(n, t.ink_primary).then(more, font::footer(), t.spike_amber).then(
                format!(" · {ms}{snap} · {cap}"),
                font::footer(),
                t.ink_secondary,
            )
        }
        Some(Err(_)) => mono(format!("failed · {cap}"), t.ink_muted),
        None => mono(cap, t.ink_muted),
    };
    bar.text(Side::Left, text);
}

fn results(cx: &mut Cx<'_>, ui: &mut Ui, rows: &Rows, body: Rect) {
    let t = cx.t;
    let b = &rows.batch;
    if cx.local.sql.version != cx.session.sql_version() {
        let char_w = ui.ctx().fonts_mut(|f| f.glyph_width(&font::mono(), '0')).max(1.0);
        cx.local.sql = View { version: cx.session.sql_version(), columns: look(b, char_w) };
    }
    let columns = &cx.local.sql.columns;
    if columns.is_empty() {
        return;
    }
    let mut inner = ui.new_child(egui::UiBuilder::new().max_rect(body));
    let shown = ((body.height() - ROW + 0.5) / ROW).floor().max(1.0) * ROW;
    let wide: f32 = columns.iter().map(|c| c.width).sum();
    ScrollArea::horizontal().id_salt("sql columns").auto_shrink(false).show(&mut inner, |ui| {
        ui.set_min_width(wide.max(body.width()));
        let mut builder = TableBuilder::new(ui)
            .id_salt(("sql rows", cx.local.sql.version))
            .striped(true)
            .sense(Sense::hover())
            .auto_shrink(false)
            .min_scrolled_height(0.0)
            .max_scroll_height(shown);
        for c in columns {
            builder = builder.column(Column::exact(c.width).clip(true));
        }
        // What is left stays empty: stretched columns would tear numbers away from their names.
        builder = builder.column(Column::remainder());
        let anchor = |c: &Look| if c.number { Align2::RIGHT_CENTER } else { Align2::LEFT_CENTER };
        let mut edges = vec![];
        let ends = builder
            .header(ROW, |mut row| {
                for c in columns {
                    row.col(|ui| {
                        let at = ui.max_rect();
                        edges.push(at.right());
                        let name = Spans::new(&c.name, font::mono(), t.ink_secondary);
                        place(ui.painter(), at.shrink2(vec2(size::PAD, 0.0)), anchor(c), name);
                    });
                }
                row.col(|ui| {
                    let at = ui.max_rect();
                    paint::hline(
                        &ui.painter().with_clip_rect(body),
                        body.left()..=body.right(),
                        at.bottom() - 1.0,
                        t.hairline,
                    );
                });
            })
            .body(|b_| {
                b_.rows(ROW, b.num_rows(), |mut row| {
                    let r = row.index();
                    for (c, a) in columns.iter().zip(b.columns()) {
                        row.col(|ui| {
                            let value = cell(a, r);
                            let ink: Color32 = match &value {
                                Cell::Null => t.ink_muted,
                                v if number(v).is_some_and(f64::is_nan) => t.nan_vermilion,
                                _ => t.ink_primary,
                            };
                            let at = ui.max_rect().shrink2(vec2(size::PAD, 0.0));
                            place(ui.painter(), at, anchor(c), Spans::new(text(&value, c.digits), font::mono(), ink));
                        });
                    }
                    row.col(|_| {});
                });
            });
        let bottom = body.top() + ROW + (b.num_rows() as f32 * ROW - ends.state.clamped_offset().y).clamp(0.0, shown);
        for x in edges {
            vline(ui.painter(), x - 1.0, body.top()..=bottom, t.hairline);
        }
    });
    if b.num_rows() == 0 {
        let line = Rect::from_min_size(body.min + vec2(size::PAD, ROW), vec2(300.0, ROW));
        place(ui.painter(), line, Align2::LEFT_CENTER, Spans::new("no rows", font::mono(), t.ink_muted));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{ArrayRef, Float64Array, Int64Array, StringArray};

    #[test]
    fn a_column_keeps_one_format() {
        let d = |v: &[f64]| digits(v.iter().copied());
        assert_eq!(d(&[1.8421, 0.6138]), Digits::Fixed(4));
        assert_eq!((d(&[84.21, 3.0]), d(&[84.0, 3.0])), (Digits::Fixed(3), Digits::Fixed(0)));
        assert_eq!((d(&[3e-4, 1e-3]), d(&[2e12, 1.0])), (Digits::Scientific, Digits::Scientific));
        assert_eq!(d(&[f64::NAN]), Digits::Fixed(0));
        assert_eq!(text(&Cell::Float(84.21), Digits::Fixed(3)), "84.210");
        assert_eq!(text(&Cell::Float(1e-7), Digits::Fixed(4)), "1.0e-7");
        assert_eq!(text(&Cell::Float(18_432.0), Digits::Fixed(0)), "18,432");
        assert_eq!(
            (text(&Cell::Null, Digits::Fixed(4)), text(&Cell::Float(f64::NAN), Digits::Fixed(4))),
            ("—".into(), "NaN".into())
        );
        assert_eq!(text(&Cell::Int(390_450), Digits::Fixed(0)), "390,450");
    }

    #[test]
    fn numbers_go_right_and_widths_fit() {
        let name: ArrayRef = Arc::new(StringArray::from(vec!["marin-535b-fork-lr2e4", "x"]));
        let step: ArrayRef = Arc::new(Int64Array::from(vec![Some(390_450), None]));
        let loss: ArrayRef = Arc::new(Float64Array::from(vec![1.8394, f64::NAN]));
        let b = RecordBatch::try_from_iter([("run_id", name), ("step", step), ("loss", loss)]).unwrap();
        let l = look(&b, 7.2);
        assert_eq!([l[0].number, l[1].number, l[2].number], [false, true, true]);
        assert!(l[0].width > l[1].width && l[1].width >= 64.0);
    }

    #[test]
    fn errors_read_as_one_line() {
        let f = trk_viz_data::Failure {
            status: 403,
            message: "forbidden: read-only SQL engine rejects write statements".into(),
        };
        assert_eq!(complaint(&f), "403 Forbidden: read-only SQL engine rejects write statements");
    }
}
