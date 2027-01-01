//! Screen 1: Runs table with live filter, `[Active Fleet]` triage preset, MFU/HB AGE columns, and virtualized rows.

use crate::state::AppState;
use crate::theme::{Colors, font, size};
use rune::{Align, El, ScrollSpec, col, el, row, text, text_input};
use std::borrow::Cow;
use trk_core::{NULL, RunState, filter::STALE_AFTER_MS};
use trk_viz_data::RunsTable;
use trk_viz_scene::{
    fleet, format,
    link::{Kinds, Screen},
    scene::FAVORITE_RUN,
};

const W_CHECK: f32 = 28.0;
const W_STATE: f32 = 76.0;
const W_STEP: f32 = 84.0;
const W_LOSS: f32 = 86.0;
const W_BPB: f32 = 86.0;
const W_GRAD: f32 = 86.0;
const W_LR: f32 = 78.0;
const W_MFU: f32 = 66.0;
const W_HB: f32 = 66.0;
const W_ANOM: f32 = 108.0;

pub fn view(s: &AppState, c: &Colors) -> El {
    let mut root = col().key("screen-runs").w_full().grow(1.0).min_h(0.0).fill(c.bg_canvas);
    root = root.child(toolbar(s, c));
    if s.state_menu_open {
        root = root.child(state_picker_strip(s, c));
    }
    if s.scene.fleet && s.derived.runs.table.is_some() {
        root = root.child(fleet_strip(s, c));
    }
    root = root.child(table_header(s, c));
    root = root.child(table_body(s, c));
    root
}

fn toolbar(s: &AppState, c: &Colors) -> El {
    let checked = s.scene.checked.len();
    let can_compare = checked >= 2;
    let current_state =
        s.scene.filter.split_whitespace().find_map(|w| w.strip_prefix("state:")).unwrap_or("All").to_owned();

    let count_el = if let Some(err) = &s.derived.runs.filter_error {
        text(err.as_str()).font(font::MONO).color(c.nan_vermilion).truncate()
    } else if let Some(table) = &s.derived.runs.table {
        let shown = format::steps(s.derived.runs.shown.len() as i64);
        let total = format::steps(table.total as i64);
        let ms = if s.derived.runs.filter_us < 5.0 {
            "<0.01 ms".to_owned()
        } else {
            format!("{:.2} ms", s.derived.runs.filter_us / 1e3)
        };
        let partial = match table.is_complete() {
            true => String::new(),
            false => format!(" · only {} loaded", format::steps(table.id.len() as i64)),
        };
        text(format!("{shown} / {total} runs ({ms}){partial}")).font(font::MONO).color(c.ink_secondary)
    } else {
        text(if s.derived.status.is_loading { "fetching runs…" } else { "no runs" }).font(font::MONO).color(c.ink_muted)
    };

    let mut left = row()
        .items_center()
        .gap(6.0)
        .min_w(0.0)
        .shrink()
        .child(text("[/]").font(font::MONO).color(c.ink_muted))
        .child(
            row().w(280.0).h(20.0).px(6.0).items_center().fill(c.bg_input).border(1.0, c.hairline).child(
                text_input(&s.filter_edit, font::MONO)
                    .key("runs-filter-input")
                    .label("Filter runs")
                    .placeholder("lr <= 3e-4 loss < 2.2 state:run", c.ink_muted)
                    .color(c.ink_primary)
                    .grow(1.0)
                    .on_edit(|s: &mut AppState| &mut s.filter_edit)
                    .on_input_change(|s: &mut AppState, _| {
                        s.scene.filter = s.filter_edit.text.clone();
                        s.scene.sync_fleet_from_filter();
                        s.runs_row = None;
                        s.mark_dirty();
                    }),
            ),
        )
        .child(count_el)
        .child(
            row()
                .key("btn-active-fleet")
                .role("button")
                .h(20.0)
                .px(7.0)
                .items_center()
                .fill(if s.scene.fleet { c.bg_selected } else { c.bg_canvas })
                .border(1.0, if s.scene.fleet { c.accent_active } else { c.hairline })
                .hover(c.bg_hover)
                .on_press(|s: &mut AppState| s.toggle_fleet())
                .child(
                    text("[Active Fleet]")
                        .font(if s.scene.fleet { font::UI_BOLD } else { font::UI })
                        .color(if s.scene.fleet { c.ink_primary } else { c.ink_secondary }),
                ),
        )
        .child(
            row()
                .key("btn-state-filter")
                .role("button")
                .h(20.0)
                .px(7.0)
                .items_center()
                .fill(c.bg_canvas)
                .border(1.0, c.hairline)
                .hover(c.bg_hover)
                .on_press(|s: &mut AppState| {
                    s.state_menu_open = !s.state_menu_open;
                    s.mark_dirty();
                })
                .child(text(format!("[State: {current_state} ▾]")).font(font::UI).color(c.ink_secondary)),
        );

    if !s.scene.filter.is_empty() || s.scene.fleet {
        left = left.child(
            row()
                .key("btn-runs-reset")
                .role("button")
                .h(20.0)
                .px(7.0)
                .items_center()
                .hover(c.bg_hover)
                .on_press(|s: &mut AppState| {
                    s.scene.filter.clear();
                    s.scene.fleet = false;
                    s.sync_filter_edit();
                })
                .child(text("[Reset (Esc)]").font(font::UI).color(c.ink_primary)),
        );
    }

    let compare_btn = row()
        .key("btn-compare")
        .role("button")
        .h(20.0)
        .px(8.0)
        .items_center()
        .fill(if can_compare { c.bg_selected } else { c.bg_panel })
        .border(1.0, if can_compare { c.accent_active } else { c.hairline })
        .hover(c.bg_hover)
        .on_press(|s: &mut AppState| {
            if s.scene.checked.len() >= 2 {
                s.go(Screen::Compare);
            }
        })
        .child(
            text(format!("[Compare ({checked})]"))
                .font(if can_compare { font::UI_BOLD } else { font::UI })
                .color(if can_compare { c.ink_primary } else { c.ink_muted }),
        );

    row()
        .key("runs-toolbar")
        .w_full()
        .h(size::TOOLBAR)
        .px(8.0)
        .justify_between()
        .items_center()
        .fill(c.bg_panel)
        .border_sides([0.0, 0.0, 1.0, 0.0], c.hairline)
        .child(left)
        .child(compare_btn)
}

fn state_picker_strip(_s: &AppState, c: &Colors) -> El {
    let items = [
        ("", "All"),
        ("state:run", "run"),
        ("state:stale", "stale"),
        ("state:fin", "fin"),
        ("state:fail", "fail"),
        ("state:crash", "crash"),
        ("state:pre", "pre"),
    ];
    let mut r = row()
        .key("state-picker-strip")
        .w_full()
        .h(22.0)
        .px(8.0)
        .gap(6.0)
        .items_center()
        .fill(c.bg_panel)
        .border_sides([0.0, 0.0, 1.0, 0.0], c.hairline)
        .child(text("STATE:").font(font::SMALL).color(c.ink_muted));

    for (token, lbl) in items {
        let tok = token.to_owned();
        r = r.child(
            row()
                .key(format!("pick-state-{lbl}"))
                .role("button")
                .h(18.0)
                .px(6.0)
                .items_center()
                .fill(c.bg_canvas)
                .border(1.0, c.hairline)
                .hover(c.bg_hover)
                .on_press(move |s: &mut AppState| {
                    let mut words: Vec<&str> =
                        s.scene.filter.split_whitespace().filter(|w| !w.starts_with("state:")).collect();
                    if !tok.is_empty() {
                        words.push(&tok);
                    }
                    s.scene.filter = words.join(" ");
                    s.scene.sync_fleet_from_filter();
                    s.state_menu_open = false;
                    s.sync_filter_edit();
                })
                .child(text(lbl).font(font::MONO).color(c.ink_primary)),
        );
    }
    r
}

fn fleet_strip(s: &AppState, c: &Colors) -> El {
    let f = &s.derived.runs.fleet_summary;
    let stale_ink = if f.stale > 0 { c.spike_amber } else { c.ink_muted };
    let spike_ink = if f.with_spikes > 0 { c.spike_amber } else { c.ink_muted };
    let nan_ink = if f.with_nans > 0 { c.nan_vermilion } else { c.ink_muted };

    let mut r = row()
        .key("fleet-triage-strip")
        .w_full()
        .h(size::FLEET_STRIP)
        .px(8.0)
        .gap(8.0)
        .items_center()
        .fill(c.bg_panel)
        .border_sides([0.0, 0.0, 1.0, 0.0], c.hairline)
        .child(text(format!("FLEET: {} active", f.active)).font(font::MONO_BOLD).color(c.ink_primary))
        .child(text("·").font(font::MONO).color(c.ink_muted))
        .child(text(format!("● {} healthy", f.healthy)).font(font::MONO).color(c.healthy_green))
        .child(text("·").font(font::MONO).color(c.ink_muted))
        .child(text(format!("◐ {} stale (>30s)", f.stale)).font(font::MONO).color(stale_ink))
        .child(text("·").font(font::MONO).color(c.ink_muted))
        .child(text(format!("▲ {} spike", f.with_spikes)).font(font::MONO).color(spike_ink))
        .child(text("·").font(font::MONO).color(c.ink_muted))
        .child(text(format!("⚠ {} NaN", f.with_nans)).font(font::MONO).color(nan_ink));

    if let Some(avg) = f.avg_mfu {
        let delta_str = f.delta_vs_peak_pp.map_or(String::new(), |d| format!(" ({d:+.1} pp vs peak)"));
        let delta_ink = if f.delta_vs_peak_pp.is_some_and(|d| d < -2.0) { c.spike_amber } else { c.ink_secondary };
        r = r
            .child(text("·").font(font::MONO).color(c.ink_muted))
            .child(text(format!("avg MFU {avg:.1}%{delta_str}")).font(font::MONO).color(delta_ink));
    }
    r
}

fn sort_header_cell(s: &AppState, c: &Colors, key: &'static str, title: &'static str, width: f32, right: bool) -> El {
    let sorted = s.scene.sort.column == key;
    let label = if sorted {
        format!("{title} {}", if s.scene.sort.descending { "▾" } else { "▴" })
    } else {
        title.to_owned()
    };
    let ink = if sorted { c.ink_primary } else { c.ink_secondary };
    let mut cell = row()
        .key(format!("col-hdr-{key}"))
        .role("button")
        .w(width)
        .h_full()
        .px(6.0)
        .items_center()
        .hover(c.bg_hover)
        .on_press(move |s: &mut AppState| {
            s.scene.sort.click(key);
            s.mark_dirty();
        });
    if right {
        cell = cell.justify_end();
    }
    cell.child(text(label).font(font::SMALL).color(ink).truncate())
}

fn table_header(s: &AppState, c: &Colors) -> El {
    let sorted_name = s.scene.sort.column == "name";
    let name_label = if sorted_name {
        format!("RUN {}", if s.scene.sort.descending { "▾" } else { "▴" })
    } else {
        "RUN".to_owned()
    };
    let mut h = row()
        .key("runs-table-header")
        .w_full()
        .h(size::TABLE_HEADER)
        .items_center()
        .fill(c.bg_panel)
        .border_sides([0.0, 0.0, 1.0, 0.0], c.hairline)
        .child(row().w(W_CHECK).h_full().center().child(text("[ ]").font(font::TICK).color(c.ink_muted)))
        .child(
            row()
                .key("col-hdr-name")
                .role("button")
                .grow(1.0)
                .min_w(180.0)
                .h_full()
                .px(6.0)
                .items_center()
                .hover(c.bg_hover)
                .on_press(|s: &mut AppState| {
                    s.scene.sort.click("name");
                    s.mark_dirty();
                })
                .child(text(name_label).font(font::SMALL).color(if sorted_name {
                    c.ink_primary
                } else {
                    c.ink_secondary
                })),
        )
        .child(sort_header_cell(s, c, "state", "STATE", W_STATE, false))
        .child(sort_header_cell(s, c, "step", "STEP", W_STEP, true))
        .child(sort_header_cell(s, c, "loss_lst", "LOSS", W_LOSS, true))
        .child(sort_header_cell(s, c, "bpb_ckpt", "BPB", W_BPB, true))
        .child(sort_header_cell(s, c, "grad_max", "GRAD", W_GRAD, true))
        .child(sort_header_cell(s, c, "lr", "LR", W_LR, true));

    if s.scene.fleet {
        h = h
            .child(sort_header_cell(s, c, "mfu", "MFU", W_MFU, true))
            .child(sort_header_cell(s, c, "hb_age", "HB AGE", W_HB, true));
    }
    h.child(sort_header_cell(s, c, "spike_count", "ANOMALIES", W_ANOM, true))
}

fn table_body(s: &AppState, c: &Colors) -> El {
    let Some(table) = &s.derived.runs.table else {
        let note = if s.derived.status.is_loading { "fetching snap=head…" } else { "no project on this server yet" };
        return col().w_full().grow(1.0).min_h(0.0).padding(12.0).child(text(note).font(font::MONO).color(c.ink_muted));
    };

    if s.derived.runs.shown.is_empty() {
        let msg = if table.is_empty() {
            "No runs found. Seed Marin sample: trk bench seed-marin".to_owned()
        } else {
            format!("0 / {} runs match filter.", format::steps(table.total as i64))
        };
        return col()
            .w_full()
            .grow(1.0)
            .min_h(0.0)
            .padding(12.0)
            .child(text(msg).font(font::MONO).color(c.ink_secondary));
    }

    let count = s.derived.runs.shown.len();
    col().key("runs-scroll").w_full().grow(1.0).min_h(0.0).scroll(ScrollSpec { stick_bottom: false }).child(
        col().key("runs-vrows").w_full().virtual_rows(
            count,
            size::TABLE_ROW,
            |s: &AppState, idx| {
                let row_id = s
                    .derived
                    .runs
                    .shown
                    .get(idx)
                    .and_then(|&r| s.derived.runs.table.as_ref().and_then(|t| t.id.get(r as usize).copied()))
                    .unwrap_or(idx as i64);
                Cow::Owned(format!("run-row-{row_id}"))
            },
            |s: &AppState, idx| build_run_row(s, idx),
        ),
    )
}

fn build_run_row(s: &AppState, idx: usize) -> El {
    let c = Colors::of(s.scene.theme);
    let Some(table) = &s.derived.runs.table else {
        return el().h(size::TABLE_ROW);
    };
    let Some(&r_u32) = s.derived.runs.shown.get(idx) else {
        return el().h(size::TABLE_ROW);
    };
    let r = r_u32 as usize;
    let Some(&run_id) = table.id.get(r) else {
        return el().h(size::TABLE_ROW);
    };
    let run_name = table.name(r).to_owned();
    let checked = s.scene.checked.contains(&run_id);
    let is_fav_pin = !s.scene.fleet && idx == 0 && run_name == FAVORITE_RUN;
    let bg = if s.runs_row == Some(idx) {
        c.bg_selected
    } else if idx % 2 == 1 {
        c.bg_row_alt
    } else {
        c.bg_canvas
    };

    // Checkbox cell.
    let checkbox = row()
        .key(format!("chk-{run_id}"))
        .role("checkbox")
        .checked(checked)
        .w(W_CHECK)
        .h_full()
        .center()
        .on_press(move |s: &mut AppState| s.toggle_checked(run_id))
        .child(
            el().size(11.0, 11.0)
                .border(1.0, if checked { c.ink_primary } else { c.hairline_strong })
                .center()
                .child(el().size(5.0, 5.0).fill(if checked { c.ink_primary } else { rune::Color::TRANSPARENT })),
        );

    // Name + parent arrow + group/tags meta.
    let has_parent = table.parent[r] != NULL;
    let about = [table.text("group", r), table.text("tags", r)]
        .into_iter()
        .flatten()
        .filter(|v| !v.is_empty())
        .collect::<Vec<_>>()
        .join(" · ");
    let mut name_cell = row()
        .grow(1.0)
        .min_w(180.0)
        .h_full()
        .px(6.0)
        .gap(5.0)
        .items_center()
        .child(text(if has_parent { "↳" } else { " " }).font(font::UI).color(c.annotation_cyan).w(10.0))
        .child(text(run_name.clone()).font(font::MONO).color(c.ink_primary).truncate());
    if !about.is_empty() {
        name_cell = name_cell.child(text(about).font(font::SMALL).color(c.ink_muted).truncate());
    }

    // State badge.
    let (glyph, word, state_col) = match table.state[r] {
        RunState::Running if table.is_stale(r, s.now_ms) => ("◐", "stale", c.spike_amber),
        RunState::Running => ("●", "run", c.healthy_green),
        RunState::Created => ("○", "new", c.ink_muted),
        RunState::Finished => ("○", "fin", c.ink_muted),
        RunState::Failed => ("×", "fail", c.nan_vermilion),
        RunState::Crashed => ("×", "crash", c.nan_vermilion),
        RunState::Killed => ("×", "kill", c.ink_muted),
        RunState::Preempted => ("‖", "pre", c.spike_amber),
    };
    let state_cell = row()
        .w(W_STATE)
        .h_full()
        .px(6.0)
        .gap(4.0)
        .items_center()
        .child(text(glyph).font(font::MONO).color(state_col))
        .child(text(word).font(font::MONO).color(state_col));

    // Numeric columns.
    let step_txt = if table.step[r] == NULL { "—".to_owned() } else { format::steps(table.step[r]) };
    let step_ink = if table.step[r] == NULL { c.ink_muted } else { c.ink_primary };

    let num_cell = |key: &str, w: f32| -> El {
        let (txt, ink) = fmt_num_cell(table, key, r, &c);
        row()
            .w(w)
            .h_full()
            .px(6.0)
            .items_center()
            .justify_end()
            .child(text(txt).font(font::MONO).color(ink).align(Align::End).truncate())
    };

    let open_name = run_name.clone();
    let mut click_body = row()
        .grow(1.0)
        .min_w(0.0)
        .h_full()
        .items_center()
        .on_press(move |s: &mut AppState| {
            s.runs_row = Some(idx);
            s.scene.open_run(&open_name);
            s.mark_dirty();
        })
        .child(name_cell)
        .child(state_cell)
        .child(
            row()
                .w(W_STEP)
                .h_full()
                .px(6.0)
                .items_center()
                .justify_end()
                .child(text(step_txt).font(font::MONO).color(step_ink).align(Align::End)),
        )
        .child(num_cell("loss_lst", W_LOSS))
        .child(num_cell("bpb_ckpt", W_BPB))
        .child(num_cell("grad_max", W_GRAD))
        .child(num_cell("lr", W_LR));

    if s.scene.fleet {
        let (mfu_txt, mfu_ink) = match table.number("mfu", r) {
            None => ("—".to_owned(), c.ink_muted),
            Some(v) if v.is_nan() => ("NaN".to_owned(), c.nan_vermilion),
            Some(_) => {
                let pct = fleet::mfu_percent(table, r).unwrap_or(0.0);
                let dropped = fleet::mfu_drop_pct(table, r).is_some_and(|d| d > fleet::MFU_DROP_WARN);
                (format!("{pct:.1}%"), if dropped { c.spike_amber } else { c.ink_primary })
            }
        };
        let (hb_txt, hb_ink) = match fleet::hb_age_ms(table, r, s.now_ms) {
            None => ("—".to_owned(), c.ink_muted),
            Some(ms) => {
                let lbl = if ms < 10_000 { format!("{:.1}s", ms as f64 / 1000.0) } else { format::age(ms) };
                (lbl, if ms > STALE_AFTER_MS { c.spike_amber } else { c.healthy_green })
            }
        };
        click_body = click_body
            .child(
                row()
                    .w(W_MFU)
                    .h_full()
                    .px(6.0)
                    .items_center()
                    .justify_end()
                    .child(text(mfu_txt).font(font::MONO).color(mfu_ink)),
            )
            .child(
                row()
                    .w(W_HB)
                    .h_full()
                    .px(6.0)
                    .items_center()
                    .justify_end()
                    .child(text(hb_txt).font(font::MONO).color(hb_ink)),
            );
    }

    // Anomalies cell: clickable to jump straight into Screen 3 anomaly table!
    let spikes = table.spikes[r];
    let nans = table.nans[r];
    let sp_name = run_name.clone();
    let nn_name = run_name;
    let anom_cell = row()
        .w(W_ANOM)
        .h_full()
        .px(6.0)
        .gap(8.0)
        .items_center()
        .justify_end()
        .child(
            row()
                .key(format!("anom-sp-{run_id}"))
                .role("button")
                .px(2.0)
                .on_press(move |s: &mut AppState| {
                    s.scene.open_anomalies(&sp_name, Kinds::Spikes);
                    s.mark_dirty();
                })
                .child(text(format!("▲{spikes}")).font(font::MONO).color(if spikes > 0 {
                    c.spike_amber
                } else {
                    c.ink_muted
                })),
        )
        .child(
            row()
                .key(format!("anom-nn-{run_id}"))
                .role("button")
                .px(2.0)
                .on_press(move |s: &mut AppState| {
                    s.scene.open_anomalies(&nn_name, Kinds::Nans);
                    s.mark_dirty();
                })
                .child(text(format!("⚠{nans}")).font(font::MONO).color(if nans > 0 {
                    c.nan_vermilion
                } else {
                    c.ink_muted
                })),
        );

    let mut whole = row()
        .w_full()
        .h(size::TABLE_ROW)
        .items_center()
        .fill(bg)
        .hover(c.bg_hover)
        .child(checkbox)
        .child(click_body)
        .child(anom_cell);
    if is_fav_pin {
        whole = whole.border_sides([0.0, 0.0, 1.0, 0.0], c.hairline_strong);
    }
    whole
}

fn fmt_num_cell(table: &RunsTable, key: &str, r: usize, c: &Colors) -> (String, rune::Color) {
    match table.number(key, r) {
        None => ("—".to_owned(), c.ink_muted),
        Some(v) if v.is_nan() => ("NaN".to_owned(), c.nan_vermilion),
        Some(v) if key == "lr" => (format::scientific(v, 2), c.ink_primary),
        Some(v) if key == "grad_max" => {
            (format::fixed(v, 3), if table.spikes[r] > 0 { c.spike_amber } else { c.ink_primary })
        }
        Some(v) => (format::fixed(v, 4), c.ink_primary),
    }
}
