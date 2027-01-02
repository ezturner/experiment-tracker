//! Screen 7 (`7:Evals`): Anti-cherry-picking Checkpoint Eval Matrix and docked progression drawer.

use crate::chart;
use crate::chrome::{chip_btn, seg_group};
use crate::state::AppState;
use crate::theme::{Colors, font, radius, size};
use rune::{Align as TextAlign, El, ScrollSpec, canvas, col, el, row, text};
use trk_core::Goal;
use trk_viz_scene::{
    compare::letter,
    evals::{
        self, EvalGroup, EvalMatrix, EvalMode, EvalRow, EvalSort, HashStatus, HeldoutStatus, format_delta,
        format_score, format_z,
    },
    link::Align,
};

const W_BENCH: f32 = 256.0;
const W_HASH: f32 = 88.0;
const W_BASE: f32 = 160.0;
const W_COL: f32 = 196.0;

pub fn view(s: &AppState, c: &Colors) -> El {
    let mut root = col().key("screen-evals").w_full().grow(1.0).min_h(0.0).fill(c.bg_canvas);

    // Top control strip (checkpoint chips + copy actions, then group/mode/sort bar).
    root = root.child(column_bar(s, c)).child(filter_bar(s, c));

    if !s.derived.evals.errors.is_empty() {
        let mut errs = col().key("evals-errors").w_full().grow(1.0).padding(12.0).gap(4.0).fill(c.bg_canvas);
        for (i, msg) in s.derived.evals.errors.iter().enumerate() {
            errs = errs.child(text(msg.as_str()).key(format!("eval-err-{i}")).font(font::MONO).color(c.nan_vermilion));
        }
        return root.child(errs);
    }

    let Some(m) = &s.derived.evals.matrix else {
        let msg = if s.derived.status.is_loading {
            "fetching eval benchmarks…"
        } else {
            "eval matrix needs at least two runs to compare"
        };
        return root.child(
            col()
                .key("screen-evals-loading")
                .w_full()
                .grow(1.0)
                .padding(16.0)
                .fill(c.bg_canvas)
                .child(text(msg).font(font::MONO).color(c.ink_muted)),
        );
    };

    if m.columns.len() < 2 {
        return root.child(
            col()
                .key("screen-evals-need-two")
                .w_full()
                .grow(1.0)
                .padding(16.0)
                .fill(c.bg_canvas)
                .child(text("eval matrix needs at least two runs to compare").font(font::MONO).color(c.ink_muted)),
        );
    }

    if m.rows.is_empty() {
        return root.child(
            col()
                .key("screen-evals-empty")
                .w_full()
                .grow(1.0)
                .padding(16.0)
                .fill(c.bg_canvas)
                .child(text("no eval benchmarks logged for the selected runs").font(font::MONO).color(c.ink_muted)),
        );
    }

    root = root.child(table_header(m, c)).child(scorecard_row(m, c)).child(matrix_body(s, m, c));

    if s.scene.evals.drawer {
        root = root.child(progression_drawer(s, m, c));
    }

    root
}

fn column_bar(s: &AppState, c: &Colors) -> El {
    let mut left = row().items_center().gap(6.0).min_w(0.0).shrink();
    if let Some(m) = &s.derived.evals.matrix {
        for (idx, col_meta) in m.columns.iter().enumerate() {
            let swatch = c.series_color(idx);
            let l = letter(idx);
            let dirty = if col_meta.dirty { " *" } else { "" };
            let pin =
                s.scene.evals.runs.get(idx).and_then(|r| r.snapshot).map_or(String::new(), |n| format!(" snap={n}"));
            let mut chip = row()
                .key(format!("eval-chip-{idx}"))
                .h(22.0)
                .px(6.0)
                .gap(5.0)
                .items_center()
                .radius(crate::theme::radius::CONTROL)
                .fill(if idx == 0 { c.accent_tint } else { c.bg_canvas })
                .border(1.0, if idx == 0 { swatch } else { c.hairline })
                .child(el().size(7.0, 7.0).fill(swatch))
                .child(
                    row()
                        .role("button")
                        .on_press(move |s: &mut AppState| {
                            s.scene.evals.promote(idx);
                            s.mark_dirty();
                        })
                        .child(
                            text(format!("{l}: {}{dirty}{pin}", col_meta.tag)).font(font::MONO).color(c.ink_primary),
                        ),
                );
            if m.columns.len() > 2 {
                chip = chip.child(
                    row()
                        .key(format!("eval-rm-{idx}"))
                        .role("button")
                        .px(2.0)
                        .on_press(move |s: &mut AppState| {
                            s.scene.evals.remove(idx);
                            s.mark_dirty();
                        })
                        .child(text("×").font(font::MONO).color(c.ink_muted)),
                );
            }
            left = left.child(chip);
        }
    }

    let (label, ink) = match s.scene.evals.is_pinned() {
        true => ("[pinned · Resume Live]", c.spike_amber),
        false => ("[Pin]", c.ink_secondary),
    };
    let pin = row()
        .key("btn-evals-pin")
        .role("button")
        .h(20.0)
        .px(6.0)
        .items_center()
        .border(1.0, c.hairline)
        .hover(c.bg_hover)
        .on_press(|s: &mut AppState| {
            s.session.toggle_eval_pin(&mut s.scene);
            s.mark_dirty();
        })
        .child(text(label).font(font::SMALL).color(ink));
    let right = row()
        .items_center()
        .gap(6.0)
        .child(pin)
        .child(
            row()
                .key("btn-evals-copy-tsv")
                .role("button")
                .h(20.0)
                .px(8.0)
                .items_center()
                .radius(radius::CONTROL)
                .fill(c.bg_canvas)
                .border(1.0, c.hairline_strong)
                .hover(c.bg_hover)
                .on_press(|s: &mut AppState, tx: &mut rune::Tx| {
                    if let Some(m) = &s.derived.evals.matrix {
                        tx.copy(m.to_tsv());
                        s.set_toast(format!("Copied {} eval rows as TSV", m.rows.len()));
                    }
                })
                .child(text("Copy TSV").font(font::SMALL).color(c.ink_secondary)),
        )
        .child(
            row()
                .key("btn-evals-copy-mcp")
                .role("button")
                .h(20.0)
                .px(8.0)
                .items_center()
                .radius(radius::CONTROL)
                .fill(c.bg_canvas)
                .border(1.0, c.hairline_strong)
                .hover(c.bg_hover)
                .on_press(|s: &mut AppState, tx: &mut rune::Tx| {
                    if let Some(m) = &s.derived.evals.matrix {
                        let cmd = m.mcp_command(s.scene.project.as_deref(), s.derived.evals.snapshots.as_deref());
                        tx.copy(cmd);
                        s.set_toast("Copied eval_matrix MCP call");
                    }
                })
                .child(text("Copy MCP").font(font::SMALL).color(c.ink_secondary)),
        );

    row()
        .key("evals-column-bar")
        .w_full()
        .h(size::TOOLBAR)
        .px(8.0)
        .justify_between()
        .items_center()
        .fill(c.bg_panel)
        .border_sides([0.0, 0.0, 1.0, 0.0], c.hairline)
        .child(left)
        .child(right)
}

fn filter_bar(s: &AppState, c: &Colors) -> El {
    let counts = s.derived.evals.matrix.as_ref().map_or([0; 5], |m| m.group_counts());

    // Group filter chips: All | Core | Math/Code | Paloma | Held-Out
    let mut left = row().items_center().gap(4.0);
    for (idx, g) in EvalGroup::ALL.into_iter().enumerate() {
        let active = s.scene.evals.group == g;
        let lbl = format!("{} ({})", g.label(), counts[idx]);
        left = left.child(chip_btn(format!("eval-group-{}", g.word()), lbl, active, c, move |s: &mut AppState| {
            s.scene.evals.group = g;
            s.mark_dirty();
        }));
    }

    // Mode segmented toggle: Δ vs Base | z-σ | Raw
    let mode_seg = seg_group(
        EvalMode::ALL
            .into_iter()
            .map(|mode| {
                let active = s.scene.evals.mode == mode;
                let mut cell = row()
                    .key(format!("eval-mode-{}", mode.word()))
                    .role("button")
                    .h(18.0)
                    .px(7.0)
                    .items_center()
                    .fill(if active { c.accent_tint } else { c.bg_canvas })
                    .hover(c.bg_hover)
                    .on_press(move |s: &mut AppState| {
                        s.scene.evals.mode = mode;
                        s.mark_dirty();
                    })
                    .child(text(mode.label()).font(font::SMALL).color(if active {
                        c.ink_primary
                    } else {
                        c.ink_secondary
                    }));
                if active {
                    cell = cell.border_sides([0.0, 0.0, 2.0, 0.0], c.accent_active);
                }
                cell
            })
            .collect(),
        c,
    );

    // Sort segmented toggle: Worst ↓ | Best ↑ | Grouped
    let sort_seg = seg_group(
        EvalSort::ALL
            .into_iter()
            .map(|sort| {
                let active = s.scene.evals.sort == sort;
                let mut cell = row()
                    .key(format!("eval-sort-{}", sort.word()))
                    .role("button")
                    .h(18.0)
                    .px(7.0)
                    .items_center()
                    .fill(if active { c.accent_tint } else { c.bg_canvas })
                    .hover(c.bg_hover)
                    .on_press(move |s: &mut AppState| {
                        s.scene.evals.sort = sort;
                        s.mark_dirty();
                    })
                    .child(text(sort.label()).font(font::SMALL).color(if active {
                        c.ink_primary
                    } else {
                        c.ink_secondary
                    }));
                if active {
                    cell = cell.border_sides([0.0, 0.0, 2.0, 0.0], c.accent_active);
                }
                cell
            })
            .collect(),
        c,
    );

    let drawer_btn = chip_btn(
        "btn-evals-drawer",
        if s.scene.evals.drawer { "Curve ▾" } else { "Curve ▸" },
        s.scene.evals.drawer,
        c,
        |s: &mut AppState| {
            s.scene.evals.drawer = !s.scene.evals.drawer;
            s.mark_dirty();
        },
    );

    let right = row().items_center().gap(8.0).child(mode_seg).child(sort_seg).child(drawer_btn);

    row()
        .key("evals-filter-bar")
        .w_full()
        .h(22.0)
        .px(8.0)
        .justify_between()
        .items_center()
        .fill(c.bg_panel)
        .border_sides([0.0, 0.0, 1.0, 0.0], c.hairline)
        .child(left)
        .child(right)
}

fn table_header(m: &EvalMatrix, c: &Colors) -> El {
    let mut r = row()
        .key("evals-table-header")
        .w_full()
        .h(size::TABLE_HEADER)
        .items_center()
        .fill(c.bg_panel)
        .border_sides([0.0, 0.0, 1.0, 0.0], c.hairline_strong)
        .child(
            row()
                .w(W_BENCH)
                .h_full()
                .px(8.0)
                .items_center()
                .child(text("BENCHMARK (goal)").font(font::SMALL).color(c.ink_secondary)),
        )
        .child(
            row()
                .w(W_HASH)
                .h_full()
                .px(6.0)
                .items_center()
                .border_sides([0.0, 0.0, 0.0, 1.0], c.hairline)
                .child(text("HASH").font(font::SMALL).color(c.ink_secondary)),
        );

    for (i, col_meta) in m.columns.iter().enumerate() {
        let w = if i == 0 { W_BASE } else { W_COL };
        let l = letter(i);
        let swatch = c.series_color(i);
        let title = if i == 0 { format!("{l}: {} (base)", col_meta.tag) } else { format!("{l}: {}", col_meta.tag) };
        r = r.child(
            row()
                .w(w)
                .h_full()
                .px(6.0)
                .gap(4.0)
                .items_center()
                .justify_end()
                .border_sides([0.0, 0.0, 0.0, 1.0], c.hairline)
                .child(el().size(6.0, 6.0).fill(swatch))
                .child(text(title).font(font::SMALL).color(c.ink_primary).truncate()),
        );
    }
    r
}

fn scorecard_row(m: &EvalMatrix, c: &Colors) -> El {
    let total = m.rows.len();
    let (hash_txt, hash_ink) = if m.total_hash_drifts > 0 {
        (format!("⚠ {} drift", m.total_hash_drifts), c.nan_vermilion)
    } else if total > 0 && m.verified_hashes == total {
        (format!("{}/{total} ✓", m.verified_hashes), c.healthy_green)
    } else {
        (format!("{}/{total} ?", m.verified_hashes), c.spike_amber)
    };

    let mut r = row()
        .key("evals-scorecard-row")
        .w_full()
        .h(size::TABLE_ROW)
        .items_center()
        .fill(c.bg_panel)
        .border_sides([0.0, 0.0, 1.0, 0.0], c.hairline_strong)
        .child(
            row()
                .w(W_BENCH)
                .h_full()
                .px(8.0)
                .items_center()
                .child(text("SCORECARD (ALL DOMAINS)").font(font::MONO_BOLD).color(c.ink_primary)),
        )
        .child(
            row()
                .w(W_HASH)
                .h_full()
                .px(6.0)
                .items_center()
                .border_sides([0.0, 0.0, 0.0, 1.0], c.hairline)
                .child(text(hash_txt).font(font::TICK).color(hash_ink)),
        );

    for (i, col_meta) in m.columns.iter().enumerate() {
        let w = if i == 0 { W_BASE } else { W_COL };
        if i == 0 {
            r = r.child(
                row()
                    .w(w)
                    .h_full()
                    .px(6.0)
                    .items_center()
                    .justify_end()
                    .border_sides([0.0, 0.0, 0.0, 1.0], c.hairline)
                    .child(text(format!("BASE ({})", col_meta.provenance)).font(font::TICK).color(c.ink_muted)),
            );
            continue;
        }
        let sc = &m.scorecards[i];
        let loss_ink = if sc.losses > 0 { c.nan_vermilion } else { c.ink_muted };
        let z_ink = if sc.mean_z_delta > 0.2 {
            c.healthy_green
        } else if sc.mean_z_delta < -0.2 {
            c.nan_vermilion
        } else {
            c.ink_secondary
        };
        let (ho_str, ho_ink) = match sc.heldout {
            HeldoutStatus::Ok => ("HO✓", c.healthy_green),
            HeldoutStatus::Failed => ("HO✗", c.nan_vermilion),
            HeldoutStatus::Missing | HeldoutStatus::Unverified => ("HO?", c.spike_amber),
        };
        let mut cell = row()
            .w(w)
            .h_full()
            .px(6.0)
            .gap(3.0)
            .items_center()
            .justify_end()
            .border_sides([0.0, 0.0, 0.0, 1.0], c.hairline)
            .child(text(format!("{}W", sc.wins)).font(font::TICK).color(c.healthy_green))
            .child(text(format!("{}T", sc.ties)).font(font::TICK).color(c.ink_muted))
            .child(text(format!("{}L", sc.losses)).font(font::TICK).color(loss_ink));
        if sc.missing > 0 {
            cell = cell.child(text(format!("{}?", sc.missing)).font(font::TICK).color(c.spike_amber));
        }
        if sc.unscored > 0 {
            cell = cell.child(text(format!("{}u", sc.unscored)).font(font::TICK).color(c.ink_muted));
        }
        cell = cell
            .child(text(format_z(sc.mean_z_delta)).font(font::TICK).color(z_ink))
            .child(text(ho_str).font(font::TICK).color(ho_ink));
        r = r.child(cell);
    }
    r
}

fn matrix_body(s: &AppState, m: &EvalMatrix, c: &Colors) -> El {
    let visible = m.visible_rows(s.scene.evals.group, s.scene.evals.sort);
    let grouped = s.scene.evals.sort == EvalSort::Grouped && s.scene.evals.group == EvalGroup::All;

    let mut list =
        col().key("evals-matrix-body").w_full().grow(1.0).min_h(0.0).scroll(ScrollSpec { stick_bottom: false });

    let mut last_group: Option<EvalGroup> = None;
    let mut alt = false;

    for idx in visible {
        let row_data = &m.rows[idx];
        if grouped && last_group != Some(row_data.group) {
            last_group = Some(row_data.group);
            let g = row_data.group;
            let collapsed = s.scene.evals.is_collapsed(g);
            let chevron = if collapsed { "▸" } else { "▾" };
            let count = m.rows.iter().filter(|r| r.group == g).count();
            list = list.child(
                row()
                    .key(format!("eval-sec-{}", g.word()))
                    .role("button")
                    .w_full()
                    .h(size::TREE_ROW)
                    .px(8.0)
                    .gap(6.0)
                    .items_center()
                    .fill(c.bg_panel)
                    .hover(c.bg_hover)
                    .border_sides([0.0, 0.0, 1.0, 0.0], c.hairline)
                    .on_press(move |s: &mut AppState| {
                        s.scene.evals.toggle_group(g);
                        s.mark_dirty();
                    })
                    .child(text(chevron).font(font::TICK).color(c.ink_muted))
                    .child(text(g.heading()).font(font::SMALL).color(c.ink_secondary))
                    .child(text(format!("({count})")).font(font::TICK).color(c.ink_muted)),
            );
            alt = false;
        }
        if grouped && s.scene.evals.is_collapsed(row_data.group) {
            continue;
        }
        let selected = s.scene.evals.selected.as_deref() == Some(row_data.metric.as_str());
        list = list.child(bench_row(s, row_data, alt, selected, c));
        alt = !alt;
    }

    list
}

fn bench_row(s: &AppState, row_data: &EvalRow, alt: bool, selected: bool, c: &Colors) -> El {
    let metric = row_data.metric.clone();
    let goal_str = match row_data.goal {
        Some(Goal::Maximize) => "(↑)",
        Some(Goal::Minimize) => "(↓)",
        None => "(?)",
    };

    let mut name_cell = row().w(W_BENCH).h_full().px(8.0).gap(4.0).items_center().justify_between();
    let mut name_left = row().items_center().gap(4.0).min_w(0.0).shrink();
    if row_data.locked {
        name_left = name_left.child(text("◆").font(font::TICK).color(c.annotation_cyan));
    }
    name_left = name_left.child(text(row_data.short_name.as_str()).font(font::MONO).color(c.ink_primary).truncate());
    name_cell = name_cell.child(name_left).child(text(goal_str).font(font::TICK).color(c.ink_muted));

    let (hash_txt, hash_ink) = match row_data.hash_status {
        HashStatus::Drift => ("⚠ drift".to_owned(), c.nan_vermilion),
        HashStatus::Verified if row_data.locked => (format!("◆ {}", row_data.hash), c.annotation_cyan),
        HashStatus::Verified => (format!("✓ {}", row_data.hash), c.ink_muted),
        HashStatus::Unverified => (format!("? {}", row_data.hash), c.spike_amber),
    };
    let hash_cell = row()
        .w(W_HASH)
        .h_full()
        .px(6.0)
        .items_center()
        .border_sides([0.0, 0.0, 0.0, 1.0], c.hairline)
        .child(text(hash_txt).font(font::MONO).color(hash_ink));

    let mut r = row()
        .key(format!("eval-row-{}", row_data.metric))
        .role("button")
        .w_full()
        .h(size::TABLE_ROW)
        .items_center()
        .fill(if selected {
            c.bg_selected
        } else if alt {
            c.bg_row_alt
        } else {
            c.bg_canvas
        })
        .hover(c.bg_hover)
        .border_sides(
            [0.0, 0.0, 1.0, if selected { 2.0 } else { 0.0 }],
            if selected { c.accent_active } else { c.hairline },
        )
        .on_press(move |s: &mut AppState| {
            s.scene.evals.selected = Some(metric.clone());
            s.scene.evals.drawer = true;
            s.mark_dirty();
        })
        .child(name_cell)
        .child(hash_cell);

    let mode = s.scene.evals.mode;
    let base_val = row_data.cells.first().and_then(|cell| cell.value);

    for (i, cell) in row_data.cells.iter().enumerate() {
        let w = if i == 0 { W_BASE } else { W_COL };
        let val_str = cell.value.map_or_else(|| "—".into(), |v| format_score(v, row_data.goal));
        if i == 0 {
            let ink = if cell.value.is_some() { c.ink_primary } else { c.ink_muted };
            r = r.child(
                row()
                    .w(w)
                    .h_full()
                    .px(6.0)
                    .items_center()
                    .justify_end()
                    .border_sides([0.0, 0.0, 0.0, 1.0], c.hairline)
                    .child(text(val_str).font(font::MONO).color(ink).align(TextAlign::End)),
            );
            continue;
        }

        let mut col_el = row()
            .w(w)
            .h_full()
            .px(6.0)
            .gap(6.0)
            .items_center()
            .justify_end()
            .border_sides([0.0, 0.0, 0.0, 1.0], c.hairline);

        if !selected
            && let Some(z) = cell.z_delta
            && let Some(tint) = c.eval_tint(z)
        {
            col_el = col_el.fill(tint);
        }

        let delta_ink = c.eval_delta_ink(cell.verdict);
        match mode {
            EvalMode::Raw => {
                let ink = if cell.value.is_some() { c.ink_primary } else { c.ink_muted };
                col_el = col_el.child(text(val_str).font(font::MONO).color(ink).align(TextAlign::End));
            }
            EvalMode::Delta | EvalMode::ZScore => {
                let val_ink = if mode == EvalMode::Delta || cell.z_delta.is_some_and(|z| z.abs() > evals::TIE_SIGMA) {
                    c.ink_primary
                } else {
                    c.ink_secondary
                };
                let diff_str = match mode {
                    EvalMode::Delta => {
                        cell.delta.map_or_else(|| "—".into(), |d| format_delta(d, base_val, row_data.goal))
                    }
                    EvalMode::ZScore => cell.z_delta.map_or_else(|| "—".into(), format_z),
                    EvalMode::Raw => unreachable!(),
                };
                col_el = col_el
                    .child(text(val_str).font(font::MONO).color(val_ink).align(TextAlign::End))
                    .child(text(diff_str).font(font::MONO_BOLD).color(delta_ink).align(TextAlign::End));
            }
        }
        r = r.child(col_el);
    }

    r
}

fn progression_drawer(s: &AppState, m: &EvalMatrix, c: &Colors) -> El {
    let selected_row = s
        .scene
        .evals
        .selected
        .as_deref()
        .and_then(|sel| m.rows.iter().find(|r| r.metric == sel))
        .or_else(|| m.rows.first());

    let Some(row_data) = selected_row else {
        return el().h(0.0);
    };

    let goal_str = match row_data.goal {
        Some(Goal::Maximize) => "(↑)",
        Some(Goal::Minimize) => "(↓)",
        None => "(?)",
    };

    let mut align_inner = row().items_center().clip_rounded((crate::theme::radius::CONTROL - 1.0).max(0.0));
    for (a, lbl) in [(Align::Fork, "Fork"), (Align::Step, "Step")] {
        let active = s.scene.evals.align == a;
        let mut btn = row()
            .key(format!("eval-align-{}", a.word()))
            .role("button")
            .h(16.0)
            .px(6.0)
            .items_center()
            .fill(if active { c.accent_tint } else { c.bg_canvas })
            .hover(c.bg_hover)
            .on_press(move |s: &mut AppState| {
                s.scene.evals.align = a;
                s.scene.evals.reset_zoom();
                s.mark_dirty();
            })
            .child(text(lbl).font(font::TICK).color(if active { c.ink_primary } else { c.ink_secondary }));
        if active {
            btn = btn.border_sides([0.0, 0.0, 2.0, 0.0], c.accent_active);
        }
        align_inner = align_inner.child(btn);
    }
    let align_seg = row()
        .radius(crate::theme::radius::CONTROL)
        .border(1.0, c.hairline_strong)
        .padding(1.0)
        .fill(c.bg_panel)
        .items_center()
        .child(align_inner);

    let head = row()
        .w_full()
        .h(22.0)
        .px(8.0)
        .justify_between()
        .items_center()
        .fill(c.bg_panel)
        .border_sides([0.0, 0.0, 1.0, 0.0], c.hairline)
        .child(
            row()
                .items_center()
                .gap(8.0)
                .child(text(format!("{} {goal_str}", row_data.metric)).font(font::MONO_BOLD).color(c.ink_primary))
                .child(text(format!("σ = {:.4}", row_data.sigma)).font(font::TICK).color(c.ink_muted)),
        )
        .child(
            row().items_center().gap(6.0).child(align_seg).child(
                row()
                    .key("btn-evals-drawer-close")
                    .role("button")
                    .px(4.0)
                    .hover(c.bg_hover)
                    .on_press(|s: &mut AppState| {
                        s.scene.evals.drawer = false;
                        s.mark_dirty();
                    })
                    .child(text("×").font(font::MONO).color(c.ink_muted)),
            ),
        );

    let plot = if let Some(axis) = &s.derived.evals.focus_axis {
        let shape = chart::build_compare_overlay_shape(
            &s.derived.evals.focus_strips,
            axis,
            s.derived.evals.focus_viewport,
            &s.derived.evals.focus_yrange,
            c,
        );
        row().w_full().grow(1.0).min_h(0.0).px(8.0).py(4.0).child(canvas(shape).w_full().h_full())
    } else {
        row()
            .w_full()
            .grow(1.0)
            .padding(8.0)
            .child(text("loading benchmark progression curve…").font(font::MONO).color(c.ink_muted))
    };

    col()
        .key("evals-progression-drawer")
        .w_full()
        .h(184.0)
        .fill(c.bg_canvas)
        .border_sides([1.0, 0.0, 0.0, 0.0], c.hairline_strong)
        .child(head)
        .child(plot)
}
