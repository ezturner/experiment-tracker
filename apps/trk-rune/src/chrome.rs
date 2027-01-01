//! Global wireframe chrome: top bar (`28 px`), problem banner, SQL drawer (`Shift+S`), and status footer (`22 px`).

use crate::state::{AppState, compute_badge, theme_icon};
use crate::theme::{Colors, font, size};
use rune::{El, ScrollSpec, col, el, row, text, text_input};
use trk_core::api::{SQL_PRESETS, ViewName};
use trk_viz_scene::{
    format,
    link::{ComputePolicy, Screen},
};

/// Hairline vertical divider inside a horizontal bar.
pub fn vsep(c: &Colors) -> El {
    el().w(1.0).h(14.0).mx(6.0).fill(c.hairline)
}

/// Compact wireframe button styled with hover fill and optional active bottom accent bar.
pub fn bar_btn(
    key: impl Into<String>,
    label: impl Into<String>,
    active: bool,
    c: &Colors,
    on_press: impl Fn(&mut AppState) + 'static,
) -> El {
    let ink = if active { c.ink_primary } else { c.ink_secondary };
    let mut b = row()
        .key(key.into())
        .role("button")
        .h_full()
        .px(7.0)
        .items_center()
        .hover(c.bg_hover)
        .on_press(on_press)
        .child(text(label.into()).font(if active { font::UI_BOLD } else { font::UI }).color(ink));
    if active {
        b = b.border_sides([0.0, 0.0, 2.0, 0.0], c.accent_active);
    }
    b
}

/// Top navigation bar (`28 px` exact height).
pub fn top_bar(s: &AppState, c: &Colors) -> El {
    let project = s.scene.project.as_deref().unwrap_or("…");
    let selector_text = if s.scene.screen.has_run() {
        if let Some(run) = s.scene.run.as_deref() { format!("{project} / {run} ▾") } else { format!("{project} ▾") }
    } else {
        format!("{project} ▾")
    };

    let mut left = row()
        .items_center()
        .h_full()
        .min_w(0.0)
        .shrink()
        .child(text("trk").key("brand").font(font::BRAND).color(c.ink_primary).px(8.0))
        .child(vsep(c))
        .child(
            row()
                .key("project-selector")
                .role("button")
                .h_full()
                .px(6.0)
                .max_w(260.0)
                .items_center()
                .hover(c.bg_hover)
                .on_press(|s: &mut AppState| {
                    s.project_menu_open = !s.project_menu_open;
                    s.mark_dirty();
                })
                .child(text(selector_text).font(font::MONO).color(c.ink_primary).truncate()),
        )
        .child(vsep(c));

    // Screen tabs: 1:Runs .. 6:Rollouts
    for screen in Screen::ALL {
        let label = format!("{}:{}", screen.digit(), screen.name());
        let active = s.scene.screen == screen;
        left = left.child(bar_btn(format!("tab-{}", screen.word()), label, active, c, move |s: &mut AppState| {
            s.go(screen);
        }));
    }

    // View mode segmented toggle on Run / Routing screens.
    if matches!(s.scene.screen, Screen::Run | Screen::Routing) {
        left = left.child(vsep(c));
        let views = [(ViewName::Lineage, "Lineage"), (ViewName::Execution, "Exec"), (ViewName::AllAttempts, "All")];
        let mut seg = row().h(20.0).border(1.0, c.hairline).items_center();
        for (v, lbl) in views {
            let active = s.scene.view == v;
            seg = seg.child(
                row()
                    .key(format!("view-{lbl}"))
                    .role("button")
                    .h_full()
                    .px(6.0)
                    .items_center()
                    .fill(if active { c.bg_selected } else { c.bg_canvas })
                    .hover(c.bg_hover)
                    .on_press(move |s: &mut AppState| {
                        s.scene.view = v;
                        s.mark_dirty();
                    })
                    .child(text(lbl).font(font::SMALL).color(if active { c.ink_primary } else { c.ink_secondary })),
            );
        }
        left = left.child(seg);
    }

    // Right controls: [SQL] | mode | [Theme] | [Auto|GPU|CPU]
    let mode_word = match s.derived.runs.mode.as_str() {
        "local" => "PG+Local",
        "cluster" => "Cluster",
        _ => "File",
    };
    let mode_label = if s.direct { format!("{mode_word} · direct") } else { mode_word.to_owned() };

    let chosen = s.scene.chosen_compute();
    let mut compute_seg = row().h(20.0).border(1.0, c.hairline).items_center();
    for (pol, lbl) in [(ComputePolicy::Auto, "Auto"), (ComputePolicy::Gpu, "GPU"), (ComputePolicy::Cpu, "CPU")] {
        let active = chosen == pol;
        compute_seg = compute_seg.child(
            row()
                .key(format!("compute-{}", pol.word()))
                .role("button")
                .h_full()
                .px(6.0)
                .items_center()
                .fill(if active { c.bg_selected } else { c.bg_canvas })
                .hover(c.bg_hover)
                .on_press(move |s: &mut AppState| {
                    s.scene.choose_compute(pol);
                    s.mark_dirty();
                })
                .child(text(lbl).font(font::SMALL).color(if active { c.ink_primary } else { c.ink_secondary })),
        );
    }

    let right = row()
        .items_center()
        .h_full()
        .pr(6.0)
        .child(bar_btn("btn-sql", "[SQL]", s.scene.sql.open, c, |s: &mut AppState| {
            s.toggle_sql();
        }))
        .child(vsep(c))
        .child(text(mode_label).font(font::SMALL).color(c.ink_muted))
        .child(vsep(c))
        .child(
            row()
                .key("btn-theme")
                .role("button")
                .h_full()
                .px(7.0)
                .items_center()
                .hover(c.bg_hover)
                .on_press(|s: &mut AppState| {
                    s.scene.toggle_theme();
                    s.mark_dirty();
                })
                .child(text(theme_icon(s.scene.theme)).font(font::SMALL).color(c.ink_secondary)),
        )
        .child(vsep(c))
        .child(compute_seg);

    row()
        .key("top-bar")
        .w_full()
        .h(size::TOP_BAR)
        .justify_between()
        .items_center()
        .fill(c.bg_panel)
        .border_sides([0.0, 0.0, 1.0, 0.0], c.hairline)
        .child(left)
        .child(right)
}

/// Optional project selector bar displayed right below the top bar when opened.
pub fn project_picker_bar(s: &AppState, c: &Colors) -> Option<El> {
    if !s.project_menu_open {
        return None;
    }
    let mut bar = row()
        .key("project-picker")
        .w_full()
        .h(24.0)
        .px(8.0)
        .gap(6.0)
        .items_center()
        .fill(c.bg_panel)
        .border_sides([0.0, 0.0, 1.0, 0.0], c.hairline_strong)
        .child(text("PROJECTS:").font(font::SMALL).color(c.ink_muted));

    if s.derived.runs.projects.is_empty() {
        bar = bar.child(text("(none loaded)").font(font::MONO).color(c.ink_muted));
    } else {
        for proj in &s.derived.runs.projects {
            let active = s.scene.project.as_deref() == Some(proj.as_str());
            let name = proj.clone();
            bar = bar.child(
                row()
                    .key(format!("pick-proj-{proj}"))
                    .role("button")
                    .h(18.0)
                    .px(6.0)
                    .items_center()
                    .fill(if active { c.bg_selected } else { c.bg_canvas })
                    .border(1.0, if active { c.accent_active } else { c.hairline })
                    .hover(c.bg_hover)
                    .on_press(move |s: &mut AppState| {
                        s.select_project(name.clone());
                    })
                    .child(text(proj.as_str()).font(font::MONO).color(if active {
                        c.ink_primary
                    } else {
                        c.ink_secondary
                    })),
            );
        }
    }
    bar = bar.child(el().grow(1.0)).child(
        row()
            .key("close-project-picker")
            .role("button")
            .px(6.0)
            .items_center()
            .on_press(|s: &mut AppState| {
                s.project_menu_open = false;
                s.mark_dirty();
            })
            .child(text("[×]").font(font::MONO).color(c.ink_muted)),
    );
    Some(bar)
}

/// Optional problem strip when a backend request fails.
pub fn problem_bar(s: &AppState, c: &Colors) -> Option<El> {
    let p = s.derived.status.problem.as_ref()?;
    let ink = if p.failure.is_temporary() { c.spike_amber } else { c.nan_vermilion };
    let msg = match p.retry_in {
        Some(secs) => format!("{} — retrying in {:.0}s", p.failure.title(), secs.ceil().max(1.0)),
        None => format!("{} — {}", p.failure.title(), p.failure.message),
    };
    Some(
        row()
            .key("problem-bar")
            .w_full()
            .h(24.0)
            .px(8.0)
            .justify_between()
            .items_center()
            .fill(c.bg_panel)
            .border_sides([0.0, 0.0, 1.0, 0.0], c.hairline)
            .child(text(msg).font(font::MONO).color(ink).truncate())
            .child(
                row()
                    .key("btn-retry")
                    .role("button")
                    .px(6.0)
                    .h(18.0)
                    .items_center()
                    .hover(c.bg_hover)
                    .on_press(|s: &mut AppState| {
                        s.session.retry();
                        s.mark_dirty();
                    })
                    .child(text("[Retry Now]").font(font::UI).color(c.ink_primary)),
            ),
    )
}

/// Docked read-only SQL drawer (`Shift+S`).
pub fn sql_drawer(s: &AppState, c: &Colors) -> Option<El> {
    if !s.scene.sql.open {
        return None;
    }

    let input_row = row()
        .w_full()
        .h(26.0)
        .px(8.0)
        .gap(6.0)
        .items_center()
        .fill(c.bg_panel)
        .border_sides([0.0, 0.0, 1.0, 0.0], c.hairline)
        .child(text("SQL>").font(font::MONO_BOLD).color(c.ink_secondary))
        .child(
            row().grow(1.0).min_w(0.0).h(20.0).px(6.0).items_center().fill(c.bg_input).border(1.0, c.hairline).child(
                text_input(&s.sql_edit, font::MONO)
                    .key("sql-input")
                    .label("SQL query")
                    .placeholder("SELECT … FROM runs | anomalies | routing | metrics", c.ink_muted)
                    .color(c.ink_primary)
                    .grow(1.0)
                    .on_edit(|s: &mut AppState| &mut s.sql_edit)
                    .on_input_change(|s: &mut AppState, _| {
                        s.scene.sql.text = s.sql_edit.text.clone();
                        s.scene.sql.preset = None;
                        s.mark_dirty();
                    })
                    .on_submit(|s: &mut AppState, _| s.run_sql()),
            ),
        )
        .child(
            row()
                .key("btn-sql-run")
                .role("button")
                .h(20.0)
                .px(8.0)
                .items_center()
                .fill(c.bg_selected)
                .border(1.0, c.accent_active)
                .hover(c.bg_hover)
                .on_press(|s: &mut AppState| s.run_sql())
                .child(text("[Run]").font(font::UI_BOLD).color(c.ink_primary)),
        )
        .child(
            row()
                .key("btn-sql-close")
                .role("button")
                .h(20.0)
                .px(6.0)
                .items_center()
                .hover(c.bg_hover)
                .on_press(|s: &mut AppState| {
                    s.scene.sql.open = false;
                    s.mark_dirty();
                })
                .child(text("[×]").font(font::MONO).color(c.ink_secondary)),
        );

    // Preset chips + status readout row.
    let mut presets_row = row()
        .w_full()
        .h(22.0)
        .px(8.0)
        .gap(6.0)
        .items_center()
        .fill(c.bg_panel)
        .border_sides([0.0, 0.0, 1.0, 0.0], c.hairline);

    for (idx, preset) in SQL_PRESETS.iter().enumerate() {
        let active = s.scene.sql.preset == Some(idx);
        presets_row = presets_row.child(
            row()
                .key(format!("sql-preset-{idx}"))
                .role("button")
                .h(18.0)
                .px(6.0)
                .items_center()
                .fill(if active { c.bg_selected } else { c.bg_canvas })
                .border(1.0, if active { c.accent_active } else { c.hairline })
                .hover(c.bg_hover)
                .on_press(move |s: &mut AppState| s.choose_sql_preset(idx))
                .child(text(preset.name).font(font::SMALL).color(if active { c.ink_primary } else { c.ink_secondary })),
        );
    }

    let status_text = if s.derived.sql.running {
        "running query…".to_owned()
    } else if let Some(err) = &s.derived.sql.error {
        err.clone()
    } else if !s.derived.sql.columns.is_empty() {
        let us = s.derived.sql.server_us.map_or(String::new(), |u| format!(" · {}", format::micros(u as f64)));
        let live = match &s.derived.sql.live {
            l if l.is_empty() => String::new(),
            l => format!(" ({l} live)"),
        };
        let snap = s.derived.sql.snapshot.map_or(String::new(), |sn| format!(" · snap={sn}{live}"));
        format!("{} rows{us}{snap}", format::steps(s.derived.sql.total_rows as i64))
    } else {
        "read-only DataFusion SQL".to_owned()
    };
    let status_color = if s.derived.sql.error.is_some() { c.nan_vermilion } else { c.ink_muted };

    presets_row = presets_row.child(el().grow(1.0)).child(
        row().gap(8.0).items_center().child(text(status_text).font(font::TICK).color(status_color).truncate()).child(
            row()
                .key("btn-sql-copy")
                .role("button")
                .h(18.0)
                .px(6.0)
                .items_center()
                .hover(c.bg_hover)
                .on_press(|s: &mut AppState, tx: &mut rune::Tx| {
                    if !s.derived.sql.tsv.is_empty() {
                        tx.copy(s.derived.sql.tsv.clone());
                        s.set_toast(format!("Copied {} SQL rows as TSV", s.derived.sql.total_rows));
                    }
                })
                .child(text("[Copy TSV]").font(font::SMALL).color(c.ink_primary)),
        ),
    );

    // Results table body.
    let mut table_body = col().w_full().grow(1.0).min_h(0.0).scroll(ScrollSpec { stick_bottom: false });
    if !s.derived.sql.columns.is_empty() {
        let mut header = row()
            .w_full()
            .h(20.0)
            .px(8.0)
            .gap(8.0)
            .items_center()
            .fill(c.bg_panel)
            .border_sides([0.0, 0.0, 1.0, 0.0], c.hairline);
        for col_name in &s.derived.sql.columns {
            header = header.child(
                text(col_name.as_str()).font(font::SMALL).color(c.ink_secondary).grow(1.0).min_w(60.0).truncate(),
            );
        }
        table_body = table_body.child(header);
        for (ri, r) in s.derived.sql.rows.iter().enumerate() {
            let mut r_el = row()
                .key(format!("sql-row-{ri}"))
                .w_full()
                .h(20.0)
                .px(8.0)
                .gap(8.0)
                .items_center()
                .fill(if ri % 2 == 1 { c.bg_row_alt } else { c.bg_canvas });
            for cell_txt in r {
                r_el = r_el.child(
                    text(cell_txt.as_str()).font(font::MONO).color(c.ink_primary).grow(1.0).min_w(60.0).truncate(),
                );
            }
            table_body = table_body.child(r_el);
        }
    } else if s.derived.sql.error.is_none() && !s.derived.sql.running {
        table_body = table_body.child(row().padding(8.0).child(
            text("Pick a preset or enter a read-only SELECT query and press Run.").font(font::MONO).color(c.ink_muted),
        ));
    }

    Some(
        col()
            .key("sql-drawer")
            .w_full()
            .h(220.0)
            .fill(c.bg_canvas)
            .border_sides([1.0, 0.0, 0.0, 0.0], c.hairline_strong)
            .child(input_row)
            .child(presets_row)
            .child(table_body),
    )
}

/// Bottom status footer (`22 px` exact height).
pub fn footer(s: &AppState, c: &Colors) -> El {
    let (glyph, route_short) = compute_badge(s);
    let snap = s.derived.status.snapshot.map_or("snap=—".to_owned(), |sn| format!("snap={sn}"));
    let server = s.derived.status.server_us.map_or(String::new(), |u| format!(" · query {}", format::micros(u as f64)));
    let delta = s.derived.status.delta_bytes.map_or(String::new(), |b| format!(" · Δ {}", format::bytes(b)));
    let loading = if s.derived.status.is_loading { " · loading…" } else { "" };

    let left = row()
        .items_center()
        .gap(6.0)
        .min_w(0.0)
        .shrink()
        .child(text(glyph).font(font::TICK).color(if glyph == "●" { c.healthy_green } else { c.ink_secondary }))
        .child(text(route_short).font(font::TICK).color(c.ink_primary))
        .child(text("·").font(font::TICK).color(c.ink_muted))
        .child(text(s.derived.status.routed_text.as_str()).font(font::TICK).color(c.ink_secondary).truncate())
        .child(text(format!("· {snap}{server}{delta}{loading}")).font(font::TICK).color(c.ink_muted).truncate());

    let right_text = if let Some((msg, _)) = &s.toast {
        msg.clone()
    } else {
        "1-7:Screens  Shift+T:Theme  Shift+S:SQL  i:Ledger  v:View  g:Compute  Esc:Reset".to_owned()
    };
    let right_ink = if s.toast.is_some() { c.annotation_cyan } else { c.ink_muted };

    row()
        .key("footer")
        .w_full()
        .h(size::FOOTER)
        .px(8.0)
        .justify_between()
        .items_center()
        .fill(c.bg_panel)
        .border_sides([1.0, 0.0, 0.0, 0.0], c.hairline)
        .child(left)
        .child(text(right_text).font(font::TICK).color(right_ink).truncate())
}
