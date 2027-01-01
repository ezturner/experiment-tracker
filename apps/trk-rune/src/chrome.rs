//! Global wireframe chrome: quiet top bar (`32 px`), contextual Settings & Display panels,
//! problem banner, SQL drawer (`Shift+S`), and opt-in developer telemetry footer.

use crate::state::{AppState, compute_badge};
use crate::theme::{Colors, font, size};
use rune::{El, ScrollSpec, col, el, row, text, text_input};
use trk_core::api::{SQL_PRESETS, ViewName};
use trk_viz_scene::{
    evals::{EvalMode, EvalSort},
    format,
    link::{Align, BandMode, Colormap, ComputePolicy, Screen, Theme},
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

    // Clean screen tabs without `1:`..`7:` numeric prefixes (1-7 hotkeys remain active).
    for screen in Screen::ALL {
        let active = s.scene.screen == screen;
        left =
            left.child(bar_btn(format!("tab-{}", screen.word()), screen.name(), active, c, move |s: &mut AppState| {
                s.go(screen);
            }));
    }

    // Quiet right actions (Spotify / Linear inspired): [pinned snap] | SQL | Display ▾ | Settings
    let mut right = row().items_center().h_full().pr(8.0).gap(2.0);
    if let Some(snap) = s.scene.snap {
        right = right
            .child(
                row()
                    .key("btn-unpin-snap")
                    .role("button")
                    .h(22.0)
                    .px(8.0)
                    .items_center()
                    .fill(c.bg_canvas)
                    .border(1.0, c.spike_amber)
                    .hover(c.bg_hover)
                    .on_press(|s: &mut AppState| {
                        s.scene.snap = None;
                        s.session.refresh_run();
                        s.mark_dirty();
                    })
                    .child(text(format!("snap={snap} ×")).font(font::TICK).color(c.spike_amber)),
            )
            .child(vsep(c));
    }

    right = right.child(bar_btn("btn-sql", "SQL", s.scene.sql.open, c, |s: &mut AppState| {
        s.toggle_sql();
    }));

    if s.scene.screen.has_display_options() {
        right = right.child(vsep(c)).child(bar_btn(
            "btn-display",
            "Display ▾",
            s.scene.display_menu,
            c,
            |s: &mut AppState| {
                s.scene.display_menu = !s.scene.display_menu;
                if s.scene.display_menu {
                    s.scene.settings = false;
                }
                s.mark_dirty();
            },
        ));
    }

    right = right.child(vsep(c)).child(bar_btn("btn-settings", "Settings", s.scene.settings, c, |s: &mut AppState| {
        s.scene.settings = !s.scene.settings;
        if s.scene.settings {
            s.scene.display_menu = false;
        }
        s.mark_dirty();
    }));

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

fn seg_btn(
    key: impl Into<String>,
    label: impl Into<String>,
    active: bool,
    c: &Colors,
    on_press: impl Fn(&mut AppState) + 'static,
) -> El {
    row()
        .key(key.into())
        .role("button")
        .h(22.0)
        .px(8.0)
        .items_center()
        .fill(if active { c.bg_selected } else { c.bg_canvas })
        .hover(c.bg_hover)
        .on_press(on_press)
        .child(text(label.into()).font(font::SMALL).color(if active { c.ink_primary } else { c.ink_secondary }))
}

/// Settings panel (`Ctrl+,` or top-right `Settings`), matching `design/trk-ui.fig`.
pub fn settings_panel(s: &AppState, c: &Colors) -> Option<El> {
    if !s.scene.settings {
        return None;
    }
    let mode_word = match s.derived.runs.mode.as_str() {
        "local" => "PG+Local",
        "cluster" => "Cluster",
        _ => "File",
    };
    let mode_label = if s.direct { format!("{mode_word} · direct") } else { mode_word.to_owned() };
    let snap_now = s.derived.status.snapshot;
    let snap_label = match s.scene.snap {
        Some(sn) => format!("Pinned snap={sn} · Resume Live"),
        None => match snap_now {
            Some(sn) => format!("Live (snap={sn}) · Pin"),
            None => "Live (head)".to_owned(),
        },
    };
    let snap_ink = if s.scene.snap.is_some() { c.spike_amber } else { c.accent_active };

    let theme_seg = row()
        .border(1.0, c.hairline)
        .child(seg_btn("set-theme-dark", "Dark", s.scene.theme == Theme::Dark, c, |s| {
            s.scene.theme = Theme::Dark;
            s.mark_dirty();
        }))
        .child(seg_btn("set-theme-light", "Light", s.scene.theme == Theme::Light, c, |s| {
            s.scene.theme = Theme::Light;
            s.mark_dirty();
        }));

    let mut cmap_seg = row().border(1.0, c.hairline);
    for map in Colormap::ALL {
        cmap_seg = cmap_seg.child(seg_btn(
            format!("set-cmap-{}", map.name()),
            map.name(),
            s.scene.colormap == map,
            c,
            move |s| {
                s.scene.colormap = map;
                s.mark_dirty();
            },
        ));
    }

    let compute_ctrl = if s.scene.gpu_available {
        let chosen = s.scene.chosen_compute();
        let mut compute_seg = row().border(1.0, c.hairline);
        for (pol, lbl) in [(ComputePolicy::Auto, "Auto"), (ComputePolicy::Gpu, "GPU"), (ComputePolicy::Cpu, "CPU")] {
            compute_seg =
                compute_seg.child(seg_btn(format!("set-compute-{}", pol.word()), lbl, chosen == pol, c, move |s| {
                    s.scene.choose_compute(pol);
                    s.mark_dirty();
                }));
        }
        compute_seg
    } else {
        text("CPU (software kernels)").font(font::MONO).color(c.ink_muted)
    };

    let telemetry_seg = row()
        .border(1.0, c.hairline)
        .child(seg_btn("set-telemetry-off", "Off", !s.scene.show_telemetry, c, |s| {
            s.scene.show_telemetry = false;
            s.mark_dirty();
        }))
        .child(seg_btn("set-telemetry-on", "On", s.scene.show_telemetry, c, |s| {
            s.scene.show_telemetry = true;
            s.mark_dirty();
        }));

    let help_seg = row()
        .border(1.0, c.hairline)
        .child(seg_btn("set-help-off", "Off", !s.scene.help, c, |s| {
            s.scene.help = false;
            s.mark_dirty();
        }))
        .child(seg_btn("set-help-on", "On", s.scene.help, c, |s| {
            s.scene.help = true;
            s.mark_dirty();
        }));

    let section_row = |label: &'static str, ctrl: El| {
        row()
            .w_full()
            .h(26.0)
            .justify_between()
            .items_center()
            .child(text(label).font(font::UI).color(c.ink_primary))
            .child(ctrl)
    };

    let col_left = col()
        .grow(1.0)
        .min_w(260.0)
        .gap(6.0)
        .child(text("APPEARANCE").font(font::SMALL).color(c.ink_muted))
        .child(section_row("Theme", theme_seg))
        .child(section_row("Heatmap palette (LogRatio: MoE)", cmap_seg))
        .child(el().h(4.0))
        .child(text("PERFORMANCE & COMPUTE").font(font::SMALL).color(c.ink_muted))
        .child(section_row("Compute backend", compute_ctrl));

    let col_right = col()
        .grow(1.0)
        .min_w(260.0)
        .gap(6.0)
        .child(text("WORKSPACE & SNAPSHOT").font(font::SMALL).color(c.ink_muted))
        .child(section_row("Storage mode", text(mode_label).font(font::MONO).color(c.ink_secondary)))
        .child(section_row(
            "Snapshot",
            row()
                .key("set-snap-toggle")
                .role("button")
                .h(22.0)
                .px(8.0)
                .items_center()
                .border(1.0, c.hairline)
                .fill(c.bg_canvas)
                .hover(c.bg_hover)
                .on_press(move |s: &mut AppState| {
                    s.scene.snap = if s.scene.snap.is_some() { None } else { snap_now };
                    s.session.refresh_run();
                    s.mark_dirty();
                })
                .child(text(snap_label).font(font::MONO).color(snap_ink)),
        ))
        .child(el().h(4.0))
        .child(text("DEVELOPER & SHORTCUTS").font(font::SMALL).color(c.ink_muted))
        .child(section_row("Render telemetry footer", telemetry_seg))
        .child(section_row("Keyboard shortcuts bar", help_seg));

    Some(
        col()
            .key("settings-panel")
            .w_full()
            .px(12.0)
            .py(10.0)
            .gap(8.0)
            .fill(c.bg_panel)
            .border_sides([0.0, 0.0, 1.0, 0.0], c.hairline_strong)
            .child(
                row()
                    .w_full()
                    .justify_between()
                    .items_center()
                    .child(text("Settings").font(font::BRAND).color(c.ink_primary))
                    .child(
                        row()
                            .key("btn-close-settings")
                            .role("button")
                            .px(6.0)
                            .h(20.0)
                            .items_center()
                            .hover(c.bg_hover)
                            .on_press(|s: &mut AppState| {
                                s.scene.settings = false;
                                s.mark_dirty();
                            })
                            .child(text("×").font(font::MONO).color(c.ink_secondary)),
                    ),
            )
            .child(row().w_full().gap(24.0).child(col_left).child(el().w(1.0).fill(c.hairline)).child(col_right)),
    )
}

/// Contextual `Display ▾` panel (Linear pattern), matching `design/trk-ui.fig`.
pub fn display_panel(s: &AppState, c: &Colors) -> Option<El> {
    if !s.scene.display_menu || !s.scene.screen.has_display_options() {
        return None;
    }
    let mut controls = row().items_center().gap(16.0).min_w(0.0).shrink();
    let labelled = |lbl: &'static str, ctrl: El| {
        row().items_center().gap(6.0).child(text(lbl).font(font::SMALL).color(c.ink_muted)).child(ctrl)
    };

    match s.scene.screen {
        Screen::Run => {
            let mut view_seg = row().border(1.0, c.hairline);
            for (v, lbl) in
                [(ViewName::Lineage, "Lineage"), (ViewName::Execution, "Exec"), (ViewName::AllAttempts, "All")]
            {
                view_seg = view_seg.child(seg_btn(format!("disp-view-{lbl}"), lbl, s.scene.view == v, c, move |s| {
                    s.scene.view = v;
                    s.mark_dirty();
                }));
            }
            let band_seg = row()
                .border(1.0, c.hairline)
                .child(seg_btn("disp-band-bands", "Bands", s.scene.band == BandMode::Bands, c, |s| {
                    s.scene.band = BandMode::Bands;
                    s.scene.writer = None;
                    s.mark_dirty();
                }))
                .child(seg_btn("disp-band-ranks", "Ranks", s.scene.band == BandMode::Ranks, c, |s| {
                    s.scene.band = BandMode::Ranks;
                    s.scene.writer = None;
                    s.mark_dirty();
                }));
            let heat_seg = row()
                .border(1.0, c.hairline)
                .child(seg_btn("disp-heat-on", "On", s.scene.heatmap, c, |s| {
                    s.scene.heatmap = true;
                    s.mark_dirty();
                }))
                .child(seg_btn("disp-heat-off", "Off", !s.scene.heatmap, c, |s| {
                    s.scene.heatmap = false;
                    s.mark_dirty();
                }));
            let tree_seg = row()
                .border(1.0, c.hairline)
                .child(seg_btn("disp-tree-on", "On", s.scene.tree, c, |s| {
                    s.scene.tree = true;
                    s.mark_dirty();
                }))
                .child(seg_btn("disp-tree-off", "Off", !s.scene.tree, c, |s| {
                    s.scene.tree = false;
                    s.mark_dirty();
                }));
            controls = controls
                .child(labelled("Attempt", view_seg))
                .child(labelled("Series", band_seg))
                .child(labelled("Heatmap", heat_seg))
                .child(labelled("Tree", tree_seg));
        }
        Screen::Routing => {
            let mut view_seg = row().border(1.0, c.hairline);
            for (v, lbl) in
                [(ViewName::Lineage, "Lineage"), (ViewName::Execution, "Exec"), (ViewName::AllAttempts, "All")]
            {
                view_seg = view_seg.child(seg_btn(format!("disp-r-view-{lbl}"), lbl, s.scene.view == v, c, move |s| {
                    s.scene.view = v;
                    s.mark_dirty();
                }));
            }
            let mut cmap_seg = row().border(1.0, c.hairline);
            for map in Colormap::ALL {
                cmap_seg = cmap_seg.child(seg_btn(
                    format!("disp-r-cmap-{}", map.name()),
                    map.name(),
                    s.scene.colormap == map,
                    c,
                    move |s| {
                        s.scene.colormap = map;
                        s.mark_dirty();
                    },
                ));
            }
            controls = controls.child(labelled("Attempt", view_seg)).child(labelled("Palette", cmap_seg));
        }
        Screen::Compare => {
            let mut align_seg = row().border(1.0, c.hairline);
            for (a, lbl) in [(Align::Step, "Step"), (Align::Fork, "Fork"), (Align::Tokens, "Tokens")] {
                align_seg = align_seg.child(seg_btn(
                    format!("disp-c-align-{lbl}"),
                    lbl,
                    s.scene.compare.align == a,
                    c,
                    move |s| {
                        s.scene.compare.align = a;
                        s.mark_dirty();
                    },
                ));
            }
            let cfg_seg = row()
                .border(1.0, c.hairline)
                .child(seg_btn("disp-c-cfg-on", "On", s.scene.compare.config, c, |s| {
                    s.scene.compare.config = true;
                    s.mark_dirty();
                }))
                .child(seg_btn("disp-c-cfg-off", "Off", !s.scene.compare.config, c, |s| {
                    s.scene.compare.config = false;
                    s.mark_dirty();
                }));
            let delta_seg = row()
                .border(1.0, c.hairline)
                .child(seg_btn("disp-c-delta-on", "On", s.scene.compare.delta, c, |s| {
                    s.scene.compare.delta = true;
                    s.mark_dirty();
                }))
                .child(seg_btn("disp-c-delta-off", "Off", !s.scene.compare.delta, c, |s| {
                    s.scene.compare.delta = false;
                    s.mark_dirty();
                }));
            controls = controls
                .child(labelled("Align", align_seg))
                .child(labelled("Config Diff", cfg_seg))
                .child(labelled("B − A", delta_seg));
        }
        Screen::Evals => {
            let mut mode_seg = row().border(1.0, c.hairline);
            for m in EvalMode::ALL {
                mode_seg = mode_seg.child(seg_btn(
                    format!("disp-e-mode-{}", m.word()),
                    m.label(),
                    s.scene.evals.mode == m,
                    c,
                    move |s| {
                        s.scene.evals.mode = m;
                        s.mark_dirty();
                    },
                ));
            }
            let mut sort_seg = row().border(1.0, c.hairline);
            for st in EvalSort::ALL {
                sort_seg = sort_seg.child(seg_btn(
                    format!("disp-e-sort-{}", st.word()),
                    st.label(),
                    s.scene.evals.sort == st,
                    c,
                    move |s| {
                        s.scene.evals.sort = st;
                        s.mark_dirty();
                    },
                ));
            }
            let drawer_seg = row()
                .border(1.0, c.hairline)
                .child(seg_btn("disp-e-drawer-on", "On", s.scene.evals.drawer, c, |s| {
                    s.scene.evals.drawer = true;
                    s.mark_dirty();
                }))
                .child(seg_btn("disp-e-drawer-off", "Off", !s.scene.evals.drawer, c, |s| {
                    s.scene.evals.drawer = false;
                    s.mark_dirty();
                }));
            controls = controls
                .child(labelled("Values", mode_seg))
                .child(labelled("Sort", sort_seg))
                .child(labelled("Curve", drawer_seg));
        }
        _ => {}
    }

    Some(
        row()
            .key("display-panel")
            .w_full()
            .h(32.0)
            .px(12.0)
            .justify_between()
            .items_center()
            .fill(c.bg_panel)
            .border_sides([0.0, 0.0, 1.0, 0.0], c.hairline_strong)
            .child(
                row()
                    .items_center()
                    .gap(12.0)
                    .child(
                        text(format!("Display · {}", s.scene.screen.name())).font(font::UI_BOLD).color(c.ink_primary),
                    )
                    .child(controls),
            )
            .child(
                row()
                    .key("btn-close-display")
                    .role("button")
                    .px(6.0)
                    .h(20.0)
                    .items_center()
                    .hover(c.bg_hover)
                    .on_press(|s: &mut AppState| {
                        s.scene.display_menu = false;
                        s.mark_dirty();
                    })
                    .child(text("×").font(font::MONO).color(c.ink_secondary)),
            ),
    )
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
        let snap = s.derived.sql.snapshot.map_or(String::new(), |sn| format!(" · snap={sn}"));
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

/// Opt-in bottom developer telemetry footer (`22 px` exact height); hidden by default unless
/// enabled in Settings → Developer or while a transient toast is visible.
pub fn footer(s: &AppState, c: &Colors) -> Option<El> {
    if !s.scene.show_telemetry && s.toast.is_none() {
        return None;
    }
    let left = if s.scene.show_telemetry {
        let (glyph, route_short) = compute_badge(s);
        let snap = s.derived.status.snapshot.map_or("snap=—".to_owned(), |sn| format!("snap={sn}"));
        let server =
            s.derived.status.server_us.map_or(String::new(), |u| format!(" · query {}", format::micros(u as f64)));
        let delta = s.derived.status.delta_bytes.map_or(String::new(), |b| format!(" · Δ {}", format::bytes(b)));
        let live = match s.derived.status.live_status {
            trk_viz_data::LiveStatus::Live => {
                if s.direct {
                    " · dir"
                } else {
                    " · sse"
                }
            }
            trk_viz_data::LiveStatus::Connecting => " · connecting",
            trk_viz_data::LiveStatus::Reconnecting => " · reconnecting",
            trk_viz_data::LiveStatus::PollingFallback => " · poll",
            trk_viz_data::LiveStatus::Inactive => "",
        };
        let loading = if s.derived.status.is_loading { " · loading…" } else { "" };
        row()
            .items_center()
            .gap(6.0)
            .min_w(0.0)
            .shrink()
            .child(text(glyph).font(font::TICK).color(if glyph == "●" { c.healthy_green } else { c.ink_secondary }))
            .child(text(route_short).font(font::TICK).color(c.ink_primary))
            .child(text("·").font(font::TICK).color(c.ink_muted))
            .child(text(s.derived.status.routed_text.as_str()).font(font::TICK).color(c.ink_secondary).truncate())
            .child(
                text(format!("· {snap}{server}{delta}{live}{loading}")).font(font::TICK).color(c.ink_muted).truncate(),
            )
    } else {
        row()
    };

    let right = if let Some((msg, _)) = &s.toast {
        text(msg.as_str()).font(font::TICK).color(c.annotation_cyan).truncate()
    } else {
        text("").font(font::TICK).color(c.ink_muted)
    };

    Some(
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
            .child(right),
    )
}

/// Optional keyboard shortcuts strip (`?` or Settings → Developer).
pub fn help_bar(s: &AppState, c: &Colors) -> Option<El> {
    if !s.scene.help {
        return None;
    }
    Some(
        row()
            .key("help-bar")
            .w_full()
            .h(size::FOOTER)
            .px(8.0)
            .items_center()
            .fill(c.bg_panel)
            .border_sides([1.0, 0.0, 0.0, 0.0], c.hairline)
            .child(
                text("1-7:Screens  ,:Settings  Shift+T:Theme  Shift+S:SQL  i:Ledger  +/-:Zoom  ←/→:Pan  0:Reset  v:View  b:Bands  h:Heatmap  [:Tree  Esc:Close")
                    .font(font::TICK)
                    .color(c.ink_secondary)
                    .truncate(),
            ),
    )
}
