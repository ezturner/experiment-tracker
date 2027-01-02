//! Full-page Option A Settings (`Scene.settings == true`), modeled after Zed's flat cardless
//! settings workspace while preserving `Scene.screen` underneath.

use crate::chrome::{colormap_swatch, keycap, seg_btn_with_swatch, seg_group};
use crate::state::AppState;
use crate::theme::{Colors, font, radius};
use rune::{El, ScrollSpec, TextEdit, Tx, col, el, row, text, text_input};
use trk_viz_scene::{
    ledger::{env_cli_command, env_mcp_call},
    link::{Colormap, Screen, Theme},
    scene::SettingsPane,
};

const RAIL_W: f32 = 224.0;
const CONTENT_MAX_W: f32 = 780.0;

struct ShortcutRow {
    group: &'static str,
    keys: &'static [&'static str],
    desc: &'static str,
}

const SHORTCUTS: &[ShortcutRow] = &[
    ShortcutRow { group: "GLOBAL", keys: &["Ctrl", ","], desc: "Toggle Settings page" },
    ShortcutRow { group: "GLOBAL", keys: &["1", "–", "7"], desc: "Switch directly between screens" },
    ShortcutRow { group: "GLOBAL", keys: &["Shift", "S"], desc: "Toggle read-only SQL drawer" },
    ShortcutRow { group: "GLOBAL", keys: &["Shift", "T"], desc: "Toggle Dark / Light theme" },
    ShortcutRow { group: "GLOBAL", keys: &["?"], desc: "Toggle Keyboard Hints Strip" },
    ShortcutRow { group: "GLOBAL", keys: &["/"], desc: "Focus active filter or Settings search bar" },
    ShortcutRow { group: "GLOBAL", keys: &["Esc"], desc: "Clear search, close Settings or topmost overlay" },
    ShortcutRow { group: "RUNS & FLEET", keys: &["f"], desc: "Toggle Active Fleet triage filter" },
    ShortcutRow { group: "CURVES & ROUTING", keys: &["i"], desc: "Toggle Run Integrity Ledger" },
    ShortcutRow { group: "CURVES & ROUTING", keys: &["v"], desc: "Cycle attempt view (Lineage / Exec / All)" },
    ShortcutRow { group: "CURVES & ROUTING", keys: &["b"], desc: "Toggle Bands / Top-5 Ranks series style" },
    ShortcutRow { group: "CURVES & ROUTING", keys: &["h"], desc: "Toggle Layer Heatmap dock" },
    ShortcutRow { group: "CURVES & ROUTING", keys: &["["], desc: "Toggle Metric Tree sidebar" },
    ShortcutRow { group: "CURVES & ROUTING", keys: &["+", "-"], desc: "Zoom in / out on Curves timeline" },
    ShortcutRow { group: "CURVES & ROUTING", keys: &["←", "→"], desc: "Pan zoomed Curves timeline left / right" },
    ShortcutRow { group: "CURVES & ROUTING", keys: &["0"], desc: "Reset X/Y plot zoom" },
];

pub fn view(s: &AppState, c: &Colors) -> El {
    let query = s.scene.settings_search.trim();
    let main_col = if !query.is_empty() {
        search_pane(s, c, query)
    } else {
        match s.scene.settings_pane {
            SettingsPane::General => general_pane(s, c),
            SettingsPane::Shortcuts => shortcuts_pane(c),
            SettingsPane::Environment => environment_pane(s, c),
        }
    };

    let body = col()
        .key("settings-body")
        .grow(1.0)
        .min_w(0.0)
        .h_full()
        .min_h(0.0)
        .fill(c.bg_canvas)
        .scroll(ScrollSpec { stick_bottom: false })
        .child(row().w_full().justify_center().px(24.0).py(20.0).child(main_col.w_full().max_w(CONTENT_MAX_W)));

    row().key("settings-page").w_full().grow(1.0).min_h(0.0).fill(c.bg_canvas).child(left_rail(s, c)).child(body)
}

fn left_rail(s: &AppState, c: &Colors) -> El {
    let searching = !s.scene.settings_search.trim().is_empty();
    let back_label = format!("← Back to {}", s.scene.screen.name());

    let back_btn = row()
        .key("btn-settings-back")
        .role("button")
        .w_full()
        .h(28.0)
        .px(8.0)
        .justify_between()
        .items_center()
        .radius(radius::CONTROL)
        .fill(c.bg_canvas)
        .border(1.0, c.hairline_strong)
        .hover(c.bg_hover)
        .on_press(|s: &mut AppState| {
            s.close_settings();
        })
        .child(text(back_label).font(font::UI).color(c.ink_primary).truncate())
        .child(keycap("Esc", c));

    let mut search_box = row()
        .w_full()
        .h(28.0)
        .px(8.0)
        .gap(6.0)
        .items_center()
        .radius(radius::CONTROL)
        .fill(c.bg_input)
        .border(1.0, c.hairline_strong)
        .child(
            text_input(&s.settings_search_edit, font::MONO)
                .key("settings-search-input")
                .label("Search settings")
                .placeholder("Search settings…", c.ink_muted)
                .color(c.ink_primary)
                .grow(1.0)
                .on_key_preview(|s: &mut AppState, ev: &rune::KeyEvent, tx: &mut Tx| {
                    if matches!(&ev.key, rune::Key::Text(t) if t == ",") && (ev.mods.cmd || ev.mods.ctrl) {
                        tx.blur();
                        s.toggle_settings();
                        return true;
                    }
                    if ev.key == rune::Key::Escape {
                        tx.blur();
                        if !s.scene.settings_search.is_empty() {
                            s.scene.settings_search.clear();
                            s.sync_all_edits();
                            s.mark_dirty();
                        } else {
                            s.close_settings();
                        }
                        return true;
                    }
                    false
                })
                .on_edit(|s: &mut AppState| &mut s.settings_search_edit)
                .on_input_change(|s: &mut AppState, _| {
                    s.scene.settings_search = s.settings_search_edit.text.clone();
                    s.mark_dirty();
                }),
        );
    if s.scene.settings_search.is_empty() {
        search_box = search_box.child(keycap("/", c));
    }

    let nav_item = |key: &'static str,
                    label: &'static str,
                    active: bool,
                    sub: bool,
                    pane: SettingsPane,
                    scroll_target: Option<&'static str>|
     -> El {
        let mut r = row()
            .key(key)
            .role("button")
            .w_full()
            .h(if sub { 22.0 } else { 26.0 })
            .pl(if sub { 20.0 } else { 10.0 })
            .pr(8.0)
            .items_center()
            .radius(radius::CONTROL)
            .hover(c.bg_hover)
            .on_press(move |s: &mut AppState, tx: &mut Tx| {
                s.scene.settings_pane = pane;
                s.scene.settings_search.clear();
                s.sync_all_edits();
                s.mark_dirty();
                if let Some(target) = scroll_target {
                    tx.scroll_into_view_in("settings-body", target);
                } else {
                    tx.scroll_to_y("settings-body", 0.0);
                }
            })
            .child(text(label).font(if sub { font::SMALL } else { font::UI }).color(if active {
                c.ink_primary
            } else {
                c.ink_secondary
            }));
        if active {
            r = r.fill(c.accent_tint).border_sides([0.0, 0.0, 0.0, 2.0], c.accent_active);
        }
        r
    };

    let nav = col()
        .w_full()
        .grow(1.0)
        .gap(2.0)
        .child(text("PREFERENCES").font(font::READOUT).color(c.ink_secondary).px(4.0).py(4.0))
        .child(nav_item(
            "nav-settings-general",
            "General",
            !searching && s.scene.settings_pane == SettingsPane::General,
            false,
            SettingsPane::General,
            None,
        ))
        .child(nav_item("nav-sub-appearance", "Appearance", false, true, SettingsPane::General, None))
        .child(nav_item(
            "nav-sub-compute",
            "Compute & Performance",
            false,
            true,
            SettingsPane::General,
            Some("section-compute"),
        ))
        .child(nav_item(
            "nav-sub-developer",
            "Developer & Diagnostics",
            false,
            true,
            SettingsPane::General,
            Some("section-developer"),
        ))
        .child(nav_item(
            "nav-sub-workspace",
            "Workspace & Snapshot",
            false,
            true,
            SettingsPane::General,
            Some("section-workspace"),
        ))
        .child(el().h(10.0))
        .child(text("REFERENCE").font(font::READOUT).color(c.ink_secondary).px(4.0).py(4.0))
        .child(nav_item(
            "nav-settings-shortcuts",
            "Keyboard Shortcuts",
            !searching && s.scene.settings_pane == SettingsPane::Shortcuts,
            false,
            SettingsPane::Shortcuts,
            None,
        ))
        .child(nav_item(
            "nav-settings-env",
            "Environment",
            !searching && s.scene.settings_pane == SettingsPane::Environment,
            false,
            SettingsPane::Environment,
            None,
        ));

    let mode = storage_label(s);
    let foot = col()
        .w_full()
        .pt(10.0)
        .gap(2.0)
        .border_sides([1.0, 0.0, 0.0, 0.0], c.hairline)
        .child(text(format!("trk v{} · trk-rune", env!("CARGO_PKG_VERSION"))).font(font::TICK).color(c.ink_primary))
        .child(text(format!("{mode} · CPU kernels")).font(font::READOUT).color(c.ink_secondary).truncate());

    col()
        .key("settings-rail")
        .w(RAIL_W)
        .h_full()
        .padding(12.0)
        .gap(10.0)
        .fill(c.bg_panel)
        .border_sides([0.0, 1.0, 0.0, 0.0], c.hairline)
        .child(back_btn)
        .child(search_box)
        .child(nav)
        .child(foot)
}

fn page_header(title: &str, subtitle: &str, action: Option<El>, c: &Colors) -> El {
    let mut top =
        row().w_full().justify_between().items_center().pb(12.0).border_sides([0.0, 0.0, 1.0, 0.0], c.hairline).child(
            col()
                .gap(3.0)
                .child(text(title).font(font::BRAND).color(c.ink_primary))
                .child(text(subtitle).font(font::SMALL).color(c.ink_secondary)),
        );
    if let Some(btn) = action {
        top = top.child(btn);
    }
    top
}

fn section_heading(label: &str, c: &Colors) -> El {
    row()
        .key(format!("sec-{label}"))
        .w_full()
        .h(26.0)
        .pt(6.0)
        .items_center()
        .border_sides([0.0, 0.0, 1.0, 0.0], c.hairline)
        .child(text(label).font(font::READOUT).color(c.ink_secondary))
}

fn toggle_switch(key: &'static str, on: bool, c: &Colors, on_press: impl Fn(&mut AppState) + 'static) -> El {
    let knob = el().w(12.0).h(12.0).radius(6.0).fill(if on { c.accent_active } else { c.ink_secondary });
    let mut track = row()
        .key(key)
        .role("button")
        .w(36.0)
        .h(20.0)
        .px(3.0)
        .items_center()
        .radius(radius::PILL)
        .fill(if on { c.accent_tint } else { c.bg_input })
        .border(1.0, if on { c.accent_active } else { c.hairline_strong })
        .hover(c.bg_hover)
        .on_press(on_press);
    track = if on { track.justify_end().child(knob) } else { track.justify_start().child(knob) };
    track
}

type ResetAction = (&'static str, fn(&mut AppState));

fn setting_row(
    title: &str,
    desc: &str,
    modified_reset: Option<ResetAction>,
    ctrl: El,
    divider: bool,
    c: &Colors,
) -> El {
    let mut title_line = row().items_center().gap(8.0).child(text(title).font(font::UI).color(c.ink_primary));
    if let Some((reset_key, reset_fn)) = modified_reset {
        title_line = title_line.child(
            row()
                .key(reset_key)
                .role("button")
                .px(5.0)
                .h(18.0)
                .items_center()
                .gap(4.0)
                .radius(radius::CONTROL)
                .hover(c.bg_hover)
                .on_press(move |s: &mut AppState| {
                    reset_fn(s);
                    s.mark_dirty();
                })
                .child(text("↺").font(font::MONO).color(c.accent_active))
                .child(text("— Modified").font(font::READOUT).color(c.ink_secondary)),
        );
    }

    let mut r = row()
        .key(format!("setting-row-{title}"))
        .w_full()
        .py(12.0)
        .gap(16.0)
        .justify_between()
        .items_center()
        .child(
            col()
                .grow(1.0)
                .min_w(0.0)
                .gap(3.0)
                .child(title_line)
                .child(text(desc).font(font::SMALL).color(c.ink_secondary)),
        )
        .child(ctrl);
    if divider {
        r = r.border_sides([0.0, 0.0, 1.0, 0.0], c.hairline);
    }
    r
}

fn action_chip(
    key: &'static str,
    label: &str,
    accent: Option<rune::Color>,
    c: &Colors,
    on_press: impl Fn(&mut AppState) + 'static,
) -> El {
    let ink = accent.unwrap_or(c.ink_primary);
    let border = accent.unwrap_or(c.hairline_strong);
    row()
        .key(key)
        .role("button")
        .h(26.0)
        .px(10.0)
        .items_center()
        .radius(radius::CONTROL)
        .fill(c.bg_panel)
        .border(1.0, border)
        .hover(c.bg_hover)
        .on_press(on_press)
        .child(text(label).font(font::SMALL).color(ink))
}

fn general_pane(s: &AppState, c: &Colors) -> El {
    let reset_btn = s.scene.has_modified_settings().then(|| {
        action_chip("btn-settings-reset", "Reset Modified", None, c, |s| {
            if s.scene.reset_settings_defaults() {
                s.session.refresh_run();
            }
            s.mark_dirty();
        })
    });

    col()
        .key("settings-pane-general")
        .w_full()
        .gap(4.0)
        .child(page_header(
            "General",
            "Appearance, compute routing, developer diagnostics, and workspace defaults.",
            reset_btn,
            c,
        ))
        .child(el().h(8.0))
        .child(
            col()
                .key("section-appearance")
                .w_full()
                .child(section_heading("APPEARANCE", c))
                .child(row_theme(s, c, true))
                .child(row_colormap(s, c, false)),
        )
        .child(el().h(12.0))
        .child(
            col()
                .key("section-compute")
                .w_full()
                .child(section_heading("COMPUTE & PERFORMANCE", c))
                .child(row_compute(c, false)),
        )
        .child(el().h(12.0))
        .child(
            col()
                .key("section-developer")
                .w_full()
                .child(section_heading("DEVELOPER & DIAGNOSTICS", c))
                .child(row_telemetry(s, c, true))
                .child(row_hints(s, c, false)),
        )
        .child(el().h(12.0))
        .child(
            col()
                .key("section-workspace")
                .w_full()
                .child(section_heading("WORKSPACE & SNAPSHOT", c))
                .child(row_snapshot(s, c, false)),
        )
}

fn row_theme(s: &AppState, c: &Colors, divider: bool) -> El {
    let seg = seg_group(
        vec![
            seg_btn_with_swatch("set-theme-dark", "Dark", s.scene.theme == Theme::Dark, None, c, |s| {
                s.scene.theme = Theme::Dark;
                s.mark_dirty();
            }),
            el().w(1.0).h(24.0).fill(c.hairline),
            seg_btn_with_swatch("set-theme-light", "Light", s.scene.theme == Theme::Light, None, c, |s| {
                s.scene.theme = Theme::Light;
                s.mark_dirty();
            }),
        ],
        c,
    );
    let reset = (s.scene.theme != Theme::Dark)
        .then_some(("reset-theme", (|s: &mut AppState| s.scene.theme = Theme::Dark) as fn(&mut AppState)));
    setting_row("Theme", "Flat neutral wireframe palette across all screens. Shortcut: Shift+T", reset, seg, divider, c)
}

fn row_colormap(s: &AppState, c: &Colors, divider: bool) -> El {
    let mut items = Vec::with_capacity(Colormap::ALL.len() * 2);
    for (i, map) in Colormap::ALL.into_iter().enumerate() {
        if i > 0 {
            items.push(el().w(1.0).h(24.0).fill(c.hairline));
        }
        items.push(seg_btn_with_swatch(
            format!("set-cmap-{}", map.name()),
            map.name(),
            s.scene.colormap == map,
            Some(colormap_swatch(map, c)),
            c,
            move |s| {
                s.scene.colormap = map;
                s.mark_dirty();
            },
        ));
    }
    let seg = seg_group(items, c);
    let reset = (s.scene.colormap != Colormap::Inferno)
        .then_some(("reset-cmap", (|s: &mut AppState| s.scene.colormap = Colormap::Inferno) as fn(&mut AppState)));
    setting_row(
        "Heatmap Palette",
        "Color scale for layer heatmaps and MoE expert routing (LogRatio centers on 1.0×).",
        reset,
        seg,
        divider,
        c,
    )
}

fn row_compute(c: &Colors, divider: bool) -> El {
    let badge = row()
        .h(26.0)
        .px(10.0)
        .items_center()
        .radius(radius::CONTROL)
        .fill(c.bg_panel)
        .border(1.0, c.hairline)
        .child(text("CPU · software kernels").font(font::MONO).color(c.ink_secondary));
    setting_row(
        "Compute Backend",
        "trk-rune executes decimation, delta, and heatmap quantization via CPU Rust kernels.",
        None,
        badge,
        divider,
        c,
    )
}

fn row_telemetry(s: &AppState, c: &Colors, divider: bool) -> El {
    let sw = toggle_switch("set-telemetry-toggle", s.scene.show_telemetry, c, |s| {
        s.scene.show_telemetry = !s.scene.show_telemetry;
        s.mark_dirty();
    });
    let reset = s
        .scene
        .show_telemetry
        .then_some(("reset-telemetry", (|s: &mut AppState| s.scene.show_telemetry = false) as fn(&mut AppState)));
    setting_row(
        "Render Telemetry Footer",
        "Show live compute route, snapshot ID, server latency, and delta bytes along the bottom bar.",
        reset,
        sw,
        divider,
        c,
    )
}

fn row_hints(s: &AppState, c: &Colors, divider: bool) -> El {
    let sw = toggle_switch("set-help-toggle", s.scene.help, c, |s| {
        s.scene.help = !s.scene.help;
        s.mark_dirty();
    });
    let reset = s.scene.help.then_some(("reset-help", (|s: &mut AppState| s.scene.help = false) as fn(&mut AppState)));
    setting_row(
        "Keyboard Hints Strip",
        "Display context-sensitive keyboard shortcuts at the bottom of the workspace. Shortcut: ?",
        reset,
        sw,
        divider,
        c,
    )
}

fn row_snapshot(s: &AppState, c: &Colors, divider: bool) -> El {
    let compare = s.scene.screen == Screen::Compare;
    let evals = s.scene.screen == Screen::Evals;
    let is_pinned = s.scene.is_pinned();
    let pinned = s.scene.snap;
    let live_snap = s.derived.status.snapshot;

    let ctrl = if compare {
        text("Per-column snapshots").font(font::MONO).color(c.ink_secondary)
    } else if evals {
        let (status, status_color, btn_label, accent) = if is_pinned {
            ("Pinned · per-column", c.spike_amber, "Resume live", Some(c.spike_amber))
        } else {
            ("Live · per-column", c.ink_secondary, "Pin", None)
        };
        row().items_center().gap(10.0).child(text(status).font(font::MONO).color(status_color)).child(action_chip(
            "set-snap-toggle",
            btn_label,
            accent,
            c,
            |s| {
                s.session.toggle_pin(&mut s.scene);
                s.mark_dirty();
            },
        ))
    } else if let Some(sn) = pinned {
        row()
            .items_center()
            .gap(10.0)
            .child(text(format!("Pinned · snap={sn}")).font(font::MONO).color(c.spike_amber))
            .child(action_chip("set-snap-toggle", "Resume live", Some(c.spike_amber), c, |s| {
                s.session.toggle_pin(&mut s.scene);
                s.mark_dirty();
            }))
    } else if let Some(sn) = live_snap {
        row()
            .items_center()
            .gap(10.0)
            .child(text(format!("Live · snap={sn}")).font(font::MONO).color(c.ink_secondary))
            .child(action_chip("set-snap-toggle", "Pin", None, c, |s| {
                s.session.toggle_pin(&mut s.scene);
                s.mark_dirty();
            }))
    } else {
        text("Live · head").font(font::MONO).color(c.ink_secondary)
    };

    let reset = (!compare && is_pinned).then_some((
        "reset-snap",
        (|s: &mut AppState| {
            if s.scene.is_pinned() {
                s.session.toggle_pin(&mut s.scene);
            }
        }) as fn(&mut AppState),
    ));

    setting_row(
        "Snapshot Pinning",
        "Freeze reads at a single snapshot ID so curves, tables, and SQL stay reproducible.",
        reset,
        ctrl,
        divider,
        c,
    )
}

fn shortcuts_pane(c: &Colors) -> El {
    let mut out = col().key("settings-pane-shortcuts").w_full().gap(2.0).child(page_header(
        "Keyboard Shortcuts",
        "Read-only reference for global and screen-specific keyboard commands.",
        None,
        c,
    ));
    let mut last_group = "";
    for (idx, sc) in SHORTCUTS.iter().enumerate() {
        if sc.group != last_group {
            out = out.child(el().h(if last_group.is_empty() { 8.0 } else { 14.0 })).child(section_heading(sc.group, c));
            last_group = sc.group;
        }
        let next_same = SHORTCUTS.get(idx + 1).is_some_and(|n| n.group == sc.group);
        out = out.child(shortcut_row(sc, next_same, c));
    }
    out
}

fn shortcut_row(sc: &ShortcutRow, divider: bool, c: &Colors) -> El {
    let mut caps = row().items_center().gap(4.0);
    for k in sc.keys {
        if *k == "–" {
            caps = caps.child(text("–").font(font::MONO).color(c.ink_muted));
        } else {
            caps = caps.child(keycap(k, c));
        }
    }
    let mut r = row()
        .key(format!("shortcut-row-{}", sc.desc))
        .w_full()
        .h(34.0)
        .justify_between()
        .items_center()
        .child(text(sc.desc).font(font::UI).color(c.ink_primary))
        .child(caps);
    if divider {
        r = r.border_sides([0.0, 0.0, 1.0, 0.0], c.hairline);
    }
    r
}

fn environment_pane(s: &AppState, c: &Colors) -> El {
    let facts = env_facts(s);
    let mut runtime = col().w_full().child(section_heading("ACTIVE RUNTIME", c));
    for (i, (k, v)) in facts.iter().enumerate() {
        runtime = runtime.child(env_fact_row(k, v, i + 1 < facts.len(), c));
    }

    let snippets = env_snippets(s);
    let snippet_len = snippets.len();
    let mut cmds = col().w_full().child(section_heading("AGENT & CLI COMMANDS", c));
    for (i, (key, title, cmd, btn_label)) in snippets.into_iter().enumerate() {
        cmds = cmds.child(env_snippet_row(key, title, cmd, btn_label, i + 1 < snippet_len, c));
    }

    col()
        .key("settings-pane-env")
        .w_full()
        .gap(4.0)
        .child(page_header(
            "Environment",
            "Active runtime capabilities, storage source, and reproducible CLI / MCP commands.",
            None,
            c,
        ))
        .child(el().h(8.0))
        .child(runtime)
        .child(el().h(14.0))
        .child(cmds)
}

fn env_fact_row(label: &str, value: &str, divider: bool, c: &Colors) -> El {
    let mut r = row()
        .key(format!("env-fact-{label}"))
        .w_full()
        .h(36.0)
        .justify_between()
        .items_center()
        .gap(16.0)
        .child(text(label).font(font::UI).color(c.ink_secondary))
        .child(text(value).font(font::MONO).color(c.ink_primary).truncate());
    if divider {
        r = r.border_sides([0.0, 0.0, 1.0, 0.0], c.hairline);
    }
    r
}

fn env_snippet_row(
    key: &'static str,
    title: &str,
    cmd: String,
    btn_label: &'static str,
    divider: bool,
    c: &Colors,
) -> El {
    let copy_cmd = cmd.clone();
    let mut blk = col()
        .key(format!("snippet-row-{key}"))
        .w_full()
        .py(10.0)
        .gap(6.0)
        .child(text(title).font(font::UI).color(c.ink_primary))
        .child(
            row()
                .w_full()
                .gap(8.0)
                .items_center()
                .child(
                    row()
                        .grow(1.0)
                        .min_w(0.0)
                        .h(26.0)
                        .px(8.0)
                        .items_center()
                        .radius(radius::CONTROL)
                        .fill(c.bg_input)
                        .border(1.0, c.hairline)
                        .child(text(cmd).font(font::MONO).color(c.ink_secondary).truncate()),
                )
                .child(
                    row()
                        .key(key)
                        .role("button")
                        .h(26.0)
                        .px(10.0)
                        .items_center()
                        .radius(radius::CONTROL)
                        .fill(c.bg_panel)
                        .border(1.0, c.hairline_strong)
                        .hover(c.bg_hover)
                        .on_press(move |s: &mut AppState, tx: &mut rune::Tx| {
                            tx.copy(copy_cmd.clone());
                            s.set_toast(format!("Copied {btn_label}"));
                        })
                        .child(text(btn_label).font(font::SMALL).color(c.ink_primary)),
                ),
        );
    if divider {
        blk = blk.border_sides([0.0, 0.0, 1.0, 0.0], c.hairline);
    }
    blk
}

fn search_pane(s: &AppState, c: &Colors, query: &str) -> El {
    let q = query.to_lowercase();
    let hits = |h: &str| h.to_lowercase().contains(&q);

    let g_theme = hits("theme dark light appearance palette shift+t");
    let g_cmap = hits("heatmap palette colormap inferno viridis logratio moe appearance");
    let g_compute = hits("compute backend cpu software kernels performance");
    let g_tele = hits("render telemetry footer latency developer diagnostics");
    let g_hints = hits("keyboard hints strip shortcuts bar developer diagnostics");
    let g_snap = hits("snapshot pinning workspace live head reproducible");
    let g_count = [g_theme, g_cmap, g_compute, g_tele, g_hints, g_snap].into_iter().filter(|b| *b).count();

    let sc_hits: Vec<&ShortcutRow> =
        SHORTCUTS.iter().filter(|r| hits(r.desc) || hits(r.group) || r.keys.iter().any(|k| hits(k))).collect();

    let facts = env_facts(s);
    let fact_hits: Vec<&(String, String)> =
        facts.iter().filter(|(k, v)| hits(k) || hits(v) || hits("environment runtime")).collect();

    let snippets = env_snippets(s);
    let snippet_hits: Vec<(&'static str, &'static str, String, &'static str)> = snippets
        .into_iter()
        .filter(|(_, title, cmd, btn)| hits(title) || hits(cmd) || hits(btn) || hits("agent cli mcp command copy"))
        .collect();

    let total = g_count + sc_hits.len() + fact_hits.len() + snippet_hits.len();
    let sub = format!("{total} {} for \"{query}\"", if total == 1 { "match" } else { "matches" });
    let clear_btn = action_chip("btn-settings-clear-search", "Clear Search", None, c, |s| {
        s.scene.settings_search.clear();
        s.settings_search_edit = TextEdit::new("");
        s.mark_dirty();
    });

    let mut out = col()
        .key("settings-search-results")
        .w_full()
        .gap(4.0)
        .child(page_header("Search Settings", &sub, Some(clear_btn), c).key("search-hdr"))
        .child(el().key("search-hdr-gap").h(8.0));

    if total == 0 {
        return out.child(
            text(format!("No settings, shortcuts, or environment entries match \"{query}\"."))
                .key("search-empty")
                .font(font::UI)
                .color(c.ink_secondary)
                .py(12.0),
        );
    }

    if g_count > 0 {
        out = out.child(section_heading("GENERAL", c));
        let mut rem = g_count;
        let mut div = || {
            rem -= 1;
            rem > 0
        };
        if g_theme {
            out = out.child(row_theme(s, c, div()));
        }
        if g_cmap {
            out = out.child(row_colormap(s, c, div()));
        }
        if g_compute {
            out = out.child(row_compute(c, div()));
        }
        if g_tele {
            out = out.child(row_telemetry(s, c, div()));
        }
        if g_hints {
            out = out.child(row_hints(s, c, div()));
        }
        if g_snap {
            out = out.child(row_snapshot(s, c, div()));
        }
    }

    if !sc_hits.is_empty() {
        if g_count > 0 {
            out = out.child(el().key("search-gap-shortcuts").h(12.0));
        }
        out = out.child(section_heading("KEYBOARD SHORTCUTS", c));
        for (i, row) in sc_hits.iter().enumerate() {
            out = out.child(shortcut_row(row, i + 1 < sc_hits.len(), c));
        }
    }

    if !fact_hits.is_empty() {
        if g_count > 0 || !sc_hits.is_empty() {
            out = out.child(el().key("search-gap-env").h(12.0));
        }
        out = out.child(section_heading("ENVIRONMENT", c));
        for (i, (k, v)) in fact_hits.iter().enumerate() {
            out = out.child(env_fact_row(k, v, i + 1 < fact_hits.len(), c));
        }
    }

    if !snippet_hits.is_empty() {
        if g_count > 0 || !sc_hits.is_empty() || !fact_hits.is_empty() {
            out = out.child(el().key("search-gap-cmds").h(12.0));
        }
        let hit_len = snippet_hits.len();
        out = out.child(section_heading("AGENT & CLI COMMANDS", c));
        for (i, (key, title, cmd, btn_label)) in snippet_hits.into_iter().enumerate() {
            out = out.child(env_snippet_row(key, title, cmd, btn_label, i + 1 < hit_len, c));
        }
    }

    out
}

fn storage_label(s: &AppState) -> String {
    let mode_word = match s.derived.runs.mode.as_str() {
        "local" => "PG+Local",
        "cluster" => "Cluster",
        _ => "File",
    };
    if s.direct { format!("{mode_word} · direct") } else { mode_word.to_owned() }
}

fn env_facts(s: &AppState) -> Vec<(String, String)> {
    let project = s.scene.project.as_deref().unwrap_or("—");
    let run = s.scene.run.as_deref().unwrap_or("—");
    let snap = s.scene.snap.or(s.derived.status.snapshot).map_or("head".into(), |sn| sn.to_string());
    vec![
        ("Frontend & Version".into(), format!("trk-rune v{} (Rune native)", env!("CARGO_PKG_VERSION"))),
        ("Graphics & Compute".into(), "CPU · software kernels (trk-shaders)".into()),
        ("Storage Mode & Source".into(), format!("{} ({})", storage_label(s), s.source_label)),
        ("Active Context".into(), format!("{project} / {run} · {} · snap={snap}", s.scene.screen.name())),
    ]
}

fn env_snippets(s: &AppState) -> Vec<(&'static str, &'static str, String, &'static str)> {
    let project = s.scene.project.as_deref().unwrap_or("default");
    let run = s.scene.run.as_deref();
    let mode = if s.derived.runs.mode.is_empty() { "file" } else { s.derived.runs.mode.as_str() };
    let snap = s.scene.snap;
    let cli = env_cli_command(mode, s.data_dir(), project, run, snap);
    let mcp = env_mcp_call(project, run, snap);
    vec![("btn-env-copy-cli", "CLI Query", cli, "Copy CLI"), ("btn-env-copy-mcp", "MCP Tool Call", mcp, "Copy MCP")]
}
