//! Screen 6: RL Rollouts inspector — episode list with outcome filter (`All`/`Pass`/`Fail`/`Trunc`),
//! prompt/completion/verifier viewer, and healthy counterpart diff toggle.

use crate::state::AppState;
use crate::theme::{Colors, font, size};
use rune::{Align, El, ScrollSpec, col, row, text, text_input};
use trk_core::rollout::{RolloutPage, Status};
use trk_viz_scene::{
    format,
    rollouts::{self, Kind, SORTS, Transcript},
};

pub fn view(s: &AppState, c: &Colors) -> El {
    let Some(detail) = &s.derived.run.detail else {
        return col()
            .key("screen-rollouts-empty")
            .w_full()
            .grow(1.0)
            .padding(16.0)
            .fill(c.bg_canvas)
            .child(text("Select a run to inspect RL rollouts.").font(font::MONO).color(c.ink_muted));
    };

    if detail.rollouts.is_empty() && s.derived.rollouts.page.is_none() {
        let mut empty =
            col().key("screen-rollouts-none").w_full().grow(1.0).padding(16.0).gap(8.0).fill(c.bg_canvas).child(
                text(format!("No rollouts logged for {}.", detail.run.name)).font(font::MONO).color(c.ink_muted),
            );
        if !s.derived.rollouts.runs_with_rollouts.is_empty() {
            let mut picks = row()
                .gap(6.0)
                .items_center()
                .child(text("Runs with rollouts:").font(font::SMALL).color(c.ink_secondary));
            for rs in &s.derived.rollouts.runs_with_rollouts {
                let run_name = rs.run.clone();
                picks = picks.child(
                    row()
                        .key(format!("rollout-standin-{}", rs.run))
                        .role("button")
                        .px(7.0)
                        .h(20.0)
                        .items_center()
                        .fill(c.bg_panel)
                        .border(1.0, c.hairline)
                        .hover(c.bg_hover)
                        .on_press(move |s: &mut AppState| {
                            s.scene.stand_in(&run_name);
                            s.mark_dirty();
                        })
                        .child(text(rs.run.as_str()).font(font::MONO).color(c.ink_primary)),
                );
            }
            empty = empty.child(picks);
        }
        return empty;
    }

    let mut root = col().key("screen-rollouts").w_full().grow(1.0).min_h(0.0).fill(c.bg_canvas);
    root = root.child(toolbar(s, detail, c));

    let body = if let Some(page) = &s.derived.rollouts.page {
        row().w_full().grow(1.0).min_h(0.0).child(episode_list(s, page, c)).child(transcript_viewer(s, c))
    } else {
        row().w_full().grow(1.0).center().child(text("loading rollouts…").font(font::MONO).color(c.ink_muted))
    };

    root.child(body)
}

fn toolbar(s: &AppState, detail: &trk_core::api::RunDetail, c: &Colors) -> El {
    let outcomes = [
        (None, "All"),
        (Some(Status::Pass), "✓ Pass"),
        (Some(Status::Fail), "× Fail"),
        (Some(Status::Trunc), "✂ Trunc"),
    ];

    let mut seg = row().h(20.0).border(1.0, c.hairline).items_center();
    for (st, lbl) in outcomes {
        let active = s.scene.rollouts.status == st;
        let ink = match st {
            Some(Status::Pass) if active => c.healthy_green,
            Some(Status::Fail) if active => c.nan_vermilion,
            Some(Status::Trunc) if active => c.spike_amber,
            _ if active => c.ink_primary,
            _ => c.ink_secondary,
        };
        seg = seg.child(
            row()
                .key(format!("rollout-filter-{lbl}"))
                .role("button")
                .h_full()
                .px(7.0)
                .items_center()
                .fill(if active { c.bg_selected } else { c.bg_canvas })
                .hover(c.bg_hover)
                .on_press(move |s: &mut AppState| {
                    s.scene.rollouts.filter_by(st);
                    s.scene.rollouts.episode = None;
                    s.mark_dirty();
                })
                .child(text(lbl).font(font::SMALL).color(ink)),
        );
    }

    let step_lbl = s.derived.rollouts.step.map_or("step —".to_owned(), |st| format!("step {}", format::steps(st)));
    let agg_lbl = s.derived.rollouts.page.as_deref().map(rollouts::aggregates).unwrap_or_default();

    let prev_step = s.scene.rollouts.neighbor(detail, false);
    let next_step = s.scene.rollouts.neighbor(detail, true);

    let left = row()
        .items_center()
        .gap(6.0)
        .min_w(0.0)
        .shrink()
        .child(text("ROLLOUTS").font(font::MONO_BOLD).color(c.ink_primary))
        .child(
            row()
                .key("btn-rollout-prev")
                .role("button")
                .px(4.0)
                .h(18.0)
                .items_center()
                .hover(c.bg_hover)
                .on_press(move |s: &mut AppState| {
                    if let Some(st) = prev_step {
                        s.scene.rollouts.open(st);
                        s.mark_dirty();
                    }
                })
                .child(text("◀").font(font::TICK).color(if prev_step.is_some() { c.ink_primary } else { c.ink_muted })),
        )
        .child(text(step_lbl).font(font::MONO).color(c.annotation_cyan))
        .child(
            row()
                .key("btn-rollout-next")
                .role("button")
                .px(4.0)
                .h(18.0)
                .items_center()
                .hover(c.bg_hover)
                .on_press(move |s: &mut AppState| {
                    if let Some(st) = next_step {
                        s.scene.rollouts.open(st);
                        s.mark_dirty();
                    }
                })
                .child(text("▶").font(font::TICK).color(if next_step.is_some() { c.ink_primary } else { c.ink_muted })),
        )
        .child(seg)
        .child(
            row().w(180.0).h(20.0).px(5.0).items_center().fill(c.bg_input).border(1.0, c.hairline).child(
                text_input(&s.rollout_filter_edit, font::TICK)
                    .key("rollout-search-input")
                    .label("Search rollouts")
                    .placeholder("search prompt/env…", c.ink_muted)
                    .color(c.ink_primary)
                    .grow(1.0)
                    .on_edit(|s: &mut AppState| &mut s.rollout_filter_edit)
                    .on_input_change(|s: &mut AppState, _| {
                        s.scene.rollouts.filter = s.rollout_filter_edit.text.clone();
                        s.mark_dirty();
                    }),
            ),
        )
        .child(text(agg_lbl).font(font::TICK).color(c.ink_secondary).truncate());

    let sort_lbl = rollouts::sort_label(s.scene.rollouts.sort);
    let right = row()
        .items_center()
        .gap(6.0)
        .child(
            row()
                .key("btn-rollout-sort")
                .role("button")
                .h(20.0)
                .px(6.0)
                .items_center()
                .fill(c.bg_canvas)
                .border(1.0, c.hairline)
                .hover(c.bg_hover)
                .on_press(|s: &mut AppState| {
                    let cur = SORTS.iter().position(|x| *x == s.scene.rollouts.sort).unwrap_or(0);
                    s.scene.rollouts.sort = SORTS[(cur + 1) % SORTS.len()];
                    s.mark_dirty();
                })
                .child(text(format!("Sort: {sort_lbl}")).font(font::SMALL).color(c.ink_secondary)),
        )
        .child(
            row()
                .key("btn-rollout-diff")
                .role("button")
                .h(20.0)
                .px(7.0)
                .items_center()
                .fill(if s.scene.rollouts.diff { c.bg_selected } else { c.bg_canvas })
                .border(1.0, if s.scene.rollouts.diff { c.accent_active } else { c.hairline })
                .hover(c.bg_hover)
                .on_press(|s: &mut AppState| {
                    s.scene.rollouts.diff = !s.scene.rollouts.diff;
                    s.mark_dirty();
                })
                .child(text("[Diff vs Healthy]").font(font::SMALL).color(if s.scene.rollouts.diff {
                    c.ink_primary
                } else {
                    c.ink_secondary
                })),
        );

    row()
        .key("rollouts-toolbar")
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

fn episode_list(s: &AppState, page: &RolloutPage, c: &Colors) -> El {
    let hdr = row()
        .w_full()
        .h(size::TABLE_HEADER)
        .px(8.0)
        .gap(6.0)
        .items_center()
        .fill(c.bg_panel)
        .border_sides([0.0, 0.0, 1.0, 0.0], c.hairline)
        .child(text("ST").font(font::READOUT).color(c.ink_secondary).w(18.0))
        .child(text("EPISODE").font(font::READOUT).color(c.ink_secondary).grow(1.0))
        .child(text("REWARD").font(font::READOUT).color(c.ink_secondary).w(58.0).align(Align::End))
        .child(text("KL").font(font::READOUT).color(c.ink_secondary).w(52.0).align(Align::End))
        .child(text("TOK").font(font::READOUT).color(c.ink_secondary).w(52.0).align(Align::End));

    let mut list =
        col().key("rollout-episodes-scroll").w_full().grow(1.0).min_h(0.0).scroll(ScrollSpec { stick_bottom: false });
    if s.derived.rollouts.rows.is_empty() {
        list = list.child(
            row().padding(10.0).child(text("No episodes match the active filter.").font(font::MONO).color(c.ink_muted)),
        );
    } else {
        for (vi, &ei) in s.derived.rollouts.rows.iter().take(250).enumerate() {
            let ep = &page.episodes[ei as usize];
            let r = &ep.rollout;
            let ep_id = r.episode_id;
            let selected = s.derived.rollouts.selected_row == Some(vi);
            let st_col = match r.status {
                Some(Status::Pass) => c.healthy_green,
                Some(Status::Trunc) => c.spike_amber,
                _ => c.nan_vermilion,
            };
            let kl_txt = r.kl_mean.map_or("—".to_owned(), |v| format!("{v:.3}"));
            let kl_col =
                if r.kl_mean.is_some_and(|v| v >= rollouts::KL_HIGH) { c.spike_amber } else { c.ink_secondary };

            list = list.child(
                row()
                    .key(format!("ep-row-{ep_id}"))
                    .role("button")
                    .w_full()
                    .h(size::TABLE_ROW)
                    .px(8.0)
                    .gap(6.0)
                    .items_center()
                    .fill(if selected {
                        c.bg_selected
                    } else if vi % 2 == 1 {
                        c.bg_row_alt
                    } else {
                        c.bg_canvas
                    })
                    .hover(c.bg_hover)
                    .on_press(move |s: &mut AppState| {
                        s.scene.rollouts.episode = Some(ep_id);
                        s.mark_dirty();
                    })
                    .child(text(rollouts::glyph(r.status)).font(font::MONO).color(st_col).w(18.0))
                    .child(
                        text(format!("#{ep_id} · {}", r.env_id))
                            .font(font::TICK)
                            .color(c.ink_primary)
                            .grow(1.0)
                            .truncate(),
                    )
                    .child(text(format!("{:+.2}", r.reward)).font(font::TICK).color(st_col).w(58.0).align(Align::End))
                    .child(text(kl_txt).font(font::TICK).color(kl_col).w(52.0).align(Align::End))
                    .child(text(format::steps(r.tokens)).font(font::TICK).color(c.ink_muted).w(52.0).align(Align::End)),
            );
        }
    }

    col()
        .key("rollout-episode-list")
        .w(340.0)
        .h_full()
        .min_h(0.0)
        .border_sides([0.0, 1.0, 0.0, 0.0], c.hairline)
        .child(hdr)
        .child(list)
}

fn transcript_viewer(s: &AppState, c: &Colors) -> El {
    let Some(ep) = &s.derived.rollouts.episode else {
        return col()
            .grow(1.0)
            .min_w(0.0)
            .h_full()
            .center()
            .child(text("loading episode transcript…").font(font::MONO).color(c.ink_muted));
    };

    let r = &ep.rollout;
    let diff_note = if s.scene.rollouts.diff {
        match &s.derived.rollouts.counterpart {
            Some(Some(h)) => format!(
                "diff vs healthy ep #{} @ step {} ({})",
                h.episode.rollout.episode_id,
                format::steps(h.episode.step),
                h.matched_by
            ),
            Some(None) => "no healthy counterpart found for this prompt".to_owned(),
            None => "searching healthy counterpart…".to_owned(),
        }
    } else {
        format!("verifier={} · reward={:+.3}", r.verifier, r.reward)
    };

    let hdr = row()
        .w_full()
        .h(size::TABLE_HEADER)
        .px(10.0)
        .justify_between()
        .items_center()
        .fill(c.bg_panel)
        .border_sides([0.0, 0.0, 1.0, 0.0], c.hairline)
        .child(
            text(format!("EPISODE #{} · env={} · {} tokens", r.episode_id, r.env_id, format::steps(r.tokens)))
                .font(font::MONO_BOLD)
                .color(c.ink_primary),
        )
        .child(text(diff_note).font(font::TICK).color(c.annotation_cyan).truncate());

    let mut lines = col()
        .key("rollout-transcript-scroll")
        .w_full()
        .grow(1.0)
        .min_h(0.0)
        .padding(8.0)
        .gap(2.0)
        .scroll(ScrollSpec { stick_bottom: false });

    if let Some(t) = &s.derived.rollouts.transcript {
        lines = render_transcript(lines, t, c);
    }

    col().grow(1.0).min_w(0.0).h_full().min_h(0.0).child(hdr).child(lines)
}

fn render_transcript(mut out: El, t: &Transcript, c: &Colors) -> El {
    for (i, r) in t.rows.iter().take(400).enumerate() {
        let (prefix, bg, ink) = match r.kind {
            Kind::Head => ("", c.bg_panel, c.annotation_cyan),
            Kind::Text => (" ", c.bg_canvas, if r.bad { c.spike_amber } else { c.ink_primary }),
            Kind::Note => ("!", c.bg_panel, c.spike_amber),
            Kind::Gone => ("-", c.bg_row_alt, c.healthy_green),
            Kind::New => ("+", c.bg_row_alt, c.nan_vermilion),
            Kind::Fold => ("…", c.bg_canvas, c.ink_muted),
        };
        let num = r.number.map_or("    ".to_owned(), |n| format!("{n:>4}"));
        let line_el = if r.kind == Kind::Head {
            row()
                .key(format!("tr-row-{i}"))
                .w_full()
                .h(20.0)
                .px(6.0)
                .mt(4.0)
                .items_center()
                .fill(bg)
                .border_sides([1.0, 0.0, 1.0, 0.0], c.hairline)
                .child(text(r.text.as_str()).font(font::MONO_BOLD).color(ink))
        } else {
            row()
                .key(format!("tr-row-{i}"))
                .w_full()
                .px(4.0)
                .gap(6.0)
                .items_start()
                .fill(bg)
                .child(text(num).font(font::READOUT).color(c.ink_muted).w(30.0))
                .child(text(prefix).font(font::TICK).color(ink).w(10.0))
                .child(text(r.text.as_str()).font(font::TICK).color(ink).grow(1.0).wrap())
        };
        out = out.child(line_el);
    }
    out
}
