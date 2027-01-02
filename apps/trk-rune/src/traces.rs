//! Screen 5: Cross-GPU rank latency bars (highlighting slowest/straggler rank) and flame diff call tree.

use crate::state::AppState;
use crate::theme::{Colors, font, size, with_alpha};
use rune::{Align, Color, El, ScrollSpec, col, el, row, text};
use trk_core::trace::{Flame, Pick, TraceSummary};
use trk_viz_scene::{
    format,
    traces::{self, Heat, Outlier},
};

pub fn view(s: &AppState, c: &Colors) -> El {
    let Some(detail) = &s.derived.run.detail else {
        return col()
            .key("screen-traces-empty")
            .w_full()
            .grow(1.0)
            .padding(16.0)
            .fill(c.bg_canvas)
            .child(text("Select a run to inspect GPU traces.").font(font::MONO).color(c.ink_muted));
    };

    if detail.traces.is_empty() && s.derived.traces.summary.is_none() {
        let mut empty =
            col().key("screen-traces-none").w_full().grow(1.0).padding(16.0).gap(8.0).fill(c.bg_canvas).child(
                text(format!("No GPU traces recorded for {}.", detail.run.name)).font(font::MONO).color(c.ink_muted),
            );
        if !s.derived.traces.runs_with_traces.is_empty() {
            let mut picks =
                row().gap(6.0).items_center().child(text("Runs with traces:").font(font::SMALL).color(c.ink_secondary));
            for rs in &s.derived.traces.runs_with_traces {
                let run_name = rs.run.clone();
                picks = picks.child(
                    row()
                        .key(format!("trace-standin-{}", rs.run))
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

    let mut root = col().key("screen-traces").w_full().grow(1.0).min_h(0.0).fill(c.bg_canvas);
    root = root.child(toolbar(s, detail, c));
    if let Some(summary) = &s.derived.traces.summary {
        root = root.child(rank_latency_panel(s, summary, c));
    } else {
        root = root.child(
            row()
                .key("traces-summary-loading")
                .w_full()
                .h(140.0)
                .center()
                .border_sides([0.0, 0.0, 1.0, 0.0], c.hairline)
                .child(text("loading GPU trace summary…").font(font::MONO).color(c.ink_muted)),
        );
    }
    if let Some(flame) = &s.derived.traces.flame {
        root = root.child(flame_panel(s, flame, c));
    } else {
        root = root.child(
            col()
                .key("traces-flame-loading")
                .w_full()
                .grow(1.0)
                .center()
                .child(text("loading flame diff…").font(font::MONO).color(c.ink_muted)),
        );
    }
    root
}

fn toolbar(s: &AppState, detail: &trk_core::api::RunDetail, c: &Colors) -> El {
    let mut left = row().items_center().gap(8.0).min_w(0.0).shrink();
    left = left.child(text("GPU TRACES").font(font::MONO_BOLD).color(c.ink_primary));

    // Step selector pills.
    for t in &detail.traces {
        let step = t.step;
        let active = s.derived.traces.step == Some(step);
        left = left.child(
            row()
                .key(format!("trace-step-{step}"))
                .role("button")
                .h(20.0)
                .px(6.0)
                .items_center()
                .fill(if active { c.bg_selected } else { c.bg_canvas })
                .border(1.0, if active { c.accent_active } else { c.hairline })
                .hover(c.bg_hover)
                .on_press(move |s: &mut AppState| {
                    s.scene.traces.open(step);
                    s.mark_dirty();
                })
                .child(text(format!("step {}", format::steps(step))).font(font::TICK).color(if active {
                    c.ink_primary
                } else {
                    c.ink_secondary
                })),
        );
    }

    if let Some(diag) = &s.derived.traces.diagnosis {
        let cause = diag.causes.join(" · ");
        left = left.child(
            text(format!("Δ {} {}", diag.delta, cause))
                .font(font::MONO)
                .color(if diag.slow { c.spike_amber } else { c.healthy_green })
                .truncate(),
        );
    }

    let mut right = row().items_center().gap(6.0);
    if detail.traces.len() > 1 {
        let cur_step = s.derived.traces.step;
        let active_ref = cur_step.and_then(|st| s.scene.traces.effective_ref_step(st));
        let other_steps: Vec<i64> = detail.traces.iter().map(|t| t.step).filter(|st| Some(*st) != cur_step).collect();
        let next_ref = match active_ref {
            None => other_steps.first().copied(),
            Some(cur) => other_steps.iter().position(|x| *x == cur).and_then(|i| other_steps.get(i + 1).copied()),
        };
        let label = match active_ref {
            Some(rs) => format!("[vs step {}]", format::steps(rs)),
            None => "[vs same step]".into(),
        };
        right = right.child(
            row()
                .key("btn-trace-ref-step")
                .role("button")
                .h(20.0)
                .px(6.0)
                .items_center()
                .fill(if active_ref.is_some() { c.bg_selected } else { c.bg_canvas })
                .border(1.0, if active_ref.is_some() { c.accent_active } else { c.hairline })
                .hover(c.bg_hover)
                .on_press(move |s: &mut AppState| {
                    let target = s.scene.traces.target;
                    let reference = s.scene.traces.reference;
                    s.scene.traces.compare_step(target, reference, next_ref);
                    s.mark_dirty();
                })
                .child(text(label).font(font::SMALL).color(c.ink_primary)),
        );
    }
    let right = right
        .child(
            row()
                .key("btn-trace-sort")
                .role("button")
                .h(20.0)
                .px(6.0)
                .items_center()
                .fill(if s.scene.traces.slowest_first { c.bg_selected } else { c.bg_canvas })
                .border(1.0, c.hairline)
                .hover(c.bg_hover)
                .on_press(|s: &mut AppState| {
                    s.scene.traces.slowest_first = !s.scene.traces.slowest_first;
                    s.mark_dirty();
                })
                .child(
                    text(if s.scene.traces.slowest_first { "[Slowest first]" } else { "[By rank]" })
                        .font(font::SMALL)
                        .color(c.ink_primary),
                ),
        )
        .child(
            row()
                .key("btn-trace-mode")
                .role("button")
                .h(20.0)
                .px(6.0)
                .items_center()
                .fill(c.bg_canvas)
                .border(1.0, c.hairline)
                .hover(c.bg_hover)
                .on_press(|s: &mut AppState| {
                    s.scene.traces.absolute = !s.scene.traces.absolute;
                    s.mark_dirty();
                })
                .child(
                    text(if s.scene.traces.absolute { "[Category]" } else { "[Diff Heat]" })
                        .font(font::SMALL)
                        .color(c.ink_primary),
                ),
        );

    row()
        .key("traces-toolbar")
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

fn rank_latency_panel(s: &AppState, summary: &TraceSummary, c: &Colors) -> El {
    let order = traces::order(summary, s.scene.traces.slowest_first);
    let target_rank = traces::rank_of(s.scene.traces.target, summary);
    let max_ms = summary.ranks.iter().map(|r| r.total_ms).fold(1.0_f64, f64::max);

    let header = row()
        .w_full()
        .h(20.0)
        .px(8.0)
        .justify_between()
        .items_center()
        .fill(c.bg_panel)
        .border_sides([0.0, 0.0, 1.0, 0.0], c.hairline)
        .child(
            text(format!(
                "RANK STEP LATENCY · {} GPUs · p50 {:.1}ms · max {:.1}ms (straggler gpu_{:02})",
                summary.ranks.len(),
                summary.p50_ms,
                max_ms,
                summary.straggler_rank
            ))
            .font(font::TICK)
            .color(c.ink_secondary),
        )
        .child(
            text(format!("target={} vs ref={}", s.scene.traces.target, s.scene.traces.reference))
                .font(font::TICK)
                .color(c.ink_muted),
        );

    let mut list =
        col().key("trace-rank-bars").w_full().grow(1.0).min_h(0.0).scroll(ScrollSpec { stick_bottom: false });

    for &ri in order.iter().take(64) {
        let rt = &summary.ranks[ri];
        let is_straggler = rt.facts.rank == summary.straggler_rank;
        let is_target = target_rank == Some(rt.facts.rank);
        let out = traces::outlier(rt.total_ms, summary.p50_ms);
        let bar_col = match out {
            Outlier::Bad => c.nan_vermilion,
            Outlier::Slow => c.spike_amber,
            Outlier::No => c.series[0],
        };
        let frac = (rt.total_ms / max_ms).clamp(0.02, 1.0) as f32;
        let rank_id = rt.facts.rank;
        let pct = 100.0 * (rt.total_ms / summary.p50_ms.max(1e-6) - 1.0);
        let badge = if is_straggler { " ★" } else { "" };

        list = list.child(
            row()
                .key(format!("rank-bar-{rank_id}"))
                .role("button")
                .w_full()
                .h(18.0)
                .px(8.0)
                .gap(8.0)
                .items_center()
                .fill(if is_target { c.bg_selected } else { c.bg_canvas })
                .hover(c.bg_hover)
                .on_press(move |s: &mut AppState| {
                    s.scene.traces.compare(Pick::Rank(rank_id), s.scene.traces.reference);
                    s.mark_dirty();
                })
                .child(
                    text(format!("{}{badge}", rt.label))
                        .font(if is_straggler { font::MONO_BOLD } else { font::TICK })
                        .color(if is_straggler { c.nan_vermilion } else { c.ink_primary })
                        .w(78.0),
                )
                .child(
                    row()
                        .grow(1.0)
                        .min_w(120.0)
                        .h(10.0)
                        .fill(c.bg_input)
                        .border(1.0, c.hairline)
                        .child(el().w_frac(frac).h_full().fill(bar_col)),
                )
                .child(
                    text(format!("{:.1}ms ({pct:+.1}%)", rt.total_ms))
                        .font(font::TICK)
                        .color(if out != Outlier::No { bar_col } else { c.ink_secondary })
                        .w(122.0)
                        .align(Align::End),
                )
                .child(
                    text(format!("comm {:.0}ms · comp {:.0}ms", rt.nccl_comm_ms, rt.compute_ms))
                        .font(font::READOUT)
                        .color(c.ink_muted)
                        .w(156.0)
                        .align(Align::End),
                ),
        );
    }

    col()
        .key("traces-rank-panel")
        .w_full()
        .h(220.0)
        .border_sides([0.0, 0.0, 1.0, 0.0], c.hairline_strong)
        .child(header)
        .child(list)
}

fn flame_block_color(s: &AppState, flame: &Flame, node_idx: usize, c: &Colors) -> Color {
    let n = &flame.nodes[node_idx];
    if s.scene.traces.absolute {
        return match traces::series(n.category) {
            Some(i) => with_alpha(c.palette.series[i], 190),
            None => c.bg_hover,
        };
    }
    match traces::heat_of(n) {
        Heat::Hot(strength) => with_alpha(c.palette.nan_vermilion, (140.0 + strength * 90.0) as u8),
        Heat::Slower(strength) => with_alpha(c.palette.spike_amber, (110.0 + strength * 90.0) as u8),
        Heat::Faster => with_alpha(c.palette.healthy_green, 120),
        Heat::Same => c.bg_panel,
    }
}

fn flame_panel(s: &AppState, flame: &Flame, c: &Colors) -> El {
    let hdr = row()
        .w_full()
        .h(22.0)
        .px(8.0)
        .justify_between()
        .items_center()
        .fill(c.bg_panel)
        .border_sides([0.0, 0.0, 1.0, 0.0], c.hairline)
        .child(
            text(format!(
                "FLAME DIFF CALL TREE · {} ({:.1}ms) vs {} ({:.1}ms)",
                flame.target, flame.target_ms, flame.reference, flame.ref_ms
            ))
            .font(font::TICK)
            .color(c.ink_primary),
        )
        .child(
            row()
                .key("btn-flame-reset")
                .role("button")
                .px(6.0)
                .hover(c.bg_hover)
                .on_press(|s: &mut AppState| {
                    s.scene.traces.zoom = None;
                    s.mark_dirty();
                })
                .child(text("[Reset Flame Zoom]").font(font::READOUT).color(c.ink_secondary)),
        );

    // Render flame levels top-down using proportional width blocks.
    let levels = s.derived.traces.levels.min(12);
    let mut tree_col = col().w_full().padding(6.0).gap(2.0);
    for depth in 0..levels {
        let mut level_blocks: Vec<&traces::Block> =
            s.derived.traces.blocks.iter().filter(|b| b.depth == depth).collect();
        level_blocks.sort_by(|a, b| a.left.total_cmp(&b.left));
        let mut row_el = row().w_full().h(20.0);
        let mut cursor = 0.0_f32;
        for blk in level_blocks {
            if blk.width < 0.008 {
                continue;
            }
            if blk.left > cursor + 0.002 {
                row_el = row_el.child(el().w_frac(blk.left - cursor).h_full());
            }
            let node = &flame.nodes[blk.node];
            let bg = flame_block_color(s, flame, blk.node, c);
            let zoom_id = blk.node as u32;
            let label = if blk.width > 0.10 {
                format!("{} ({})", node.name, traces::delta(node.self_delta_ms, node.self_delta_pct))
            } else {
                node.name.clone()
            };
            row_el = row_el.child(
                row()
                    .key(format!("flame-n-{}", blk.node))
                    .role("button")
                    .w_frac(blk.width)
                    .h_full()
                    .px(4.0)
                    .items_center()
                    .fill(bg)
                    .border(1.0, c.hairline)
                    .hover(c.bg_hover)
                    .on_press(move |s: &mut AppState| {
                        s.scene.traces.zoom = Some(zoom_id);
                        s.mark_dirty();
                    })
                    .child(text(label).font(font::READOUT).color(c.ink_primary).truncate()),
            );
            cursor = (blk.left + blk.width).min(1.0);
        }
        tree_col = tree_col.child(row_el);
    }

    // Top straggler functions table below flame graph.
    let mut top_tbl = col().w_full().border_sides([1.0, 0.0, 0.0, 0.0], c.hairline).child(
        row()
            .w_full()
            .h(20.0)
            .px(8.0)
            .gap(8.0)
            .items_center()
            .fill(c.bg_panel)
            .border_sides([0.0, 0.0, 1.0, 0.0], c.hairline)
            .child(text("TOP STRAGGLER CALLS").font(font::READOUT).color(c.ink_secondary).grow(1.0))
            .child(text("TARGET").font(font::READOUT).color(c.ink_secondary).w(76.0).align(Align::End))
            .child(text("REF").font(font::READOUT).color(c.ink_secondary).w(76.0).align(Align::End))
            .child(text("DELTA").font(font::READOUT).color(c.ink_secondary).w(124.0).align(Align::End)),
    );
    for (i, st) in flame.top.iter().take(12).enumerate() {
        let d_col = if st.delta_ms > 1.0 { c.nan_vermilion } else { c.healthy_green };
        top_tbl = top_tbl.child(
            row()
                .key(format!("top-strag-{i}"))
                .w_full()
                .h(20.0)
                .px(8.0)
                .gap(8.0)
                .items_center()
                .fill(if i % 2 == 1 { c.bg_row_alt } else { c.bg_canvas })
                .child(text(st.name.as_str()).font(font::TICK).color(c.ink_primary).grow(1.0).truncate())
                .child(
                    text(format!("{:.1}ms", st.target_ms))
                        .font(font::TICK)
                        .color(c.ink_primary)
                        .w(76.0)
                        .align(Align::End),
                )
                .child(
                    text(format!("{:.1}ms", st.ref_ms))
                        .font(font::TICK)
                        .color(c.ink_secondary)
                        .w(76.0)
                        .align(Align::End),
                )
                .child(
                    text(traces::delta(st.delta_ms, st.delta_pct))
                        .font(font::TICK)
                        .color(d_col)
                        .w(124.0)
                        .align(Align::End),
                ),
        );
    }

    col().key("traces-flame-panel").w_full().grow(1.0).min_h(0.0).child(hdr).child(
        col().w_full().grow(1.0).min_h(0.0).scroll(ScrollSpec { stick_bottom: false }).child(tree_col).child(top_tbl),
    )
}
