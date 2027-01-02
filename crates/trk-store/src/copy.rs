//! Cross-backend migration (`trk store copy --from ... --to ...`).
//!
//! Streams projects, runs (preserving fork `pinned_snapshot` lineage), attempts, writers,
//! schemas/placements, events, chunked scalar history, fixed-width MoE counts, traces, and
//! RL rollouts from any source [`Store`] into any destination [`Store`] strictly through the DAL.

use crate::{
    Store,
    traits::{ColumnId, ColumnarScanRequest, QueryScope},
};
use arrow_array::{
    Array, BooleanArray,
    cast::AsArray,
    types::{Float32Type, Float64Type, Int32Type, Int64Type},
};
use futures::TryStreamExt;
use serde::Serialize;
use std::{
    collections::{BTreeMap, HashMap},
    time::Duration,
};
use trk_core::{
    AttemptSpec, Event, FixedCountsBatch, MetricSpec, PieceV4, Result, RunId, ScalarColumns, ViewMode, WriterSpec,
    api::{CreateRun, ForkSpec},
    frame::Key,
    rollout::{RolloutQuery, RolloutUpload},
    schema::PrecisionMode,
    trace::{Pick, TraceUpload},
};

/// Max scalar rows per `append_columns` chunk so large runs stream with bounded memory and valid seqs.
const SCALAR_CHUNK_ROWS: usize = 65_536;

#[derive(Clone, Debug, Default, Serialize)]
pub struct CopyReport {
    pub projects: usize,
    pub runs: usize,
    pub scalar_points: usize,
    pub fixed_count_rows: usize,
    pub events: usize,
    pub traces: usize,
    pub rollout_steps: usize,
}

/// Copies all non-deleted projects, runs, scalar & FixedCounts history, schemas, events, traces,
/// and rollouts from `src` to `dst`.
pub async fn copy_store(src: &Store, dst: &Store) -> Result<CopyReport> {
    let mut report = CopyReport::default();
    let projects = src.runs.list_projects().await?;

    for (proj, _) in projects {
        let dst_proj = dst.runs.ensure_project(&proj.org, &proj.slug).await?;
        report.projects += 1;

        // Intern all project metrics up front and build src->dst metric ID map.
        let src_dict = src.runs.metrics(proj.id).await?;
        let mut specs: Vec<MetricSpec> = src_dict.by_id.values().map(|d| d.spec.clone()).collect();
        specs.sort_by(|a, b| a.name.cmp(&b.name));
        if !specs.is_empty() {
            dst.runs.intern_metrics(dst_proj.id, &specs).await?;
        }
        let dst_dict = dst.runs.metrics(dst_proj.id).await?;
        let metric_map: HashMap<i32, i32> = src_dict
            .by_id
            .values()
            .filter_map(|d| dst_dict.by_name.get(d.spec.name.as_str()).map(|id| (d.id.0, id.0)))
            .collect();

        // Sort runs topologically (parents before children; creation order breaks ties).
        let mut runs = src.runs.all_runs(proj.id).await?;
        runs.retain(|r| r.deleted_at.is_none());
        runs.sort_by_key(|r| r.id.0);

        let mut run_name_by_id: HashMap<RunId, String> = HashMap::new();
        for r in &runs {
            run_name_by_id.insert(r.id, r.name.clone());
        }
        // Map (src_parent_run_id, src_pinned_snapshot) -> dst_pinned_snapshot recorded during parent copy.
        let mut dst_run_by_src: HashMap<RunId, RunId> = HashMap::new();
        let mut dst_rev_map: HashMap<RunId, BTreeMap<i64, i64>> = HashMap::new();

        for r in runs {
            let history_parent = r.history_parent.and_then(|hp| {
                let parent_name = run_name_by_id.get(&hp.parent_run)?.clone();
                // Map the source pinned_snapshot to the destination parent snapshot that contains
                // all observations at or before `hp.pinned_snapshot`.
                let pinned = dst_rev_map
                    .get(&hp.parent_run)
                    .and_then(|m| m.range(..=hp.pinned_snapshot).next_back().map(|(_, &rev)| rev));
                Some(ForkSpec { parent_run: parent_name, fork_step_inclusive: hp.fork_step, pinned_snapshot: pinned })
            });

            let created = dst
                .create_run(
                    dst_proj.id,
                    CreateRun {
                        name: r.name.clone(),
                        display_name: r.display_name.clone(),
                        group: r.group.clone(),
                        tags: r.tags.clone(),
                        notes: r.notes.clone(),
                        config: r.config.clone(),
                        git_sha: r.git_sha.clone(),
                        git_dirty: r.git_dirty,
                        command: r.command.clone(),
                        host_meta: r.host_meta.clone(),
                        history_parent,
                        checkpoint_inputs: r.checkpoint_inputs.clone(),
                    },
                )
                .await?;
            let dst_run = RunId(created.run_id);
            dst_run_by_src.insert(r.id, dst_run);
            report.runs += 1;

            let graph = src.runs.graph(r.id).await?;
            let mut writer_map: HashMap<i32, i32> = HashMap::new();
            for w in &graph.writers {
                let dw = dst.runs.register_writer(dst_run, &WriterSpec { ..w.spec.clone() }).await?;
                writer_map.insert(w.id.0, dw.id.0);
            }

            // Copy schemas and MoE placements in deterministic ID order and record src->dst ID map.
            let mut schema_map: HashMap<u32, u32> = HashMap::new();
            schema_map.insert(0, 0);
            let mut schema_ids: Vec<u32> = graph.schemas.keys().copied().collect();
            schema_ids.sort_unstable();
            for sid in schema_ids {
                if let Some(spec) = graph.schemas.get(&sid) {
                    let dst_sid = dst.runs.register_schema(dst_run, spec).await?;
                    schema_map.insert(sid, dst_sid);
                }
            }

            let mut attempt_map: HashMap<i32, i32> = HashMap::new();
            let mut rev_checkpoints: BTreeMap<i64, i64> = BTreeMap::new();
            rev_checkpoints.insert(0, 0);

            for a in graph.attempts.iter().filter(|a| !a.deleted) {
                let da = dst
                    .create_attempt(
                        dst_run,
                        AttemptSpec {
                            client_attempt_token: a.client_token.clone(),
                            resume_step: a.resume_step,
                            checkpoint_inputs: a.checkpoint_inputs.clone(),
                            started_at: Some(a.started_at),
                        },
                    )
                    .await?;
                attempt_map.insert(a.id.0, da.attempt_id);
                rev_checkpoints.insert(a.created_rev, da.snapshot);
            }

            // Copy scalar and fixed-count observations per attempt through the DAL.
            let head = src.metrics.head(r.id).await?;
            for a in graph.attempts.iter().filter(|a| !a.deleted) {
                let Some(&dst_att) = attempt_map.get(&a.id.0) else { continue };
                let mut next_seq_by_writer: HashMap<i32, i64> = HashMap::new();
                let piece = PieceV4 { run: r.id, attempt: a.id, step_range: None, time_range_ms: None, snapshot: head };
                let scope = QueryScope {
                    project: proj.id,
                    run: r.id,
                    snapshot: head,
                    view: ViewMode::Execution(a.id),
                    pieces: vec![piece.clone()],
                    lineage: vec![piece],
                    metrics: None,
                    writers: None,
                    step_range: None,
                    time_range_ms: None,
                    since_snapshot: None,
                    precision: PrecisionMode::Exact,
                };

                // 1. Stream scalars in bounded chunks per writer (with monotonic seq).
                let req = ColumnarScanRequest {
                    scope: scope.clone(),
                    projection: ColumnId::ALL.to_vec(),
                    ordered: true,
                    memory_budget_bytes: 256 << 20,
                    deadline: Duration::from_secs(60),
                };
                let mut stream = src.metrics.scan_arrow(req);
                let mut pending: HashMap<i32, (ScalarColumns, i64)> = HashMap::new();
                while let Some(b) = stream.try_next().await? {
                    let w_col = b.column_by_name("writer").and_then(|c| c.as_primitive_opt::<Int32Type>());
                    let m_col = b.column_by_name("metric").and_then(|c| c.as_primitive_opt::<Int32Type>());
                    let s_col = b.column_by_name("step").and_then(|c| c.as_primitive_opt::<Int64Type>());
                    let t_col = b.column_by_name("time_ms").and_then(|c| c.as_primitive_opt::<Int64Type>());
                    let src_col = b.column_by_name("source_step").and_then(|c| c.as_primitive_opt::<Int64Type>());
                    let rev_col = b.column_by_name("revision").and_then(|c| c.as_primitive_opt::<Int64Type>());
                    let v_col = b.column_by_name("value");
                    let nan_col = b.column_by_name("is_nan").and_then(|c| c.as_any().downcast_ref::<BooleanArray>());
                    if let (Some(wc), Some(mc), Some(sc), Some(tc), Some(vc)) = (w_col, m_col, s_col, t_col, v_col) {
                        for i in 0..b.num_rows() {
                            let Some(&dw) = writer_map.get(&wc.value(i)) else { continue };
                            let Some(&dm) = metric_map.get(&mc.value(i)) else { continue };
                            let is_nan = nan_col.is_some_and(|a| a.value(i));
                            let val = if is_nan {
                                f64::NAN
                            } else if let Some(v) = vc.as_primitive_opt::<Float64Type>() {
                                if v.is_valid(i) { v.value(i) } else { f64::NAN }
                            } else if let Some(v) = vc.as_primitive_opt::<Float32Type>() {
                                if v.is_valid(i) { f64::from(v.value(i)) } else { f64::NAN }
                            } else {
                                f64::NAN
                            };
                            let step = sc.is_valid(i).then(|| sc.value(i));
                            let time_ms = tc.is_valid(i).then(|| tc.value(i));
                            let source_step = src_col.filter(|c| c.is_valid(i)).map(|c| c.value(i));
                            let src_rev = rev_col.filter(|c| c.is_valid(i)).map_or(head, |c| c.value(i));
                            let entry = pending.entry(dw).or_insert_with(|| (ScalarColumns::default(), 0));
                            entry.0.push(dm, step, time_ms, source_step, val);
                            entry.1 = entry.1.max(src_rev);
                            report.scalar_points += 1;

                            if entry.0.len() >= SCALAR_CHUNK_ROWS {
                                let (cols, max_src_rev) = pending.remove(&dw).unwrap();
                                let seq = next_seq_by_writer.entry(dw).or_insert(0);
                                *seq += 1;
                                let key = Key { attempt: dst_att, writer: dw, seq: *seq };
                                let rc = dst
                                    .append_columns(dst_proj.id, dst_run, key, cols, FixedCountsBatch::default())
                                    .await?;
                                rev_checkpoints
                                    .entry(max_src_rev)
                                    .and_modify(|v| *v = (*v).max(rc.snapshot))
                                    .or_insert(rc.snapshot);
                            }
                        }
                    }
                }
                for (dw, (cols, max_src_rev)) in pending {
                    if !cols.is_empty() {
                        let seq = next_seq_by_writer.entry(dw).or_insert(0);
                        *seq += 1;
                        let key = Key { attempt: dst_att, writer: dw, seq: *seq };
                        let rc =
                            dst.append_columns(dst_proj.id, dst_run, key, cols, FixedCountsBatch::default()).await?;
                        rev_checkpoints
                            .entry(max_src_rev)
                            .and_modify(|v| *v = (*v).max(rc.snapshot))
                            .or_insert(rc.snapshot);
                    }
                }

                // 2. Copy FixedCounts (MoE routing histograms) with remapped metric/schema/placement IDs.
                let fc_items = src.metrics.scan_fixed_counts(&scope).await?;
                let mut fc_by_writer: HashMap<i32, Vec<trk_core::FixedCountsSeries>> = HashMap::new();
                for (src_w, mut series) in fc_items {
                    let Some(&dw) = writer_map.get(&src_w.0) else { continue };
                    let Some(&dm) = metric_map.get(&series.metric) else { continue };
                    let Some(&ds) = schema_map.get(&series.schema_id) else { continue };
                    let Some(&dp) = schema_map.get(&series.placement_id) else { continue };
                    series.metric = dm;
                    series.schema_id = ds;
                    series.placement_id = dp;
                    report.fixed_count_rows += series.steps.len();
                    fc_by_writer.entry(dw).or_default().push(series);
                }
                for (dw, series) in fc_by_writer {
                    if !series.is_empty() {
                        let seq = next_seq_by_writer.entry(dw).or_insert(0);
                        *seq += 1;
                        let key = Key { attempt: dst_att, writer: dw, seq: *seq };
                        let rc = dst
                            .append_columns(
                                dst_proj.id,
                                dst_run,
                                key,
                                ScalarColumns::default(),
                                FixedCountsBatch { series },
                            )
                            .await?;
                        rev_checkpoints.entry(head).and_modify(|v| *v = (*v).max(rc.snapshot)).or_insert(rc.snapshot);
                    }
                }
            }

            let dst_head = dst.metrics.head(dst_run).await?;
            rev_checkpoints.entry(head).and_modify(|v| *v = (*v).max(dst_head)).or_insert(dst_head);
            dst_rev_map.insert(r.id, rev_checkpoints);

            // Copy run events with remapped attempt IDs.
            for ev in src.runs.events(r.id).await? {
                let mapped_attempt =
                    ev.attempt.and_then(|a| attempt_map.get(&a.0).copied().map(trk_core::GlobalAttemptId));
                let cloned = Event { id: 0, attempt: mapped_attempt, ..ev };
                dst.runs.add_event(dst_run, &cloned).await?;
                report.events += 1;
            }

            // Copy run-owned traces.
            for ti in src.traces(r.id).await? {
                if ti.run != r.name {
                    continue;
                }
                let summary = src.trace_summary(r.id, Some(ti.step)).await?;
                let mut ranks = vec![];
                for rf in &summary.ranks {
                    let (_, _, rt) = src.rank_trace(r.id, Some(ti.step), Pick::Rank(rf.facts.rank)).await?;
                    ranks.push(rt);
                }
                dst.put_trace(dst_run, TraceUpload { step: ti.step, ranks }).await?;
                report.traces += 1;
            }

            // Copy run-owned rollouts.
            for ri in src.rollout_steps(r.id).await? {
                if ri.run != r.name {
                    continue;
                }
                let page = src.rollouts(r.id, &RolloutQuery { step: Some(ri.step), ..RolloutQuery::default() }).await?;
                let episodes = page.episodes.into_iter().map(|e| e.rollout).collect();
                dst.put_rollouts(dst_run, RolloutUpload { step: ri.step, max_tokens: page.max_tokens, episodes })
                    .await?;
                report.rollout_steps += 1;
            }

            // Seal destination run and mirror final run state & summary.
            dst.seal(dst_run).await?;
            let (mut dst_rec, ver) = dst.runs.get_run(dst_proj.id, &r.name).await?;
            let mut changed = false;
            if dst_rec.state != r.state {
                dst_rec.state = r.state;
                changed = true;
            }
            if !r.summary.is_empty() && dst_rec.summary.is_empty() {
                dst_rec.summary = r.summary.clone();
                changed = true;
            }
            if changed {
                dst.runs.put_run(&dst_rec, Some(ver)).await?;
            }
        }
    }

    Ok(report)
}
