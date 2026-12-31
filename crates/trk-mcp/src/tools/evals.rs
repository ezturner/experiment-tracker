//! `eval_matrix`: anti-cherry-picking checkpoint eval scorecard across downstream & held-out suites.

use super::Scope;
use crate::answer::{Answer, BRIEF, rounded};
use futures::future::try_join_all;
use serde_json::{Value, json};
use std::sync::Arc;
use trk_core::{
    Error, Result,
    api::{QueryKind, QueryRequest, RunDetail},
    ingest::MetricRef,
};
use trk_viz_data::{Bands, Meta};
use trk_viz_scene::evals::{self, EvalMatrix, RunRef};

const EVAL_BUCKETS: u32 = 256;

async fn fetch_eval_bands(s: &Scope<'_>, d: &RunDetail) -> Result<Option<Arc<Bands>>> {
    let ids = evals::eval_metric_ids(d);
    if ids.is_empty() {
        return Ok(None);
    }
    let q = QueryRequest {
        snapshot: Some(d.snapshot),
        metrics: ids.into_iter().map(MetricRef::Id).collect(),
        max_buckets: EVAL_BUCKETS,
        ..QueryRequest::new(QueryKind::Bands)
    };
    let a = s.open.store.query(d.run.id, &q).await?.1;
    let b = Bands::decode(&a.batch, &Meta { snapshot: Some(d.snapshot), width: a.width, ..Meta::default() })?;
    Ok(Some(Arc::new(b)))
}

pub async fn matrix(s: &Scope<'_>) -> Result<String> {
    let raw_runs = s.args.texts("runs");
    let mut refs: Vec<RunRef> = raw_runs.iter().filter_map(|r| RunRef::parse(r)).collect();
    if refs.len() != raw_runs.len() {
        return Err(Error::invalid("every entry in `runs` must be a non-empty run name (optionally `run@step`)"));
    }
    if let Some(base) = s.args.text("baseline") {
        let base_ref = RunRef::parse(base).ok_or_else(|| Error::invalid("baseline must be a run name"))?;
        if let Some(pos) = refs.iter().position(|r| *r == base_ref || r.name == base_ref.name) {
            if pos > 0 {
                refs[..=pos].rotate_right(1);
            }
        } else {
            refs.insert(0, base_ref);
        }
    }
    if refs.len() < 2 {
        return Err(Error::invalid("eval_matrix needs at least two runs to compare"));
    }
    if refs.len() > evals::MOST {
        return Err(Error::invalid(format!("eval_matrix accepts at most {} runs at once", evals::MOST)));
    }
    for i in 0..refs.len() {
        if refs[i + 1..].contains(&refs[i]) {
            return Err(Error::invalid(format!("duplicate run '{}'", refs[i].format())));
        }
    }

    let snapshot = s.args.int("snapshot");
    let detail_futs = refs.iter().enumerate().map(|(i, rref)| {
        let name = rref.name.clone();
        // Pin the baseline's snapshot when requested so passing back `snapshot` is deterministic.
        let snap = if i == 0 { snapshot } else { None };
        async move {
            let id = s.open.store.runs.get_run(s.project, &name).await?.0.id;
            let d = s.open.store.run_detail_at(id, snap).await?;
            Ok::<Arc<RunDetail>, Error>(Arc::new(d))
        }
    });
    let details: Vec<Arc<RunDetail>> = try_join_all(detail_futs).await?;

    let band_futs = details.iter().map(|d| fetch_eval_bands(s, d));
    let bands: Vec<Option<Arc<Bands>>> = try_join_all(band_futs).await?;
    let at_steps: Vec<Option<i64>> = refs.iter().map(|r| r.at_step).collect();

    let m = EvalMatrix::build(&details, &at_steps, &bands);

    let col0 = &m.columns[0];
    let baseline = json!({
        "run": col0.name,
        "step": col0.step,
        "provenance": col0.provenance,
    });

    let compared: Vec<Value> = (1..m.columns.len())
        .map(|i| {
            let col = &m.columns[i];
            let sc = &m.scorecards[i];
            json!({
                "run": col.name,
                "step": col.step,
                "provenance": col.provenance,
                "summary": {
                    "wins": sc.wins,
                    "ties": sc.ties,
                    "losses": sc.losses,
                    "mean_z_delta": rounded(sc.mean_z_delta),
                    "heldout_ok": sc.heldout_ok,
                    "hash_drifts": sc.hash_drifts,
                }
            })
        })
        .collect();

    // Collect top regressions and top gains across compared columns.
    let mut entries: Vec<(f64, usize, usize)> = vec![];
    for (r_idx, row) in m.rows.iter().enumerate() {
        for c_idx in 1..row.cells.len() {
            if let Some(z) = row.cells[c_idx].z_delta {
                entries.push((z, r_idx, c_idx));
            }
        }
    }
    entries.sort_by(|a, b| a.0.total_cmp(&b.0));

    let entry_json = |&(z, r_idx, c_idx): &(f64, usize, usize)| -> Value {
        let row = &m.rows[r_idx];
        let cell = &row.cells[c_idx];
        let col = &m.columns[c_idx];
        let mut arr = vec![
            json!(col.tag),
            json!(row.short_name),
            cell.value.map_or(Value::Null, rounded),
            cell.delta.map_or(Value::Null, rounded),
            rounded(z),
        ];
        if cell.hash_drift {
            arr.push(json!("drift"));
        }
        Value::Array(arr)
    };

    let top_regressions: Vec<Value> =
        entries.iter().filter(|(z, _, _)| *z < -evals::TIE_SIGMA).take(4).map(entry_json).collect();
    let top_gains: Vec<Value> =
        entries.iter().rev().filter(|(z, _, _)| *z > evals::TIE_SIGMA).take(4).map(entry_json).collect();

    let worst_col =
        (1..m.scorecards.len()).find(|&i| m.scorecards[i].losses > 0 || m.scorecards[i].hash_drifts > 0).unwrap_or(1);
    let hint =
        s.call("compare_runs", &[("run_a", json!(m.columns[0].name)), ("run_b", json!(m.columns[worst_col].name))]);

    let mut out = Answer::default();
    out.put("project", s.slug.clone())
        .put("snapshot", details[0].snapshot)
        .put("evals", m.rows.len())
        .put("baseline", baseline)
        .put("compared", compared)
        .put("cols", json!(["run", "bench", "val", "delta", "z"]))
        .put("top_regressions", top_regressions)
        .list("top_gains", top_gains.clone(), top_gains.len())
        .put("next_hint", hint);
    Ok(out.finish(BRIEF))
}
