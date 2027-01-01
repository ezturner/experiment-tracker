//! SQL, handed to the engine that also serves the UI and `trk query`.

use super::Scope;
use crate::answer::{Answer, clip, exact};
use serde_json::{Value, json};
use trk_core::{
    Result,
    api::SqlRequest,
    table::{Cell, cell},
};

pub const HINT: &str = "tables: runs(name, state, step, loss, bpb, grad_max, lr, spikes, nans, forked_from, mfu), \
    anomalies(kind, step, attempt, metric, writer, value), routing(layer, expert, tokens, ratio_to_layer_mean, \
    share_pct, is_dead, metric_group), metrics(name, kind, samples, nan_count, first_step, last_step, writers), \
    rollouts(step, episode_id, env_id, reward, kl_mean, tokens, status, verifier)";

pub async fn query(s: &Scope<'_>) -> Result<String> {
    let request = SqlRequest {
        sql: s.args.text("sql").unwrap_or_default().to_owned(),
        project: Some(s.slug.clone()),
        run: s.args.text("run").map(str::to_owned),
        snapshot: s.args.int("snapshot"),
    };
    let a = s.open.sql.query(&request).await?;
    let (limit, most) = s.args.limit(50);
    let schema = a.batch.schema();
    let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    let value = |c: Cell<'_>| match c {
        Cell::Null => Value::Null,
        Cell::Bool(v) => json!(v),
        Cell::Int(v) => json!(v),
        Cell::Big(v) => json!(v),
        Cell::Text(v) => json!(clip(v, 300)),
        c => c.number().map_or(Value::Null, exact),
    };
    let row = |r: usize| a.batch.columns().iter().map(|c| value(cell(c, r))).collect::<Vec<_>>();
    let all = a.batch.num_rows();
    let mut out = Answer::default();
    out.put("project", s.slug.clone()).put_some("run", request.run.clone()).put_some("snapshot", a.snapshot);
    if a.snapshot.is_some() && !a.live.is_empty() {
        out.put("not_at_snapshot", a.live);
    }
    out.put("found", all);
    if a.truncated {
        out.put("stopped_at_cap", true);
    }
    out.table(&names, (0..all.min(limit)).map(row).collect(), all);
    let cut = out.is_cut(most);
    let hint = match (all, cut) {
        (0, _) => HINT.to_owned(),
        (_, true) => "aggregate or add LIMIT, or pass limit for more rows".to_owned(),
        _ => match &request.run {
            Some(run) => {
                let at = a.snapshot.map(|n| ("snapshot", json!(n)));
                s.call("run_health", &[("run", json!(run))].into_iter().chain(at).collect::<Vec<_>>())
            }
            None => s.call("list_runs", &[]),
        },
    };
    out.put("next_hint", hint);
    Ok(out.finish(most))
}
