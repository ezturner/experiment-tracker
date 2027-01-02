//! Read-only ClickHouse SQL engine (`ClickHouseSqlEngine`) and intelligent hybrid router
//! (`HybridSqlEngine`).
//!
//! Safety & semantics:
//! - Every query passes [`crate::guard::check`] first (single read-only `SELECT` / `WITH`, no
//!   table functions, no file/URL access) and executes with ClickHouse `readonly=1` + memory, row,
//!   and execution-time limits.
//! - Virtual tables (`runs`, `scalars`, `traces`, `rollouts`, `metrics`) are spliced as CTEs
//!   with full leading SQL comment handling (`--` and `/* ... */`).
//! - `scalars` enforces `PieceV4` lineage, deleted-attempt exclusion, snapshot bounds, and inner
//!   `argMax(tuple(...), tuple(seq, row_idx))` deduplication (avoiding `ILLEGAL_AGGREGATION`) for
//!   BOTH single-run and cross-run queries, mapping `writer` by `logical_slot` label and `attempt`
//!   to per-run attempt numbers.
//! - `traces` and `rollouts` filter strictly by live `(run_id, step, generation)` pairs resolved
//!   from the catalog (including fork inheritance on single-run queries).

use crate::{Answer, Limits, Sql, SqlCapabilities, SqlEngine, apart, guard, simplify};
use arrow_array::{
    Array, RecordBatch,
    cast::AsArray,
    types::{Float64Type, Int32Type, Int64Type},
};
use arrow_schema::{Field, Schema};
use async_trait::async_trait;
use std::{
    collections::{BTreeSet, HashMap},
    sync::Arc,
};
use trk_core::{
    Clock, Error, MetricKind, ProjectRecord, Result, RunId, RunRecordV4, ViewMode,
    api::{RunsTableQuery, SqlRequest},
};
use trk_store::{
    ClickHouseClient, ClickHouseConfig, ReadPath, Store, TableFile, TableKind, clickhouse::client::quote_str,
};

const CH_TABLES: [&str; 5] = ["runs", "scalars", "traces", "rollouts", "metrics"];

fn parse_generation(file: &TableFile) -> Option<i64> {
    if let Some(g) = file.facts.get("clickhouse_generation").and_then(|v| v.as_i64()) {
        return Some(g);
    }
    file.path.rsplit_once('g').and_then(|(_, s)| s.parse::<i64>().ok())
}

/// Resolves the project named in `request.project`, or the sole project in the store when `None`.
async fn resolve_project(store: &Store, request: &SqlRequest) -> Result<ProjectRecord> {
    match &request.project {
        Some(p) => store.project(p).await,
        None => {
            let mut all = store.runs.list_projects().await?;
            match (all.pop(), all.is_empty()) {
                (Some((p, _)), true) => Ok(p),
                (None, _) => Err(Error::NotFound("the store holds no project yet".into())),
                _ => Err(Error::invalid("the store holds several projects; name one")),
            }
        }
    }
}

/// Skips leading whitespace, `-- ...\n` line comments, and `/* ... */` block comments.
fn skip_leading_ws_and_comments(mut s: &str) -> &str {
    loop {
        s = s.trim_start();
        if let Some(rest) = s.strip_prefix("--") {
            s = match rest.find('\n') {
                Some(i) => &rest[i + 1..],
                None => "",
            };
        } else if let Some(rest) = s.strip_prefix("/*") {
            let mut depth = 1usize;
            let bytes = rest.as_bytes();
            let mut i = 0;
            while i + 1 < bytes.len() && depth > 0 {
                if bytes[i] == b'/' && bytes[i + 1] == b'*' {
                    depth += 1;
                    i += 2;
                } else if bytes[i] == b'*' && bytes[i + 1] == b'/' {
                    depth -= 1;
                    i += 2;
                } else {
                    i += 1;
                }
            }
            if depth == 0 {
                s = &rest[i..];
            } else {
                break;
            }
        } else {
            break;
        }
    }
    s
}

/// Splices virtual-table CTE definitions onto `user_sql`, properly handling leading `--` and
/// `/* ... */` comments before `WITH` as well as trailing semicolons / trailing `--` comments.
pub(crate) fn splice_ctes(ctes: &[String], user_sql: &str) -> String {
    let trimmed = user_sql.trim().trim_end_matches(';').trim_end();
    if ctes.is_empty() {
        return trimmed.to_owned();
    }
    let body = skip_leading_ws_and_comments(trimmed);
    let prefix = ctes.join(",\n");
    let starts_with_cte = body.len() >= 4
        && body[..4].eq_ignore_ascii_case("with")
        && body.as_bytes().get(4).is_some_and(|b| b.is_ascii_whitespace() || *b == b'(');
    if starts_with_cte {
        let rest = body[4..].trim_start();
        format!("WITH {prefix},\n{rest}")
    } else {
        format!("WITH {prefix}\n{body}")
    }
}

fn opt_str_sql(v: Option<&str>) -> String {
    match v {
        Some(s) => format!("CAST({} AS Nullable(String))", quote_str(s)),
        None => "CAST(NULL AS Nullable(String))".into(),
    }
}

fn opt_i64_sql(v: Option<i64>) -> String {
    match v {
        Some(n) => format!("CAST({n} AS Nullable(Int64))"),
        None => "CAST(NULL AS Nullable(Int64))".into(),
    }
}

fn opt_f64_sql(v: Option<f64>) -> String {
    match v {
        Some(f) if f.is_finite() => format!("CAST({f:?} AS Nullable(Float64))"),
        _ => "CAST(NULL AS Nullable(Float64))".into(),
    }
}

/// Builds a ClickHouse CTE matching the exact 17 columns of `trk-sql/src/tables.rs::runs`.
async fn build_runs_cte(store: &Store, project: &ProjectRecord) -> Result<String> {
    const COLS: &str = "group,loss,bpb,grad_max,lr,mfu,parent,created_at,last_visible_ms";
    let q = RunsTableQuery {
        sort: Some("run_id:asc".into()),
        limit: Some(usize::MAX),
        cols: Some(COLS.into()),
        ..RunsTableQuery::default()
    };
    let b = store.runs.query_runs_columns(project.id, &q).await?.batch;
    if b.num_rows() == 0 {
        return Ok("runs AS (SELECT \
                '' AS name, CAST(NULL AS Nullable(String)) AS `group`, '' AS state, \
                CAST(NULL AS Nullable(Int64)) AS step, CAST(NULL AS Nullable(Float64)) AS loss, \
                CAST(NULL AS Nullable(Float64)) AS bpb, CAST(NULL AS Nullable(Float64)) AS grad_max, \
                CAST(NULL AS Nullable(Float64)) AS lr, CAST(NULL AS Nullable(Int64)) AS spikes, \
                CAST(NULL AS Nullable(Int64)) AS nans, CAST(NULL AS Nullable(String)) AS forked_from, \
                CAST(NULL AS Nullable(Float64)) AS mfu, CAST(NULL AS Nullable(Int64)) AS created_ms, \
                CAST(NULL AS Nullable(Int64)) AS seen_ms, '' AS run_id, \
                CAST(NULL AS Nullable(String)) AS run_group, CAST(NULL AS Nullable(Float64)) AS eval_bpb \
             WHERE 1 = 0)"
            .into());
    }
    let col = |n: &str| b.column_by_name(n);
    let ids = col("run_id").and_then(|c| c.as_primitive_opt::<Int64Type>());
    let names_arr = col("name").and_then(|c| c.as_string_opt::<i32>());
    let mut id_to_name: HashMap<i64, &str> = HashMap::new();
    if let (Some(ids), Some(na)) = (ids, names_arr) {
        for i in 0..b.num_rows() {
            if na.is_valid(i) {
                id_to_name.insert(ids.value(i), na.value(i));
            }
        }
    }
    let get_str = |n: &str, i: usize| -> Option<&str> {
        let c = col(n)?.as_string_opt::<i32>()?;
        c.is_valid(i).then(|| c.value(i))
    };
    let get_i64 = |n: &str, i: usize| -> Option<i64> {
        let c = col(n)?;
        if let Some(a) = c.as_primitive_opt::<Int64Type>() {
            a.is_valid(i).then(|| a.value(i))
        } else if let Some(a) = c.as_primitive_opt::<Int32Type>() {
            a.is_valid(i).then(|| i64::from(a.value(i)))
        } else {
            None
        }
    };
    let get_f64 = |n: &str, i: usize| -> Option<f64> {
        let c = col(n)?.as_primitive_opt::<Float64Type>()?;
        c.is_valid(i).then(|| c.value(i))
    };

    let mut selects = Vec::with_capacity(b.num_rows());
    for i in 0..b.num_rows() {
        let name = get_str("name", i).unwrap_or("");
        let grp = get_str("group", i);
        let state = get_str("state", i).unwrap_or("");
        let parent_name = get_i64("parent", i).and_then(|pid| id_to_name.get(&pid).copied());
        let bpb = get_f64("bpb", i);
        selects.push(format!(
            "SELECT {} AS name, {} AS `group`, {} AS state, {} AS step, {} AS loss, {} AS bpb, \
                    {} AS grad_max, {} AS lr, {} AS spikes, {} AS nans, {} AS forked_from, \
                    {} AS mfu, {} AS created_ms, {} AS seen_ms, {} AS run_id, {} AS run_group, {} AS eval_bpb",
            quote_str(name),
            opt_str_sql(grp),
            quote_str(state),
            opt_i64_sql(get_i64("step", i)),
            opt_f64_sql(get_f64("loss", i)),
            opt_f64_sql(bpb),
            opt_f64_sql(get_f64("grad_max", i)),
            opt_f64_sql(get_f64("lr", i)),
            opt_i64_sql(get_i64("spike_count", i)),
            opt_i64_sql(get_i64("nan_count", i)),
            opt_str_sql(parent_name),
            opt_f64_sql(get_f64("mfu", i)),
            opt_i64_sql(get_i64("created_at", i)),
            opt_i64_sql(get_i64("last_visible_ms", i)),
            quote_str(name),
            opt_str_sql(grp),
            opt_f64_sql(bpb),
        ));
    }
    Ok(format!("runs AS ({})", selects.join(" UNION ALL ")))
}

/// Builds a ClickHouse `metrics` CTE for one run (aligned with `tables.rs::metrics`).
async fn build_metrics_cte(store: &Store, run: RunId, snapshot: Option<i64>) -> Result<String> {
    let d = store.run_detail_at(run, snapshot).await?;
    if d.metrics.is_empty() {
        return Ok("metrics AS (SELECT \
                '' AS name, '' AS kind, toInt64(0) AS samples, toInt64(0) AS nan_count, \
                CAST(NULL AS Nullable(Int64)) AS first_step, CAST(NULL AS Nullable(Int64)) AS last_step, \
                toInt32(0) AS writers, CAST(NULL AS Nullable(String)) AS unit \
             WHERE 1 = 0)"
            .into());
    }
    let mut selects = Vec::with_capacity(d.metrics.len());
    for m in &d.metrics {
        let kind = match m.kind {
            MetricKind::FixedCounts => "fixed_counts",
            MetricKind::Scalar => "scalar",
            MetricKind::Media => "media",
            MetricKind::Table => "table",
        };
        let first = (m.clock == Clock::Step).then_some(m.first);
        let last = (m.clock == Clock::Step).then_some(m.last);
        selects.push(format!(
            "SELECT {} AS name, {} AS kind, toInt64({}) AS samples, toInt64({}) AS nan_count, \
                    {} AS first_step, {} AS last_step, toInt32({}) AS writers, {} AS unit",
            quote_str(&m.name),
            quote_str(kind),
            m.samples,
            m.nan_count,
            opt_i64_sql(first),
            opt_i64_sql(last),
            m.writers,
            opt_str_sql(m.unit.as_deref()),
        ));
    }
    Ok(format!("metrics AS ({})", selects.join(" UNION ALL ")))
}

/// Builds a ClickHouse `scalars` CTE enforcing exact `PieceV4` lineage, deleted-attempt exclusion,
/// snapshot bounds, canonical writer labels (mapped by `logical_slot`), per-run attempt numbers,
/// and inner `argMax(tuple(...), tuple(seq, row_idx))` deduplication.
async fn build_scalars_cte(
    store: &Store,
    project: &ProjectRecord,
    target_runs: &[(RunRecordV4, i64)],
) -> Result<String> {
    let dict = store.runs.metrics(project.id).await?;
    let mut m_ids: Vec<String> = Vec::with_capacity(dict.by_id.len());
    let mut m_names: Vec<String> = Vec::with_capacity(dict.by_id.len());
    for (id, def) in &dict.by_id {
        m_ids.push(id.0.to_string());
        m_names.push(quote_str(&def.spec.name));
    }
    let metric_expr = if m_ids.is_empty() {
        "toString(metric_id)".to_owned()
    } else {
        format!("transform(metric_id, [{}], [{}], toString(metric_id))", m_ids.join(","), m_names.join(","))
    };

    let mut piece_selects: Vec<String> = vec![];
    for (run, snap) in target_runs {
        let lineage = store.lineage(run.id, *snap).await?;
        let pieces = lineage.pieces(ViewMode::Lineage)?;
        if pieces.is_empty() {
            continue;
        }
        // Resolve canonical writer labels (closest run wins per logical_slot) and attempt numbers.
        let mut slot_label: HashMap<u64, String> = HashMap::new();
        let mut raw_writer_to_slot: HashMap<(RunId, i32), u64> = HashMap::new();
        let mut attempt_num: HashMap<(RunId, i32), i32> = HashMap::new();
        let mut next = Some(run.id);
        let mut visited = BTreeSet::new();
        while let Some(rid) = next {
            if !visited.insert(rid) {
                break;
            }
            let g = store.runs.graph(rid).await?;
            for w in &g.writers {
                slot_label.entry(w.logical_slot).or_insert_with(|| w.spec.label.clone());
                raw_writer_to_slot.insert((rid, w.id.0), w.logical_slot);
            }
            for a in &g.attempts {
                attempt_num.insert((rid, a.id.0), a.number);
            }
            next = g.parent.map(|p| p.parent_run);
        }

        for p in pieces {
            let att_no = attempt_num.get(&(p.run, p.attempt.0)).copied().unwrap_or(p.attempt.0);
            let mut w_ids = vec![];
            let mut w_labels = vec![];
            for (&(rid, wid), &slot) in &raw_writer_to_slot {
                if rid == p.run
                    && let Some(lbl) = slot_label.get(&slot)
                {
                    w_ids.push(wid.to_string());
                    w_labels.push(quote_str(lbl));
                }
            }
            let writer_expr = if w_ids.is_empty() {
                "toString(writer_id)".to_owned()
            } else {
                format!("transform(writer_id, [{}], [{}], toString(writer_id))", w_ids.join(","), w_labels.join(","))
            };

            let mut conds = vec![
                format!("run_id = {}", p.run.0),
                format!("attempt_id = {}", p.attempt.0),
                format!("revision <= {}", p.snapshot),
            ];
            let mut clk_parts = vec![];
            let mut step_c = vec!["clock = 0".to_owned()];
            if let Some(r) = &p.step_range {
                if r.start > 0 {
                    step_c.push(format!("ifNull(step, 0) >= {}", r.start));
                }
                step_c.push(format!("ifNull(step, 0) < {}", r.end));
            }
            clk_parts.push(format!("({})", step_c.join(" AND ")));
            let mut time_c = vec!["clock = 1".to_owned()];
            if let Some(r) = &p.time_range_ms {
                if r.start > 0 {
                    time_c.push(format!("ifNull(time_ms, 0) >= {}", r.start));
                }
                time_c.push(format!("ifNull(time_ms, 0) < {}", r.end));
            }
            clk_parts.push(format!("({})", time_c.join(" AND ")));
            conds.push(format!("({})", clk_parts.join(" OR ")));

            piece_selects.push(format!(
                "SELECT {} AS run, {metric_expr} AS metric, {writer_expr} AS writer, \
                        toInt32({att_no}) AS attempt, \
                        w.3 AS step, w.4 AS time_ms, w.5 AS source_step, \
                        if(w.2 != 0, CAST(NULL AS Nullable(Float64)), w.1) AS value, \
                        (w.2 != 0) AS is_nan \
                 FROM ( \
                    SELECT metric_id, writer_id, clock, \
                           if(clock = 0, ifNull(step, 0), ifNull(time_ms, 0)) AS _pos, \
                           argMax(tuple(value, is_nan, step, time_ms, source_step), tuple(seq, row_idx)) AS w \
                    FROM trk_scalars \
                    WHERE {} \
                    GROUP BY metric_id, writer_id, clock, _pos \
                 )",
                quote_str(&run.name),
                conds.join(" AND "),
            ));
        }
    }

    if piece_selects.is_empty() {
        return Ok("scalars AS (SELECT \
                '' AS run, '' AS metric, '' AS writer, toInt32(0) AS attempt, \
                CAST(NULL AS Nullable(Int64)) AS step, CAST(NULL AS Nullable(Int64)) AS time_ms, \
                CAST(NULL AS Nullable(Int64)) AS source_step, CAST(NULL AS Nullable(Float64)) AS value, \
                false AS is_nan \
             WHERE 1 = 0)"
            .into());
    }
    Ok(format!("scalars AS ({})", piece_selects.join(" UNION ALL ")))
}

/// Builds a ClickHouse `traces` CTE filtered strictly by live `(run_id, step, generation)` pairs
/// (including fork inheritance for single-run queries).
async fn build_traces_cte(store: &Store, single_run: Option<&RunRecordV4>, all_runs: &[RunRecordV4]) -> Result<String> {
    let mut clauses: Vec<String> = vec![];
    let mut run_id_map: HashMap<i64, String> = HashMap::new();

    if let Some(run) = single_run {
        let files = store.live_table_files(run.id, TableKind::Trace).await?;
        for (owner_name, f) in files {
            if let Some(g) = parse_generation(&f) {
                run_id_map.insert(f.run.0, owner_name);
                clauses.push(format!("(run_id = {} AND step = {} AND generation = {g})", f.run.0, f.step));
            }
        }
    } else {
        for r in all_runs {
            let files = store.runs.tables(r.id, TableKind::Trace).await?;
            for f in files.into_iter().filter(|f| f.retired_at.is_none()) {
                if let Some(g) = parse_generation(&f) {
                    run_id_map.insert(r.id.0, r.name.clone());
                    clauses.push(format!("(run_id = {} AND step = {} AND generation = {g})", f.run.0, f.step));
                }
            }
        }
    }

    if clauses.is_empty() {
        return Ok("traces AS (SELECT \
                '' AS run, toInt64(0) AS step, toInt32(0) AS rank, toUInt32(0) AS span_idx, \
                toInt32(-1) AS parent, toInt64(0) AS start_ns, toInt64(0) AS dur_ns, \
                '' AS track, '' AS name, toUInt8(0) AS category \
             WHERE 1 = 0)"
            .into());
    }
    let (r_ids, r_names): (Vec<String>, Vec<String>) =
        run_id_map.into_iter().map(|(id, name)| (id.to_string(), quote_str(&name))).unzip();
    Ok(format!(
        "traces AS (SELECT \
            transform(run_id, [{}], [{}], toString(run_id)) AS run, \
            step, rank, span_idx, parent, start_ns, dur_ns, track, name, category \
         FROM trk_traces_spans WHERE {})",
        r_ids.join(","),
        r_names.join(","),
        clauses.join(" OR "),
    ))
}

/// Builds a ClickHouse `rollouts` CTE filtered strictly by live `(run_id, step, generation)` pairs
/// (aligned with `tables.rs::rollouts` for single-run queries, plus `run` column for cross-run).
async fn build_rollouts_cte(
    store: &Store,
    single_run: Option<&RunRecordV4>,
    all_runs: &[RunRecordV4],
) -> Result<String> {
    let mut clauses: Vec<String> = vec![];
    let mut run_id_map: HashMap<i64, String> = HashMap::new();

    if let Some(run) = single_run {
        let files = store.live_table_files(run.id, TableKind::Rollouts).await?;
        for (owner_name, f) in files {
            if let Some(g) = parse_generation(&f) {
                run_id_map.insert(f.run.0, owner_name);
                clauses.push(format!("(run_id = {} AND step = {} AND generation = {g})", f.run.0, f.step));
            }
        }
        if clauses.is_empty() {
            return Ok("rollouts AS (SELECT \
                    toInt64(0) AS step, toInt64(0) AS episode_id, '' AS prompt_hash, '' AS env_id, \
                    toFloat64(0) AS reward, CAST(NULL AS Nullable(Float64)) AS kl_mean, \
                    toInt64(0) AS tokens, '' AS status, '' AS verifier \
                 WHERE 1 = 0)"
                .into());
        }
        Ok(format!(
            "rollouts AS (SELECT \
                step, episode_id, prompt_hash, env_id, reward, kl_mean, tokens, \
                toString(status) AS status, toString(verifier) AS verifier \
             FROM trk_rollouts WHERE {})",
            clauses.join(" OR "),
        ))
    } else {
        for r in all_runs {
            let files = store.runs.tables(r.id, TableKind::Rollouts).await?;
            for f in files.into_iter().filter(|f| f.retired_at.is_none()) {
                if let Some(g) = parse_generation(&f) {
                    run_id_map.insert(r.id.0, r.name.clone());
                    clauses.push(format!("(run_id = {} AND step = {} AND generation = {g})", f.run.0, f.step));
                }
            }
        }
        if clauses.is_empty() {
            return Ok("rollouts AS (SELECT \
                    '' AS run, toInt64(0) AS step, toInt64(0) AS episode_id, '' AS prompt_hash, '' AS env_id, \
                    toFloat64(0) AS reward, CAST(NULL AS Nullable(Float64)) AS kl_mean, \
                    toInt64(0) AS tokens, '' AS status, '' AS verifier \
                 WHERE 1 = 0)"
                .into());
        }
        let (r_ids, r_names): (Vec<String>, Vec<String>) =
            run_id_map.into_iter().map(|(id, name)| (id.to_string(), quote_str(&name))).unzip();
        Ok(format!(
            "rollouts AS (SELECT \
                transform(run_id, [{}], [{}], toString(run_id)) AS run, \
                step, episode_id, prompt_hash, env_id, reward, kl_mean, tokens, \
                toString(status) AS status, toString(verifier) AS verifier \
             FROM trk_rollouts WHERE {})",
            r_ids.join(","),
            r_names.join(","),
            clauses.join(" OR "),
        ))
    }
}

/// Read-only SQL engine backed by OSS ClickHouse.
pub struct ClickHouseSqlEngine {
    store: Arc<Store>,
    client: ClickHouseClient,
    limits: Limits,
}

impl ClickHouseSqlEngine {
    pub fn new(store: Arc<Store>, cfg: ClickHouseConfig, limits: Limits) -> Result<Self> {
        let client = match store.clickhouse_client() {
            Some(existing) if existing.config() == &cfg => existing.clone(),
            _ => ClickHouseClient::new(cfg)?,
        };
        Ok(Self { store, client, limits })
    }
}

#[async_trait]
impl SqlEngine for ClickHouseSqlEngine {
    fn name(&self) -> &'static str {
        "clickhouse"
    }

    fn capabilities(&self) -> SqlCapabilities {
        SqlCapabilities { raw_scalars: true, cross_run: true, traces: true, exact_pinned_snapshot: true }
    }

    async fn ping(&self) -> Result<()> {
        self.client.ping().await
    }

    async fn query(&self, request: &SqlRequest) -> Result<Answer> {
        let sql = request.sql.clone();
        let checked = apart(move || guard::check(&sql)).await?;
        let known: BTreeSet<&str> = CH_TABLES.into();
        if let Some(t) = checked.tables.iter().find(|t| !known.contains(t.as_str())) {
            let names = CH_TABLES.join(", ");
            return Err(Error::Invalid(format!("table '{t}' is not available in ClickHouse SQL; there are {names}")));
        }

        let project = resolve_project(&self.store, request).await?;
        let single_run = match &request.run {
            Some(name) => Some(self.store.run(&project.slug, name).await?),
            None => None,
        };
        if checked.tables.contains("metrics") && single_run.is_none() {
            return Err(Error::Invalid("table 'metrics' describes one run; name it".into()));
        }

        let snapshot = match &single_run {
            Some(r) => Some(match request.snapshot {
                Some(s) => s,
                None => self.store.metrics.head(r.id).await?,
            }),
            None => None,
        };

        let all_live_runs: Vec<RunRecordV4> = if single_run.is_none()
            && (checked.tables.contains("scalars")
                || checked.tables.contains("traces")
                || checked.tables.contains("rollouts"))
        {
            self.store.runs.all_runs(project.id).await?.into_iter().filter(|r| r.deleted_at.is_none()).collect()
        } else {
            vec![]
        };

        let mut ctes = vec![];
        if checked.tables.contains("runs") {
            ctes.push(build_runs_cte(&self.store, &project).await?);
        }
        if checked.tables.contains("metrics")
            && let Some(r) = &single_run
        {
            ctes.push(build_metrics_cte(&self.store, r.id, snapshot).await?);
        }
        if checked.tables.contains("scalars") {
            let targets: Vec<(RunRecordV4, i64)> = match (&single_run, snapshot) {
                (Some(r), Some(s)) => vec![(r.clone(), s)],
                _ => {
                    let mut v = Vec::with_capacity(all_live_runs.len());
                    for r in &all_live_runs {
                        let h = self.store.metrics.head(r.id).await?;
                        v.push((r.clone(), h));
                    }
                    v
                }
            };
            ctes.push(build_scalars_cte(&self.store, &project, &targets).await?);
        }
        if checked.tables.contains("traces") {
            ctes.push(build_traces_cte(&self.store, single_run.as_ref(), &all_live_runs).await?);
        }
        if checked.tables.contains("rollouts") {
            ctes.push(build_rollouts_cte(&self.store, single_run.as_ref(), &all_live_runs).await?);
        }

        let spliced = splice_ctes(&ctes, &request.sql);
        let max_rows = self.limits.rows;
        let wrapped = format!("SELECT * FROM (\n{spliced}\n) AS _trk_q LIMIT {}", max_rows.saturating_add(1));

        let secs = self.limits.time.as_secs().max(1);
        let settings = [
            ("readonly", "1".to_owned()),
            ("max_execution_time", secs.to_string()),
            ("max_memory_usage", self.limits.memory.to_string()),
            ("max_result_rows", max_rows.saturating_add(1).to_string()),
            ("result_overflow_mode", "break".to_owned()),
        ];

        let raw_batches =
            tokio::time::timeout(self.limits.time, self.client.query_arrow(&wrapped, &settings)).await.map_err(
                |_| Error::TooLarge(format!("the query ran longer than {} s", self.limits.time.as_secs_f64())),
            )??;

        let mut rows = 0usize;
        let mut bytes = 0usize;
        let mut truncated = false;
        let mut out_batches: Vec<RecordBatch> = Vec::with_capacity(raw_batches.len());
        for mut b in raw_batches {
            if b.num_rows() == 0 && !out_batches.is_empty() {
                continue;
            }
            if rows + b.num_rows() > max_rows {
                truncated = true;
                b = b.slice(0, max_rows - rows);
            }
            rows += b.num_rows();
            let sb = simplify(&b)?;
            bytes += sb.get_array_memory_size();
            if bytes > self.limits.bytes {
                return Err(Error::TooLarge(format!("the result is larger than {} MiB", self.limits.bytes >> 20)));
            }
            out_batches.push(sb);
            if truncated {
                break;
            }
        }
        let batch = match out_batches.first() {
            Some(first) => arrow_select::concat::concat_batches(&first.schema(), &out_batches)?,
            None => RecordBatch::new_empty(Arc::new(Schema::new(Vec::<Field>::new()))),
        };
        Ok(Answer { batch, snapshot, truncated })
    }
}

/// Hybrid SQL engine combining DataFusion (embedded sub-millisecond virtual tables: `runs`,
/// `anomalies`, `routing`, `metrics`, single-run `rollouts`) with OSS ClickHouse (heavy raw
/// `scalars`, `traces`, `traces JOIN runs`, cross-run `scalars`/`rollouts`).
pub struct HybridSqlEngine {
    store: Arc<Store>,
    datafusion: Arc<Sql>,
    clickhouse: Arc<ClickHouseSqlEngine>,
}

impl HybridSqlEngine {
    pub fn new(store: Arc<Store>, ch_cfg: ClickHouseConfig, limits: Limits) -> Result<Self> {
        let datafusion = Arc::new(Sql::with_limits(store.clone(), limits));
        let clickhouse = Arc::new(ClickHouseSqlEngine::new(store.clone(), ch_cfg, limits)?);
        Ok(Self { store, datafusion, clickhouse })
    }
}

#[async_trait]
impl SqlEngine for HybridSqlEngine {
    fn name(&self) -> &'static str {
        "hybrid"
    }

    fn capabilities(&self) -> SqlCapabilities {
        SqlCapabilities { raw_scalars: true, cross_run: true, traces: true, exact_pinned_snapshot: true }
    }

    async fn ping(&self) -> Result<()> {
        self.clickhouse.ping().await
    }

    async fn query(&self, request: &SqlRequest) -> Result<Answer> {
        let sql = request.sql.clone();
        let checked = apart(move || guard::check(&sql)).await?;
        let tables = &checked.tables;

        let uses_traces = tables.contains("traces");
        let uses_scalars = tables.contains("scalars");
        let uses_df_only = tables.contains("anomalies") || tables.contains("routing");
        let is_cross_run = request.run.is_none() && (uses_scalars || tables.contains("rollouts") || uses_traces);

        // 1. Any query touching `traces` (including `traces JOIN runs`) MUST go to ClickHouse
        //    because DataFusion has no `traces` table.
        if uses_traces {
            if uses_df_only {
                return Err(Error::Invalid(
                    "cannot join ClickHouse 'traces' with DataFusion-only 'anomalies'/'routing' in one query".into(),
                ));
            }
            return self.clickhouse.query(request).await;
        }

        // 2. Cross-run `scalars` or `rollouts` always route to ClickHouse.
        if is_cross_run {
            if uses_df_only {
                return Err(Error::Invalid(
                    "cannot join cross-run ClickHouse tables with single-run 'anomalies'/'routing'".into(),
                ));
            }
            return self.clickhouse.query(request).await;
        }

        // 3. Single-run `scalars`: resolve default project (`project: None`) properly and verify
        //    whether ClickHouse is authoritative or has mirrored up to the requested snapshot.
        if uses_scalars {
            if uses_df_only {
                return Err(Error::Invalid(
                    "cannot join ClickHouse 'scalars' with DataFusion-only 'anomalies'/'routing' in one query".into(),
                ));
            }
            if let Some(run_name) = &request.run {
                let project = resolve_project(&self.store, request).await?;
                let run = self.store.run(&project.slug, run_name).await?;
                let snap = match request.snapshot {
                    Some(s) => s,
                    None => self.store.metrics.head(run.id).await?,
                };
                // Check if metrics store is authoritative ClickHouse or mirrored up to `snap`.
                let scope = self.store.scope_for(run.id, snap, ViewMode::Lineage).await?;
                let is_ch_primary = self.store.metrics.scan_path(&scope).await? == ReadPath::ClickHouse;
                if !is_ch_primary {
                    let mut mrev = self.store.metrics.mirrored_revision(run.id).unwrap_or(0);
                    if mrev < snap {
                        let head = self.store.runs.run_head(run.id).await?;
                        mrev = mrev.max(head.mirrored_rev);
                        if mrev < snap && snap <= head.covered_rev {
                            let _ = self.store.metrics.flush_mirror(run.id).await;
                            mrev = self.store.metrics.mirrored_revision(run.id).unwrap_or(mrev);
                        }
                        // Unsealed live tail not yet in ClickHouse: serve exact snapshot via
                        // DataFusion's streaming `ScalarsTableProvider`.
                        if mrev < snap {
                            return self.datafusion.query(request).await;
                        }
                    }
                }
            }
            return self.clickhouse.query(request).await;
        }

        // 4. All other queries (`runs`, `anomalies`, `routing`, `metrics`, single-run `rollouts`)
        //    stay on embedded DataFusion for zero-hop sub-millisecond latency.
        self.datafusion.query(request).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn splice_ctes_handles_leading_comments_and_with() {
        let ctes = vec!["scalars AS (SELECT 1)".to_owned()];

        let q1 =
            "-- leading comment\n/* block /* nested */ comment */\nWITH x AS (SELECT * FROM scalars) SELECT * FROM x;";
        let s1 = splice_ctes(&ctes, q1);
        assert!(s1.starts_with("WITH scalars AS (SELECT 1),\nx AS (SELECT * FROM scalars) SELECT * FROM x"), "{s1}");

        let q2 = "/* note */ SELECT * FROM scalars -- trailing comment";
        let s2 = splice_ctes(&ctes, q2);
        assert!(s2.starts_with("WITH scalars AS (SELECT 1)\nSELECT * FROM scalars"), "{s2}");
    }
}
