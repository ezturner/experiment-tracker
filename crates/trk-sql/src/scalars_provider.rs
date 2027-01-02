//! Streaming Apache DataFusion [`TableProvider`] for the virtual `scalars` table.
//!
//! Replaces full-`MemTable` materialization by streaming deduplicated Arrow `RecordBatch`es lazily
//! from [`trk_store::MetricStoreV4::scan_arrow`] through a bounded channel, while pushing down:
//! - Column `projection` -> minimal [`ColumnId`] set
//! - `metric = '...'` / `metric IN (...)` -> [`QueryScope::metrics`]
//! - `step` / `time_ms` comparison predicates -> [`QueryScope::step_range`] / [`QueryScope::time_range_ms`]
//! - `LIMIT` -> early producer stop

use arrow_array::{
    Array, ArrayRef, BooleanArray, Float64Array, Int32Array, RecordBatch, RecordBatchOptions, StringArray,
    cast::AsArray,
    types::{Float32Type, Float64Type, Int32Type},
};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use async_trait::async_trait;
use datafusion::{
    catalog::{Session, TableProvider},
    common::{DataFusionError, ScalarValue, tree_node::TreeNodeRecursion},
    datasource::TableType,
    execution::{SendableRecordBatchStream, TaskContext},
    logical_expr::{Expr, Operator, TableProviderFilterPushDown},
    physical_expr::EquivalenceProperties,
    physical_expr_common::physical_expr::PhysicalExpr,
    physical_plan::{
        DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
        execution_plan::{Boundedness, EmissionType},
        stream::RecordBatchStreamAdapter,
    },
};
use futures::{Stream, StreamExt};
use std::{
    collections::{BTreeSet, HashMap},
    fmt,
    ops::Range,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    time::Duration,
};
use tokio::sync::mpsc;
use trk_core::{MetricId, Result, RunRecordV4, ViewMode};
use trk_store::{ColumnId, ColumnarScanRequest, MetricDict, QueryScope, Store};

/// Fixed 9-column schema for `scalars`, aligned with `ClickHouseSqlEngine::scalars`.
pub fn scalars_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("run", DataType::Utf8, false),
        Field::new("metric", DataType::Utf8, false),
        Field::new("writer", DataType::Utf8, false),
        Field::new("attempt", DataType::Int32, false),
        Field::new("step", DataType::Int64, true),
        Field::new("time_ms", DataType::Int64, true),
        Field::new("source_step", DataType::Int64, true),
        Field::new("value", DataType::Float64, true),
        Field::new("is_nan", DataType::Boolean, false),
    ]))
}

/// Streaming DataFusion [`TableProvider`] backed directly by `store.metrics.scan_arrow(...)`.
pub struct ScalarsTableProvider {
    store: Arc<Store>,
    run_name: Arc<str>,
    base_scope: QueryScope,
    dict: Arc<MetricDict>,
    writer_labels: Arc<HashMap<i32, String>>,
    attempt_numbers: Arc<HashMap<i32, i32>>,
    memory_budget_bytes: usize,
    deadline: Duration,
    schema: SchemaRef,
}

impl fmt::Debug for ScalarsTableProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ScalarsTableProvider")
            .field("run", &self.run_name)
            .field("snapshot", &self.base_scope.snapshot)
            .finish()
    }
}

impl ScalarsTableProvider {
    /// Resolves lineage scope and lightweight ID-to-label dictionaries without materializing rows.
    pub async fn try_new(
        store: Arc<Store>,
        run: RunRecordV4,
        snapshot: i64,
        memory_budget_bytes: usize,
        deadline: Duration,
    ) -> Result<Self> {
        let base_scope = store.scope_for(run.id, snapshot, ViewMode::Lineage).await?;
        let dict = store.runs.metrics(run.project).await?;

        // Resolve canonical writer labels (mapped by logical_slot, closest run wins) and per-run
        // attempt numbers across the fork chain.
        let mut slot_label: HashMap<u64, String> = HashMap::new();
        let mut raw_to_slot: Vec<(i32, u64)> = vec![];
        let mut attempt_numbers: HashMap<i32, i32> = HashMap::new();
        let mut next = Some(run.id);
        let mut seen = BTreeSet::new();
        while let Some(rid) = next {
            if !seen.insert(rid) {
                break;
            }
            let g = store.runs.graph(rid).await?;
            for w in &g.writers {
                slot_label.entry(w.logical_slot).or_insert_with(|| w.spec.label.clone());
                raw_to_slot.push((w.id.0, w.logical_slot));
            }
            for a in &g.attempts {
                attempt_numbers.insert(a.id.0, a.number);
            }
            next = g.parent.map(|p| p.parent_run);
        }
        let writer_labels: HashMap<i32, String> = raw_to_slot
            .into_iter()
            .filter_map(|(wid, slot)| slot_label.get(&slot).map(|lbl| (wid, lbl.clone())))
            .collect();

        Ok(Self {
            store,
            run_name: run.name.into(),
            base_scope,
            dict,
            writer_labels: Arc::new(writer_labels),
            attempt_numbers: Arc::new(attempt_numbers),
            memory_budget_bytes,
            deadline,
            schema: scalars_schema(),
        })
    }
}

fn pushable_filter(expr: &Expr) -> TableProviderFilterPushDown {
    match expr {
        Expr::BinaryExpr(b) => {
            if is_col_lit_cmp(&b.left, b.op, &b.right) || is_col_lit_cmp(&b.right, flip_op(b.op), &b.left) {
                TableProviderFilterPushDown::Inexact
            } else {
                TableProviderFilterPushDown::Unsupported
            }
        }
        Expr::InList(in_list) if !in_list.negated => {
            if matches!(&*in_list.expr, Expr::Column(c) if c.name == "metric")
                && in_list.list.iter().all(|e| {
                    matches!(e, Expr::Literal(ScalarValue::Utf8(Some(_)) | ScalarValue::LargeUtf8(Some(_)), _))
                })
            {
                TableProviderFilterPushDown::Inexact
            } else {
                TableProviderFilterPushDown::Unsupported
            }
        }
        _ => TableProviderFilterPushDown::Unsupported,
    }
}

fn flip_op(op: Operator) -> Operator {
    match op {
        Operator::Lt => Operator::Gt,
        Operator::LtEq => Operator::GtEq,
        Operator::Gt => Operator::Lt,
        Operator::GtEq => Operator::LtEq,
        other => other,
    }
}

fn lit_i64(expr: &Expr) -> Option<i64> {
    match expr {
        Expr::Literal(ScalarValue::Int64(Some(v)), _) => Some(*v),
        Expr::Literal(ScalarValue::Int32(Some(v)), _) => Some(i64::from(*v)),
        Expr::Literal(ScalarValue::UInt64(Some(v)), _) => i64::try_from(*v).ok(),
        Expr::Literal(ScalarValue::UInt32(Some(v)), _) => Some(i64::from(*v)),
        _ => None,
    }
}

fn lit_str(expr: &Expr) -> Option<&str> {
    match expr {
        Expr::Literal(ScalarValue::Utf8(Some(s)) | ScalarValue::LargeUtf8(Some(s)), _) => Some(s.as_str()),
        _ => None,
    }
}

fn is_col_lit_cmp(lhs: &Expr, op: Operator, rhs: &Expr) -> bool {
    let Expr::Column(col) = lhs else { return false };
    match col.name.as_str() {
        "metric" => op == Operator::Eq && lit_str(rhs).is_some(),
        "step" | "time_ms" => {
            matches!(op, Operator::Eq | Operator::Gt | Operator::GtEq | Operator::Lt | Operator::LtEq)
                && lit_i64(rhs).is_some()
        }
        _ => false,
    }
}

fn tighten_range(range: &mut Option<Range<i64>>, op: Operator, val: i64) {
    let (lo, hi) = match op {
        Operator::Eq => (val, val.saturating_add(1)),
        Operator::GtEq => (val, i64::MAX),
        Operator::Gt => (val.saturating_add(1), i64::MAX),
        Operator::Lt => (0, val),
        Operator::LtEq => (0, val.saturating_add(1)),
        _ => return,
    };
    *range = Some(match range.clone() {
        Some(cur) => cur.start.max(lo)..cur.end.min(hi),
        None => lo.max(0)..hi,
    });
}

fn apply_filters(scope: &mut QueryScope, dict: &MetricDict, filters: &[Expr]) -> bool {
    let mut allowed_metrics: Option<BTreeSet<MetricId>> = None;
    for expr in filters {
        match expr {
            Expr::BinaryExpr(b) => {
                let pair = if is_col_lit_cmp(&b.left, b.op, &b.right) {
                    Some((&*b.left, b.op, &*b.right))
                } else if is_col_lit_cmp(&b.right, flip_op(b.op), &b.left) {
                    Some((&*b.right, flip_op(b.op), &*b.left))
                } else {
                    None
                };
                let Some((Expr::Column(col), op, lit)) = pair else { continue };
                match col.name.as_str() {
                    "metric" => {
                        if let Some(name) = lit_str(lit) {
                            let set: BTreeSet<MetricId> = dict.by_name.get(name).copied().into_iter().collect();
                            allowed_metrics = Some(match allowed_metrics {
                                Some(cur) => cur.intersection(&set).copied().collect(),
                                None => set,
                            });
                        }
                    }
                    "step" => {
                        if let Some(v) = lit_i64(lit) {
                            tighten_range(&mut scope.step_range, op, v);
                        }
                    }
                    "time_ms" => {
                        if let Some(v) = lit_i64(lit) {
                            tighten_range(&mut scope.time_range_ms, op, v);
                        }
                    }
                    _ => {}
                }
            }
            Expr::InList(in_list) if !in_list.negated => {
                if matches!(&*in_list.expr, Expr::Column(c) if c.name == "metric") {
                    let set: BTreeSet<MetricId> =
                        in_list.list.iter().filter_map(lit_str).filter_map(|n| dict.by_name.get(n).copied()).collect();
                    allowed_metrics = Some(match allowed_metrics {
                        Some(cur) => cur.intersection(&set).copied().collect(),
                        None => set,
                    });
                }
            }
            _ => {}
        }
    }
    if let Some(set) = allowed_metrics {
        if set.is_empty() {
            return true; // Guaranteed empty result; skip scanning completely.
        }
        scope.metrics = Some(set.into_iter().collect());
    }
    if scope.step_range.as_ref().is_some_and(|r| r.start >= r.end)
        || scope.time_range_ms.as_ref().is_some_and(|r| r.start >= r.end)
    {
        return true;
    }
    false
}

#[async_trait]
impl TableProvider for ScalarsTableProvider {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> datafusion::error::Result<Vec<TableProviderFilterPushDown>> {
        Ok(filters.iter().map(|f| pushable_filter(f)).collect())
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        let mut scope = self.base_scope.clone();
        let empty_result = apply_filters(&mut scope, &self.dict, filters);

        let proj_indices: Vec<usize> = match projection {
            Some(p) => p.to_vec(),
            None => (0..self.schema.fields().len()).collect(),
        };
        let proj_fields: Vec<Arc<Field>> = proj_indices.iter().map(|&i| self.schema.fields()[i].clone()).collect();
        let projected_schema = Arc::new(Schema::new(proj_fields));

        // Request ONLY the minimal underlying ColumnIds from MetricStoreV4::scan_arrow.
        let mut scan_cols: Vec<ColumnId> = vec![];
        let mut add_col = |c: ColumnId| {
            if !scan_cols.contains(&c) {
                scan_cols.push(c);
            }
        };
        for &idx in &proj_indices {
            match idx {
                0 => {} // `run` comes from constant `run_name`
                1 => add_col(ColumnId::Metric),
                2 => add_col(ColumnId::Writer),
                3 => add_col(ColumnId::Attempt),
                4 => add_col(ColumnId::Step),
                5 => add_col(ColumnId::TimeMs),
                6 => add_col(ColumnId::SourceStep),
                7 => {
                    add_col(ColumnId::Value);
                    add_col(ColumnId::IsNan);
                }
                8 => add_col(ColumnId::IsNan),
                _ => {}
            }
        }
        // `COUNT(*)` projects 0 columns; fetch one cheap column (`Step`) to preserve row count.
        if scan_cols.is_empty() {
            scan_cols.push(ColumnId::Step);
        }

        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(projected_schema.clone()),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));

        Ok(Arc::new(ScalarsExec {
            store: self.store.clone(),
            run_name: self.run_name.clone(),
            scope,
            dict: self.dict.clone(),
            writer_labels: self.writer_labels.clone(),
            attempt_numbers: self.attempt_numbers.clone(),
            proj_indices,
            scan_cols,
            projected_schema,
            empty_result,
            limit,
            memory_budget_bytes: self.memory_budget_bytes,
            deadline: self.deadline,
            properties,
        }))
    }
}

struct ScalarsExec {
    store: Arc<Store>,
    run_name: Arc<str>,
    scope: QueryScope,
    dict: Arc<MetricDict>,
    writer_labels: Arc<HashMap<i32, String>>,
    attempt_numbers: Arc<HashMap<i32, i32>>,
    proj_indices: Vec<usize>,
    scan_cols: Vec<ColumnId>,
    projected_schema: SchemaRef,
    empty_result: bool,
    limit: Option<usize>,
    memory_budget_bytes: usize,
    deadline: Duration,
    properties: Arc<PlanProperties>,
}

impl fmt::Debug for ScalarsExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ScalarsExec")
            .field("run", &self.run_name)
            .field("metrics", &self.scope.metrics)
            .field("step_range", &self.scope.step_range)
            .field("projection", &self.proj_indices)
            .field("limit", &self.limit)
            .finish()
    }
}

impl DisplayAs for ScalarsExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "ScalarsExec: run={}, metrics={:?}, step_range={:?}, cols={:?}, limit={:?}",
            self.run_name, self.scope.metrics, self.scope.step_range, self.scan_cols, self.limit
        )
    }
}

impl ExecutionPlan for ScalarsExec {
    fn name(&self) -> &str {
        "ScalarsExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn apply_expressions(
        &self,
        _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> datafusion::error::Result<TreeNodeRecursion>,
    ) -> datafusion::error::Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        if !children.is_empty() {
            return Err(DataFusionError::Internal("ScalarsExec is a leaf plan".into()));
        }
        Ok(self)
    }

    fn execute(
        &self,
        partition: usize,
        _context: Arc<TaskContext>,
    ) -> datafusion::error::Result<SendableRecordBatchStream> {
        if partition != 0 {
            return Err(DataFusionError::Internal(format!("invalid partition {partition}")));
        }
        if self.empty_result {
            let empty = futures::stream::empty();
            return Ok(Box::pin(RecordBatchStreamAdapter::new(self.projected_schema.clone(), empty)));
        }

        // Bounded channel (4 batches in flight) provides true streaming backpressure without
        // materializing the full run in memory.
        let (tx, rx) = mpsc::channel::<datafusion::error::Result<RecordBatch>>(4);
        let store = self.store.clone();
        let run_name = self.run_name.clone();
        let dict = self.dict.clone();
        let writer_labels = self.writer_labels.clone();
        let attempt_numbers = self.attempt_numbers.clone();
        let proj_indices = self.proj_indices.clone();
        let projected_schema = self.projected_schema.clone();
        let limit = self.limit;
        let req = ColumnarScanRequest {
            scope: self.scope.clone(),
            projection: self.scan_cols.clone(),
            ordered: false,
            memory_budget_bytes: self.memory_budget_bytes,
            deadline: self.deadline,
        };

        tokio::spawn(async move {
            let mut stream = store.metrics.scan_arrow(req);
            let mut sent = 0usize;
            while let Some(item) = stream.next().await {
                let raw = match item {
                    Ok(b) => b,
                    Err(e) => {
                        let _ = tx.send(Err(DataFusionError::Execution(e.to_string()))).await;
                        return;
                    }
                };
                if raw.num_rows() == 0 {
                    continue;
                }
                let raw = if let Some(lim) = limit {
                    if sent >= lim {
                        return;
                    }
                    let take = (lim - sent).min(raw.num_rows());
                    if take < raw.num_rows() { raw.slice(0, take) } else { raw }
                } else {
                    raw
                };
                let mapped = project_batch(
                    &raw,
                    &run_name,
                    &dict,
                    &writer_labels,
                    &attempt_numbers,
                    &proj_indices,
                    &projected_schema,
                );
                match mapped {
                    Ok(batch) => {
                        sent += batch.num_rows();
                        if tx.send(Ok(batch)).await.is_err() {
                            return; // Consumer dropped (limit reached or deadline cancelled).
                        }
                        if limit.is_some_and(|lim| sent >= lim) {
                            return;
                        }
                    }
                    Err(e) => {
                        let _ = tx.send(Err(e)).await;
                        return;
                    }
                }
            }
        });

        Ok(Box::pin(RecordBatchStreamAdapter::new(self.projected_schema.clone(), ReceiverStream(rx))))
    }
}

struct ReceiverStream(mpsc::Receiver<datafusion::error::Result<RecordBatch>>);

impl Stream for ReceiverStream {
    type Item = datafusion::error::Result<RecordBatch>;
    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.0.poll_recv(cx)
    }
}

fn project_batch(
    raw: &RecordBatch,
    run_name: &str,
    dict: &MetricDict,
    writer_labels: &HashMap<i32, String>,
    attempt_numbers: &HashMap<i32, i32>,
    proj_indices: &[usize],
    schema: &SchemaRef,
) -> datafusion::error::Result<RecordBatch> {
    let n = raw.num_rows();
    let mut cols: Vec<ArrayRef> = Vec::with_capacity(proj_indices.len());
    for &idx in proj_indices {
        let col: ArrayRef = match idx {
            0 => Arc::new(StringArray::from_iter_values(std::iter::repeat_n(run_name, n))),
            1 => {
                let ids = raw
                    .column_by_name("metric")
                    .and_then(|c| c.as_primitive_opt::<Int32Type>())
                    .ok_or_else(|| DataFusionError::Internal("missing 'metric' column in scan".into()))?;
                Arc::new(StringArray::from_iter_values(
                    ids.values().iter().map(|&id| dict.by_id.get(&MetricId(id)).map_or("", |d| d.spec.name.as_str())),
                ))
            }
            2 => {
                let ids = raw
                    .column_by_name("writer")
                    .and_then(|c| c.as_primitive_opt::<Int32Type>())
                    .ok_or_else(|| DataFusionError::Internal("missing 'writer' column in scan".into()))?;
                Arc::new(StringArray::from_iter_values(
                    ids.values().iter().map(|&id| writer_labels.get(&id).map_or("", String::as_str)),
                ))
            }
            3 => {
                let ids = raw
                    .column_by_name("attempt")
                    .and_then(|c| c.as_primitive_opt::<Int32Type>())
                    .ok_or_else(|| DataFusionError::Internal("missing 'attempt' column in scan".into()))?;
                Arc::new(Int32Array::from_iter_values(
                    ids.values().iter().map(|&id| attempt_numbers.get(&id).copied().unwrap_or(id)),
                ))
            }
            4 => raw
                .column_by_name("step")
                .cloned()
                .ok_or_else(|| DataFusionError::Internal("missing 'step' column in scan".into()))?,
            5 => raw
                .column_by_name("time_ms")
                .cloned()
                .ok_or_else(|| DataFusionError::Internal("missing 'time_ms' column in scan".into()))?,
            6 => raw
                .column_by_name("source_step")
                .cloned()
                .ok_or_else(|| DataFusionError::Internal("missing 'source_step' column in scan".into()))?,
            7 => {
                let v = raw
                    .column_by_name("value")
                    .ok_or_else(|| DataFusionError::Internal("missing 'value' column in scan".into()))?;
                let nan = raw.column_by_name("is_nan").and_then(|c| c.as_any().downcast_ref::<BooleanArray>());
                if let Some(f64a) = v.as_primitive_opt::<Float64Type>() {
                    Arc::new(
                        (0..n)
                            .map(|i| {
                                let is_nan = nan.is_some_and(|a| a.value(i));
                                (!is_nan && f64a.is_valid(i)).then(|| f64a.value(i)).filter(|x| !x.is_nan())
                            })
                            .collect::<Float64Array>(),
                    )
                } else if let Some(f32a) = v.as_primitive_opt::<Float32Type>() {
                    Arc::new(
                        (0..n)
                            .map(|i| {
                                let is_nan = nan.is_some_and(|a| a.value(i));
                                (!is_nan && f32a.is_valid(i)).then(|| f64::from(f32a.value(i))).filter(|x| !x.is_nan())
                            })
                            .collect::<Float64Array>(),
                    )
                } else {
                    Arc::new(Float64Array::new_null(n))
                }
            }
            8 => raw
                .column_by_name("is_nan")
                .cloned()
                .ok_or_else(|| DataFusionError::Internal("missing 'is_nan' column in scan".into()))?,
            _ => return Err(DataFusionError::Internal(format!("invalid scalars column index {idx}"))),
        };
        cols.push(col);
    }
    let opts = RecordBatchOptions::new().with_row_count(Some(n));
    Ok(RecordBatch::try_new_with_options(schema.clone(), cols, &opts)?)
}
