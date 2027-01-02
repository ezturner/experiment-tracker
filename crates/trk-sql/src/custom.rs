//! Generic named custom tables (`POST /v1/projects/{project}/runs/{run}/tables/{table}`)
//! exposed as read-only streaming DataFusion tables in `trk-sql`.

use crate::rollouts::Files;
use arrow_array::{Array, ArrayRef, BooleanArray, Int64Array, RecordBatch, StringArray, cast::AsArray, new_null_array};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use datafusion::{
    arrow::{
        compute::cast,
        util::display::{ArrayFormatter, FormatOptions},
    },
    catalog::{Session, TableProvider},
    common::{DFSchema, DataFusionError, Result},
    execution::{SendableRecordBatchStream, TaskContext},
    logical_expr::{Expr, TableProviderFilterPushDown, TableType},
    physical_plan::{
        ExecutionPlan,
        stream::RecordBatchStreamAdapter,
        streaming::{PartitionStream, StreamingTableExec},
    },
};
use futures::{StreamExt, TryStreamExt, future::BoxFuture, stream};
use std::{fmt, sync::Arc};
use tokio::{runtime::Handle, sync::OwnedSemaphorePermit};
use trk_store::{Store, TableFile};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum StepMode {
    /// No file has an explicit `step` column; inject `file.step` and allow step pushdown.
    InjectAll,
    /// Some files have an explicit `step` column and others do not; disable pushdown and fall back
    /// to `file.step` for files lacking `step`.
    Mixed,
    /// Every file has an explicit `step` column; disable pushdown and read each file's column.
    ExplicitAll,
}

#[derive(Clone)]
pub struct CustomTable {
    name: String,
    store: Arc<Store>,
    files: Vec<TableFile>,
    known: Files,
    schema: SchemaRef,
    step_mode: StepMode,
    /// Optional column names requested by DataFusion projection pushdown.
    projected_cols: Option<Vec<String>>,
    runtime: Handle,
    _slot: Arc<OwnedSemaphorePermit>,
}

impl fmt::Debug for CustomTable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "CustomTable({:?}, {} files)", self.name, self.files.len())
    }
}

fn is_about_step(filter: &Expr) -> bool {
    let columns = filter.column_refs();
    !columns.is_empty() && columns.iter().all(|c| c.name == "step") && !filter.is_volatile()
}

/// Widens two Arrow column types cleanly when a custom table evolves across steps.
fn widen_type(a: &DataType, b: &DataType) -> DataType {
    if a == b {
        return a.clone();
    }
    use DataType::*;
    match (a, b) {
        (Null, other) | (other, Null) => other.clone(),
        (Int8 | Int16 | Int32 | Int64, Int8 | Int16 | Int32 | Int64) => Int64,
        (UInt8 | UInt16 | UInt32 | UInt64, UInt8 | UInt16 | UInt32 | UInt64) => UInt64,
        (Int8 | Int16 | Int32 | Int64 | UInt8 | UInt16 | UInt32 | UInt64, Float32 | Float64)
        | (Float32 | Float64, Int8 | Int16 | Int32 | Int64 | UInt8 | UInt16 | UInt32 | UInt64)
        | (Float32 | Float64, Float32 | Float64) => Float64,
        (Int8 | Int16 | Int32 | Int64, UInt8 | UInt16 | UInt32)
        | (UInt8 | UInt16 | UInt32, Int8 | Int16 | Int32 | Int64) => Int64,
        _ => Utf8,
    }
}

/// Builds a unified schema across every Parquet step file (footer-only metadata) and determines
/// whether step filter pushdown is sound.
fn merge_schemas(schemas: &[SchemaRef]) -> (SchemaRef, StepMode) {
    let with_step = schemas.iter().filter(|s| s.fields().iter().any(|f| f.name() == "step")).count();
    let step_mode = if with_step == 0 {
        StepMode::InjectAll
    } else if with_step == schemas.len() {
        StepMode::ExplicitAll
    } else {
        StepMode::Mixed
    };

    let mut order: Vec<String> = Vec::new();
    let mut types: std::collections::HashMap<String, DataType> = std::collections::HashMap::new();
    if step_mode != StepMode::ExplicitAll {
        order.push("step".into());
        types.insert("step".into(), DataType::Int64);
    }
    for s in schemas {
        for f in s.fields() {
            if let Some(existing) = types.get_mut(f.name()) {
                *existing = widen_type(existing, f.data_type());
            } else {
                order.push(f.name().clone());
                types.insert(f.name().clone(), f.data_type().clone());
            }
        }
    }
    let fields: Vec<Field> = order
        .into_iter()
        .map(|name| {
            let dt = types.remove(&name).unwrap_or(DataType::Utf8);
            Field::new(name, dt, true)
        })
        .collect();
    (Arc::new(Schema::new(fields)), step_mode)
}

fn format_as_utf8(col: &ArrayRef) -> trk_core::Result<ArrayRef> {
    let options = FormatOptions::new();
    let fmt = ArrayFormatter::try_new(col, &options)?;
    let arr: StringArray = (0..col.len()).map(|i| (!col.is_null(i)).then(|| fmt.value(i).to_string())).collect();
    Ok(Arc::new(arr))
}

fn align_batch(raw: &RecordBatch, target: &SchemaRef, step: i64, step_mode: StepMode) -> trk_core::Result<RecordBatch> {
    let n = raw.num_rows();
    let mut cols: Vec<ArrayRef> = Vec::with_capacity(target.fields().len());
    for field in target.fields() {
        if field.name() == "step" && step_mode == StepMode::InjectAll {
            cols.push(Arc::new(Int64Array::from_value(step, n)));
            continue;
        }
        match raw.column_by_name(field.name()) {
            Some(col) if col.data_type() == field.data_type() => cols.push(col.clone()),
            Some(col) => {
                if let Ok(casted) = cast(col, field.data_type()) {
                    cols.push(casted);
                } else if field.data_type() == &DataType::Utf8 {
                    cols.push(format_as_utf8(col)?);
                } else {
                    return Err(trk_core::Error::Invalid(format!(
                        "cannot cast column '{}' from {:?} to {:?}",
                        field.name(),
                        col.data_type(),
                        field.data_type()
                    )));
                }
            }
            None if field.name() == "step" && step_mode == StepMode::Mixed => {
                let injected: ArrayRef = Arc::new(Int64Array::from_value(step, n));
                if field.data_type() == &DataType::Int64 {
                    cols.push(injected);
                } else if let Ok(casted) = cast(&injected, field.data_type()) {
                    cols.push(casted);
                } else {
                    cols.push(format_as_utf8(&injected)?);
                }
            }
            None => cols.push(new_null_array(field.data_type(), n)),
        }
    }
    Ok(RecordBatch::try_new(target.clone(), cols)?)
}

impl CustomTable {
    /// Opens a custom named table on `run`, reading Parquet footers only during planning so
    /// unreferenced steps and columns are never decoded.
    pub async fn open(
        store: &Arc<Store>,
        run: trk_core::RunId,
        name: &str,
        known: Files,
        slot: Arc<OwnedSemaphorePermit>,
    ) -> trk_core::Result<Option<Self>> {
        let files = store.custom_table_files_list(run, name).await?;
        if files.is_empty() {
            return Ok(None);
        }
        let mut schemas = Vec::with_capacity(files.len());
        for f in &files {
            if store.cache_enabled()
                && let Some(cached) = known.get(&f.path)
            {
                schemas.push(cached.schema());
            } else {
                schemas.push(store.read_table_schema(f).await?);
            }
        }
        let (schema, step_mode) = merge_schemas(&schemas);
        Ok(Some(Self {
            name: name.to_owned(),
            store: store.clone(),
            files,
            known,
            schema,
            step_mode,
            projected_cols: None,
            runtime: Handle::current(),
            _slot: slot,
        }))
    }

    async fn read(self, file: TableFile) -> trk_core::Result<RecordBatch> {
        let use_cache = self.store.cache_enabled();
        let raw = if let Some(ref wanted) = self.projected_cols {
            let cache_key = format!("{}#{}", file.path, wanted.join(","));
            if use_cache && let Some(cached) = self.known.get(&file.path).or_else(|| self.known.get(&cache_key)) {
                cached
            } else {
                let b = self.store.read_table_file_projected(&file, Some(wanted.clone())).await?;
                if use_cache {
                    self.known.insert(cache_key, b.clone());
                }
                b
            }
        } else {
            match use_cache.then(|| self.known.get(&file.path)).flatten() {
                Some(b) => b,
                None => {
                    let b = self.store.read_table_file(&file).await?;
                    if use_cache {
                        self.known.insert(file.path.clone(), b.clone());
                    }
                    b
                }
            }
        };
        align_batch(&raw, &self.schema, file.step, self.step_mode)
    }

    fn picked(&self, state: &dyn Session, filters: &[Expr]) -> Result<Vec<TableFile>> {
        if self.step_mode != StepMode::InjectAll {
            return Ok(self.files.clone());
        }
        let steps: ArrayRef = Arc::new(Int64Array::from_iter_values(self.files.iter().map(|f| f.step)));
        let steps = RecordBatch::try_from_iter_with_nullable([("step", steps, true)])?;
        let schema = DFSchema::try_from(steps.schema())?;
        let passes = |f: &Expr| -> Result<ArrayRef> {
            state.create_physical_expr(f.clone(), &schema)?.evaluate(&steps)?.into_array(steps.num_rows())
        };
        let tests: Vec<ArrayRef> = filters.iter().filter(|f| is_about_step(f)).filter_map(|f| passes(f).ok()).collect();
        let tests: Vec<&BooleanArray> = tests.iter().filter_map(|t| t.as_boolean_opt()).collect();
        let kept = self.files.iter().enumerate().filter(|(i, _)| tests.iter().all(|t| t.is_valid(*i) && t.value(*i)));
        Ok(kept.map(|(_, f)| f.clone()).collect())
    }
}

impl TableProvider for CustomTable {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
    fn table_type(&self) -> TableType {
        TableType::Base
    }
    fn supports_filters_pushdown(&self, filters: &[&Expr]) -> Result<Vec<TableProviderFilterPushDown>> {
        let of = |f: &&Expr| match self.step_mode == StepMode::InjectAll && is_about_step(f) {
            true => TableProviderFilterPushDown::Inexact,
            false => TableProviderFilterPushDown::Unsupported,
        };
        Ok(filters.iter().map(of).collect())
    }
    fn scan<'a, 'b, 'c, 'd, 'f>(
        &'a self,
        state: &'b dyn Session,
        projection: Option<&'c [usize]>,
        filters: &'d [Expr],
        limit: Option<usize>,
    ) -> BoxFuture<'f, Result<Arc<dyn ExecutionPlan>>>
    where
        'a: 'f,
        'b: 'f,
        'c: 'f,
        'd: 'f,
        Self: 'f,
    {
        Box::pin(async move {
            let projected_cols = projection.map(|indices| {
                indices
                    .iter()
                    .filter_map(|&i| self.schema.fields().get(i).map(|f| f.name().clone()))
                    .collect::<Vec<String>>()
            });
            let part = Arc::new(Self { files: self.picked(state, filters)?, projected_cols, ..self.clone() });
            let plan = StreamingTableExec::try_new(self.schema.clone(), vec![part], projection, [], false, limit)?;
            Ok(Arc::new(plan) as Arc<dyn ExecutionPlan>)
        })
    }
}

impl PartitionStream for CustomTable {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }
    fn execute(&self, _: Arc<TaskContext>) -> SendableRecordBatchStream {
        let all = self.clone();
        let batches = stream::iter(self.files.clone()).then(move |file| {
            let read = (all.clone(), all.runtime.clone());
            async move {
                let done = read.1.spawn(read.0.read(file)).await;
                let done = done.map_err(|e| DataFusionError::Internal(format!("reading custom table failed: {e}")))?;
                done.map_err(|e| DataFusionError::External(Box::new(e)))
            }
        });
        let pieces = batches.map_ok(|b| stream::iter(crate::pieces(&b).into_iter().map(Ok)));
        Box::pin(RecordBatchStreamAdapter::new(self.schema.clone(), pieces.try_flatten()))
    }
}
