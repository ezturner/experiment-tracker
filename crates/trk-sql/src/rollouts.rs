//! The table of episodes. Every step has a file of its own. Only files a query can use are read, one
//! after the other, and no further than the query goes.

use arrow_array::{Array, ArrayRef, BooleanArray, Int64Array, RecordBatch, StringArray, cast::AsArray};
use arrow_schema::SchemaRef;
use datafusion::{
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
use trk_core::rollout::Rollout;
use trk_store::{Store, TableFile};

/// Tables of single files, by path. A path never gets new contents.
pub type Files = moka::sync::Cache<String, RecordBatch>;

#[derive(Clone)]
pub struct Rollouts {
    store: Arc<Store>,
    files: Vec<TableFile>,
    known: Files,
    schema: SchemaRef,
    /// Where files are read. The thread of a query ends with it, and a read may not.
    runtime: Handle,
    /// Goes with every read, so a slot is not free before the last of them has ended.
    _slot: Arc<OwnedSemaphorePermit>,
}

impl fmt::Debug for Rollouts {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Rollouts({} files)", self.files.len())
    }
}

/// Every logged episode, without its transcript.
fn table(step: i64, all: &[Rollout]) -> trk_core::Result<RecordBatch> {
    let text = |f: fn(&Rollout) -> &str| -> ArrayRef { Arc::new(StringArray::from_iter_values(all.iter().map(f))) };
    crate::tables::table(vec![
        ("step", Arc::new(Int64Array::from_value(step, all.len()))),
        ("episode_id", crate::tables::longs(all.iter().map(|r| Some(r.episode_id)))),
        ("prompt_hash", text(|r| &r.prompt_hash)),
        ("env_id", text(|r| &r.env_id)),
        ("reward", crate::tables::floats(all.iter().map(|r| Some(r.reward)))),
        ("kl_mean", crate::tables::floats(all.iter().map(|r| r.kl_mean))),
        ("tokens", crate::tables::longs(all.iter().map(|r| Some(r.tokens)))),
        ("status", text(|r| r.status.unwrap_or_default().as_str())),
        ("verifier", text(|r| &r.verifier)),
    ])
}

/// Whether a file's step alone decides about `filter`.
fn is_about_step(filter: &Expr) -> bool {
    let columns = filter.column_refs();
    !columns.is_empty() && columns.iter().all(|c| c.name == "step") && !filter.is_volatile()
}

impl Rollouts {
    /// Call it on the runtime that is to read the files.
    pub async fn new(
        store: &Arc<Store>,
        run: trk_core::RunId,
        known: Files,
        slot: Arc<OwnedSemaphorePermit>,
    ) -> trk_core::Result<Self> {
        let files = store.rollout_files(run).await?;
        let schema = table(0, &[])?.schema();
        Ok(Self { store: store.clone(), files, known, schema, runtime: Handle::current(), _slot: slot })
    }

    async fn read(self, file: TableFile) -> trk_core::Result<RecordBatch> {
        let use_cache = self.store.cache_enabled();
        if use_cache && let Some(b) = self.known.get(&file.path) {
            return Ok(b);
        }
        let b = table(file.step, &self.store.rollout_outlines(&file).await?)?;
        if use_cache {
            self.known.insert(file.path, b.clone());
        }
        Ok(b)
    }

    /// The files that pass every filter on the step. One that cannot be tested here excludes nothing;
    /// the query tests its rows anyway.
    fn picked(&self, state: &dyn Session, filters: &[Expr]) -> Result<Vec<TableFile>> {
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

impl TableProvider for Rollouts {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
    fn table_type(&self) -> TableType {
        TableType::Base
    }
    fn supports_filters_pushdown(&self, filters: &[&Expr]) -> Result<Vec<TableProviderFilterPushDown>> {
        let of = |f: &&Expr| match is_about_step(f) {
            true => TableProviderFilterPushDown::Inexact,
            false => TableProviderFilterPushDown::Unsupported,
        };
        Ok(filters.iter().map(of).collect())
    }
    /// Written out because the trait is an `async_trait`.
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
            let part = Arc::new(Self { files: self.picked(state, filters)?, ..self.clone() });
            let plan = StreamingTableExec::try_new(self.schema.clone(), vec![part], projection, [], false, limit)?;
            Ok(Arc::new(plan) as Arc<dyn ExecutionPlan>)
        })
    }
}

impl PartitionStream for Rollouts {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }
    fn execute(&self, _: Arc<TaskContext>) -> SendableRecordBatchStream {
        let all = self.clone();
        let batches = stream::iter(self.files.clone()).then(move |file| {
            let read = (all.clone(), all.runtime.clone());
            async move {
                // Dropping the handle of a task leaves it running, and holding its slot.
                let done = read.1.spawn(read.0.read(file)).await;
                let done = done.map_err(|e| DataFusionError::Internal(format!("reading rollouts failed: {e}")))?;
                done.map_err(|e| DataFusionError::External(Box::new(e)))
            }
        });
        let pieces = batches.map_ok(|b| stream::iter(crate::pieces(&b).into_iter().map(Ok)));
        Box::pin(RecordBatchStreamAdapter::new(self.schema.clone(), pieces.try_flatten()))
    }
}
