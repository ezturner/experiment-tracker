//! Stops operators that would otherwise compute for minutes between two results.
//!
//! A tokio timeout fires only when a query hands control back, and a join of three large tables
//! may not do so for hours. So every operator of the plan is wrapped: whoever asks it for the next
//! batch after the deadline gets an error, and the whole query unwinds.

use arrow_array::RecordBatch;
use datafusion::{
    common::{
        DataFusionError, Result,
        tree_node::{Transformed, TreeNode, TreeNodeRecursion},
    },
    execution::{SendableRecordBatchStream, TaskContext},
    physical_expr_common::physical_expr::PhysicalExpr,
    physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, stream::RecordBatchStreamAdapter},
};
use futures::{Stream, StreamExt};
use std::{
    fmt,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    time::Instant,
};

/// What a late operator reports. [`crate::explain`] recognizes it.
pub const LATE: &str = "deadline exceeded";

pub fn enforce(plan: Arc<dyn ExecutionPlan>, deadline: Instant) -> Result<Arc<dyn ExecutionPlan>> {
    let wrap = |inner| Ok(Transformed::yes(Arc::new(Timed { inner, deadline }) as Arc<dyn ExecutionPlan>));
    plan.transform_up(wrap).map(|t| t.data)
}

#[derive(Debug)]
struct Timed {
    inner: Arc<dyn ExecutionPlan>,
    deadline: Instant,
}

impl DisplayAs for Timed {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Timed")
    }
}

impl ExecutionPlan for Timed {
    fn name(&self) -> &str {
        "Timed"
    }
    fn properties(&self) -> &Arc<PlanProperties> {
        self.inner.properties()
    }
    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.inner]
    }
    fn apply_expressions(
        &self,
        _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }
    fn with_new_children(self: Arc<Self>, mut children: Vec<Arc<dyn ExecutionPlan>>) -> Result<Arc<dyn ExecutionPlan>> {
        match (children.pop(), children.is_empty()) {
            (Some(inner), true) => Ok(Arc::new(Self { inner, deadline: self.deadline })),
            _ => Err(DataFusionError::Internal("Timed wraps one operator".into())),
        }
    }
    fn execute(&self, partition: usize, context: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        let inner = self.inner.execute(partition, context)?;
        let schema = inner.schema();
        let checked = Checked { inner, deadline: self.deadline };
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, checked)))
    }
}

struct Checked {
    inner: SendableRecordBatchStream,
    deadline: Instant,
}

impl Stream for Checked {
    type Item = Result<RecordBatch>;
    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if Instant::now() > self.deadline {
            return Poll::Ready(Some(Err(DataFusionError::Execution(LATE.into()))));
        }
        self.inner.poll_next_unpin(cx)
    }
}
