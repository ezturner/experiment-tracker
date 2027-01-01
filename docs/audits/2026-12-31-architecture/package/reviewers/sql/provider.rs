// DataFusion API check with synthetic data. Every step emits two rows.
use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use datafusion::{
    catalog::{Session, TableProvider},
    common::{Result, ScalarValue},
    execution::{SendableRecordBatchStream, SessionStateBuilder, SessionStateDefaults, TaskContext},
    logical_expr::{Expr, Operator, TableProviderFilterPushDown as Push, TableType},
    physical_plan::{
        ExecutionPlan,
        stream::RecordBatchStreamAdapter,
        streaming::{PartitionStream, StreamingTableExec},
    },
    prelude::{SessionConfig, SessionContext},
};
use futures::{future::BoxFuture, stream};
use std::sync::{Arc, Mutex};

#[derive(Clone, Debug)]
struct Steps {
    schema: SchemaRef,
    selected: Option<i64>,
    reads: Arc<Mutex<Vec<i64>>>,
}

// Only plain integer equality on step has known exact semantics in this check.
fn equality(filter: &Expr) -> Option<i64> {
    let Expr::BinaryExpr(e) = filter else { return None };
    let Expr::Column(c) = e.left.as_ref() else { return None };
    let Expr::Literal(ScalarValue::Int64(Some(step)), _) = e.right.as_ref() else { return None };
    (c.name == "step" && e.op == Operator::Eq).then_some(*step)
}

impl TableProvider for Steps {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
    fn table_type(&self) -> TableType {
        TableType::Base
    }
    fn supports_filters_pushdown(&self, filters: &[&Expr]) -> Result<Vec<Push>> {
        Ok(filters.iter().map(|f| if equality(f).is_some() { Push::Exact } else { Push::Unsupported }).collect())
    }
    fn scan<'a, 'b, 'c, 'd, 'f>(
        &'a self,
        _: &'b dyn Session,
        p: Option<&'c [usize]>,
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
            eprintln!("projection={p:?}, filters={filters:?}, limit={limit:?}");
            assert!(filters.len() <= 1);
            let part = Steps { selected: filters.first().and_then(equality), ..self.clone() };
            let plan = StreamingTableExec::try_new(self.schema.clone(), vec![Arc::new(part)], p, [], false, limit)?;
            Ok(Arc::new(plan) as Arc<dyn ExecutionPlan>)
        })
    }
}

impl PartitionStream for Steps {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }
    fn execute(&self, _: Arc<TaskContext>) -> SendableRecordBatchStream {
        let reads = self.reads.clone();
        let pick = self.selected;
        let schema = self.schema.clone();
        let batches = (1..=16).filter(move |&step| pick.is_none_or(|s| s == step)).map(move |step| {
            reads.lock().unwrap().push(step);
            Ok(RecordBatch::try_new(
                schema.clone(),
                vec![Arc::new(Int64Array::from(vec![step, step])), Arc::new(Int64Array::from(vec![0, step]))],
            )?)
        });
        Box::pin(RecordBatchStreamAdapter::new(self.schema.clone(), stream::iter(batches)))
    }
}

#[tokio::test]
async fn planner_preserves_filters_limits_and_counts() {
    let state = SessionStateBuilder::new()
        .with_config(SessionConfig::new().with_target_partitions(1).with_batch_size(2048))
        .with_expr_planners(SessionStateDefaults::default_expr_planners())
        .with_aggregate_functions(SessionStateDefaults::default_aggregate_functions())
        .build();
    let ctx = SessionContext::new_with_state(state);
    let schema = Arc::new(Schema::new(vec![
        Field::new("step", DataType::Int64, true),
        Field::new("reward", DataType::Int64, true),
    ]));
    let reads = Arc::new(Mutex::new(vec![]));
    ctx.register_table("rollouts", Arc::new(Steps { schema, selected: None, reads: reads.clone() })).unwrap();
    for (sql, value, expected_reads) in [
        ("SELECT reward AS x FROM rollouts WHERE step=16 LIMIT 1", 0, vec![16]),
        ("SELECT reward AS x FROM rollouts WHERE step=16 AND reward > 0 LIMIT 1", 16, vec![16]),
        ("SELECT step AS x FROM rollouts LIMIT 1", 1, vec![1]),
        ("SELECT count(*) AS x FROM rollouts", 32, (1..=16).collect()),
    ] {
        reads.lock().unwrap().clear();
        let checked = trk_sql::guard::check(sql).unwrap();
        let plan = ctx.state().statement_to_plan(checked.statement).await.unwrap();
        let plan = ctx.state().create_physical_plan(&plan).await.unwrap();
        assert!(reads.lock().unwrap().is_empty());
        let result = datafusion::physical_plan::collect(plan, ctx.task_ctx()).await.unwrap();
        let rows = result.iter().flat_map(trk_core::table::json).collect::<Vec<_>>();
        eprintln!("{sql}, rows={rows:?}, steps={:?}", reads.lock().unwrap());
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["x"], value);
        assert_eq!(*reads.lock().unwrap(), expected_reads);
    }
}
