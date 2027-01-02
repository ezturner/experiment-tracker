//! Read-only SQL over a store: `runs`, `anomalies`, `routing` and `metrics` as tables.
//!
//! A query runs in four steps. [`guard`] parses it and turns away everything but one `SELECT` or
//! `WITH` statement over named tables. [`tables`] builds the tables it names, from the same queries
//! the UI uses, pinned to one snapshot. DataFusion plans and runs it in a session that knows those
//! tables and nothing else: no catalog, no file formats, no object stores, no table functions and
//! no spill files. [`Limits`] caps its rows, bytes, memory and time.
//!
//! The work happens on a thread of its own with a single-threaded runtime, so a runaway query does
//! not hold up the server's workers. [`deadline`] ends it from within. The caller gets an answer in
//! time even if one operator should compute for longer than that; until it ends it keeps its slot.

#[cfg(feature = "clickhouse")]
pub mod clickhouse_engine;
mod deadline;
#[cfg(feature = "duckdb-worker")]
pub mod duckdb_engine;
pub mod engine;
pub mod guard;
pub mod scalars_provider;
pub mod tables;

#[cfg(feature = "clickhouse")]
pub use clickhouse_engine::{ClickHouseSqlEngine, HybridSqlEngine};
#[cfg(feature = "duckdb-worker")]
pub use duckdb_engine::DuckDbSqlEngine;
pub use engine::{SqlBackend, SqlCapabilities, SqlConfig, SqlEngine, open};
pub use scalars_provider::ScalarsTableProvider;

use arrow_array::{ArrayRef, RecordBatch, RecordBatchOptions};
use arrow_schema::{DataType, Field, Schema};
use datafusion::{
    arrow::{
        compute::cast,
        util::display::{ArrayFormatter, FormatOptions},
    },
    catalog::{CatalogProvider, MemTable, MemoryCatalogProvider, MemorySchemaProvider, SchemaProvider},
    error::DataFusionError,
    execution::{
        SessionState, SessionStateBuilder, SessionStateDefaults,
        context::SQLOptions,
        disk_manager::{DiskManagerBuilder, DiskManagerMode},
        memory_pool::GreedyMemoryPool,
        object_store::ObjectStoreRegistry,
        runtime_env::RuntimeEnvBuilder,
    },
    object_store::ObjectStore,
    physical_plan::execute_stream,
    prelude::{SessionConfig, SessionContext},
};
use futures::StreamExt;
use std::{
    collections::BTreeSet,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::{Semaphore, oneshot};
use trk_core::{
    Error, Result,
    api::{MAX_SQL_ROWS, SqlRequest},
    table::is_plain,
};
use trk_store::Store;

pub use trk_core::api::SQL_PRESETS as PRESETS;

/// What one query may use.
#[derive(Clone, Copy, Debug)]
pub struct Limits {
    pub rows: usize,
    /// Size of the result in memory.
    pub bytes: usize,
    /// Working memory of sorts, joins and aggregates.
    pub memory: usize,
    pub time: Duration,
    /// Queries running at once.
    pub slots: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self { rows: MAX_SQL_ROWS, bytes: 64 << 20, memory: 256 << 20, time: Duration::from_secs(10), slots: 4 }
    }
}

/// How long a query may wait for a free slot.
const PATIENCE: Duration = Duration::from_secs(5);
/// Planning recurses over the query; deep ones need room.
const STACK: usize = 32 << 20;
/// Rows an operator handles at a time. Small enough that a join of two large tables comes up for
/// air several times a second.
const BATCH: usize = 2048;
/// How long after its deadline a query may take to notice.
const GRACE: Duration = Duration::from_millis(500);

#[derive(Clone, Debug)]
pub struct Answer {
    /// Columns of the types [`trk_core::table::cell`] reads.
    pub batch: RecordBatch,
    /// Snapshot of the run the tables describe. Missing if the query names no run.
    pub snapshot: Option<i64>,
    /// There were more rows than the cap allows.
    pub truncated: bool,
}

pub struct Sql {
    store: Arc<Store>,
    limits: Limits,
    /// Functions and settings, without tables.
    base: Result<SessionState>,
    tables: tables::Tables,
    slots: Arc<Semaphore>,
}

/// Knows no file system and no bucket, and accepts none.
#[derive(Debug)]
struct NoFiles;

impl ObjectStoreRegistry for NoFiles {
    fn register_store(&self, _: &url::Url, _: Arc<dyn ObjectStore>) -> Option<Arc<dyn ObjectStore>> {
        None
    }
    fn get_store(&self, _: &url::Url) -> datafusion::error::Result<Arc<dyn ObjectStore>> {
        Err(DataFusionError::Plan("files are out of reach".into()))
    }
}

/// Functions that build arbitrarily long values out of nothing.
const LEFT_OUT: [&str; 3] = ["repeat", "lpad", "rpad"];

fn session(limits: &Limits) -> Result<SessionState> {
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::new(GreedyMemoryPool::new(limits.memory)))
        .with_disk_manager_builder(DiskManagerBuilder::default().with_mode(DiskManagerMode::Disabled))
        .with_object_store_registry(Arc::new(NoFiles))
        .build_arc()
        .map_err(|e| Error::Unavailable(format!("cannot start the SQL engine: {e}")))?;
    let config = SessionConfig::new()
        .with_target_partitions(1)
        .with_batch_size(BATCH)
        .with_information_schema(false)
        .with_create_default_catalog_and_schema(false)
        .with_default_catalog_and_schema(CATALOG, SCHEMA);
    let scalar = SessionStateDefaults::default_scalar_functions();
    Ok(SessionStateBuilder::new()
        .with_config(config)
        .with_runtime_env(runtime)
        .with_expr_planners(SessionStateDefaults::default_expr_planners())
        .with_scalar_functions(scalar.into_iter().filter(|f| !LEFT_OUT.contains(&f.name())).collect())
        .with_aggregate_functions(SessionStateDefaults::default_aggregate_functions())
        .with_window_functions(SessionStateDefaults::default_window_functions())
        .build())
}

const CATALOG: &str = "trk";
const SCHEMA: &str = "public";

impl Sql {
    pub fn new(store: Arc<Store>) -> Self {
        Self::with_limits(store, Limits::default())
    }

    pub fn with_limits(store: Arc<Store>, limits: Limits) -> Self {
        let slots = Arc::new(Semaphore::new(limits.slots));
        Self { store, limits, base: session(&limits), tables: tables::Tables::default(), slots }
    }

    /// Runs one read-only query.
    pub async fn query(&self, request: &SqlRequest) -> Result<Answer> {
        let busy = |_| Error::Busy("too many SQL queries are running".into());
        let slot = tokio::time::timeout(PATIENCE, self.slots.clone().acquire_owned()).await.map_err(busy)?;
        let slot = slot.map_err(|_| Error::Unavailable("the SQL engine has stopped".into()))?;
        let sql = request.sql.clone();
        let checked = apart(move || guard::check(&sql)).await?;
        let mut known: BTreeSet<&str> = tables::NAMES.into();
        known.insert("scalars");
        if let Some(t) = checked.tables.iter().find(|t| !known.contains(t.as_str())) {
            let names = [tables::NAMES.as_slice(), &["scalars"]].concat().join(", ");
            return Err(Error::Invalid(format!("table '{t}' not found; there are {names}")));
        }
        let started = Instant::now();
        let wants_scalars = checked.tables.contains("scalars");
        let mem_wanted: BTreeSet<String> = checked.tables.iter().filter(|t| *t != "scalars").cloned().collect();
        let found = tokio::time::timeout(self.limits.time, self.tables.load(&self.store, request, &mem_wanted))
            .await
            .map_err(|_| late(&self.limits))??;

        let mut snapshot = found.snapshot;
        let scalars_provider: Option<Arc<dyn datafusion::catalog::TableProvider>> = if wants_scalars {
            let project = match &request.project {
                Some(p) => self.store.project(p).await?,
                None => {
                    let mut all = self.store.runs.list_projects().await?;
                    match (all.pop(), all.is_empty()) {
                        (Some((p, _)), true) => p,
                        (None, _) => return Err(Error::NotFound("the store holds no project yet".into())),
                        _ => return Err(Error::invalid("the store holds several projects; name one")),
                    }
                }
            };
            let run_name = request
                .run
                .as_deref()
                .ok_or_else(|| Error::Invalid("table 'scalars' describes one run; name it".into()))?;
            let run = self.store.run(&project.slug, run_name).await?;
            let snap = match snapshot.or(request.snapshot) {
                Some(s) => s,
                None => self.store.metrics.head(run.id).await?,
            };
            snapshot = Some(snap);
            let remaining_for_scan = self.limits.time.saturating_sub(started.elapsed());
            if remaining_for_scan.is_zero() {
                return Err(late(&self.limits));
            }
            let p =
                ScalarsTableProvider::try_new(self.store.clone(), run, snap, self.limits.memory, remaining_for_scan)
                    .await?;
            Some(Arc::new(p))
        } else {
            None
        };

        let remaining = self.limits.time.saturating_sub(started.elapsed());
        if remaining.is_zero() {
            return Err(late(&self.limits));
        }
        let (base, limits) = (self.base.clone()?, self.limits);
        let work = apart(move || {
            // Held until the query has really ended, whoever still waits for it.
            let _slot = slot;
            let runtime = tokio::runtime::Builder::new_current_thread().enable_time().build();
            let runtime = runtime.map_err(|e| Error::Unavailable(format!("cannot start a query: {e}")))?;
            let deadline = Instant::now() + remaining;
            runtime.block_on(async {
                let run = execute(base, checked.statement, found.tables, scalars_provider, limits, deadline);
                tokio::time::timeout(remaining, run).await.unwrap_or_else(|_| Err(late(&limits)))
            })
        });
        let done = tokio::time::timeout(remaining + GRACE, work).await;
        let (batch, truncated) = done.unwrap_or_else(|_| Err(late(&limits)))?;
        Ok(Answer { batch, snapshot, truncated })
    }
}

#[async_trait::async_trait]
impl SqlEngine for Sql {
    fn name(&self) -> &'static str {
        "datafusion"
    }

    fn capabilities(&self) -> SqlCapabilities {
        SqlCapabilities { raw_scalars: true, cross_run: false, traces: false, exact_pinned_snapshot: true }
    }

    async fn query(&self, request: &SqlRequest) -> Result<Answer> {
        Sql::query(self, request).await
    }
}

fn late(limits: &Limits) -> Error {
    Error::TooLarge(format!("the query ran longer than {} s", limits.time.as_secs_f64()))
}

/// Runs `f` on a thread with a deep stack. A panic in there stays there.
pub(crate) async fn apart<T: Send + 'static>(f: impl FnOnce() -> Result<T> + Send + 'static) -> Result<T> {
    let (send, receive) = oneshot::channel();
    let started = std::thread::Builder::new().name("trk-sql".into()).stack_size(STACK).spawn(move || {
        let _ = send.send(f());
    });
    started.map_err(|e| Error::Unavailable(format!("cannot start a query: {e}")))?;
    receive.await.unwrap_or_else(|_| Err(Error::invalid("the SQL engine cannot run this query")))
}

async fn execute(
    base: SessionState,
    statement: datafusion::sql::parser::Statement,
    tables: Vec<(&'static str, RecordBatch)>,
    scalars: Option<Arc<dyn datafusion::catalog::TableProvider>>,
    limits: Limits,
    ends: Instant,
) -> Result<(RecordBatch, bool)> {
    let schema = Arc::new(MemorySchemaProvider::new());
    for (name, batch) in tables {
        let parts = (0..batch.num_rows()).step_by(BATCH).map(|at| batch.slice(at, BATCH.min(batch.num_rows() - at)));
        let table = MemTable::try_new(batch.schema(), vec![parts.collect()]).map_err(|e| explain(&e))?;
        schema.register_table(name.into(), Arc::new(table)).map_err(|e| explain(&e))?;
    }
    if let Some(provider) = scalars {
        schema.register_table("scalars".into(), provider).map_err(|e| explain(&e))?;
    }
    let catalog = MemoryCatalogProvider::new();
    catalog.register_schema(SCHEMA, schema).map_err(|e| explain(&e))?;
    let context = SessionContext::new_with_state(base);
    context.register_catalog(CATALOG, Arc::new(catalog));
    let plan = context.state().statement_to_plan(statement).await.map_err(|e| explain(&e))?;
    // The guard has read the syntax; this reads the plan. Either would do.
    let read_only = SQLOptions::new().with_allow_ddl(false).with_allow_dml(false).with_allow_statements(false);
    read_only.verify_plan(&plan).map_err(|e| Error::Forbidden(plain(&e)))?;
    let explain = |e: DataFusionError| if e.to_string().contains(deadline::LATE) { late(&limits) } else { explain(&e) };
    let plan = context.state().create_physical_plan(&plan).await.map_err(explain)?;
    let schema = plan.schema();
    let plan = deadline::enforce(plan, ends).map_err(explain)?;
    let mut stream = execute_stream(plan, context.task_ctx()).map_err(explain)?;
    let (mut rows, mut bytes, mut batches, mut truncated) = (0, 0, vec![], false);
    while let Some(b) = stream.next().await {
        let mut b = b.map_err(explain)?;
        if rows + b.num_rows() > limits.rows {
            truncated = true;
            b = b.slice(0, limits.rows - rows);
        }
        rows += b.num_rows();
        let b = simplify(&b)?;
        bytes += b.get_array_memory_size();
        if bytes > limits.bytes {
            return Err(Error::TooLarge(format!("the result is larger than {} MiB", limits.bytes >> 20)));
        }
        batches.push(b);
        if truncated {
            break;
        }
    }
    let batch = match batches.first() {
        Some(first) => arrow_select::concat::concat_batches(&first.schema(), &batches)?,
        None => simplify(&RecordBatch::new_empty(schema))?,
    };
    Ok((batch, truncated))
}

/// Brings every column down to the few types clients can read. Text stands in for the rest.
pub(crate) fn simplify(b: &RecordBatch) -> Result<RecordBatch> {
    use DataType::*;
    let mut fields = vec![];
    let mut columns: Vec<ArrayRef> = vec![];
    for (f, c) in b.schema().fields().iter().zip(b.columns()) {
        let wanted = match f.data_type() {
            t if is_plain(t) => None,
            Int8 | Int16 | UInt8 | UInt16 | UInt32 => Some(Int64),
            Float16 | Decimal32(..) | Decimal64(..) | Decimal128(..) | Decimal256(..) => Some(Float64),
            LargeUtf8 | Utf8View => Some(Utf8),
            Dictionary(_, v) if matches!(**v, Utf8 | LargeUtf8 | Utf8View) => Some(Utf8),
            _ => {
                let options = FormatOptions::new();
                let show = ArrayFormatter::try_new(c, &options)?;
                let text = (0..c.len()).map(|i| (!c.is_null(i)).then(|| show.value(i).to_string()));
                fields.push(Field::new(f.name(), Utf8, true));
                columns.push(Arc::new(text.collect::<arrow_array::StringArray>()));
                continue;
            }
        };
        let c = wanted.map_or_else(|| Ok(c.clone()), |t| cast(c, &t))?;
        fields.push(Field::new(f.name(), c.data_type().clone(), true));
        columns.push(c);
    }
    let options = RecordBatchOptions::new().with_row_count(Some(b.num_rows()));
    Ok(RecordBatch::try_new_with_options(Arc::new(Schema::new(fields)), columns, &options)?)
}

/// First line of what went wrong, without the engine's own preamble.
fn plain(e: &DataFusionError) -> String {
    let text = match e.find_root() {
        DataFusionError::SQL(e, _) => match &**e {
            datafusion::sql::sqlparser::parser::ParserError::TokenizerError(m)
            | datafusion::sql::sqlparser::parser::ParserError::ParserError(m) => m.clone(),
            other => other.to_string(),
        },
        root => {
            let m = root.message().into_owned();
            m.split(DataFusionError::BACK_TRACE_SEP).next().unwrap_or_default().to_owned()
        }
    };
    let line = text.lines().next().unwrap_or_default().trim().trim_end_matches('.');
    let line = line.replace(&format!("{CATALOG}.{SCHEMA}."), "").replace("found: EOF", "found: end of input");
    if line.contains("found: group") { format!("{line}; write \"group\" in double quotes") } else { line }
}

fn explain(e: &DataFusionError) -> Error {
    match e.find_root() {
        DataFusionError::ResourcesExhausted(_) => {
            Error::TooLarge("the query needs more memory than it may use; filter or aggregate earlier".into())
        }
        DataFusionError::Internal(m) => {
            tracing::warn!("the SQL engine failed: {m}");
            Error::invalid("the SQL engine cannot run this query")
        }
        _ => Error::Invalid(plain(e)),
    }
}
