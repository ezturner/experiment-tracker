//! Read-only SQL over a store: `runs`, `anomalies`, `routing` and `metrics` as tables.
//!
//! A query runs in four steps. [`guard`] parses it and turns away everything but one `SELECT` or
//! `WITH` statement over named tables. [`tables`] builds the tables it names, from the same queries
//! the UI uses, pinned to one snapshot unless they have no history. DataFusion plans and runs it in
//! a session that knows those tables and nothing else: no catalog, no file formats, no object
//! stores, no table functions and no spill files. [`Limits`] caps its rows, bytes, memory and time.
//!
//! Planning and running happen on a thread of its own with a single-threaded runtime, so a runaway
//! query does not hold up the server's workers. [`deadline`] ends it from within. Building tables
//! counts towards the same deadline. The caller gets an answer in time even if one operator, or one
//! read, should take longer than that; until the last of them ends the query keeps its slot.

mod custom;
mod deadline;
pub mod engine;
pub mod guard;
mod rollouts;
pub mod tables;

pub use engine::{SqlBackend, SqlCapabilities, SqlConfig, SqlEngine, open};

use arrow_array::{ArrayRef, RecordBatch, RecordBatchOptions};
use arrow_schema::{DataType, Field, Schema};
use datafusion::{
    arrow::{
        compute::cast,
        util::display::{ArrayFormatter, FormatOptions},
    },
    catalog::{
        CatalogProvider, MemTable, MemoryCatalogProvider, MemoryCatalogProviderList, MemorySchemaProvider,
        SchemaProvider, TableProvider,
    },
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
use rollouts::Rollouts;
use std::{
    collections::BTreeSet,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, oneshot};
use trk_core::{
    Error, Result,
    api::{MAX_SQL_ROWS, SqlRequest},
    table::{data_size, is_plain},
};
use trk_store::Store;

pub use trk_core::api::SQL_PRESETS as PRESETS;

/// What one query may use.
#[derive(Clone, Copy, Debug)]
pub struct Limits {
    pub rows: usize,
    /// Size of the rows of the result.
    pub bytes: usize,
    /// Working memory of sorts, joins and aggregates.
    pub memory: usize,
    /// From having a slot to having the answer.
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
    /// The tables it read that do not follow `snapshot`, but show what there was when it ran.
    pub live: Vec<&'static str>,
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

/// Functions that build arbitrarily long values out of nothing or amplify strings/arrays outside
/// the memory pool.
const LEFT_OUT: [&str; 9] =
    ["repeat", "lpad", "rpad", "replace", "regexp_replace", "array_repeat", "range", "generate_series", "array_fill"];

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
        .with_scalar_functions(
            scalar
                .into_iter()
                .filter(|f| {
                    !LEFT_OUT.contains(&f.name()) && !f.aliases().iter().any(|a| LEFT_OUT.contains(&a.as_str()))
                })
                .collect(),
        )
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
        let tables = tables::Tables::new(store.cache_enabled());
        Self { store, limits, base: session(&limits), tables, slots }
    }

    /// Runs one read-only query.
    pub async fn query(&self, request: &SqlRequest) -> Result<Answer> {
        let busy = |_| Error::Busy("too many SQL queries are running".into());
        let slot = tokio::time::timeout(PATIENCE, self.slots.clone().acquire_owned()).await.map_err(busy)?;
        let slot = slot.map_err(|_| Error::Unavailable("the SQL engine has stopped".into()))?;
        let (store, tables, limits) = (self.store.clone(), self.tables.clone(), self.limits);
        let ends = Instant::now() + limits.time;
        let work = Work { store, base: self.base.clone()?, limits, tables, ends, slot: Arc::new(slot) };
        let (send, receive) = oneshot::channel();
        let request = request.clone();
        // A task of its own: a read that has begun goes on even if the caller leaves.
        tokio::spawn(async move {
            let done = work.run(&request, || send.is_closed()).await;
            let _ = send.send(done);
        });
        match tokio::time::timeout(limits.time + GRACE, receive).await {
            Ok(Ok(done)) => done,
            Ok(Err(_)) => Err(Error::invalid("the SQL engine cannot run this query")),
            Err(_) => Err(late(&limits)),
        }
    }
}

/// One query with a slot of its own.
struct Work {
    store: Arc<Store>,
    base: SessionState,
    limits: Limits,
    tables: tables::Tables,
    ends: Instant,
    /// Free once every clone is gone.
    slot: Arc<OwnedSemaphorePermit>,
}

impl Work {
    /// `gone` says that nobody waits for the answer any more.
    async fn run(self, request: &SqlRequest, gone: impl Fn() -> bool) -> Result<Answer> {
        let sql = request.sql.clone();
        let checked = apart(move || guard::check(&sql)).await?;
        let known: BTreeSet<&str> = tables::NAMES.into();
        let custom_names: Vec<String> =
            checked.tables.iter().filter(|t| !known.contains(t.as_str())).cloned().collect();
        let Self { store, base, limits, tables, ends, slot } = self;
        let found = tables.load(&store, request, &checked.tables).await?;
        let mut all: Vec<(String, Arc<dyn TableProvider>)> = vec![];
        for (name, b) in &found.tables {
            all.push(((*name).to_owned(), in_memory(b)?));
        }
        if let Some(run) = found.run.filter(|_| checked.tables.contains("rollouts")) {
            let rollouts = Rollouts::new(&store, run, tables.of_files.clone(), slot.clone()).await?;
            all.push(("rollouts".into(), Arc::new(rollouts)));
        }
        if !custom_names.is_empty() {
            let Some(run) = found.run else {
                let names = tables::NAMES.join(", ");
                return Err(Error::Invalid(format!("table '{}' not found; there are {names}", custom_names[0])));
            };
            for cname in &custom_names {
                let opened = match custom::CustomTable::open(&store, run, cname, tables.of_files.clone(), slot.clone())
                    .await?
                {
                    Some(tbl) => Some(tbl),
                    None => {
                        // DataFusion lowercases unquoted identifiers; resolve uniquely by case-insensitive name.
                        let avail = store.list_run_tables(run).await.unwrap_or_default();
                        let ci: Vec<&str> = avail
                            .iter()
                            .filter(|t| t.name != "rollouts" && t.name.eq_ignore_ascii_case(cname))
                            .map(|t| t.name.as_str())
                            .collect();
                        if ci.len() == 1 {
                            custom::CustomTable::open(&store, run, ci[0], tables.of_files.clone(), slot.clone()).await?
                        } else {
                            None
                        }
                    }
                };
                match opened {
                    Some(tbl) => all.push((cname.clone(), Arc::new(tbl))),
                    None => {
                        let names = tables::NAMES.join(", ");
                        let avail: Vec<String> = store
                            .list_run_tables(run)
                            .await
                            .unwrap_or_default()
                            .into_iter()
                            .filter(|t| t.name != "rollouts")
                            .map(|t| t.name)
                            .collect();
                        let extra = if avail.is_empty() {
                            String::new()
                        } else {
                            format!("; custom tables on this run: {}", avail.join(", "))
                        };
                        return Err(Error::Invalid(format!("table '{cname}' not found; there are {names}{extra}")));
                    }
                }
            }
        }
        if gone() || Instant::now() >= ends {
            return Err(late(&limits));
        }
        let snapshot = found.snapshot;
        let mut live: Vec<&'static str> = tables::LIVE.into_iter().filter(|t| checked.tables.contains(*t)).collect();
        if !custom_names.is_empty() {
            live.push("tables");
        }
        let work = apart(move || {
            // Held until the query has really ended, whoever still waits for it.
            let _slot = slot;
            let runtime = tokio::runtime::Builder::new_current_thread().enable_time().build();
            let runtime = runtime.map_err(|e| Error::Unavailable(format!("cannot start a query: {e}")))?;
            runtime.block_on(async {
                let run = execute(base, checked.statement, all, limits, ends);
                tokio::time::timeout_at(ends.into(), run).await.unwrap_or_else(|_| Err(late(&limits)))
            })
        });
        let (batch, truncated) = work.await?;
        Ok(Answer { batch, snapshot, live, truncated })
    }
}

#[async_trait::async_trait]
impl SqlEngine for Sql {
    fn name(&self) -> &'static str {
        "datafusion"
    }

    fn capabilities(&self) -> SqlCapabilities {
        SqlCapabilities { raw_scalars: false, cross_run: false, traces: false, exact_pinned_snapshot: true }
    }

    async fn query(&self, request: &SqlRequest) -> Result<Answer> {
        Sql::query(self, request).await
    }
}

fn late(limits: &Limits) -> Error {
    Error::TooLarge(format!("the query ran longer than {} s", limits.time.as_secs_f64()))
}

/// Runs `f` on a thread with a deep stack. A panic in there stays there.
async fn apart<T: Send + 'static>(f: impl FnOnce() -> Result<T> + Send + 'static) -> Result<T> {
    let (send, receive) = oneshot::channel();
    let started = std::thread::Builder::new().name("trk-sql".into()).stack_size(STACK).spawn(move || {
        let _ = send.send(f());
    });
    started.map_err(|e| Error::Unavailable(format!("cannot start a query: {e}")))?;
    receive.await.unwrap_or_else(|_| Err(Error::invalid("the SQL engine cannot run this query")))
}

/// `b` in parts of at most [`BATCH`] rows.
fn pieces(b: &RecordBatch) -> Vec<RecordBatch> {
    (0..b.num_rows()).step_by(BATCH).map(|at| b.slice(at, BATCH.min(b.num_rows() - at))).collect()
}

fn in_memory(b: &RecordBatch) -> Result<Arc<dyn TableProvider>> {
    Ok(Arc::new(MemTable::try_new(b.schema(), vec![pieces(b)]).map_err(|e| explain(&e))?))
}

/// A session that knows `tables` and nothing else.
fn with_tables(base: SessionState, tables: Vec<(String, Arc<dyn TableProvider>)>) -> Result<SessionContext> {
    let schema = Arc::new(MemorySchemaProvider::new());
    for (name, table) in tables {
        schema.register_table(name, table).map_err(|e| explain(&e))?;
    }
    let catalog = MemoryCatalogProvider::new();
    catalog.register_schema(SCHEMA, schema).map_err(|e| explain(&e))?;
    let context = SessionContext::new_with_state(base);
    // Clones of a session share its list of catalogs, and queries running at once would overwrite
    // each other's tables in it.
    context.register_catalog_list(Arc::new(MemoryCatalogProviderList::new()));
    context.register_catalog(CATALOG, Arc::new(catalog));
    Ok(context)
}

async fn execute(
    base: SessionState,
    statement: datafusion::sql::parser::Statement,
    tables: Vec<(String, Arc<dyn TableProvider>)>,
    limits: Limits,
    ends: Instant,
) -> Result<(RecordBatch, bool)> {
    let context = with_tables(base, tables)?;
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
        bytes += data_size(&b);
        if bytes > limits.bytes {
            return Err(Error::TooLarge(format!("the result is larger than {} MiB", limits.bytes >> 20)));
        }
        batches.push(b);
        if truncated {
            break;
        }
    }
    let batch = match batches.first().map(|b| b.slice(0, 0)) {
        // Nothing would be copied out of a single batch, and it may be a small part of a table.
        Some(none) => arrow_select::concat::concat_batches(&none.schema(), batches.iter().chain([&none]))?,
        None => simplify(&RecordBatch::new_empty(schema))?,
    };
    Ok((batch, truncated))
}

/// Brings every column down to the few types clients can read. Text stands in for the rest.
fn simplify(b: &RecordBatch) -> Result<RecordBatch> {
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
        // Of a table that reads from the store while the query runs.
        DataFusionError::External(e) if let Some(e) = e.downcast_ref::<Error>() => e.clone(),
        DataFusionError::Internal(m) => {
            tracing::warn!("the SQL engine failed: {m}");
            Error::invalid("the SQL engine cannot run this query")
        }
        _ => Error::Invalid(plain(e)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::Int64Array;
    use datafusion::{execution::memory_pool::MemoryConsumer, physical_plan::collect};

    fn holding(value: i64) -> Vec<(String, Arc<dyn TableProvider>)> {
        let column: ArrayRef = Arc::new(Int64Array::from(vec![value]));
        let batch = RecordBatch::try_from_iter([("n", column)]).unwrap();
        vec![("metrics".into(), in_memory(&batch).unwrap())]
    }

    /// Both queries have registered their tables before either is planned.
    #[tokio::test]
    async fn queries_at_once_see_their_own_tables_and_share_the_memory() {
        let base = session(&Limits { memory: 8 << 20, ..Limits::default() }).unwrap();
        let sessions = [1, 2].map(|n| (n, with_tables(base.clone(), holding(n)).unwrap()));
        for (n, context) in &sessions {
            let checked = guard::check("SELECT n FROM metrics").unwrap();
            let plan = context.state().statement_to_plan(checked.statement).await.unwrap();
            let plan = context.state().create_physical_plan(&plan).await.unwrap();
            let found = collect(plan, context.task_ctx()).await.unwrap();
            assert_eq!(found[0].column(0).as_ref(), &Int64Array::from(vec![*n]) as &dyn arrow_array::Array);
        }
        let [a, b] = sessions.map(|(_, c)| MemoryConsumer::new("sort").register(&c.runtime_env().memory_pool));
        a.try_grow(6 << 20).unwrap();
        assert!(b.try_grow(6 << 20).is_err());
    }
}
