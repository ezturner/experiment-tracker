//! `trk`: run the server, fill a store with sample data, query and check it.

use clap::{Args, Parser, Subcommand};
use std::{path::PathBuf, process::ExitCode, time::Duration};
use trk_core::Result;
#[cfg(any(feature = "clickhouse", feature = "lance"))]
use trk_store::TableBackend;
use trk_store::{
    BlobBackend, CatalogBackend, Mode, NvmeCacheConfig, Store, StoreConfig, check,
    cluster::{AzureConfig, GcsConfig, S3Config},
    seed,
};
#[cfg(feature = "clickhouse")]
use trk_store::{ClickHouseConfig, ClickHouseConsistency, ClickHouseEngineKind, MetricBackend, TraceBackend};

/// `println!` that does not panic when the reader, such as `head`, has seen enough.
macro_rules! say {
    ($($t:tt)*) => {{
        use std::io::Write;
        let _ = writeln!(std::io::stdout(), $($t)*);
    }};
}

mod query;
mod watch;

#[derive(Parser)]
#[command(name = "trk", version, about = "An experiment tracker for very long, very wide training runs")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Serve the /v1 API and, with --web-dir, the UI.
    Serve {
        #[command(flatten)]
        store: StoreArgs,
        /// Anything but a loopback address needs --token.
        #[arg(long, env = "TRK_LISTEN", default_value = "127.0.0.1:8080")]
        listen: std::net::SocketAddr,
        /// Require the given token in the HTTP Authorization header.
        #[arg(long, env = "TRK_TOKEN", hide_env_values = true)]
        token: Option<String>,
        /// Directory with the built web UI.
        #[arg(long, env = "TRK_WEB_DIR")]
        web_dir: Option<PathBuf>,
        /// Origins allowed to call the API from a browser; by default any localhost port.
        #[arg(long, env = "TRK_CORS_ORIGIN", value_delimiter = ',')]
        cors_origin: Vec<String>,
        /// Perfetto to open traces in, for networks where the public one is out of reach.
        #[arg(long, env = "TRK_PERFETTO_URL", default_value = trk_server::PERFETTO)]
        perfetto_url: String,
    },
    /// Ask a store with SQL, or check the health of a run. Reads only, also next to a running server.
    ///
    /// Exits with 1 if `health` finds an anomaly.
    Query(query::Query),
    /// Answer an AI agent's questions about runs: a Model Context Protocol server on stdin and stdout.
    ///
    /// Reads only, also next to a running server. Agents start it themselves, for example with
    /// `claude mcp add trk -- trk mcp --mode file --data /path/to/store`.
    Mcp {
        #[command(flatten)]
        store: StoreArgs,
        /// Project of the calls that name none. Not needed if the store holds only one.
        #[arg(long)]
        project: Option<String>,
    },
    /// Generate sample data.
    Bench {
        #[command(subcommand)]
        what: Bench,
    },
    /// Inspect a store.
    Store {
        #[command(subcommand)]
        what: StoreCommand,
    },
    /// Watch a live run or project fleet over the server's SSE control plane.
    ///
    /// Exits with 1 if `--fail-on-anomaly` detects an anomaly or `--until-done` sees a failed run.
    Watch(watch::Watch),
    /// Upload unacknowledged records from a local client spool directory to a server.
    Sync {
        /// Local spool directory created by `trk-client`.
        spool_dir: PathBuf,
        /// Server base URL (defaults to the URL recorded in meta.json).
        #[arg(long, env = "TRK_SERVER")]
        server: Option<String>,
        /// Bearer token for authenticated servers.
        #[arg(long, env = "TRK_TOKEN", hide_env_values = true)]
        token: Option<String>,
        /// Mark the run as finished once all records are uploaded.
        #[arg(long)]
        finish: bool,
        /// Clear rejected metric names in meta.json so future and unacked records retry them.
        #[arg(long)]
        retry_rejected: bool,
    },
}

#[derive(Subcommand)]
enum Bench {
    /// Fill the project `east` with a run shaped like Marin's 535B, its relatives and small sweeps.
    /// Run it again to replace them with fresh ones.
    SeedMarin {
        #[command(flatten)]
        store: StoreArgs,
        /// Small filterable runs.
        #[arg(long, default_value_t = 10_000)]
        runs: usize,
        /// Steps of the hero run.
        #[arg(long, default_value_t = 393_216)]
        steps: i64,
    },
}

#[derive(Subcommand)]
enum StoreCommand {
    /// Reread every segment, then compare every kind of query with a naive reference on scratch data.
    Check {
        #[command(flatten)]
        store: StoreArgs,
        /// Queries per stage of the comparison; 0 skips it.
        #[arg(long, default_value_t = 70)]
        rounds: usize,
    },
    /// List files that nothing refers to any more.
    Gc {
        #[command(flatten)]
        store: StoreArgs,
        /// Report only. Required: deleting is not implemented yet.
        #[arg(long)]
        dry_run: bool,
        /// Ignore files that became garbage less than this many seconds ago.
        #[arg(long, default_value_t = 3600)]
        grace: u64,
    },
    /// Copy projects, runs, metrics, MoE counts, events, traces and rollouts between two stores.
    Copy {
        #[arg(long, value_parser = parse_mode)]
        from_mode: Mode,
        #[arg(long)]
        from_data: PathBuf,
        #[arg(long, default_value = trk_store::DEFAULT_DATABASE_URL)]
        from_database_url: String,
        #[arg(long)]
        from_database_schema: Option<String>,
        #[arg(long, value_parser = parse_mode)]
        to_mode: Mode,
        #[arg(long)]
        to_data: PathBuf,
        #[arg(long, default_value = trk_store::DEFAULT_DATABASE_URL)]
        to_database_url: String,
        #[arg(long)]
        to_database_schema: Option<String>,
    },
}

#[derive(Args)]
struct StoreArgs {
    /// `file` needs nothing else; `sqlite` uses embedded SQLite WAL; `local` keeps the catalog in
    /// Postgres; `cluster` also keeps the data in S3/GCS/Azure, so that any number of nodes can serve it.
    #[arg(long, env = "TRK_MODE", default_value = "local", value_parser = parse_mode)]
    mode: Mode,
    /// Data directory [default: ./data/<mode>].
    #[arg(long, env = "TRK_DATA")]
    data: Option<PathBuf>,
    #[arg(long, env = "TRK_DATABASE_URL", default_value = trk_store::DEFAULT_DATABASE_URL, hide_env_values = true)]
    database_url: String,
    /// Override catalog backend (`file`, `sqlite`, `postgres`, `postgres-cluster`).
    #[arg(long, env = "TRK_CATALOG_BACKEND", hide_short_help = true)]
    catalog: Option<String>,
    /// Explicit path for the SQLite catalog file [default: <data>/catalog.db].
    #[arg(long, env = "TRK_SQLITE_PATH", hide_short_help = true)]
    sqlite_path: Option<PathBuf>,
    /// Override blob backend (`local`, `s3`, `gcs`, `azure`).
    #[arg(long, env = "TRK_BLOB_BACKEND", hide_short_help = true)]
    blobs: Option<String>,
    /// Persistent local NVMe/disk block cache directory for remote object storage.
    #[arg(long, env = "TRK_NVME_CACHE_DIR", hide_short_help = true)]
    nvme_cache_dir: Option<PathBuf>,
    /// Size cap for the persistent NVMe block cache, in MiB [default: 4096].
    #[arg(long, env = "TRK_NVME_CACHE_MIB", default_value_t = 4096, hide_short_help = true)]
    nvme_cache_mib: u64,
    /// S3 endpoint of a cluster [default: http://127.0.0.1:9000]. The keys come from TRK_S3_ACCESS_KEY
    /// and TRK_S3_SECRET_KEY.
    #[arg(long, env = "TRK_S3_ENDPOINT")]
    s3_endpoint: Option<String>,
    /// Bucket of a cluster, created if there is none [default: trk].
    #[arg(long, env = "TRK_S3_BUCKET")]
    s3_bucket: Option<String>,
    /// Postgres schema of the catalog [default: `trk_cluster` for a cluster, else the user's own].
    #[arg(long, env = "TRK_DATABASE_SCHEMA", hide_short_help = true)]
    database_schema: Option<String>,
    /// Memory for rows that are not in a segment yet, in MiB.
    #[arg(long, env = "TRK_LIVE_RING_MIB", default_value_t = 1024, hide_short_help = true)]
    live_ring_mib: usize,
    /// Memory for decoded tiles, in MiB.
    #[arg(long, env = "TRK_CACHE_MIB", default_value_t = 512, hide_short_help = true)]
    cache_mib: u64,
    /// Override metric store backend (`parquet`, `clickhouse`, `parquet-clickhouse`).
    #[arg(long, env = "TRK_METRICS_BACKEND", hide_short_help = true)]
    metrics_backend: Option<String>,
    /// Override trace store backend (`parquet`, `clickhouse`).
    #[arg(long, env = "TRK_TRACES_BACKEND", hide_short_help = true)]
    traces_backend: Option<String>,
    /// Override rollout/table store backend (`parquet`, `clickhouse`, `lance`).
    #[arg(long, env = "TRK_TABLES_BACKEND", hide_short_help = true)]
    tables_backend: Option<String>,
    /// OSS ClickHouse HTTP URL [default: http://127.0.0.1:8123].
    #[arg(long, env = "TRK_CLICKHOUSE_URL", hide_short_help = true)]
    clickhouse_url: Option<String>,
    /// OSS ClickHouse database name [default: trk].
    #[arg(long, env = "TRK_CLICKHOUSE_DATABASE", hide_short_help = true)]
    clickhouse_database: Option<String>,
    /// OSS ClickHouse engine (`merge-tree`, `replicated-merge-tree`).
    #[arg(long, env = "TRK_CLICKHOUSE_ENGINE", hide_short_help = true)]
    clickhouse_engine: Option<String>,
    /// OSS ClickHouse replication consistency (`eventual`, `quorum-sequential`).
    #[arg(long, env = "TRK_CLICKHOUSE_CONSISTENCY", hide_short_help = true)]
    clickhouse_consistency: Option<String>,
    /// Optional OSS ClickHouse `ON CLUSTER` cluster name (enables `Distributed` overlays).
    #[arg(long, env = "TRK_CLICKHOUSE_CLUSTER", hide_short_help = true)]
    clickhouse_cluster: Option<String>,
    /// Optional OSS ClickHouse `storage_policy` (e.g. NVMe + S3 cold tier).
    #[arg(long, env = "TRK_CLICKHOUSE_STORAGE_POLICY", hide_short_help = true)]
    clickhouse_storage_policy: Option<String>,
    /// SQL query engine (`datafusion`, `clickhouse`, `hybrid`, `duckdb`).
    #[arg(long, env = "TRK_SQL_BACKEND", hide_short_help = true)]
    sql_backend: Option<String>,
    /// Path to DuckDB CLI binary when `--sql-backend duckdb` is selected.
    #[arg(long, env = "TRK_DUCKDB_BINARY", hide_short_help = true)]
    duckdb_binary: Option<PathBuf>,
}

fn parse_mode(s: &str) -> Result<Mode, String> {
    Mode::parse(s).ok_or_else(|| "expected file, sqlite, local or cluster".into())
}

impl StoreArgs {
    fn config(&self) -> StoreConfig {
        let data = self.data.clone().unwrap_or_else(|| PathBuf::from("data").join(self.mode.as_str()));
        let mut cfg = StoreConfig { database_url: self.database_url.clone(), ..StoreConfig::new(self.mode, data) };
        cfg.database_schema = self.database_schema.clone();
        let env = S3Config::from_env();
        let s3 = S3Config {
            endpoint: self.s3_endpoint.clone().unwrap_or(env.endpoint),
            bucket: self.s3_bucket.clone().unwrap_or(env.bucket),
            ..env
        };
        cfg.s3 = s3.clone();
        if let Some(cat) = &self.catalog {
            cfg.backends.catalog = match cat.as_str() {
                "file" => CatalogBackend::File,
                "sqlite" => CatalogBackend::Sqlite { path: self.sqlite_path.clone() },
                "postgres" => CatalogBackend::Postgres,
                "postgres-cluster" | "cluster" => CatalogBackend::PostgresCluster,
                _ => cfg.backends.catalog,
            };
        } else if let Some(path) = &self.sqlite_path
            && matches!(cfg.backends.catalog, CatalogBackend::Sqlite { .. })
        {
            cfg.backends.catalog = CatalogBackend::Sqlite { path: Some(path.clone()) };
        }
        if let Some(blobs) = &self.blobs {
            cfg.backends.blobs = match blobs.as_str() {
                "local" => BlobBackend::Local,
                "s3" => BlobBackend::S3(s3),
                "gcs" => BlobBackend::Gcs(GcsConfig::from_env()),
                "azure" => BlobBackend::Azure(AzureConfig::from_env()),
                _ => cfg.backends.blobs,
            };
        } else if matches!(cfg.backends.blobs, BlobBackend::S3(_)) {
            cfg.backends.blobs = BlobBackend::S3(s3);
        }
        if let Some(dir) = &self.nvme_cache_dir {
            cfg.backends.nvme_cache = Some(NvmeCacheConfig { dir: dir.clone(), max_bytes: self.nvme_cache_mib << 20 });
        }
        #[cfg(feature = "clickhouse")]
        {
            let ch = self.clickhouse_config();
            if let Some(m) = &self.metrics_backend {
                cfg.backends.metrics = match m.as_str() {
                    "parquet" => MetricBackend::NativeParquet,
                    "clickhouse" => MetricBackend::ClickHouse(ch.clone()),
                    "parquet-clickhouse" | "mirrored" | "mirror" => {
                        MetricBackend::ParquetMirroredToClickHouse(ch.clone())
                    }
                    _ => cfg.backends.metrics,
                };
            }
            if let Some(t) = &self.traces_backend {
                cfg.backends.traces = match t.as_str() {
                    "parquet" => TraceBackend::Parquet,
                    "clickhouse" => TraceBackend::ClickHouse(ch.clone()),
                    _ => cfg.backends.traces,
                };
            }
            if let Some(t) = &self.tables_backend {
                cfg.backends.tables = match t.as_str() {
                    "parquet" => TableBackend::Parquet,
                    "clickhouse" => TableBackend::ClickHouse(ch),
                    #[cfg(feature = "lance")]
                    "lance" => TableBackend::Lance,
                    _ => cfg.backends.tables,
                };
            }
        }
        #[cfg(all(feature = "lance", not(feature = "clickhouse")))]
        if let Some(t) = &self.tables_backend {
            cfg.backends.tables = match t.as_str() {
                "parquet" => TableBackend::Parquet,
                "lance" => TableBackend::Lance,
                _ => cfg.backends.tables,
            };
        }
        cfg.engine.live_ring_bytes = self.live_ring_mib << 20;
        cfg.engine.tile_cache_bytes = self.cache_mib << 20;
        cfg
    }

    #[cfg(feature = "clickhouse")]
    fn clickhouse_config(&self) -> ClickHouseConfig {
        let mut ch = ClickHouseConfig::from_env();
        if let Some(u) = &self.clickhouse_url {
            ch.url = u.clone();
        }
        if let Some(d) = &self.clickhouse_database {
            ch.database = d.clone();
        }
        if let Some(e) = self.clickhouse_engine.as_deref().and_then(ClickHouseEngineKind::parse) {
            ch.engine = e;
        }
        if let Some(c) = self.clickhouse_consistency.as_deref().and_then(ClickHouseConsistency::parse) {
            ch.consistency = c;
        }
        if let Some(c) = &self.clickhouse_cluster {
            ch.cluster = Some(c.clone());
        }
        if let Some(p) = &self.clickhouse_storage_policy {
            ch.storage_policy = Some(p.clone());
        }
        ch
    }

    pub(crate) fn sql_config(&self) -> trk_sql::SqlConfig {
        if let Some(b) = &self.sql_backend {
            let backend = match b.as_str() {
                #[cfg(feature = "clickhouse")]
                "clickhouse" => trk_sql::SqlBackend::ClickHouse(self.clickhouse_config()),
                #[cfg(feature = "clickhouse")]
                "hybrid" => trk_sql::SqlBackend::Hybrid(self.clickhouse_config()),
                #[cfg(feature = "duckdb-worker")]
                "duckdb" => trk_sql::SqlBackend::DuckDb { binary: self.duckdb_binary.clone() },
                _ => trk_sql::SqlBackend::DataFusion,
            };
            return trk_sql::SqlConfig { backend, ..trk_sql::SqlConfig::default() };
        }
        let _ = &self.duckdb_binary;
        trk_sql::SqlConfig::default()
    }
}

fn mib(bytes: u64) -> String {
    format!("{:.1} MiB", bytes as f64 / f64::from(1 << 20))
}

/// Returns the process exit code (`ExitCode::FAILURE` for completed checks that found problems).
async fn run(cli: Cli) -> Result<ExitCode> {
    match cli.command {
        Command::Serve { store, listen, token, web_dir, cors_origin, perfetto_url } => {
            let perfetto = perfetto_url.trim_end_matches('/').to_owned();
            let options = trk_server::Options {
                listen,
                token,
                web_dir,
                cors_origin,
                perfetto,
                sql: store.sql_config(),
                ..trk_server::Options::default()
            };
            trk_server::serve(store.config(), options).await?;
        }
        Command::Query(q) => {
            return Ok(if query::run(q).await? { ExitCode::SUCCESS } else { ExitCode::FAILURE });
        }
        Command::Watch(w) => return watch::run(w).await,
        Command::Mcp { store, project } => {
            if std::io::IsTerminal::is_terminal(&std::io::stdin()) {
                eprintln!("trk mcp talks JSON-RPC to an agent, not to a terminal; Ctrl-D ends it");
            }
            let done = trk_mcp::serve_with_sql(
                store.config(),
                store.sql_config(),
                project,
                tokio::io::stdin(),
                tokio::io::stdout(),
            )
            .await;
            done.map_err(|e| trk_core::Error::Unavailable(format!("the agent is gone: {e}")))?;
        }
        Command::Bench { what: Bench::SeedMarin { store, runs, steps } } => {
            let cfg = StoreConfig { background: false, ..store.config() };
            let (mode, data) = (cfg.mode, cfg.data.clone());
            let store = Store::open(cfg).await?;
            let s = seed::marin(&store, seed::SeedConfig { runs, steps }).await?;
            store.close().await?;
            say!(
                "seeded project '{}': {} runs, {:.1} M points, {} segments, {} in {:.2} s",
                seed::PROJECT,
                s.runs,
                s.rows as f64 / 1e6,
                s.segments,
                mib(s.bytes),
                s.took.as_secs_f64()
            );
            if s.replaced > 0 {
                say!("replaced the {} runs of the previous sample", s.replaced);
            }
            say!("next: trk serve --mode {} --data {}", mode.as_str(), data.display());
        }
        Command::Store { what: StoreCommand::Check { store, rounds } } => {
            return Ok(if check_store(&store, rounds).await? { ExitCode::SUCCESS } else { ExitCode::FAILURE });
        }
        Command::Store { what: StoreCommand::Gc { store, dry_run, grace } } => {
            if !dry_run {
                return Err(trk_core::Error::Unsupported("only `trk store gc --dry-run` exists so far".into()));
            }
            let store = Store::open(StoreConfig { read_only: true, ..store.config() }).await?;
            let g = store.garbage(Duration::from_secs(grace)).await?;
            for (kind, files) in [("retired", &g.retired), ("orphan", &g.orphans)] {
                files.iter().for_each(|f| say!("{kind}\t{}\t{}", f.bytes, f.path));
            }
            let bytes = g.retired.iter().chain(&g.orphans).map(|f| f.bytes).sum();
            say!(
                "{} files ({}) could be deleted, {} more are in their grace period, {} are live; nothing was deleted",
                g.retired.len() + g.orphans.len(),
                mib(bytes),
                g.in_grace,
                mib(g.live_bytes)
            );
        }
        Command::Store {
            what:
                StoreCommand::Copy {
                    from_mode,
                    from_data,
                    from_database_url,
                    from_database_schema,
                    to_mode,
                    to_data,
                    to_database_url,
                    to_database_schema,
                },
        } => {
            let mut src_cfg = StoreConfig {
                read_only: true,
                background: false,
                database_url: from_database_url,
                database_schema: from_database_schema,
                ..StoreConfig::new(from_mode, from_data)
            };
            let dst_cfg = StoreConfig {
                background: false,
                database_url: to_database_url,
                database_schema: to_database_schema,
                ..StoreConfig::new(to_mode, to_data)
            };
            src_cfg.read_only = true;
            let src = Store::open(src_cfg).await?;
            let dst = Store::open(dst_cfg).await?;
            let report = trk_store::copy_store(&src, &dst).await?;
            dst.close().await?;
            say!(
                "copied {} projects, {} runs, {} scalar points, {} fixed-count rows, {} events, {} traces, {} rollout steps",
                report.projects,
                report.runs,
                report.scalar_points,
                report.fixed_count_rows,
                report.events,
                report.traces,
                report.rollout_steps
            );
        }
        Command::Sync { spool_dir, server, token, finish, retry_rejected } => {
            let opts = trk_client::SyncOptions {
                mark_finished: finish,
                retry_rejected_metrics: retry_rejected,
                ..trk_client::SyncOptions::default()
            };
            let stats =
                trk_client::sync_spool_async_with_options(&spool_dir, server.as_deref(), token.as_deref(), opts)
                    .await
                    .map_err(|e| match e {
                        trk_client::ClientError::Invalid(m) => trk_core::Error::Invalid(m),
                        trk_client::ClientError::Locked(m) => trk_core::Error::Conflict(m),
                        trk_client::ClientError::Corrupt(m) => trk_core::Error::Corrupt(m),
                        trk_client::ClientError::Json(j) => trk_core::Error::Corrupt(format!(
                            "unreadable spool metadata in {}: {j}",
                            spool_dir.display()
                        )),
                        trk_client::ClientError::Io(io) if io.kind() == std::io::ErrorKind::NotFound => {
                            trk_core::Error::NotFound(format!("no spool at {}: {io}", spool_dir.display()))
                        }
                        trk_client::ClientError::Server { status: 400 | 422, message, .. } => {
                            trk_core::Error::Invalid(message)
                        }
                        trk_client::ClientError::Server { status: 401 | 403, message, .. } => {
                            trk_core::Error::Forbidden(message)
                        }
                        trk_client::ClientError::Server { status: 409, message, .. } => {
                            trk_core::Error::Conflict(message)
                        }
                        other => trk_core::Error::Unavailable(other.to_string()),
                    })?;
            let state = if stats.run_finished { ", run finished" } else { "" };
            let tail = if stats.truncated_tail_bytes > 0 {
                format!(", ignored {} torn tail bytes", stats.truncated_tail_bytes)
            } else {
                String::new()
            };
            let quarantined = if stats.quarantined_records > 0 || stats.dropped_points > 0 {
                format!(
                    ", dropped {} rejected points ({} quarantined records)",
                    stats.dropped_points, stats.quarantined_records
                )
            } else {
                String::new()
            };
            say!(
                "synced {}: {} records ({} points), {} duplicate batches, acked seq {}/{}{state}{tail}{quarantined}",
                spool_dir.display(),
                stats.uploaded_records,
                stats.uploaded_points,
                stats.duplicates,
                stats.acked_seq,
                stats.latest_seq,
            );
            if stats.quarantined_records > 0 || stats.dropped_points > 0 {
                if let Some(err) = stats.last_error {
                    eprintln!("trk: sync completed with rejected data: {err}");
                }
                return Ok(ExitCode::FAILURE);
            }
        }
    }
    Ok(ExitCode::SUCCESS)
}

async fn check_store(args: &StoreArgs, rounds: usize) -> Result<bool> {
    let cfg = args.config();
    let mut ok = true;
    // A cluster lives in its database and bucket, wherever this runs.
    let place = if cfg.mode == Mode::Cluster { "the cluster".into() } else { cfg.data.display().to_string() };
    let store = match Store::open(StoreConfig { read_only: true, ..cfg.clone() }).await {
        Err(trk_core::Error::NotFound(_)) => None,
        opened => Some(opened?),
    };
    if let Some(store) = store {
        let r = check::integrity(&store).await?;
        r.problems.iter().for_each(|p| say!("DAMAGED {p}"));
        ok = r.problems.is_empty();
        say!(
            "{place}: {} segments, {:.1} M rows, {}: {}",
            r.segments,
            r.rows as f64 / 1e6,
            mib(r.bytes),
            if ok { "every row, index and tile verified".into() } else { format!("{} damaged", r.problems.len()) }
        );
    } else {
        say!("{place} holds no store yet; checking the engine only");
    }
    if rounds > 0 {
        let compared = check::scratch(&cfg, rounds).await?;
        say!("mode {}: {compared} query results match the reference", cfg.mode.as_str());
    }
    Ok(ok)
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    let filter = tracing_subscriber::EnvFilter::try_from_env("TRK_LOG").unwrap_or_else(|_| "info,sqlx=warn".into());
    let color = std::io::IsTerminal::is_terminal(&std::io::stderr());
    tracing_subscriber::fmt()
        .with_ansi(color)
        .with_env_filter(filter)
        .with_target(false)
        .with_writer(std::io::stderr)
        .init();
    let runtime = match tokio::runtime::Builder::new_multi_thread().enable_all().build() {
        Ok(r) => r,
        Err(e) => {
            eprintln!("trk: cannot start: {e}");
            return ExitCode::FAILURE;
        }
    };
    match runtime.block_on(run(cli)) {
        Ok(code) => code,
        Err(e) => {
            eprintln!("trk: {e}");
            ExitCode::FAILURE
        }
    }
}
