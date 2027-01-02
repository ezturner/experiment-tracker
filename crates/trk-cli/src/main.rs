//! `trk`: run the server, fill a store with sample data, query and check it.

use clap::{Args, Parser, Subcommand};
use std::{path::PathBuf, process::ExitCode, time::Duration};
use trk_core::Result;
use trk_store::{
    BlobBackend, CatalogBackend, Mode, NvmeCacheConfig, Store, StoreConfig, check,
    cluster::{AzureConfig, GcsConfig, S3Config},
    seed,
};

/// `println!` that does not panic when the reader, such as `head`, has seen enough.
macro_rules! say {
    ($($t:tt)*) => {{
        use std::io::Write;
        let _ = writeln!(std::io::stdout(), $($t)*);
    }};
}

mod import;
mod query;
mod wandb;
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
        /// Anything but a loopback address needs --token, Google OAuth, or --auth-required.
        #[arg(long, env = "TRK_LISTEN", default_value = "127.0.0.1:8080")]
        listen: std::net::SocketAddr,
        /// Dedicated internal Prometheus scrape listener (serves only `GET /metrics`).
        #[arg(long, env = "TRK_METRICS_LISTEN")]
        metrics_listen: Option<std::net::SocketAddr>,
        /// Also expose `GET /metrics` on the main `--listen` port (requires admin auth when auth is enabled).
        #[arg(
            long,
            env = "TRK_METRICS",
            action = clap::ArgAction::SetTrue,
            value_parser = clap::builder::BoolishValueParser::new()
        )]
        expose_metrics: bool,
        /// Require the given static admin token in the HTTP Authorization header.
        #[arg(long, env = "TRK_TOKEN", hide_env_values = true)]
        token: Option<String>,
        /// Require authentication (API keys / sessions / OAuth) even on loopback without --token.
        #[arg(long, env = "TRK_AUTH_REQUIRED")]
        auth_required: bool,
        /// Shared secret for signing OAuth state cookies and blob upload tokens across cluster replicas.
        #[arg(long, env = "TRK_AUTH_SECRET", hide_env_values = true)]
        auth_secret: Option<String>,
        /// Canonical external server origin (e.g. https://trk.example.com) for OAuth callbacks & cookies.
        #[arg(long, env = "TRK_PUBLIC_URL")]
        public_url: Option<String>,
        /// Default role for newly provisioned OAuth users (none, viewer, writer).
        #[arg(long, env = "TRK_AUTH_DEFAULT_ROLE", default_value = "viewer")]
        auth_default_role: String,
        /// Interactive session lifetime in seconds.
        #[arg(long, env = "TRK_AUTH_SESSION_TTL_SECS", default_value_t = 7 * 24 * 3600)]
        auth_session_ttl_secs: u64,
        /// Override `Secure` attribute on auth cookies (defaults to auto-detect from HTTPS / public URL).
        #[arg(long, env = "TRK_AUTH_COOKIE_SECURE")]
        auth_cookie_secure: Option<bool>,
        /// Google OAuth 2.0 Client ID (enables Sign in with Google when paired with --google-client-secret).
        #[arg(long, env = "TRK_GOOGLE_CLIENT_ID")]
        google_client_id: Option<String>,
        /// Google OAuth 2.0 Client Secret.
        #[arg(long, env = "TRK_GOOGLE_CLIENT_SECRET", hide_env_values = true)]
        google_client_secret: Option<String>,
        /// Explicit Google OAuth callback URL (defaults to <public-url>/v1/auth/google/callback).
        #[arg(long, env = "TRK_GOOGLE_REDIRECT_URI")]
        google_redirect_uri: Option<String>,
        /// Comma-separated allowed Google email domains (e.g. company.com,lab.org).
        #[arg(long, env = "TRK_GOOGLE_ALLOWED_DOMAINS", value_delimiter = ',')]
        google_allowed_domains: Vec<String>,
        /// Comma-separated allowed Google email addresses.
        #[arg(long, env = "TRK_GOOGLE_ALLOWED_EMAILS", value_delimiter = ',')]
        google_allowed_emails: Vec<String>,
        /// Comma-separated Google emails automatically promoted to system admin on sign-in.
        #[arg(long, env = "TRK_GOOGLE_ADMIN_EMAILS", value_delimiter = ',')]
        google_admin_emails: Vec<String>,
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
    /// Manage users, roles, and API keys directly in a store.
    Auth {
        #[command(subcommand)]
        what: AuthCommand,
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
    /// Import external experiment data (W&B Parquet exports, Marin datasets).
    Import {
        #[command(subcommand)]
        what: ImportCommand,
    },
    /// Import real GPU profiler traces (torch.profiler/kineto, JAX/XLA xprof, TraceML, nsys stats) into a run.
    ImportTrace(import::ImportTrace),
}

#[derive(Subcommand)]
enum AuthCommand {
    /// Create a user (or pre-provision an email before first Google sign-in).
    CreateUser {
        #[command(flatten)]
        store: StoreArgs,
        #[arg(long)]
        email: String,
        #[arg(long)]
        name: Option<String>,
        #[arg(long, default_value = "viewer")]
        role: String,
    },
    /// Update a user's global role or grant a per-project role.
    SetRole {
        #[command(flatten)]
        store: StoreArgs,
        #[arg(long)]
        email: String,
        #[arg(long)]
        role: String,
        /// Optional project slug; omits to set global role.
        #[arg(long)]
        project: Option<String>,
    },
    /// Mint a scoped API key for a user (prints the secret once).
    CreateKey {
        #[command(flatten)]
        store: StoreArgs,
        #[arg(long)]
        email: String,
        #[arg(long)]
        name: String,
        #[arg(long, default_value = "writer")]
        role: String,
        /// Optional comma-separated list of project slugs this key may access.
        #[arg(long, value_delimiter = ',')]
        projects: Vec<String>,
        /// Optional expiration in days.
        #[arg(long)]
        expires_days: Option<u64>,
    },
    /// List users in the store.
    ListUsers {
        #[command(flatten)]
        store: StoreArgs,
    },
}

#[derive(Subcommand)]
enum ImportCommand {
    /// Import W&B `wandb-history` / `wandb-events` Parquet files, metadata JSON, and catalog JSONL.
    WandbParquet(wandb::WandbParquet),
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
        #[arg(long)]
        from_catalog: Option<String>,
        #[arg(long)]
        from_sqlite_path: Option<PathBuf>,
        #[arg(long)]
        from_blobs: Option<String>,
        #[arg(long, value_parser = parse_mode)]
        to_mode: Mode,
        #[arg(long)]
        to_data: PathBuf,
        #[arg(long, default_value = trk_store::DEFAULT_DATABASE_URL)]
        to_database_url: String,
        #[arg(long)]
        to_database_schema: Option<String>,
        #[arg(long)]
        to_catalog: Option<String>,
        #[arg(long)]
        to_sqlite_path: Option<PathBuf>,
        #[arg(long)]
        to_blobs: Option<String>,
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
    /// Memory for in-flight WAL write batches before returning Busy, in MiB.
    #[arg(long, env = "TRK_WAL_QUEUE_MIB", default_value_t = 64, hide_short_help = true)]
    wal_queue_mib: usize,
    /// Memory for decoded tiles, in MiB.
    #[arg(long, env = "TRK_CACHE_MIB", default_value_t = 512, hide_short_help = true)]
    cache_mib: u64,
    /// SQL query engine (`datafusion`).
    #[arg(long, env = "TRK_SQL_BACKEND", hide_short_help = true)]
    sql_backend: Option<String>,
    /// Disable all in-memory query, tile, metadata and table caches.
    #[arg(long, env = "TRK_NO_CACHE")]
    no_cache: bool,
}

fn parse_mode(s: &str) -> Result<Mode, String> {
    Mode::parse(s).ok_or_else(|| "expected file, sqlite, local or cluster".into())
}

fn parse_catalog_backend(raw: &str, sqlite_path: Option<PathBuf>) -> Result<CatalogBackend> {
    match raw {
        "file" => Ok(CatalogBackend::File),
        "sqlite" => Ok(CatalogBackend::Sqlite { path: sqlite_path }),
        "postgres" => Ok(CatalogBackend::Postgres),
        "postgres-cluster" | "cluster" => Ok(CatalogBackend::PostgresCluster),
        other => Err(trk_core::Error::Invalid(format!(
            "unknown --catalog '{other}'; expected file, sqlite, postgres, or postgres-cluster"
        ))),
    }
}

fn parse_blob_backend(raw: &str, s3: S3Config) -> Result<BlobBackend> {
    match raw {
        "local" => Ok(BlobBackend::Local),
        "s3" => Ok(BlobBackend::S3(s3)),
        "gcs" => Ok(BlobBackend::Gcs(GcsConfig::from_env())),
        "azure" => Ok(BlobBackend::Azure(AzureConfig::from_env())),
        other => Err(trk_core::Error::Invalid(format!("unknown --blobs '{other}'; expected local, s3, gcs, or azure"))),
    }
}

impl StoreArgs {
    fn config(&self) -> Result<StoreConfig> {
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
            cfg.backends.catalog = parse_catalog_backend(cat, self.sqlite_path.clone())?;
        } else if let Some(path) = &self.sqlite_path
            && matches!(cfg.backends.catalog, CatalogBackend::Sqlite { .. })
        {
            cfg.backends.catalog = CatalogBackend::Sqlite { path: Some(path.clone()) };
        }
        if let Some(blobs) = &self.blobs {
            cfg.backends.blobs = parse_blob_backend(blobs, s3)?;
        } else if matches!(cfg.backends.blobs, BlobBackend::S3(_)) {
            cfg.backends.blobs = BlobBackend::S3(s3);
        }
        if let Some(dir) = &self.nvme_cache_dir {
            cfg.backends.nvme_cache = Some(NvmeCacheConfig { dir: dir.clone(), max_bytes: self.nvme_cache_mib << 20 });
        }
        cfg.engine.live_ring_bytes = self.live_ring_mib << 20;
        cfg.engine.wal_queue_bytes = self.wal_queue_mib.max(1) << 20;
        cfg.cache = !self.no_cache;
        cfg.engine.tile_cache_bytes = if self.no_cache { 0 } else { self.cache_mib << 20 };
        Ok(cfg)
    }

    pub(crate) fn sql_config(&self) -> Result<trk_sql::SqlConfig> {
        if let Some(raw) = &self.sql_backend
            && !raw.eq_ignore_ascii_case("datafusion")
        {
            return Err(trk_core::Error::Invalid(format!("unknown --sql-backend '{raw}'; expected datafusion")));
        }
        Ok(trk_sql::SqlConfig::default())
    }
}

fn mib(bytes: u64) -> String {
    format!("{:.1} MiB", bytes as f64 / f64::from(1 << 20))
}

/// Returns the process exit code (`ExitCode::FAILURE` for completed checks that found problems).
async fn run(cli: Cli) -> Result<ExitCode> {
    match cli.command {
        Command::Serve {
            store,
            listen,
            metrics_listen,
            expose_metrics,
            token,
            auth_required,
            auth_secret,
            public_url,
            auth_default_role,
            auth_session_ttl_secs,
            auth_cookie_secure,
            google_client_id,
            google_client_secret,
            google_redirect_uri,
            google_allowed_domains,
            google_allowed_emails,
            google_admin_emails,
            web_dir,
            cors_origin,
            perfetto_url,
        } => {
            let perfetto = perfetto_url.trim_end_matches('/').to_owned();
            let default_role = trk_core::auth::Role::parse(&auth_default_role)?;
            let google = match (google_client_id, google_client_secret) {
                (Some(client_id), Some(client_secret)) => Some(trk_server::GoogleOAuthConfig {
                    redirect_uri: google_redirect_uri,
                    allowed_domains: google_allowed_domains.into_iter().filter(|s| !s.trim().is_empty()).collect(),
                    allowed_emails: google_allowed_emails.into_iter().filter(|s| !s.trim().is_empty()).collect(),
                    admin_emails: google_admin_emails.into_iter().filter(|s| !s.trim().is_empty()).collect(),
                    ..trk_server::GoogleOAuthConfig::new(client_id, client_secret)
                }),
                (Some(_), None) => {
                    return Err(trk_core::Error::invalid(
                        "--google-client-id requires --google-client-secret (TRK_GOOGLE_CLIENT_SECRET)",
                    ));
                }
                (None, Some(_)) => {
                    return Err(trk_core::Error::invalid(
                        "--google-client-secret requires --google-client-id (TRK_GOOGLE_CLIENT_ID)",
                    ));
                }
                (None, None) => None,
            };
            let auth = trk_server::AuthConfig {
                required: auth_required,
                google,
                public_url: public_url.map(|u| u.trim_end_matches('/').to_owned()),
                secret: auth_secret,
                default_role,
                session_ttl_secs: auth_session_ttl_secs,
                cookie_secure: auth_cookie_secure,
            };
            let mut options = trk_server::Options {
                listen,
                metrics_listen,
                expose_metrics_on_main: expose_metrics,
                token,
                web_dir,
                cors_origin,
                perfetto,
                sql: store.sql_config()?,
                auth,
                ..trk_server::Options::default()
            };
            if store.no_cache {
                options.result_cache_bytes = 0;
            }
            trk_server::serve(store.config()?, options).await?;
        }
        Command::Auth { what } => match what {
            AuthCommand::CreateUser { store, email, name, role } => {
                let role = trk_core::auth::Role::parse(&role)?;
                let cfg = StoreConfig { background: false, ..store.config()? };
                let st = Store::open(cfg).await?;
                let user = st
                    .runs
                    .create_user(&trk_core::auth::CreateUserRequest { email, name, role, disabled: false })
                    .await?;
                st.close().await?;
                say!("created user #{} {} (role={})", user.id, user.email, user.role);
            }
            AuthCommand::SetRole { store, email, role, project } => {
                let role = trk_core::auth::Role::parse(&role)?;
                let cfg = StoreConfig { background: false, ..store.config()? };
                let st = Store::open(cfg).await?;
                let user = st
                    .runs
                    .get_user_by_email(&email)
                    .await?
                    .ok_or_else(|| trk_core::Error::NotFound(format!("user '{email}' not found")))?;
                if let Some(proj) = project {
                    let m = st.runs.set_project_member(&proj, user.id, role).await?;
                    say!("set {} role on project '{}' to {}", user.email, m.project, m.role);
                } else {
                    let updated = st
                        .runs
                        .patch_user(
                            user.id,
                            &trk_core::auth::PatchUserRequest { role: Some(role), ..Default::default() },
                        )
                        .await?;
                    say!("set {} global role to {}", updated.email, updated.role);
                }
                st.close().await?;
            }
            AuthCommand::CreateKey { store, email, name, role, projects, expires_days } => {
                let role = trk_core::auth::Role::parse(&role)?;
                let projects: Vec<String> = projects.into_iter().filter(|s| !s.trim().is_empty()).collect();
                let cfg = StoreConfig { background: false, ..store.config()? };
                let st = Store::open(cfg).await?;
                let user = st
                    .runs
                    .get_user_by_email(&email)
                    .await?
                    .ok_or_else(|| trk_core::Error::NotFound(format!("user '{email}' not found")))?;
                if user.disabled {
                    return Err(trk_core::Error::Forbidden(format!(
                        "cannot create API key for disabled user '{}'",
                        user.email
                    )));
                }
                let (raw, prefix, key_hash) = trk_server::auth::mint_api_key()?;
                let now = trk_store::now_ms();
                let expires_at = expires_days
                    .map(|days| {
                        let secs = days
                            .checked_mul(86_400)
                            .ok_or_else(|| trk_core::Error::Invalid("API key expiration overflow".into()))?;
                        trk_core::auth::compute_api_key_expiry(now, secs)
                    })
                    .transpose()?;
                let rec = st
                    .runs
                    .create_api_key(&trk_core::auth::ApiKeyRecord {
                        id: trk_core::auth::ApiKeyId(0),
                        user_id: user.id,
                        name,
                        prefix,
                        key_hash,
                        role,
                        projects,
                        created_at: now,
                        expires_at,
                        last_used_at: None,
                        revoked_at: None,
                    })
                    .await?;
                st.close().await?;
                say!(
                    "created api key #{} '{}' ({}…) for {} (role={})",
                    rec.id,
                    rec.name,
                    rec.prefix,
                    user.email,
                    rec.role
                );
                say!("{raw}");
            }
            AuthCommand::ListUsers { store } => {
                let cfg = StoreConfig { read_only: true, background: false, ..store.config()? };
                let st = Store::open(cfg).await?;
                let users = st.runs.list_users().await?;
                for u in users {
                    let state = if u.disabled { "disabled" } else { "active" };
                    say!("{}\t{}\t{}\t{}\t{}", u.id, u.email, u.role, u.provider, state);
                }
            }
        },
        Command::Query(q) => {
            return Ok(if query::run(q).await? { ExitCode::SUCCESS } else { ExitCode::FAILURE });
        }
        Command::Import { what: ImportCommand::WandbParquet(args) } => {
            return Ok(if wandb::run(args).await? { ExitCode::SUCCESS } else { ExitCode::FAILURE });
        }
        Command::Watch(w) => return watch::run(w).await,
        Command::ImportTrace(args) => {
            return Ok(if import::run(args).await? { ExitCode::SUCCESS } else { ExitCode::FAILURE });
        }
        Command::Mcp { store, project } => {
            if std::io::IsTerminal::is_terminal(&std::io::stdin()) {
                eprintln!("trk mcp talks JSON-RPC to an agent, not to a terminal; Ctrl-D ends it");
            }
            let done = trk_mcp::serve_with_sql(
                store.config()?,
                store.sql_config()?,
                project,
                tokio::io::stdin(),
                tokio::io::stdout(),
            )
            .await;
            done.map_err(|e| trk_core::Error::Unavailable(format!("the agent is gone: {e}")))?;
        }
        Command::Bench { what: Bench::SeedMarin { store, runs, steps } } => {
            let cfg = StoreConfig { background: false, ..store.config()? };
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
            let store = Store::open(StoreConfig { read_only: true, ..store.config()? }).await?;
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
                    from_catalog,
                    from_sqlite_path,
                    from_blobs,
                    to_mode,
                    to_data,
                    to_database_url,
                    to_database_schema,
                    to_catalog,
                    to_sqlite_path,
                    to_blobs,
                },
        } => {
            let mut src_cfg = StoreConfig {
                read_only: true,
                background: false,
                database_url: from_database_url,
                database_schema: from_database_schema,
                ..StoreConfig::new(from_mode, from_data)
            };
            if let Some(cat) = from_catalog {
                src_cfg.backends.catalog = parse_catalog_backend(&cat, from_sqlite_path)?;
            } else if let Some(path) = from_sqlite_path
                && matches!(src_cfg.backends.catalog, CatalogBackend::Sqlite { .. })
            {
                src_cfg.backends.catalog = CatalogBackend::Sqlite { path: Some(path) };
            }
            if let Some(blobs) = from_blobs {
                src_cfg.backends.blobs = parse_blob_backend(&blobs, src_cfg.s3.clone())?;
            }
            let mut dst_cfg = StoreConfig {
                background: false,
                database_url: to_database_url,
                database_schema: to_database_schema,
                ..StoreConfig::new(to_mode, to_data)
            };
            if let Some(cat) = to_catalog {
                dst_cfg.backends.catalog = parse_catalog_backend(&cat, to_sqlite_path)?;
            } else if let Some(path) = to_sqlite_path
                && matches!(dst_cfg.backends.catalog, CatalogBackend::Sqlite { .. })
            {
                dst_cfg.backends.catalog = CatalogBackend::Sqlite { path: Some(path) };
            }
            if let Some(blobs) = to_blobs {
                dst_cfg.backends.blobs = parse_blob_backend(&blobs, dst_cfg.s3.clone())?;
            }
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
    let cfg = args.config()?;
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
            "{place}: {} segments, {:.1} M rows, {} profile and rollout files, {}: {}",
            r.segments,
            r.rows as f64 / 1e6,
            r.tables,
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

#[cfg(test)]
mod tests {
    use super::*;
    use clap::builder::TypedValueParser as _;
    use clap::{Args, Command as ClapCommand, CommandFactory, Parser};
    use std::collections::HashSet;

    /// Unconditional CLI conflict check that runs even when `clap_builder` is built
    /// with `debug-assertions = false` (e.g. `--profile ci` or `--release`).
    fn assert_no_clap_conflicts(
        cmd: &ClapCommand,
        path: &str,
        inherited_ids: &HashSet<String>,
        inherited_longs: &HashSet<String>,
        inherited_shorts: &HashSet<char>,
    ) {
        let mut ids = inherited_ids.clone();
        let mut longs = inherited_longs.clone();
        let mut shorts = inherited_shorts.clone();
        let mut next_inherited_ids = inherited_ids.clone();
        let mut next_inherited_longs = inherited_longs.clone();
        let mut next_inherited_shorts = inherited_shorts.clone();

        for arg in cmd.get_arguments() {
            let is_global = arg.is_global_set();
            let id = arg.get_id().as_str();
            assert!(ids.insert(id.to_owned()), "duplicate clap arg id `{id}` in `{path}`");
            if is_global {
                next_inherited_ids.insert(id.to_owned());
            }

            let arg_longs = arg.get_long().into_iter().chain(arg.get_all_aliases().into_iter().flatten());
            for long in arg_longs {
                assert!(longs.insert(long.to_owned()), "duplicate clap flag `--{long}` in `{path}`");
                if is_global {
                    next_inherited_longs.insert(long.to_owned());
                }
            }

            let arg_shorts = arg.get_short().into_iter().chain(arg.get_all_short_aliases().into_iter().flatten());
            for short in arg_shorts {
                assert!(shorts.insert(short), "duplicate clap flag `-{short}` in `{path}`");
                if is_global {
                    next_inherited_shorts.insert(short);
                }
            }
        }

        let mut sub_names = HashSet::new();
        for sub in cmd.get_subcommands() {
            for name in std::iter::once(sub.get_name()).chain(sub.get_all_aliases()) {
                assert!(sub_names.insert(name.to_owned()), "duplicate clap subcommand `{name}` in `{path}`");
            }
            let sub_path = format!("{path} {}", sub.get_name());
            assert_no_clap_conflicts(
                sub,
                &sub_path,
                &next_inherited_ids,
                &next_inherited_longs,
                &next_inherited_shorts,
            );
        }
    }

    #[test]
    fn cli_definition_has_no_clap_conflicts() {
        let cmd = Cli::command();
        let empty = HashSet::new();
        assert_no_clap_conflicts(&cmd, cmd.get_name(), &empty, &empty, &HashSet::new());
        cmd.debug_assert();
    }

    #[test]
    #[should_panic(expected = "duplicate clap")]
    fn clap_conflict_check_catches_duplicate_flattened_long_flag() {
        #[derive(Args)]
        #[allow(dead_code)]
        struct Shared {
            #[arg(long)]
            catalog: Option<String>,
        }

        #[derive(Parser)]
        #[allow(dead_code)]
        struct Colliding {
            #[arg(long)]
            catalog: Option<String>,
            #[command(flatten)]
            shared: Shared,
        }

        let cmd = Colliding::command();
        let empty = HashSet::new();
        assert_no_clap_conflicts(&cmd, cmd.get_name(), &empty, &empty, &HashSet::new());
    }

    #[test]
    fn serve_parses_metrics_listen_and_boolish_expose_metrics() {
        let cli = Cli::try_parse_from([
            "trk",
            "serve",
            "--mode",
            "file",
            "--metrics-listen",
            "127.0.0.1:9090",
            "--expose-metrics",
        ])
        .expect("parse serve flags");
        match cli.command {
            Command::Serve { metrics_listen, expose_metrics, .. } => {
                assert_eq!(metrics_listen, Some("127.0.0.1:9090".parse().unwrap()));
                assert!(expose_metrics);
            }
            _ => panic!("expected Command::Serve"),
        }

        let default_cli = Cli::try_parse_from(["trk", "serve", "--mode", "file"]).expect("parse defaults");
        match default_cli.command {
            Command::Serve { metrics_listen, expose_metrics, .. } => {
                assert_eq!(metrics_listen, None);
                assert!(!expose_metrics);
            }
            _ => panic!("expected Command::Serve"),
        }

        // Verify BoolishValueParser accepts TRK_METRICS=1 / true / 0 / false conventions.
        let cmd = ClapCommand::new("trk");
        let parser = clap::builder::BoolishValueParser::new();
        for truthy in ["1", "true", "TRUE", "yes", "on"] {
            assert!(parser.parse_ref(&cmd, None, std::ffi::OsStr::new(truthy)).unwrap(), "{truthy}");
        }
        for falsy in ["0", "false", "FALSE", "no", "off"] {
            assert!(!parser.parse_ref(&cmd, None, std::ffi::OsStr::new(falsy)).unwrap(), "{falsy}");
        }
    }
}
