//! `trk`: run the server, fill a store with sample data, query and check it.

use clap::{Args, Parser, Subcommand};
use std::{path::PathBuf, process::ExitCode, time::Duration};
use trk_core::Result;
use trk_store::{Mode, Store, StoreConfig, check, seed};

/// `println!` that does not panic when the reader, such as `head`, has seen enough.
macro_rules! say {
    ($($t:tt)*) => {{
        use std::io::Write;
        let _ = writeln!(std::io::stdout(), $($t)*);
    }};
}

mod query;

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
    },
    /// Ask a store with SQL, or check the health of a run. Reads only, also next to a running server.
    ///
    /// Exits with 1 if `health` finds an anomaly.
    Query(query::Query),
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
}

#[derive(Args)]
struct StoreArgs {
    /// `file` needs nothing else; `local` keeps the catalog in Postgres; `cluster` is not built yet.
    #[arg(long, env = "TRK_MODE", default_value = "local", value_parser = parse_mode)]
    mode: Mode,
    /// Data directory [default: ./data/<mode>].
    #[arg(long, env = "TRK_DATA")]
    data: Option<PathBuf>,
    #[arg(long, env = "TRK_DATABASE_URL", default_value = trk_store::DEFAULT_DATABASE_URL, hide_env_values = true)]
    database_url: String,
    /// Memory for rows that are not in a segment yet, in MiB.
    #[arg(long, env = "TRK_LIVE_RING_MIB", default_value_t = 1024, hide_short_help = true)]
    live_ring_mib: usize,
    /// Memory for decoded tiles, in MiB.
    #[arg(long, env = "TRK_CACHE_MIB", default_value_t = 512, hide_short_help = true)]
    cache_mib: u64,
}

fn parse_mode(s: &str) -> Result<Mode, String> {
    match s {
        "file" => Ok(Mode::File),
        "local" => Ok(Mode::Local),
        "cluster" => Ok(Mode::Cluster),
        _ => Err("expected file, local or cluster".into()),
    }
}

impl StoreArgs {
    fn config(&self) -> StoreConfig {
        let data = self.data.clone().unwrap_or_else(|| PathBuf::from("data").join(self.mode.as_str()));
        let mut cfg = StoreConfig { database_url: self.database_url.clone(), ..StoreConfig::new(self.mode, data) };
        cfg.engine.live_ring_bytes = self.live_ring_mib << 20;
        cfg.engine.tile_cache_bytes = self.cache_mib << 20;
        cfg
    }
}

fn mib(bytes: u64) -> String {
    format!("{:.1} MiB", bytes as f64 / f64::from(1 << 20))
}

/// `Ok(false)` is a completed check that found problems.
async fn run(cli: Cli) -> Result<bool> {
    match cli.command {
        Command::Serve { store, listen, token, web_dir, cors_origin } => {
            let options = trk_server::Options { listen, token, web_dir, cors_origin, ..trk_server::Options::default() };
            trk_server::serve(store.config(), options).await?;
        }
        Command::Query(q) => return query::run(q).await,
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
        Command::Store { what: StoreCommand::Check { store, rounds } } => return check_store(&store, rounds).await,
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
    }
    Ok(true)
}

async fn check_store(args: &StoreArgs, rounds: usize) -> Result<bool> {
    let cfg = args.config();
    let mut ok = true;
    if cfg.data.join("store.json").exists() {
        let store = Store::open(StoreConfig { read_only: true, ..cfg.clone() }).await?;
        let r = check::integrity(&store).await?;
        r.problems.iter().for_each(|p| say!("DAMAGED {p}"));
        ok = r.problems.is_empty();
        say!(
            "{}: {} segments, {:.1} M rows, {}: {}",
            cfg.data.display(),
            r.segments,
            r.rows as f64 / 1e6,
            mib(r.bytes),
            if ok { "every row, index and tile verified".into() } else { format!("{} damaged", r.problems.len()) }
        );
    } else {
        say!("{} holds no store yet; checking the engine only", cfg.data.display());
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
        Ok(true) => ExitCode::SUCCESS,
        Ok(false) => ExitCode::FAILURE,
        Err(e) => {
            eprintln!("trk: {e}");
            ExitCode::FAILURE
        }
    }
}
