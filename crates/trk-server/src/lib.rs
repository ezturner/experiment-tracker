//! The native HTTP API, optional client adapter and web UI share one store.

mod conn;
mod error;
mod guard;
mod query;
mod routes;
mod watch;

use axum::{
    Router,
    extract::DefaultBodyLimit,
    http::{HeaderName, HeaderValue, Method, header},
    middleware,
    serve::ListenerExt,
};
use std::{
    net::SocketAddr,
    path::PathBuf,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{net::TcpListener, sync::Semaphore};
use tower_http::{
    cors::{AllowOrigin, CorsLayer},
    services::{ServeDir, ServeFile},
};
use trk_core::{Error, Result, api::headers};
use trk_store::{Store, StoreConfig};

pub use error::ApiError;

/// Largest request body: 2^20 samples fit with room to spare.
pub const MAX_BODY: usize = 16 << 20;
/// Largest profile or batch of rollouts: a step of some hundred thousand spans, as JSON.
pub const MAX_UPLOAD: usize = 128 << 20;

#[derive(Clone, Debug)]
pub struct Options {
    pub listen: SocketAddr,
    /// Shared secret. Needed for anything but loopback.
    pub token: Option<String>,
    pub web_dir: Option<PathBuf>,
    /// Browser origins that may call the API. Empty allows `localhost` on any port.
    pub cors_origin: Vec<String>,
    /// Memory for finished query results.
    pub result_cache_bytes: u64,
    /// Origin of the Perfetto that opens profiles: the public one, or one of your own.
    pub perfetto: String,
    /// Pluggable SQL engine configuration (defaults to embedded DataFusion).
    pub sql: trk_sql::SqlConfig,
}

/// The public Perfetto.
pub const PERFETTO: &str = "https://ui.perfetto.dev";

impl Default for Options {
    fn default() -> Self {
        Self {
            listen: SocketAddr::from(([127, 0, 0, 1], 8080)),
            token: None,
            web_dir: None,
            cors_origin: vec![],
            result_cache_bytes: 128 << 20,
            perfetto: PERFETTO.into(),
            sql: trk_sql::SqlConfig::default(),
        }
    }
}

pub(crate) struct App {
    pub store: Arc<Store>,
    pub options: Options,
    pub queries: query::Queries,
    pub sql: Arc<dyn trk_sql::SqlEngine>,
    pub mcp: trk_mcp::HttpMcp,
    /// Ingest has its own admission pool, so slow queries never hold up a training job.
    pub ingest: Semaphore,
    /// Long-lived SSE control-plane watch streams have their own bounded pool.
    pub watch_slots: Arc<Semaphore>,
    pub watch_clients: parking_lot::Mutex<std::collections::HashMap<String, usize>>,
    pub watch_stats: Arc<watch::WatchStats>,
    pub draining: tokio::sync::watch::Sender<bool>,
    pub instance: String,
    pub started: Instant,
}

type Shared = Arc<App>;

/// The complete service for an open store.
pub fn app(store: Arc<Store>, options: Options) -> Router {
    app_with_drain(store, options, tokio::sync::watch::channel(false).0)
}

fn app_with_drain(store: Arc<Store>, options: Options, draining: tokio::sync::watch::Sender<bool>) -> Router {
    let cores = std::thread::available_parallelism().map_or(8, |n| n.get());
    let web = options.web_dir.clone();
    let cors = cors(&options);
    let result_cache_bytes = if store.cache_enabled() { options.result_cache_bytes } else { 0 };
    let sql_engine = trk_sql::open(store.clone(), options.sql.clone()).unwrap_or_else(|e| {
        tracing::error!("falling back to DataFusion SQL engine: {e}");
        Arc::new(trk_sql::Sql::new(store.clone()))
    });
    let state: Shared = Arc::new(App {
        queries: query::Queries::new(result_cache_bytes, cores.max(4)),
        sql: sql_engine.clone(),
        mcp: trk_mcp::HttpMcp::from_store_with_sql(store.clone(), sql_engine, None),
        ingest: Semaphore::new(1024),
        watch_slots: Arc::new(Semaphore::new(2048)),
        watch_clients: parking_lot::Mutex::default(),
        watch_stats: Arc::default(),
        draining,
        instance: format!("{}-{:x}", std::process::id(), trk_store::now_ms()),
        started: Instant::now(),
        store,
        options,
    });
    let api = routes::router().layer(DefaultBodyLimit::max(MAX_BODY)).with_state(state.clone());
    #[cfg(feature = "compat")]
    let api = api.merge(trk_compat::router(state.store.clone()));
    let all = match web {
        // Unknown paths get the page itself: the UI routes on the client.
        Some(dir) => {
            let page = ServeFile::new(dir.join("index.html"));
            api.fallback_service(ServeDir::new(dir).precompressed_br().precompressed_gzip().fallback(page))
        }
        None => api.fallback(routes::not_found),
    };
    all.layer(middleware::from_fn_with_state(state, guard::check)).layer(cors).layer(middleware::map_response(isolate))
}

/// Isolated pages get a 5 µs clock from the browser instead of a 100 µs one. The UI measures itself.
async fn isolate(mut response: axum::response::Response) -> axum::response::Response {
    let h = response.headers_mut();
    // The page that shows Perfetto cannot be isolated: a frame of another origin would not load.
    if !h.contains_key("cross-origin-opener-policy") {
        h.insert("cross-origin-opener-policy", HeaderValue::from_static("same-origin"));
        h.insert("cross-origin-embedder-policy", HeaderValue::from_static("require-corp"));
    }
    response
}

fn cors(options: &Options) -> CorsLayer {
    let allowed = options.cors_origin.clone();
    CorsLayer::new()
        .allow_origin(AllowOrigin::predicate(move |origin, _| guard::origin_allowed(&allowed, origin)))
        .allow_methods([Method::GET, Method::POST, Method::PUT, Method::PATCH, Method::DELETE])
        .allow_headers([
            header::AUTHORIZATION,
            header::CONTENT_TYPE,
            header::IF_MATCH,
            HeaderName::from_static(headers::COMPRESSION),
            HeaderName::from_static(headers::STORE_ID),
        ])
        .expose_headers(headers::ALL.map(HeaderName::from_static))
        .max_age(Duration::from_secs(600))
}

/// A server that accepts requests until [`Running::stop`].
pub struct Running {
    pub addr: SocketAddr,
    pub store: Arc<Store>,
    draining: tokio::sync::watch::Sender<bool>,
    stop: tokio::sync::oneshot::Sender<()>,
    cut: conn::Cut,
    task: tokio::task::JoinHandle<std::io::Result<()>>,
}

impl Running {
    /// Finishes open requests, seals every live tail and frees the data directory.
    ///
    /// Requests that take longer than five seconds are cut off. That is an error, although the store
    /// is closed like after any other stop: their clients got no answer and have to ask again. It is
    /// an error as well if something still uses the store, for then the directory stays locked.
    pub async fn stop(self) -> Result<()> {
        let Self { store, draining, stop, cut, mut task, .. } = self;
        // Tell open SSE watch streams to emit `draining` and close cleanly before shutdown.
        let _ = draining.send(true);
        let _ = stop.send(());
        // Idle keep-alive connections would hold a graceful shutdown open forever.
        let late = tokio::time::timeout(Duration::from_secs(5), &mut task).await.is_err();
        if late {
            cut.cut();
            if tokio::time::timeout(Duration::from_secs(1), &mut task).await.is_err() {
                task.abort();
            }
        }
        store.close().await?;
        // A query or compaction that is under way lets go of the store when it is done.
        for _ in 0..500 {
            if Arc::strong_count(&store) == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        if Arc::strong_count(&store) > 1 {
            return Err(Error::Unavailable("the store is closed but still in use; its directory stays locked".into()));
        }
        if late {
            return Err(Error::Unavailable("requests that did not finish in time were cut off".into()));
        }
        Ok(())
    }
}

pub async fn start(cfg: StoreConfig, options: Options) -> Result<Running> {
    if !options.listen.ip().is_loopback() && options.token.is_none() {
        return Err(Error::Invalid(format!(
            "{} is reachable from other machines; set --token (TRK_TOKEN) or listen on 127.0.0.1",
            options.listen
        )));
    }
    if options.token.as_deref().is_some_and(|t| t.trim().len() < 16) {
        return Err(Error::invalid("the token must have at least 16 characters"));
    }
    if !routes::is_origin(&options.perfetto) {
        return Err(Error::Invalid(format!("'{}' is not an origin such as https://ui.perfetto.dev", options.perfetto)));
    }
    if let Some(dir) = options.web_dir.as_ref().filter(|d| !d.join("index.html").is_file()) {
        return Err(Error::Invalid(format!("{} has no index.html", dir.display())));
    }
    let failed = |e: std::io::Error| Error::Unavailable(format!("cannot listen on {}: {e}", options.listen));
    // The port first: a second server should fail on it before it touches the store.
    let listener = TcpListener::bind(options.listen).await.map_err(failed)?;
    let addr = listener.local_addr().map_err(failed)?;
    let store = Store::open(cfg).await?;
    let (draining, _) = tokio::sync::watch::channel(false);
    let service = app_with_drain(store.clone(), Options { listen: addr, ..options }, draining.clone());
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let listener = listener.tap_io(|tcp| {
        // Small responses must not wait for more data.
        let _ = tcp.set_nodelay(true);
    });
    let (listener, cut) = conn::Cuttable::new(listener);
    let task = tokio::spawn(async move {
        let stopped = async move {
            let _ = stopped.await;
        };
        axum::serve(listener, service.into_make_service_with_connect_info::<conn::PeerAddr>())
            .with_graceful_shutdown(stopped)
            .await
    });
    Ok(Running { addr, store, draining, stop, cut, task })
}

/// Serves until interrupted, then seals what is still in memory.
pub async fn serve(cfg: StoreConfig, options: Options) -> Result<()> {
    let (mode, data) = (cfg.mode, cfg.data.clone());
    let ui = options.web_dir.is_some();
    let server = start(cfg, options).await?;
    say(format_args!("trk is serving http://{} (mode {}, data {})", server.addr, mode.as_str(), data.display()));
    if !ui {
        say(format_args!("no --web-dir given: API only"));
    }
    interrupted().await;
    say(format_args!("stopping: sealing live data"));
    server.stop().await
}

/// Whoever started the server may have closed its output since; that must not stop it.
fn say(line: std::fmt::Arguments<'_>) {
    use std::io::Write;
    let _ = writeln!(std::io::stdout(), "{line}");
}

async fn interrupted() {
    let int = tokio::signal::ctrl_c();
    match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
        Ok(mut term) => tokio::select! { _ = int => {}, _ = term.recv() => {} },
        Err(_) => drop(int.await),
    }
}

pub(crate) fn header(v: impl ToString) -> HeaderValue {
    HeaderValue::from_str(&v.to_string()).unwrap_or(HeaderValue::from_static(""))
}
