//! The native HTTP API, optional client adapter and web UI share one store.

pub mod auth;
mod conn;
mod error;
mod guard;
mod metrics;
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

pub use auth::{AuthConfig, GoogleOAuthConfig};
pub use error::ApiError;

/// Largest request body: 2^20 samples fit with room to spare.
pub const MAX_BODY: usize = 16 << 20;
/// Largest profile or batch of rollouts: a step of some hundred thousand spans, as JSON.
pub const MAX_UPLOAD: usize = 128 << 20;

#[derive(Clone, Debug)]
pub struct Options {
    pub listen: SocketAddr,
    /// Optional dedicated internal scrape listener (e.g. `0.0.0.0:9090`), serving only `GET /metrics`.
    pub metrics_listen: Option<SocketAddr>,
    /// Also serve `GET /metrics` on the main `listen` port (obeying `token` bearer auth when set).
    pub expose_metrics_on_main: bool,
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
    /// Authentication, RBAC, and Google OAuth configuration.
    pub auth: AuthConfig,
}

/// The public Perfetto.
pub const PERFETTO: &str = "https://ui.perfetto.dev";

impl Default for Options {
    fn default() -> Self {
        Self {
            listen: SocketAddr::from(([127, 0, 0, 1], 8080)),
            metrics_listen: None,
            expose_metrics_on_main: false,
            token: None,
            web_dir: None,
            cors_origin: vec![],
            result_cache_bytes: 128 << 20,
            perfetto: PERFETTO.into(),
            sql: trk_sql::SqlConfig::default(),
            auth: AuthConfig::default(),
        }
    }
}

pub(crate) struct App {
    pub store: Arc<Store>,
    pub options: Options,
    pub auth: auth::AuthRuntime,
    pub queries: query::Queries,
    pub sql: Arc<dyn trk_sql::SqlEngine>,
    pub mcp: trk_mcp::HttpMcp,
    pub http_metrics: Arc<metrics::HttpMetrics>,
    pub live_ring_capacity_bytes: u64,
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
    build_app(store, options, tokio::sync::watch::channel(false).0).0
}

fn build_app(store: Arc<Store>, options: Options, draining: tokio::sync::watch::Sender<bool>) -> (Router, Shared) {
    let cores = std::thread::available_parallelism().map_or(8, |n| n.get());
    let web = options.web_dir.clone();
    let expose_metrics = options.expose_metrics_on_main;
    let cors = cors(&options);
    let result_cache_bytes = if store.cache_enabled() { options.result_cache_bytes } else { 0 };
    let live_ring_capacity_bytes = store.metrics.live_ring_bytes() as u64;
    let sql_engine = trk_sql::open(store.clone(), options.sql.clone()).unwrap_or_else(|e| {
        tracing::error!("falling back to DataFusion SQL engine: {e}");
        Arc::new(trk_sql::Sql::new(store.clone()))
    });
    let auth_runtime = auth::AuthRuntime::new(options.auth.clone(), options.token.as_deref());
    let state: Shared = Arc::new(App {
        queries: query::Queries::new(result_cache_bytes, cores.max(4)),
        sql: sql_engine.clone(),
        mcp: trk_mcp::HttpMcp::from_store_with_sql(store.clone(), sql_engine, None),
        http_metrics: Arc::new(metrics::HttpMetrics::new()),
        live_ring_capacity_bytes,
        ingest: Semaphore::new(1024),
        watch_slots: Arc::new(Semaphore::new(2048)),
        watch_clients: parking_lot::Mutex::default(),
        watch_stats: Arc::default(),
        draining,
        instance: format!("{}-{:x}", std::process::id(), trk_store::now_ms()),
        started: Instant::now(),
        auth: auth_runtime,
        store,
        options,
    });
    let api = routes::router(expose_metrics).layer(DefaultBodyLimit::max(MAX_BODY)).with_state(state.clone());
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
    let router = all
        .layer(middleware::from_fn_with_state(state.clone(), guard::check))
        .layer(middleware::from_fn_with_state(state.clone(), metrics::track))
        .layer(cors)
        .layer(middleware::map_response(isolate));
    (router, state)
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

struct ListenerHandle {
    stop: tokio::sync::oneshot::Sender<()>,
    cut: conn::Cut,
    task: tokio::task::JoinHandle<std::io::Result<()>>,
}

fn spawn_listener(listener: TcpListener, service: Router) -> ListenerHandle {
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
    ListenerHandle { stop, cut, task }
}

async fn finish_listener(handle: ListenerHandle) -> bool {
    let ListenerHandle { stop, cut, mut task } = handle;
    let _ = stop.send(());
    // Idle keep-alive connections or hung requests would hold a graceful shutdown open forever.
    let late = tokio::time::timeout(Duration::from_secs(5), &mut task).await.is_err();
    if late {
        cut.cut();
        if tokio::time::timeout(Duration::from_secs(1), &mut task).await.is_err() {
            task.abort();
            let _ = (&mut task).await;
        }
    }
    late
}

/// A server that accepts requests until [`Running::stop`].
pub struct Running {
    pub addr: SocketAddr,
    pub store: Arc<Store>,
    metrics_addr: Option<SocketAddr>,
    draining: tokio::sync::watch::Sender<bool>,
    main: ListenerHandle,
    metrics: Option<ListenerHandle>,
}

impl Running {
    /// Bound socket address of the dedicated `--metrics-listen` endpoint, when configured.
    pub fn metrics_addr(&self) -> Option<SocketAddr> {
        self.metrics_addr
    }

    /// Finishes open requests, seals every live tail and frees the data directory.
    ///
    /// Requests that take longer than five seconds are cut off. That is an error, although the store
    /// is closed like after any other stop: their clients got no answer and have to ask again. It is
    /// an error as well if something still uses the store, for then the directory stays locked.
    pub async fn stop(self) -> Result<()> {
        let Self { store, draining, main, metrics, .. } = self;
        // Tell open and late-arriving SSE watch streams to emit `draining` and close cleanly before
        // shutdown (`send_replace` updates the stored state even when 0 receivers exist yet).
        let _ = draining.send_replace(true);
        let late = match metrics {
            Some(m) => {
                let (late_main, late_metrics) = tokio::join!(finish_listener(main), finish_listener(m));
                late_main || late_metrics
            }
            None => finish_listener(main).await,
        };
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
    if !options.listen.ip().is_loopback() && !options.auth.is_enabled(&options.token) {
        return Err(Error::Invalid(format!(
            "{} is reachable from other machines; set --token (TRK_TOKEN), configure Google OAuth, or listen on 127.0.0.1",
            options.listen
        )));
    }
    if options.token.as_deref().is_some_and(|t| t.trim().len() < 16) {
        return Err(Error::invalid("the token must have at least 16 characters"));
    }
    options.auth.validate()?;
    let is_cluster = cfg.mode == trk_store::Mode::Cluster
        || cfg.backends.catalog == trk_store::CatalogBackend::PostgresCluster;
    if is_cluster
        && options.auth.is_enabled(&options.token)
        && options.auth.secret.is_none()
        && options.token.is_none()
        && options.auth.google.is_none()
    {
        return Err(Error::invalid(
            "cluster mode with --auth-required needs --auth-secret (TRK_AUTH_SECRET), --token, or Google OAuth so replicas share a signing key",
        ));
    }
    if cfg.mode == trk_store::Mode::Cluster
        && options.auth.is_enabled(&options.token)
        && options.auth.secret.is_none()
        && options.token.is_none()
        && options.auth.google.is_none()
    {
        return Err(Error::invalid(
            "cluster mode with --auth-required needs --auth-secret (TRK_AUTH_SECRET), --token, or Google OAuth",
        ));
    }
    if !routes::is_origin(&options.perfetto) {
        return Err(Error::Invalid(format!("'{}' is not an origin such as https://ui.perfetto.dev", options.perfetto)));
    }
    if let Some(dir) = options.web_dir.as_ref().filter(|d| !d.join("index.html").is_file()) {
        return Err(Error::Invalid(format!("{} has no index.html", dir.display())));
    }
    let failed = |e: std::io::Error| Error::Unavailable(format!("cannot listen on {}: {e}", options.listen));
    // The port(s) first: a second server should fail on them before it touches the store.
    let listener = TcpListener::bind(options.listen).await.map_err(failed)?;
    let addr = listener.local_addr().map_err(failed)?;
    let metrics_listener = match options.metrics_listen {
        Some(want) => {
            let failed_m = |e: std::io::Error| Error::Unavailable(format!("cannot listen on {want} for metrics: {e}"));
            let l = TcpListener::bind(want).await.map_err(failed_m)?;
            let bound = l.local_addr().map_err(failed_m)?;
            Some((l, bound))
        }
        None => None,
    };
    let metrics_addr = metrics_listener.as_ref().map(|(_, a)| *a);
    let store = Store::open(cfg).await?;
    let (draining, _) = tokio::sync::watch::channel(false);
    let resolved_options = Options { listen: addr, metrics_listen: metrics_addr, ..options };
    let (service, state) = build_app(store.clone(), resolved_options, draining.clone());
    let metrics = metrics_listener.map(|(m_listener, _)| spawn_listener(m_listener, metrics::router(state.clone())));
    drop(state);
    let main = spawn_listener(listener, service);
    Ok(Running { addr, store, metrics_addr, draining, main, metrics })
}

/// Serves until interrupted, then seals what is still in memory.
pub async fn serve(cfg: StoreConfig, options: Options) -> Result<()> {
    let (mode, data) = (cfg.mode, cfg.data.clone());
    let ui = options.web_dir.is_some();
    let server = start(cfg, options).await?;
    say(format_args!("trk is serving http://{} (mode {}, data {})", server.addr, mode.as_str(), data.display()));
    if let Some(m_addr) = server.metrics_addr() {
        say(format_args!("prometheus metrics listening on http://{m_addr}/metrics"));
    }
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
