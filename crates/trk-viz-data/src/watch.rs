//! Cross-platform control-plane SSE watcher (`POST /v1/watch`) for native and `wasm32`.
//!
//! Runs off the UI thread (Tokio task on native, `fetch()` + `ReadableStream` on WASM), feeds
//! bytes through [`trk_core::watch::SseParser`], delivers decoded [`WatchEvent`]s over an `mpsc`
//! channel, and calls `wake()` so idle windows repaint immediately.

#[cfg(any(feature = "http", all(feature = "directory", not(target_arch = "wasm32"))))]
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
#[cfg(feature = "http")]
use std::sync::{Arc, mpsc};
#[cfg(feature = "http")]
use trk_core::watch::{WatchEvent, WatchRequest};

/// Health of the live control-plane transport.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum LiveStatus {
    /// No active live subscription (e.g. pinned snapshot, sweep, or disabled in headless tests).
    #[default]
    Inactive,
    /// Opening initial `POST /v1/watch` stream.
    Connecting,
    /// Receiving live control-plane events (`SSE` over HTTP or incremental WAL tail in `--dir`).
    Live,
    /// Transient disconnect; backing off and reconnecting.
    Reconnecting,
    /// Server or proxy does not support `/v1/watch`; `Session` uses HTTP polling fallback.
    PollingFallback,
}

impl LiveStatus {
    #[cfg(any(feature = "http", all(feature = "directory", not(target_arch = "wasm32"))))]
    fn as_u8(self) -> u8 {
        match self {
            Self::Inactive => 0,
            Self::Connecting => 1,
            Self::Live => 2,
            Self::Reconnecting => 3,
            Self::PollingFallback => 4,
        }
    }

    #[cfg(any(feature = "http", all(feature = "directory", not(target_arch = "wasm32"))))]
    fn from_u8(v: u8) -> Self {
        match v {
            1 => Self::Connecting,
            2 => Self::Live,
            3 => Self::Reconnecting,
            4 => Self::PollingFallback,
            _ => Self::Inactive,
        }
    }

    pub fn label(self) -> &'static str {
        match self {
            Self::Inactive => "idle",
            Self::Connecting => "connecting",
            Self::Live => "live",
            Self::Reconnecting => "reconnecting",
            Self::PollingFallback => "poll",
        }
    }
}

#[cfg(any(feature = "http", all(feature = "directory", not(target_arch = "wasm32"))))]
pub(crate) struct SharedStatus {
    code: AtomicU8,
    pub(crate) paused: AtomicBool,
    pub(crate) disabled: AtomicBool,
}

#[cfg(any(feature = "http", all(feature = "directory", not(target_arch = "wasm32"))))]
impl Default for SharedStatus {
    fn default() -> Self {
        Self { code: AtomicU8::new(0), paused: AtomicBool::new(false), disabled: AtomicBool::new(false) }
    }
}

#[cfg(any(feature = "http", all(feature = "directory", not(target_arch = "wasm32"))))]
impl SharedStatus {
    pub fn get(&self) -> LiveStatus {
        LiveStatus::from_u8(self.code.load(Ordering::Relaxed))
    }
    pub fn set(&self, s: LiveStatus) {
        self.code.store(s.as_u8(), Ordering::Relaxed);
    }
    pub fn is_paused(&self) -> bool {
        self.paused.load(Ordering::Relaxed)
    }
    pub fn is_disabled(&self) -> bool {
        self.disabled.load(Ordering::Relaxed)
    }
}

/// Idle timeout before reconnecting a silent SSE stream (server emits `: keepalive` every 15 s).
#[cfg(feature = "http")]
const IDLE_TIMEOUT_MS: u64 = 45_000;

/// Adds 0–25% randomized jitter to reconnect backoffs without needing an external RNG crate:
/// OS CSPRNG via `RandomState` on native, and `Math.random()` per browser tab on `wasm32`.
#[cfg(feature = "http")]
fn jittered_backoff_ms(base_ms: u64, attempt: u32) -> u64 {
    let spread = (base_ms / 4).max(1);
    #[cfg(not(target_arch = "wasm32"))]
    let extra = {
        use std::{collections::hash_map::RandomState, hash::BuildHasher};
        RandomState::new().hash_one(attempt) % spread
    };
    #[cfg(target_arch = "wasm32")]
    let extra = {
        let _ = attempt;
        (js_sys::Math::random() * spread as f64) as u64 % spread
    };
    base_ms.saturating_add(extra)
}

#[cfg(feature = "http")]
fn is_missing_endpoint(status: u16, body: &str) -> bool {
    matches!(status, 405 | 501) || (status == 404 && (body.contains("no such route") || !body.contains("not found")))
}

#[cfg(all(feature = "http", not(target_arch = "wasm32")))]
pub(crate) use native::{HttpFetcher, HttpWatcher};

#[cfg(all(feature = "http", target_arch = "wasm32"))]
pub(crate) use wasm::{HttpFetcher, HttpWatcher};

#[cfg(all(feature = "http", not(target_arch = "wasm32")))]
mod native {
    use super::*;
    use std::time::Duration;
    use tokio::sync::watch;
    use trk_core::watch::SseParser;

    /// Cloneable handle to execute unary HTTP requests on the watcher's shared Tokio + HTTP/2 pool.
    #[derive(Clone)]
    pub(crate) struct HttpFetcher {
        handle: Option<tokio::runtime::Handle>,
        http: Option<reqwest::Client>,
    }

    impl HttpFetcher {
        pub fn fetch(
            &self,
            req: crate::client::HttpRequest,
            done: impl FnOnce(std::result::Result<crate::client::HttpResponse, String>) + Send + 'static,
        ) {
            let (Some(handle), Some(http)) = (self.handle.clone(), self.http.clone()) else {
                done(Err("HTTP client unavailable".into()));
                return;
            };
            handle.spawn(async move {
                let res = send_unary(&http, req).await;
                done(res);
            });
        }
    }

    pub(crate) struct HttpWatcher {
        desired: watch::Sender<Option<WatchRequest>>,
        status: Arc<SharedStatus>,
        handle: Option<tokio::runtime::Handle>,
        http: Option<reqwest::Client>,
    }

    impl HttpWatcher {
        pub fn new(
            base: String,
            token: Option<String>,
            tx: mpsc::Sender<WatchEvent>,
            wake: Arc<dyn Fn() + Send + Sync>,
        ) -> Self {
            let status = Arc::new(SharedStatus::default());
            let (desired, desired_rx) = watch::channel::<Option<WatchRequest>>(None);
            let http = build_http(&base);
            let http_loop = http.clone();
            let st = status.clone();
            let (ready_tx, ready_rx) = mpsc::sync_channel::<Option<tokio::runtime::Handle>>(1);
            let _ = std::thread::Builder::new().name("trk-http".into()).spawn(move || {
                match tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build() {
                    Ok(rt) => {
                        let _ = ready_tx.send(Some(rt.handle().clone()));
                        rt.block_on(run_loop(base, token, http_loop, desired_rx, tx, wake, st));
                    }
                    Err(_) => {
                        let _ = ready_tx.send(None);
                    }
                }
            });
            let handle = ready_rx.recv().ok().flatten();
            Self { desired, status, handle, http }
        }

        pub fn fetcher(&self) -> HttpFetcher {
            HttpFetcher { handle: self.handle.clone(), http: self.http.clone() }
        }

        /// Executes one unary HTTP request on the shared Tokio + HTTP/2 `reqwest` pool,
        /// keeping network I/O and Arrow IPC decoding off the UI thread.
        pub fn fetch(
            &self,
            req: crate::client::HttpRequest,
            done: impl FnOnce(std::result::Result<crate::client::HttpResponse, String>) + Send + 'static,
        ) {
            self.fetcher().fetch(req, done);
        }

        pub fn set_desired(&self, req: Option<WatchRequest>) {
            let effective = if self.status.is_disabled() || self.status.is_paused() { None } else { req };
            if *self.desired.borrow() != effective {
                let _ = self.desired.send(effective);
            }
        }

        pub fn set_paused(&self, paused: bool) {
            self.status.paused.store(paused, Ordering::Relaxed);
            if paused {
                let _ = self.desired.send(None);
            }
        }

        pub fn disable(&self) {
            self.status.disabled.store(true, Ordering::Relaxed);
            self.status.set(LiveStatus::Inactive);
            let _ = self.desired.send(None);
        }

        pub fn status(&self) -> LiveStatus {
            self.status.get()
        }
    }

    fn build_http(base: &str) -> Option<reqwest::Client> {
        trk_core::http::build_client(base, Duration::from_secs(5), None).ok()
    }

    async fn send_unary(
        http: &reqwest::Client,
        req: crate::client::HttpRequest,
    ) -> std::result::Result<crate::client::HttpResponse, String> {
        let method = reqwest::Method::from_bytes(req.method.as_bytes()).map_err(|e| e.to_string())?;
        let mut builder = http.request(method, &req.url);
        for (k, v) in &req.headers {
            builder = builder.header(k.as_str(), v.as_str());
        }
        if !req.body.is_empty() {
            builder = builder.body(req.body);
        }
        let resp = builder.send().await.map_err(|e| e.to_string())?;
        let status = resp.status();
        let status_code = status.as_u16();
        let status_text = status.canonical_reason().unwrap_or_default().to_owned();
        let headers = resp
            .headers()
            .iter()
            .filter_map(|(k, v)| Some((k.as_str().to_ascii_lowercase(), v.to_str().ok()?.to_owned())))
            .collect();
        let bytes = resp.bytes().await.map_err(|e| e.to_string())?.to_vec();
        Ok(crate::client::HttpResponse { ok: status.is_success(), status: status_code, status_text, headers, bytes })
    }

    async fn run_loop(
        base: String,
        token: Option<String>,
        http: Option<reqwest::Client>,
        mut desired: watch::Receiver<Option<WatchRequest>>,
        tx: mpsc::Sender<WatchEvent>,
        wake: Arc<dyn Fn() + Send + Sync>,
        status: Arc<SharedStatus>,
    ) {
        let Some(http) = http else {
            status.set(LiveStatus::PollingFallback);
            wake();
            return;
        };
        let url = format!("{base}/v1/watch");
        let mut backoff_ms: u64 = 250;
        let mut consecutive_failures: u32 = 0;

        loop {
            let req = desired.borrow_and_update().clone();
            let Some(watch_req) = req else {
                status.set(LiveStatus::Inactive);
                wake();
                if desired.changed().await.is_err() {
                    return;
                }
                backoff_ms = 250;
                consecutive_failures = 0;
                continue;
            };
            status.set(if consecutive_failures == 0 { LiveStatus::Connecting } else { LiveStatus::Reconnecting });
            wake();

            let mut builder = http
                .post(&url)
                .header(reqwest::header::CONTENT_TYPE, "application/json")
                .header(reqwest::header::ACCEPT, "text/event-stream")
                .json(&watch_req);
            if let Some(tok) = &token {
                builder = builder.header(reqwest::header::AUTHORIZATION, format!("Bearer {tok}"));
            }

            let resp = tokio::select! {
                r = builder.send() => r,
                c = desired.changed() => {
                    if c.is_err() { return; }
                    backoff_ms = 250;
                    consecutive_failures = 0;
                    continue;
                }
            };

            let mut resp = match resp {
                Ok(r) if r.status().is_success() => {
                    backoff_ms = 250;
                    consecutive_failures = 0;
                    status.set(LiveStatus::Live);
                    wake();
                    r
                }
                Ok(r) if matches!(r.status().as_u16(), 404 | 405 | 501) => {
                    let code = r.status().as_u16();
                    let body = r.text().await.unwrap_or_default();
                    if is_missing_endpoint(code, &body) {
                        // Older server or proxy without `/v1/watch`: degrade cleanly to HTTP polling.
                        status.set(LiveStatus::PollingFallback);
                        wake();
                        let sleep = tokio::time::sleep(Duration::from_secs(60));
                        tokio::select! {
                            _ = sleep => {}
                            c = desired.changed() => { if c.is_err() { return; } }
                        }
                    } else {
                        // Transient 404 (e.g. project not yet created): retry with normal backoff.
                        consecutive_failures += 1;
                        status.set(if consecutive_failures >= 3 {
                            LiveStatus::PollingFallback
                        } else {
                            LiveStatus::Reconnecting
                        });
                        wake();
                        let wait = jittered_backoff_ms(backoff_ms, consecutive_failures);
                        backoff_ms = (backoff_ms * 2).min(5_000);
                        let sleep = tokio::time::sleep(Duration::from_millis(wait));
                        tokio::select! {
                            _ = sleep => {}
                            c = desired.changed() => {
                                if c.is_err() { return; }
                                backoff_ms = 250;
                                consecutive_failures = 0;
                            }
                        }
                    }
                    continue;
                }
                _ => {
                    consecutive_failures += 1;
                    status.set(if consecutive_failures >= 3 {
                        LiveStatus::PollingFallback
                    } else {
                        LiveStatus::Reconnecting
                    });
                    wake();
                    let wait = jittered_backoff_ms(backoff_ms, consecutive_failures);
                    backoff_ms = (backoff_ms * 2).min(5_000);
                    let sleep = tokio::time::sleep(Duration::from_millis(wait));
                    tokio::select! {
                        _ = sleep => {}
                        c = desired.changed() => {
                            if c.is_err() { return; }
                            backoff_ms = 250;
                            consecutive_failures = 0;
                        }
                    }
                    continue;
                }
            };

            let mut parser = SseParser::new();
            let mut msgs = Vec::new();
            let mut reconnect_wait: Option<u64> = None;
            loop {
                let chunk = tokio::select! {
                    c = tokio::time::timeout(Duration::from_millis(IDLE_TIMEOUT_MS), resp.chunk()) => c,
                    ch = desired.changed() => {
                        if ch.is_err() { return; }
                        backoff_ms = 250;
                        break;
                    }
                };
                match chunk {
                    Ok(Ok(Some(bytes))) => {
                        msgs.clear();
                        if parser.push(&bytes, &mut msgs).is_err() {
                            consecutive_failures += 1;
                            let wait = jittered_backoff_ms(backoff_ms, consecutive_failures);
                            backoff_ms = (backoff_ms * 2).min(5_000);
                            reconnect_wait = Some(wait);
                            break;
                        }
                        let mut drained = false;
                        for msg in msgs.drain(..) {
                            if let Ok(ev) = serde_json::from_str::<WatchEvent>(&msg.data) {
                                let drain_ms = match &ev {
                                    WatchEvent::Draining { retry_after_ms } => Some((*retry_after_ms).max(100)),
                                    _ => None,
                                };
                                if tx.send(ev).is_err() {
                                    return;
                                }
                                wake();
                                if let Some(ms) = drain_ms {
                                    backoff_ms = 250;
                                    reconnect_wait = Some(jittered_backoff_ms(ms, 1));
                                    drained = true;
                                    break;
                                }
                            }
                        }
                        if drained {
                            break;
                        }
                    }
                    Ok(Ok(None)) | Ok(Err(_)) | Err(_) => {
                        consecutive_failures += 1;
                        let wait = jittered_backoff_ms(backoff_ms, consecutive_failures);
                        backoff_ms = (backoff_ms * 2).min(5_000);
                        reconnect_wait = Some(wait);
                        break;
                    }
                }
            }
            if let Some(wait) = reconnect_wait {
                status.set(LiveStatus::Reconnecting);
                wake();
                let sleep = tokio::time::sleep(Duration::from_millis(wait));
                tokio::select! {
                    _ = sleep => {}
                    c = desired.changed() => {
                        if c.is_err() { return; }
                        backoff_ms = 250;
                    }
                }
            }
        }
    }
}

#[cfg(all(feature = "http", target_arch = "wasm32"))]
mod wasm {
    #[cfg(target_feature = "atomics")]
    compile_error!(
        "trk-viz-data wasm HttpWatcher holds Rc<RefCell<_>> and is only sound on single-threaded wasm32 without `atomics`"
    );

    use super::*;
    use js_sys::{Promise, Reflect, Uint8Array};
    use std::cell::RefCell;
    use std::collections::HashMap;
    use std::rc::Rc;
    use std::sync::atomic::AtomicU64;
    use trk_core::watch::SseParser;
    use wasm_bindgen::{JsCast, JsValue};
    use wasm_bindgen_futures::JsFuture;
    use web_sys::{AbortController, Headers, ReadableStreamDefaultReader, Request, RequestInit, Response};

    struct Inner {
        base: String,
        token: Option<String>,
        tx: mpsc::Sender<WatchEvent>,
        wake: Arc<dyn Fn() + Send + Sync>,
        status: Arc<SharedStatus>,
        desired: Option<WatchRequest>,
        generation: u64,
        abort: Option<AbortController>,
    }

    /// Cloneable handle to execute unary HTTP requests via browser `fetch()`.
    #[derive(Clone)]
    pub(crate) struct HttpFetcher;

    impl HttpFetcher {
        pub fn fetch(
            &self,
            req: crate::client::HttpRequest,
            done: impl FnOnce(std::result::Result<crate::client::HttpResponse, String>) + 'static,
        ) {
            wasm_bindgen_futures::spawn_local(async move {
                let res = send_unary_wasm(req).await;
                done(res);
            });
        }
    }

    static NEXT_WATCHER_ID: AtomicU64 = AtomicU64::new(1);

    thread_local! {
        static WATCHERS: RefCell<HashMap<u64, Rc<RefCell<Inner>>>> = RefCell::new(HashMap::new());
    }

    fn lookup_watcher(id: u64) -> Option<Rc<RefCell<Inner>>> {
        WATCHERS.with(|map| map.borrow().get(&id).cloned())
    }

    pub(crate) struct HttpWatcher {
        id: u64,
        status: Arc<SharedStatus>,
    }

    impl Drop for HttpWatcher {
        fn drop(&mut self) {
            if let Ok(Some(state)) = WATCHERS.try_with(|map| map.borrow_mut().remove(&self.id)) {
                let mut inner = state.borrow_mut();
                inner.generation = inner.generation.wrapping_add(1);
                if let Some(ctrl) = inner.abort.take() {
                    ctrl.abort();
                }
                inner.desired = None;
            }
        }
    }

    impl HttpWatcher {
        pub fn new(
            base: String,
            token: Option<String>,
            tx: mpsc::Sender<WatchEvent>,
            wake: Arc<dyn Fn() + Send + Sync>,
        ) -> Self {
            let status = Arc::new(SharedStatus::default());
            let inner = Rc::new(RefCell::new(Inner {
                base,
                token,
                tx,
                wake,
                status: status.clone(),
                desired: None,
                generation: 0,
                abort: None,
            }));
            let id = NEXT_WATCHER_ID.fetch_add(1, Ordering::Relaxed);
            WATCHERS.with(|map| {
                map.borrow_mut().insert(id, inner);
            });
            Self { id, status }
        }

        pub fn set_desired(&self, req: Option<WatchRequest>) {
            let Some(state) = lookup_watcher(self.id) else {
                return;
            };
            let effective = if self.status.is_disabled() || self.status.is_paused() { None } else { req };
            let mut inner = state.borrow_mut();
            if inner.desired == effective {
                return;
            }
            inner.desired = effective.clone();
            inner.generation = inner.generation.wrapping_add(1);
            if let Some(ctrl) = inner.abort.take() {
                ctrl.abort();
            }
            let gen_id = inner.generation;
            drop(inner);
            if let Some(watch_req) = effective {
                wasm_bindgen_futures::spawn_local(async move {
                    stream_loop(state, gen_id, watch_req).await;
                });
            } else {
                self.status.set(LiveStatus::Inactive);
            }
        }

        pub fn set_paused(&self, paused: bool) {
            self.status.paused.store(paused, Ordering::Relaxed);
            if paused && let Some(state) = lookup_watcher(self.id) {
                let mut inner = state.borrow_mut();
                inner.generation = inner.generation.wrapping_add(1);
                if let Some(ctrl) = inner.abort.take() {
                    ctrl.abort();
                }
                inner.desired = None;
                self.status.set(LiveStatus::Inactive);
            }
        }

        pub fn pauser(&self) -> Rc<dyn Fn(bool)> {
            let status = self.status.clone();
            let id = self.id;
            Rc::new(move |paused: bool| {
                status.paused.store(paused, Ordering::Relaxed);
                let Some(state) = lookup_watcher(id) else {
                    return;
                };
                let mut inner = state.borrow_mut();
                if paused {
                    inner.generation = inner.generation.wrapping_add(1);
                    if let Some(ctrl) = inner.abort.take() {
                        ctrl.abort();
                    }
                    inner.desired = None;
                    status.set(LiveStatus::Inactive);
                } else {
                    let wake = Arc::clone(&inner.wake);
                    drop(inner);
                    wake();
                }
            })
        }

        pub fn disable(&self) {
            self.status.disabled.store(true, Ordering::Relaxed);
            self.set_paused(true);
        }

        pub fn status(&self) -> LiveStatus {
            self.status.get()
        }

        pub fn fetcher(&self) -> HttpFetcher {
            HttpFetcher
        }

        /// Executes one unary HTTP request via browser `fetch()` without pulling in `ehttp`.
        pub fn fetch(
            &self,
            req: crate::client::HttpRequest,
            done: impl FnOnce(std::result::Result<crate::client::HttpResponse, String>) + 'static,
        ) {
            self.fetcher().fetch(req, done);
        }
    }

    async fn send_unary_wasm(
        req: crate::client::HttpRequest,
    ) -> std::result::Result<crate::client::HttpResponse, String> {
        let window = web_sys::window().ok_or_else(|| "no window".to_owned())?;
        let init = RequestInit::new();
        init.set_method(req.method);
        if !req.body.is_empty() {
            let arr = Uint8Array::from(req.body.as_slice());
            init.set_body(&arr.into());
        }
        if !req.headers.is_empty() {
            let headers = Headers::new().map_err(|e| format!("{e:?}"))?;
            for (k, v) in &req.headers {
                let _ = headers.set(k, v);
            }
            init.set_headers(&headers);
        }
        let request = Request::new_with_str_and_init(&req.url, &init).map_err(|e| format!("{e:?}"))?;
        let resp_val = JsFuture::from(window.fetch_with_request(&request))
            .await
            .map_err(|e| e.as_string().unwrap_or_else(|| format!("{e:?}")))?;
        let resp: Response = resp_val.dyn_into().map_err(|_| "invalid fetch response".to_owned())?;
        let ok = resp.ok();
        let status = resp.status();
        let status_text = resp.status_text();
        let mut headers = Vec::new();
        let rh = resp.headers();
        for name in trk_core::api::headers::ALL {
            if let Ok(Some(val)) = rh.get(name) {
                headers.push((name.to_owned(), val));
            }
        }
        let buf_promise = resp.array_buffer().map_err(|e| format!("{e:?}"))?;
        let buf = JsFuture::from(buf_promise).await.map_err(|e| e.as_string().unwrap_or_else(|| format!("{e:?}")))?;
        let bytes = Uint8Array::new(&buf).to_vec();
        Ok(crate::client::HttpResponse { ok, status, status_text, headers, bytes })
    }

    async fn sleep_ms(ms: i32) {
        let p = Promise::new(&mut |resolve, _| {
            if let Some(w) = web_sys::window() {
                let _ = w.set_timeout_with_callback_and_timeout_and_arguments_0(&resolve, ms);
            }
        });
        let _ = JsFuture::from(p).await;
    }

    async fn stream_loop(state: Rc<RefCell<Inner>>, gen_id: u64, watch_req: WatchRequest) {
        let mut backoff_ms: i32 = 250;
        let mut failures: u32 = 0;

        loop {
            let (url, token, tx, wake, status, abort) = {
                let mut inner = state.borrow_mut();
                if inner.generation != gen_id {
                    return;
                }
                let ctrl = AbortController::new().ok();
                inner.abort = ctrl.clone();
                (
                    format!("{}/v1/watch", inner.base),
                    inner.token.clone(),
                    inner.tx.clone(),
                    inner.wake.clone(),
                    inner.status.clone(),
                    ctrl,
                )
            };

            status.set(if failures == 0 { LiveStatus::Connecting } else { LiveStatus::Reconnecting });
            wake();

            let Ok(body) = serde_json::to_string(&watch_req) else { return };
            let init = RequestInit::new();
            init.set_method("POST");
            init.set_body(&JsValue::from_str(&body));
            if let Some(ctrl) = &abort {
                init.set_signal(Some(&ctrl.signal()));
            }
            if let Ok(headers) = Headers::new() {
                let _ = headers.set("Content-Type", "application/json");
                let _ = headers.set("Accept", "text/event-stream");
                if let Some(tok) = &token {
                    let _ = headers.set("Authorization", &format!("Bearer {tok}"));
                }
                init.set_headers(&headers);
            }
            let Some(window) = web_sys::window() else { return };
            let Ok(request) = Request::new_with_str_and_init(&url, &init) else { return };
            let resp_val = JsFuture::from(window.fetch_with_request(&request)).await;
            if state.borrow().generation != gen_id {
                return;
            }
            let resp: Response = match resp_val.and_then(|v| v.dyn_into::<Response>()) {
                Ok(r) if r.ok() => r,
                Ok(r) if matches!(r.status(), 404 | 405 | 501) => {
                    let code = r.status();
                    let body = match r.text() {
                        Ok(p) => JsFuture::from(p).await.ok().and_then(|v| v.as_string()).unwrap_or_default(),
                        Err(_) => String::new(),
                    };
                    if is_missing_endpoint(code, &body) {
                        status.set(LiveStatus::PollingFallback);
                        wake();
                        sleep_ms(60_000).await;
                    } else {
                        failures += 1;
                        status.set(if failures >= 3 { LiveStatus::PollingFallback } else { LiveStatus::Reconnecting });
                        wake();
                        sleep_ms(jittered_backoff_ms(backoff_ms as u64, failures) as i32).await;
                        backoff_ms = (backoff_ms * 2).min(5_000);
                    }
                    continue;
                }
                _ => {
                    failures += 1;
                    status.set(if failures >= 3 { LiveStatus::PollingFallback } else { LiveStatus::Reconnecting });
                    wake();
                    sleep_ms(jittered_backoff_ms(backoff_ms as u64, failures) as i32).await;
                    backoff_ms = (backoff_ms * 2).min(5_000);
                    continue;
                }
            };

            let Some(stream) = resp.body() else {
                status.set(LiveStatus::PollingFallback);
                wake();
                return;
            };
            let Ok(reader) = stream.get_reader().dyn_into::<ReadableStreamDefaultReader>() else {
                status.set(LiveStatus::PollingFallback);
                wake();
                return;
            };

            backoff_ms = 250;
            failures = 0;
            status.set(LiveStatus::Live);
            wake();

            let mut parser = SseParser::new();
            let mut msgs = Vec::new();
            loop {
                // Idle timeout: abort half-open connections if 45 s pass without data or keepalive.
                let timer = abort.as_ref().and_then(|ctrl| {
                    let ctrl = ctrl.clone();
                    let cb = wasm_bindgen::closure::Closure::once(move || {
                        ctrl.abort();
                    });
                    let handle = web_sys::window().and_then(|w| {
                        w.set_timeout_with_callback_and_timeout_and_arguments_0(
                            cb.as_ref().unchecked_ref(),
                            IDLE_TIMEOUT_MS as i32,
                        )
                        .ok()
                    })?;
                    Some((handle, cb))
                });
                let next = JsFuture::from(reader.read()).await;
                if let Some((h, _cb)) = timer
                    && let Some(w) = web_sys::window()
                {
                    w.clear_timeout_with_handle(h);
                }
                if state.borrow().generation != gen_id {
                    let _ = reader.cancel();
                    return;
                }
                let Ok(chunk_obj) = next else { break };
                let done =
                    Reflect::get(&chunk_obj, &JsValue::from_str("done")).ok().and_then(|v| v.as_bool()).unwrap_or(true);
                if done {
                    break;
                }
                if let Ok(val) = Reflect::get(&chunk_obj, &JsValue::from_str("value"))
                    && let Ok(arr) = val.dyn_into::<Uint8Array>()
                {
                    let bytes = arr.to_vec();
                    msgs.clear();
                    if parser.push(&bytes, &mut msgs).is_err() {
                        break;
                    }
                    let mut drained = false;
                    for msg in msgs.drain(..) {
                        if let Ok(ev) = serde_json::from_str::<WatchEvent>(&msg.data) {
                            let is_drain = matches!(ev, WatchEvent::Draining { .. });
                            if tx.send(ev).is_err() {
                                let _ = reader.cancel();
                                return;
                            }
                            wake();
                            if is_drain {
                                drained = true;
                                break;
                            }
                        }
                    }
                    if drained {
                        let _ = reader.cancel();
                        break;
                    }
                }
            }
            failures += 1;
            status.set(LiveStatus::Reconnecting);
            wake();
            sleep_ms(jittered_backoff_ms(backoff_ms as u64, failures) as i32).await;
            backoff_ms = (backoff_ms * 2).min(5_000);
        }
    }
}
