//! Metric queries: one computation per distinct question, however many viewers ask it.
//!
//! A result is a pure function of the run, its snapshot, its lineage, the names of its writers and
//! the request, so finished ones are cached. Identical requests in flight share a leader task that no
//! viewer can cancel.

use crate::{
    Shared,
    error::{ApiError, ApiResult},
    header,
};
use axum::{
    body::Body,
    http::{
        HeaderMap, StatusCode,
        header::{ACCEPT, CONTENT_TYPE, VARY},
    },
    response::Response,
};
use bytes::Bytes;
use futures::{
    FutureExt,
    future::{BoxFuture, Shared as Joined},
};
use parking_lot::Mutex;
use std::{
    collections::HashMap,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    time::{Duration, Instant},
};
use tokio::sync::Semaphore;
use trk_core::{
    Error, Result, RunId,
    api::{QueryRequest, headers},
    ipc::{self, Compression},
};
use trk_store::{Resolved, Store};

type Key = [u8; 32];
type Flight = Joined<BoxFuture<'static, Result<Arc<Finished>>>>;

/// How long a request may wait for a free slot before it is told to come back.
const PATIENCE: Duration = Duration::from_secs(10);

pub struct Finished {
    body: Bytes,
    path: &'static str,
    width: i64,
    rows: usize,
}

pub struct Queries {
    enabled: bool,
    results: moka::sync::Cache<Key, Arc<Finished>>,
    flights: Arc<Mutex<HashMap<Key, Flight>>>,
    slots: Arc<Semaphore>,
    pub hits: AtomicU64,
    pub joined: AtomicU64,
    pub computed: AtomicU64,
}

impl Queries {
    pub fn new(cache_bytes: u64, slots: usize) -> Self {
        let weigh = |_: &Key, f: &Arc<Finished>| u32::try_from(f.body.len() + 256).unwrap_or(u32::MAX);
        Self {
            enabled: cache_bytes > 0,
            results: moka::sync::Cache::builder().max_capacity(cache_bytes).weigher(weigh).build(),
            flights: Arc::default(),
            slots: Arc::new(Semaphore::new(slots)),
            hits: AtomicU64::new(0),
            joined: AtomicU64::new(0),
            computed: AtomicU64::new(0),
        }
    }

    pub fn cached_bytes(&self) -> u64 {
        self.results.weighted_size()
    }

    /// Returns the result and whether it was cached.
    async fn answer(
        &self,
        key: Key,
        store: &Arc<Store>,
        resolved: &Resolved,
        q: QueryRequest,
        compression: Compression,
    ) -> Result<(Arc<Finished>, bool)> {
        if self.enabled
            && let Some(found) = self.results.get(&key)
        {
            self.hits.fetch_add(1, Relaxed);
            return Ok((found, true));
        }
        let flight = {
            let mut flights = self.flights.lock();
            match flights.get(&key) {
                Some(f) => {
                    self.joined.fetch_add(1, Relaxed);
                    f.clone()
                }
                None => {
                    self.computed.fetch_add(1, Relaxed);
                    let (store, resolved, slots) = (store.clone(), resolved.clone(), self.slots.clone());
                    let task = tokio::spawn(async move { compute(&store, &resolved, q, compression, &slots).await });
                    let (enabled, results, open) = (self.enabled, self.results.clone(), self.flights.clone());
                    // The task runs to completion even if every waiter hangs up; this wrapper only
                    // passes its result on, and whoever polls it first files it.
                    let f = async move {
                        let done = task.await.unwrap_or_else(|_| Err(Error::Unavailable("the query failed".into())));
                        if enabled && let Ok(f) = &done {
                            results.insert(key, f.clone());
                        }
                        open.lock().remove(&key);
                        done
                    };
                    let f = f.boxed().shared();
                    // A second task keeps it moving without any viewer.
                    tokio::spawn(f.clone());
                    flights.insert(key, f.clone());
                    f
                }
            }
        };
        Ok((flight.await?, false))
    }
}

async fn compute(
    store: &Store,
    r: &Resolved,
    q: QueryRequest,
    compression: Compression,
    slots: &Semaphore,
) -> Result<Arc<Finished>> {
    let busy = |_| Error::Busy("too many queries are running".into());
    let _slot = tokio::time::timeout(PATIENCE, slots.acquire()).await.map_err(busy)?;
    let answer = store.execute(r, &q).await?;
    let encode = move || {
        let body = ipc::write_file(&answer.batch, compression, &answer.metadata)?;
        Ok(Finished { body, path: answer.path.as_str(), width: answer.width, rows: answer.batch.num_rows() })
    };
    let done = tokio::task::spawn_blocking(encode).await;
    done.unwrap_or_else(|_| Err(Error::Unavailable("encoding the result failed".into()))).map(Arc::new)
}

pub fn compression(headers: &HeaderMap) -> ApiResult<Compression> {
    match headers.get(headers::COMPRESSION).map(|v| v.to_str().unwrap_or("?")) {
        None | Some("lz4") => Ok(Compression::Lz4),
        Some("none") => Ok(Compression::None),
        Some(_) => Err(Error::invalid("X-Trk-Arrow-Compression must be lz4 or none").into()),
    }
}

fn key(run: RunId, r: &Resolved, q: &QueryRequest, compression: Compression) -> Key {
    // The request with everything implicit filled in: the snapshot, and the ids behind its names.
    let pinned = QueryRequest { snapshot: Some(r.scope.snapshot), ..q.clone() };
    let mut h = blake3::Hasher::new();
    let view = format!("{:?}", r.scope.view);
    let text = (
        run.0,
        r.lineage_epoch,
        &r.scope.pieces,
        &r.scope.lineage,
        &*r.scope.renamed,
        view,
        compression == Compression::Lz4,
        pinned,
    );
    h.update(&serde_json::to_vec(&text).unwrap_or_default());
    h.finalize().into()
}

/// Maximum rows returned as JSON from `POST .../query`; larger queries must use Arrow IPC.
const MAX_JSON_ROWS: usize = 100_000;

fn parse_q(params: &str) -> f32 {
    for param in params.split(';') {
        if let Some((k, v)) = param.split_once('=')
            && k.trim().eq_ignore_ascii_case("q")
        {
            return v.trim().parse::<f32>().ok().filter(|q| q.is_finite()).map_or(0.0, |q| q.clamp(0.0, 1.0));
        }
    }
    1.0
}

fn wants_json(headers: &HeaderMap) -> bool {
    let mut json_q = 0.0_f32;
    let mut arrow_q = 0.0_f32;
    for value in headers.get_all(ACCEPT) {
        let Ok(raw) = value.to_str() else { continue };
        for item in raw.split(',') {
            let (media, params) = item.split_once(';').unwrap_or((item, ""));
            let media = media.trim();
            let q = parse_q(params);
            if media.eq_ignore_ascii_case("application/json") {
                json_q = json_q.max(q);
            } else if media.eq_ignore_ascii_case(ipc::FILE_TYPE) {
                arrow_q = arrow_q.max(q);
            }
        }
    }
    json_q > 0.0 && json_q > arrow_q
}

pub async fn run(
    app: &Shared,
    run: RunId,
    q: QueryRequest,
    request: &HeaderMap,
    start: Instant,
) -> ApiResult<Response> {
    let compression = compression(request)?;
    let resolved = app.store.resolve(run, &q).await?;
    let key = key(run, &resolved, &q, compression);
    let (done, cached) = app.queries.answer(key, &app.store, &resolved, q, compression).await?;
    let mut response = if wants_json(request) {
        if done.rows > MAX_JSON_ROWS {
            return Err(Error::TooLarge(format!(
                "JSON query response has {} rows (limit {MAX_JSON_ROWS}); request {} instead",
                done.rows,
                ipc::FILE_TYPE
            ))
            .into());
        }
        let body = done.body.clone();
        let encoded = tokio::task::spawn_blocking(move || -> Result<Vec<u8>> {
            let (batch, _) = ipc::read_file(&body)?;
            let rows = trk_core::table::json(&batch);
            let columns = trk_core::table::labels(&batch.schema());
            serde_json::to_vec(&serde_json::json!({ "columns": columns, "rows": rows }))
                .map_err(|e| Error::Unavailable(format!("encoding JSON result failed: {e}")))
        })
        .await
        .map_err(|_| Error::Unavailable("encoding JSON result failed".into()))??;
        Response::builder()
            .status(StatusCode::OK)
            .header(CONTENT_TYPE, "application/json")
            .body(Body::from(encoded))
            .map_err(|e| ApiError::Request(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?
    } else {
        arrow(done.body.clone())?
    };
    let h = response.headers_mut();
    h.insert(VARY, header("Accept"));
    h.insert(headers::SNAPSHOT, header(resolved.scope.snapshot));
    h.insert(headers::LINEAGE_EPOCH, header(resolved.lineage_epoch));
    if let Some(step) = resolved.truncate_from {
        h.insert(headers::TRUNCATE_FROM, header(step));
    }
    h.insert(headers::PATH, header(if cached { "cache" } else { done.path }));
    h.insert(headers::WIDTH, header(done.width));
    h.insert(headers::ROWS, header(done.rows));
    h.insert(headers::INSTANCE, header(&app.instance));
    h.insert(headers::SERVER_US, header(start.elapsed().as_micros()));
    Ok(response)
}

pub fn arrow(body: Bytes) -> ApiResult<Response> {
    let built = Response::builder().status(StatusCode::OK).header(CONTENT_TYPE, ipc::FILE_TYPE).body(Body::from(body));
    built.map_err(|e| ApiError::Request(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))
}
