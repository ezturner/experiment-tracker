//! A real server on a free port, in either storage mode, and a small client for it.
#![allow(dead_code)]

use arrow_array::RecordBatch;
use reqwest::{Method, StatusCode};
use serde_json::{Value, json};
use std::net::SocketAddr;
use trk_core::{FixedCountsBatch, ScalarColumns, api::headers, frame, frame::Key, ipc};
use trk_server::{Options, Running, start};
use trk_store::{Mode, StoreConfig, testing::PgSchema};

pub const RUN: &str = "/v1/projects/demo/runs/r1";

pub struct Env {
    pub dir: tempfile::TempDir,
    pub pg: Option<PgSchema>,
}

/// Runs a scenario in file mode and, with Postgres at hand, in local mode.
#[macro_export]
macro_rules! both_modes {
    ($name:ident, $env:ident, $body:block) => {
        #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
        async fn $name() {
            async fn scenario($env: &common::Env) $body
            let env = common::Env { dir: tempfile::tempdir().unwrap(), pg: None };
            scenario(&env).await;
            if let Some(pg) = trk_store::testing::PgSchema::new(stringify!($name)).await {
                let env = common::Env { dir: tempfile::tempdir().unwrap(), pg: Some(pg) };
                scenario(&env).await;
                env.pg.unwrap().close().await;
            }
        }
    };
}

impl Env {
    pub fn config(&self) -> StoreConfig {
        let mode = if self.pg.is_some() { Mode::Local } else { Mode::File };
        let mut cfg = StoreConfig::new(mode, self.dir.path().join("data"));
        if let Some(pg) = &self.pg {
            cfg.database_url = pg.url.clone();
            cfg.database_schema = Some(pg.schema.clone());
        }
        cfg
    }

    pub async fn serve(&self, options: Options) -> Api {
        self.serve_with(self.config(), options).await
    }

    pub async fn serve_with(&self, cfg: StoreConfig, options: Options) -> Api {
        #[allow(deprecated)]
        let _ = rustls::crypto::ring::default_provider().install_default();
        let options = Options { listen: SocketAddr::from(([127, 0, 0, 1], 0)), ..options };
        let server = start(cfg, options).await.unwrap();
        Api { base: format!("http://{}", server.addr), server, http: reqwest::Client::new() }
    }
}

pub struct Api {
    pub server: Running,
    pub base: String,
    pub http: reqwest::Client,
}

pub struct Reply {
    pub status: StatusCode,
    pub headers: reqwest::header::HeaderMap,
    pub body: bytes::Bytes,
}

impl Reply {
    pub fn json(&self) -> Value {
        serde_json::from_slice(&self.body).unwrap_or_else(|e| panic!("{e}: {:?}", self.body))
    }
    pub fn header(&self, name: &str) -> &str {
        self.headers.get(name).unwrap_or_else(|| panic!("no {name} in {:?}", self.headers)).to_str().unwrap()
    }
    pub fn number(&self, name: &str) -> i64 {
        self.header(name).parse().unwrap()
    }
    pub fn table(&self) -> RecordBatch {
        assert_eq!(self.status, StatusCode::OK, "{:?}", self.body);
        assert_eq!(self.header("content-type"), ipc::FILE_TYPE);
        let (batch, _) = ipc::read_file(&self.body).unwrap();
        assert_eq!(self.number(headers::ROWS), batch.num_rows() as i64);
        batch
    }
    pub fn ok(self) -> Self {
        assert!(self.status.is_success(), "{} {:?}", self.status, self.body);
        self
    }
    /// Asserts a well-formed error body and returns its message.
    pub fn error(&self, status: u16, code: &str) -> String {
        assert_eq!(self.status.as_u16(), status, "{:?}", self.body);
        let v = self.json();
        assert_eq!(v["error"], code, "{v}");
        assert!(v.get("retry_after_ms").is_some(), "{v}");
        v["message"].as_str().unwrap().to_owned()
    }
}

/// Ids of a freshly registered run.
pub struct Ids {
    pub attempt: i32,
    pub writers: Vec<i32>,
    pub metrics: Vec<i32>,
}

impl Api {
    pub async fn send(&self, request: reqwest::RequestBuilder) -> Reply {
        let r = request.send().await.unwrap();
        Reply { status: r.status(), headers: r.headers().clone(), body: r.bytes().await.unwrap() }
    }
    pub fn request(&self, method: Method, path: &str) -> reqwest::RequestBuilder {
        self.http.request(method, format!("{}{path}", self.base))
    }
    pub async fn get(&self, path: &str) -> Reply {
        self.send(self.request(Method::GET, path)).await
    }
    pub async fn post(&self, path: &str, body: Value) -> Reply {
        self.send(self.request(Method::POST, path).json(&body)).await
    }
    pub async fn query(&self, run: &str, body: Value) -> Reply {
        self.post(&format!("{run}/query"), body).await
    }
    pub async fn frame(&self, run: &str, key: Key, c: &ScalarColumns, counts: &FixedCountsBatch) -> Reply {
        let body = frame::encode(key, c, counts).0;
        let request = self.request(Method::POST, &format!("{run}/batches"));
        self.send(request.header("content-type", "application/vnd.trk.batch.v1").body(body)).await
    }

    /// Creates run `r1` in `demo` with `ranks` writers and scalar metrics of the given names.
    pub async fn register(&self, ranks: i32, metrics: &[&str]) -> Ids {
        let specs: Vec<Value> = metrics.iter().map(|m| json!({ "name": m })).collect();
        let ids = self.post("/v1/projects/demo/metrics:intern", json!({ "metrics": specs })).await.ok().json();
        self.post("/v1/projects/demo/runs", json!({ "name": "r1", "config": { "lr": 3e-4 } })).await.ok();
        let attempt = self.post(&format!("{RUN}/attempts"), json!({ "client_attempt_token": "a" })).await.ok().json();
        let attempt = attempt["attempt_id"].as_i64().unwrap() as i32;
        let mut writers = vec![];
        for rank in 0..ranks {
            let spec = json!({ "label": format!("r{rank}"), "rank": rank, "role": "trainer" });
            let w = self.post(&format!("{RUN}/attempts/{attempt}/writers"), spec).await.ok().json();
            writers.push(w["writer_id"].as_i64().unwrap() as i32);
        }
        let metrics = ids["ids"].as_array().unwrap().iter().map(|v| v.as_i64().unwrap() as i32).collect();
        Ids { attempt, writers, metrics }
    }
}

/// `value(step)` for one metric at the given steps.
pub fn series(metric: i32, steps: impl IntoIterator<Item = i64>, value: impl Fn(i64) -> f64) -> ScalarColumns {
    let mut c = ScalarColumns::default();
    steps.into_iter().for_each(|s| c.push(metric, Some(s), Some(1_700_000_000_000 + s * 1000), None, value(s)));
    c
}
