//! Pure-Rust async HTTP client for OSS ClickHouse (`FORMAT ArrowStream` + Zstd).
//!
//! Uses `reqwest` + `arrow-ipc` + `zstd` (all already in the workspace) so no C++ driver or
//! conflicting Arrow version is introduced.

use arrow_array::RecordBatch;
use arrow_ipc::{reader::StreamReader, writer::StreamWriter};
use bytes::Bytes;
use std::{
    io::{self, Read},
    sync::mpsc,
    time::Duration,
};
use trk_core::{Error, Result};

/// OSS ClickHouse table engine family (100% open-source, self-hostable).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ClickHouseEngineKind {
    /// Single-node OSS ClickHouse (`MergeTree()`).
    #[default]
    MergeTree,
    /// Self-hosted HA OSS ClickHouse (`ReplicatedMergeTree` + ClickHouse Keeper).
    ReplicatedMergeTree,
}

impl ClickHouseEngineKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::MergeTree => "merge-tree",
            Self::ReplicatedMergeTree => "replicated-merge-tree",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "merge-tree" | "mergetree" | "merge_tree" => Some(Self::MergeTree),
            "replicated-merge-tree" | "replicated" | "replicated_merge_tree" => Some(Self::ReplicatedMergeTree),
            _ => None,
        }
    }
}

/// Replication consistency policy on `ReplicatedMergeTree`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ClickHouseConsistency {
    /// High-throughput default: standard local insert + async replication across replicas.
    #[default]
    Eventual,
    /// Coherent strict replica read-your-writes: enables `insert_quorum=auto`,
    /// `insert_quorum_parallel=0`, and `select_sequential_consistency=1` together.
    /// (Note: `insert_quorum_parallel=0` serializes quorum inserts per table.)
    QuorumSequential,
}

impl ClickHouseConsistency {
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "eventual" => Some(Self::Eventual),
            "quorum" | "quorum-sequential" | "sequential" => Some(Self::QuorumSequential),
            _ => None,
        }
    }
}

/// Connection & DDL configuration for OSS ClickHouse.
#[derive(Clone, PartialEq, Eq)]
pub struct ClickHouseConfig {
    pub url: String,
    pub database: String,
    pub user: String,
    pub password: String,
    pub engine: ClickHouseEngineKind,
    /// Replication consistency mode (only applied on `ReplicatedMergeTree`).
    pub consistency: ClickHouseConsistency,
    /// Optional `ON CLUSTER <name>` cluster name for `ReplicatedMergeTree` + `Distributed` overlays.
    pub cluster: Option<String>,
    /// Optional OSS ClickHouse `storage_policy` (e.g. local NVMe + S3 tiered disk).
    pub storage_policy: Option<String>,
    /// Keeper path template for `ReplicatedMergeTree` (default `/clickhouse/tables/{shard}/{database}/{table}`).
    pub keeper_path: String,
    /// Replica macro for `ReplicatedMergeTree` (default `{replica}`).
    pub replica_name: String,
    pub timeout_ms: u64,
    /// Enable ClickHouse `async_insert=1&wait_for_async_insert=1` for small live writes.
    pub async_insert: bool,
}

impl Default for ClickHouseConfig {
    fn default() -> Self {
        Self {
            url: "http://127.0.0.1:8123".into(),
            database: "trk".into(),
            user: "trk".into(),
            password: "trk-local-only".into(),
            engine: ClickHouseEngineKind::MergeTree,
            consistency: ClickHouseConsistency::Eventual,
            cluster: None,
            storage_policy: None,
            keeper_path: "/clickhouse/tables/{shard}/{database}/{table}".into(),
            replica_name: "{replica}".into(),
            timeout_ms: 30_000,
            async_insert: false,
        }
    }
}

impl std::fmt::Debug for ClickHouseConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "ClickHouseConfig(url={}, db={}, user={}, engine={:?}, consistency={:?})",
            self.url, self.database, self.user, self.engine, self.consistency
        )
    }
}

impl ClickHouseConfig {
    /// Reads `TRK_CLICKHOUSE_*` environment variables over defaults.
    pub fn from_env() -> Self {
        let base = Self::default();
        let get = |k: &str| std::env::var(k).ok().filter(|v| !v.is_empty());
        Self {
            url: get("TRK_CLICKHOUSE_URL").unwrap_or(base.url),
            database: get("TRK_CLICKHOUSE_DATABASE").or_else(|| get("TRK_CLICKHOUSE_DB")).unwrap_or(base.database),
            user: get("TRK_CLICKHOUSE_USER").unwrap_or(base.user),
            password: std::env::var("TRK_CLICKHOUSE_PASSWORD").unwrap_or(base.password),
            engine: get("TRK_CLICKHOUSE_ENGINE").and_then(|s| ClickHouseEngineKind::parse(&s)).unwrap_or(base.engine),
            consistency: get("TRK_CLICKHOUSE_CONSISTENCY")
                .and_then(|s| ClickHouseConsistency::parse(&s))
                .unwrap_or(base.consistency),
            cluster: get("TRK_CLICKHOUSE_CLUSTER"),
            storage_policy: get("TRK_CLICKHOUSE_STORAGE_POLICY"),
            keeper_path: get("TRK_CLICKHOUSE_KEEPER_PATH").unwrap_or(base.keeper_path),
            replica_name: get("TRK_CLICKHOUSE_REPLICA_NAME").unwrap_or(base.replica_name),
            timeout_ms: get("TRK_CLICKHOUSE_TIMEOUT_MS").and_then(|v| v.parse().ok()).unwrap_or(base.timeout_ms),
            async_insert: get("TRK_CLICKHOUSE_ASYNC_INSERT")
                .is_some_and(|v| v == "1" || v.eq_ignore_ascii_case("true")),
        }
    }

    pub fn validate(&self) -> Result<()> {
        if self.url.is_empty() || (!self.url.starts_with("http://") && !self.url.starts_with("https://")) {
            return Err(Error::Invalid("ClickHouse URL must start with http:// or https://".into()));
        }
        check_ident("ClickHouse database", &self.database)?;
        if let Some(c) = &self.cluster {
            check_ident("ClickHouse cluster", c)?;
        }
        if let Some(p) = &self.storage_policy {
            check_ident("ClickHouse storage policy", p)?;
        }
        Ok(())
    }

    /// True when sharded `ReplicatedMergeTree` + `Distributed` table overlays are active.
    pub fn is_distributed(&self) -> bool {
        self.engine == ClickHouseEngineKind::ReplicatedMergeTree && self.cluster.is_some()
    }
}

pub(crate) fn check_ident(what: &str, value: &str) -> Result<()> {
    let ok = !value.is_empty()
        && value.len() <= 128
        && value.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
        && !value.as_bytes()[0].is_ascii_digit();
    if !ok {
        return Err(Error::Invalid(format!("{what} '{value}' must be a plain ASCII identifier")));
    }
    Ok(())
}

/// Escapes a SQL string literal safely for ClickHouse single-quoted strings.
pub fn quote_str(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('\'');
    for c in s.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '\'' => out.push_str("\\'"),
            '\0' => out.push_str("\\0"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            _ => out.push(c),
        }
    }
    out.push('\'');
    out
}

/// Bridges async `reqwest::Response::chunk()` chunks into a synchronous `std::io::Read` for
/// `arrow_ipc::reader::StreamReader` so large ArrowStream responses decode incrementally without
/// buffering the entire HTTP body in memory.
struct ChunkReader {
    rx: mpsc::Receiver<std::result::Result<Bytes, String>>,
    buf: Bytes,
    pos: usize,
    eof: bool,
}

impl ChunkReader {
    fn new(rx: mpsc::Receiver<std::result::Result<Bytes, String>>) -> Self {
        Self { rx, buf: Bytes::new(), pos: 0, eof: false }
    }
}

impl Read for ChunkReader {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        if out.is_empty() || self.eof {
            return Ok(0);
        }
        while self.pos >= self.buf.len() {
            match self.rx.recv() {
                Ok(Ok(chunk)) => {
                    if chunk.is_empty() {
                        continue;
                    }
                    self.buf = chunk;
                    self.pos = 0;
                }
                Ok(Err(e)) => return Err(io::Error::other(e)),
                Err(_) => {
                    self.eof = true;
                    return Ok(0);
                }
            }
        }
        let avail = self.buf.len() - self.pos;
        let n = avail.min(out.len());
        out[..n].copy_from_slice(&self.buf[self.pos..self.pos + n]);
        self.pos += n;
        Ok(n)
    }
}

/// Async ClickHouse HTTP client (`ArrowStream` + Zstd).
#[derive(Clone)]
pub struct ClickHouseClient {
    http: reqwest::Client,
    cfg: ClickHouseConfig,
}

impl ClickHouseClient {
    pub fn new(cfg: ClickHouseConfig) -> Result<Self> {
        cfg.validate()?;
        #[allow(deprecated)]
        let _ = rustls::crypto::ring::default_provider().install_default();
        let http = reqwest::Client::builder()
            .timeout(Duration::from_millis(cfg.timeout_ms.max(1000)))
            .connect_timeout(Duration::from_secs(5))
            .pool_max_idle_per_host(16)
            .build()
            .map_err(|e| Error::Unavailable(format!("cannot start ClickHouse HTTP client: {e}")))?;
        Ok(Self { http, cfg })
    }

    pub fn config(&self) -> &ClickHouseConfig {
        &self.cfg
    }

    fn base_url(&self) -> &str {
        self.cfg.url.trim_end_matches('/')
    }

    fn auth(&self, req: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
        let req = req.header("X-ClickHouse-User", &self.cfg.user);
        if self.cfg.password.is_empty() { req } else { req.header("X-ClickHouse-Key", &self.cfg.password) }
    }

    fn url_with_params(&self, params: &[(&str, String)]) -> String {
        if params.is_empty() {
            return format!("{}/", self.base_url());
        }
        let mut out = format!("{}/?", self.base_url());
        for (i, (k, v)) in params.iter().enumerate() {
            if i > 0 {
                out.push('&');
            }
            out.push_str(k);
            out.push('=');
            out.push_str(&pct_encode(v));
        }
        out
    }

    /// Executes DDL or a statement without selecting rows. When `with_db` is `false`, runs at server scope.
    pub async fn exec(&self, sql: &str, with_db: bool) -> Result<()> {
        let mut params: Vec<(&str, String)> = vec![];
        if with_db {
            params.push(("database", self.cfg.database.clone()));
        }
        let req = self.auth(self.http.post(self.url_with_params(&params)).body(sql.to_owned()));
        let resp = req.send().await.map_err(net_err)?;
        check_status(resp).await.map(drop)
    }

    /// Verifies server connectivity.
    pub async fn ping(&self) -> Result<()> {
        let req = self.auth(self.http.get(format!("{}/ping", self.base_url())));
        let resp = req.send().await.map_err(net_err)?;
        check_status(resp).await.map(drop)
    }

    /// Inserts an Arrow `RecordBatch` into `table` using Zstd-compressed `FORMAT ArrowStream`.
    pub async fn insert_arrow(&self, table: &str, batch: &RecordBatch, dedup_token: Option<&str>) -> Result<()> {
        if batch.num_rows() == 0 {
            return Ok(());
        }
        check_ident("ClickHouse table", table)?;
        let mut raw = Vec::with_capacity(batch.get_array_memory_size().min(16 << 20));
        {
            let mut w = StreamWriter::try_new(&mut raw, &batch.schema())
                .map_err(|e| Error::Unavailable(format!("encode ArrowStream header: {e}")))?;
            w.write(batch).map_err(|e| Error::Unavailable(format!("encode ArrowStream batch: {e}")))?;
            w.finish().map_err(|e| Error::Unavailable(format!("finish ArrowStream: {e}")))?;
        }
        let compressed =
            zstd::bulk::compress(&raw, 1).map_err(|e| Error::Unavailable(format!("zstd compress ArrowStream: {e}")))?;

        let mut params: Vec<(&str, String)> =
            vec![("database", self.cfg.database.clone()), ("query", format!("INSERT INTO {table} FORMAT ArrowStream"))];
        if let Some(tok) = dedup_token {
            params.push(("insert_deduplication_token", tok.to_owned()));
        }
        if self.cfg.async_insert {
            params.push(("async_insert", "1".into()));
            params.push(("wait_for_async_insert", "1".into()));
        }
        if self.cfg.engine == ClickHouseEngineKind::ReplicatedMergeTree
            && self.cfg.consistency == ClickHouseConsistency::QuorumSequential
        {
            // Coherent OSS ReplicatedMergeTree quorum + sequential consistency settings.
            params.push(("insert_quorum", "auto".into()));
            params.push(("insert_quorum_parallel", "0".into()));
        }
        let req = self.auth(
            self.http
                .post(self.url_with_params(&params))
                .header("Content-Type", "application/octet-stream")
                .header("Content-Encoding", "zstd")
                .body(compressed),
        );
        let resp = req.send().await.map_err(net_err)?;
        check_status(resp).await.map(drop)
    }

    /// Executes a `SELECT` query and streams the `ArrowStream` response incrementally into Arrow
    /// `RecordBatch`es without buffering the entire HTTP response body first.
    pub async fn query_arrow(&self, sql: &str, extra_settings: &[(&str, String)]) -> Result<Vec<RecordBatch>> {
        let mut params: Vec<(&str, String)> =
            vec![("database", self.cfg.database.clone()), ("default_format", "ArrowStream".into())];
        if self.cfg.engine == ClickHouseEngineKind::ReplicatedMergeTree
            && self.cfg.consistency == ClickHouseConsistency::QuorumSequential
        {
            params.push(("select_sequential_consistency", "1".into()));
        }
        for (k, v) in extra_settings {
            params.push((*k, v.clone()));
        }
        let req = self.auth(self.http.post(self.url_with_params(&params)).body(sql.to_owned()));
        let mut resp = req.send().await.map_err(net_err)?;
        if !resp.status().is_success() {
            return Err(extract_error(resp).await);
        }

        // Peek the first non-empty chunk so empty results (0 rows) return Ok(vec![]) cleanly.
        let first = loop {
            match resp.chunk().await.map_err(net_err)? {
                Some(c) if c.is_empty() => continue,
                Some(c) => break c,
                None => return Ok(vec![]),
            }
        };

        let (tx, rx) = mpsc::sync_channel::<std::result::Result<Bytes, String>>(16);
        let _ = tx.send(Ok(first));

        let decode = tokio::task::spawn_blocking(move || {
            let reader = StreamReader::try_new(ChunkReader::new(rx), None)
                .map_err(|e| Error::Corrupt(format!("ClickHouse returned unreadable ArrowStream: {e}")))?;
            let mut out = vec![];
            for batch in reader {
                out.push(batch.map_err(|e| Error::Corrupt(format!("ClickHouse ArrowStream batch error: {e}")))?);
            }
            Ok::<_, Error>(out)
        });

        while let Some(chunk) = resp.chunk().await.map_err(net_err)? {
            if !chunk.is_empty() && tx.send(Ok(chunk)).is_err() {
                break;
            }
        }
        drop(tx);
        decode.await.map_err(|e| Error::Unavailable(format!("ArrowStream decode task failed: {e}")))?
    }

    /// Executes a query and returns raw UTF-8 `TabSeparated` text.
    pub async fn query_tsv(&self, sql: &str) -> Result<String> {
        let mut params: Vec<(&str, String)> =
            vec![("database", self.cfg.database.clone()), ("default_format", "TabSeparated".into())];
        if self.cfg.engine == ClickHouseEngineKind::ReplicatedMergeTree
            && self.cfg.consistency == ClickHouseConsistency::QuorumSequential
        {
            params.push(("select_sequential_consistency", "1".into()));
        }
        let req = self.auth(self.http.post(self.url_with_params(&params)).body(sql.to_owned()));
        let resp = req.send().await.map_err(net_err)?;
        let bytes = check_status(resp).await?;
        String::from_utf8(bytes.to_vec()).map_err(|e| Error::Corrupt(format!("ClickHouse TSV was not UTF-8: {e}")))
    }
}

fn pct_encode(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            use std::fmt::Write as _;
            let _ = write!(out, "%{b:02X}");
        }
    }
    out
}

fn net_err(e: reqwest::Error) -> Error {
    tracing::error!("clickhouse network error: {e}");
    Error::Unavailable(format!("cannot reach ClickHouse: {e}"))
}

async fn extract_error(resp: reqwest::Response) -> Error {
    let status = resp.status();
    let body = resp.bytes().await.unwrap_or_default();
    let text = String::from_utf8_lossy(&body);
    let snippet: String = text.chars().take(400).collect();
    tracing::error!("clickhouse HTTP {status}: {snippet}");
    if snippet.contains("MEMORY_LIMIT_EXCEEDED")
        || snippet.contains("TOO_MANY_ROWS")
        || snippet.contains("TIMEOUT_EXCEEDED")
    {
        return Error::TooLarge(format!("ClickHouse query exceeded limits: {snippet}"));
    }
    if snippet.contains("SYNTAX_ERROR")
        || snippet.contains("UNKNOWN_IDENTIFIER")
        || snippet.contains("UNKNOWN_TABLE")
        || snippet.contains("UNKNOWN_COLUMN")
        || snippet.contains("TYPE_MISMATCH")
        || snippet.contains("ILLEGAL_TYPE_OF_ARGUMENT")
    {
        return Error::Invalid(format!("ClickHouse query error: {snippet}"));
    }
    Error::Unavailable(format!("ClickHouse HTTP {status}: {snippet}"))
}

async fn check_status(resp: reqwest::Response) -> Result<Bytes> {
    if resp.status().is_success() {
        return resp.bytes().await.map_err(net_err);
    }
    Err(extract_error(resp).await)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quote_and_ident_validation() {
        assert_eq!(quote_str("a'b\\c\n"), "'a\\'b\\\\c\\n'");
        assert!(check_ident("db", "trk_prod_1").is_ok());
        assert!(check_ident("db", "bad-name").is_err());
        assert!(check_ident("db", "1bad").is_err());
        assert!(check_ident("db", "a; DROP TABLE x").is_err());
    }

    #[test]
    fn config_debug_redacts_password() {
        let cfg = ClickHouseConfig { password: "super-secret-password".into(), ..ClickHouseConfig::default() };
        let dbg = format!("{cfg:?}");
        assert!(!dbg.contains("super-secret-password"));
    }
}
