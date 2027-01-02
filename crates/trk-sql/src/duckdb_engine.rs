//! Sandboxed DuckDB read-only SQL engine (`feature = "duckdb-worker"`).
//!
//! Security & correctness design:
//! - Every query passes [`crate::guard::check`] first (single read-only `SELECT`/`WITH`, no
//!   file/URL references, no table functions).
//! - Virtual tables are staged as temporary read-only Parquet files, loaded into DuckDB's in-memory
//!   database via `CREATE TABLE ... AS SELECT * FROM read_parquet(...)`, and THEN external access
//!   is locked down via `SET enable_external_access = false;` before executing the user SQL.
//! - Uses DuckDB CLI's native `-jsonlines` stdout output mode (NEVER `COPY ... TO '/dev/stdout'`,
//!   which DuckDB rejects with a Permission Error once `enable_external_access = false` is set).
//! - Wraps `user_sql` with newlines (`SELECT * FROM (\n{user_sql}\n) AS _trk_q LIMIT ...`) so
//!   trailing `--` comments cannot break the outer wrapper.
//! - Reads child stdout incrementally with a strict `limits.bytes + 1` cap and kills the child
//!   immediately on overflow or timeout before buffering unbounded output in memory.

use crate::{Answer, Limits, SqlCapabilities, SqlEngine, apart, guard, simplify, tables};
use arrow_array::{ArrayRef, BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use async_trait::async_trait;
use parquet::arrow::ArrowWriter;
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
    path::{Path, PathBuf},
    process::Stdio,
    sync::Arc,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use trk_core::{Error, Result, api::SqlRequest};
use trk_store::Store;

/// Sandboxed DuckDB CLI [`SqlEngine`].
pub struct DuckDbSqlEngine {
    store: Arc<Store>,
    binary: PathBuf,
    limits: Limits,
    tables: tables::Tables,
}

impl DuckDbSqlEngine {
    pub fn new(store: Arc<Store>, binary: Option<PathBuf>, limits: Limits) -> Self {
        Self {
            store,
            binary: binary.unwrap_or_else(|| PathBuf::from("duckdb")),
            limits,
            tables: tables::Tables::default(),
        }
    }
}

fn sql_single_quote(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

/// Builds the sandboxed DuckDB script:
/// 1. Loads staged Parquet files into in-memory tables.
/// 2. Locks down `enable_external_access = false`, memory limit, and single-threaded execution.
/// 3. Executes the guarded user query directly to native `-jsonlines` stdout (never `COPY TO`).
pub(crate) fn build_duckdb_script(staged: &[(&str, &Path)], user_sql: &str, limits: &Limits) -> String {
    let mut script = String::new();
    for (name, path) in staged {
        let p = sql_single_quote(&path.to_string_lossy());
        script.push_str(&format!("CREATE TABLE \"{name}\" AS SELECT * FROM read_parquet({p});\n"));
    }
    let mem_mb = (limits.memory >> 20).max(16);
    script.push_str(&format!("SET memory_limit = '{mem_mb}MB';\n"));
    script.push_str("SET threads = 1;\n");
    // Lock down external access AFTER loading staged tables and BEFORE running user SQL.
    script.push_str("SET enable_external_access = false;\n");

    let cleaned = user_sql.trim().trim_end_matches(';');
    let lim = limits.rows.saturating_add(1);
    // Newline before closing `)` ensures trailing `--` comments cannot comment out the wrapper.
    script.push_str(&format!("SELECT * FROM (\n{cleaned}\n) AS _trk_q LIMIT {lim};\n"));
    script
}

fn write_parquet(path: &Path, batch: &RecordBatch) -> Result<()> {
    let file = std::fs::File::create(path)
        .map_err(|e| Error::Unavailable(format!("failed to stage Parquet table for DuckDB: {e}")))?;
    let mut writer = ArrowWriter::try_new(file, batch.schema(), None)
        .map_err(|e| Error::Unavailable(format!("failed to initialize Parquet writer: {e}")))?;
    writer.write(batch).map_err(|e| Error::Unavailable(format!("failed to write staged Parquet batch: {e}")))?;
    writer.close().map_err(|e| Error::Unavailable(format!("failed to close staged Parquet file: {e}")))?;
    Ok(())
}

/// Reads at most `max_bytes + 1` bytes incrementally from an async reader without buffering unbounded
/// output in memory. Returns `Ok(None)` when the stream exceeds `max_bytes`.
pub(crate) async fn read_bounded<R: tokio::io::AsyncRead + Unpin>(
    reader: R,
    max_bytes: usize,
) -> std::io::Result<Option<Vec<u8>>> {
    let cap = max_bytes.saturating_add(1);
    let mut limited = reader.take(cap as u64);
    let mut buf = Vec::with_capacity(cap.min(64 << 10));
    limited.read_to_end(&mut buf).await?;
    if buf.len() > max_bytes {
        return Ok(None);
    }
    Ok(Some(buf))
}

/// Parses DuckDB `-jsonlines` (or `-json` array) stdout into a normalized Arrow `RecordBatch`.
pub(crate) fn parse_json_output(raw: &[u8], max_rows: usize) -> Result<(RecordBatch, bool)> {
    let text = String::from_utf8(raw.to_vec())
        .map_err(|e| Error::Corrupt(format!("DuckDB output was not valid UTF-8: {e}")))?;
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return Ok((RecordBatch::new_empty(Arc::new(Schema::new(Vec::<Field>::new()))), false));
    }

    let mut rows: Vec<serde_json::Map<String, Value>> = vec![];
    if trimmed.starts_with('[') {
        let arr: Vec<Value> =
            serde_json::from_str(trimmed).map_err(|e| Error::Corrupt(format!("DuckDB JSON output unreadable: {e}")))?;
        for v in arr {
            if let Value::Object(map) = v {
                rows.push(map);
            }
        }
    } else {
        for line in trimmed.lines() {
            let l = line.trim();
            if l.is_empty() {
                continue;
            }
            let v: Value = serde_json::from_str(l)
                .map_err(|e| Error::Corrupt(format!("DuckDB JSONLines output unreadable: {e}")))?;
            if let Value::Object(map) = v {
                rows.push(map);
            }
        }
    }

    let truncated = rows.len() > max_rows;
    if truncated {
        rows.truncate(max_rows);
    }
    if rows.is_empty() {
        return Ok((RecordBatch::new_empty(Arc::new(Schema::new(Vec::<Field>::new()))), truncated));
    }

    // Preserve deterministic column order (first row's keys, then any keys appearing later).
    let mut col_names: Vec<String> = Vec::new();
    let mut seen: BTreeSet<String> = BTreeSet::new();
    for row in &rows {
        for k in row.keys() {
            if seen.insert(k.clone()) {
                col_names.push(k.clone());
            }
        }
    }

    // Infer column types across all non-null values.
    #[derive(Clone, Copy, PartialEq, Eq)]
    enum Kind {
        Null,
        Bool,
        Int,
        Float,
        Str,
    }
    let mut kinds: BTreeMap<&str, Kind> = BTreeMap::new();
    for name in &col_names {
        let mut kind = Kind::Null;
        for row in &rows {
            let Some(v) = row.get(name) else { continue };
            kind = match (kind, v) {
                (k, Value::Null) => k,
                (Kind::Null, Value::Bool(_)) | (Kind::Bool, Value::Bool(_)) => Kind::Bool,
                (Kind::Null, Value::Number(n)) if n.is_i64() => Kind::Int,
                (Kind::Int, Value::Number(n)) if n.is_i64() => Kind::Int,
                (Kind::Null | Kind::Int | Kind::Float, Value::Number(_)) => Kind::Float,
                _ => Kind::Str,
            };
        }
        kinds.insert(name.as_str(), kind);
    }

    let mut fields = Vec::with_capacity(col_names.len());
    let mut arrays: Vec<ArrayRef> = Vec::with_capacity(col_names.len());
    for name in &col_names {
        let kind = kinds[name.as_str()];
        match kind {
            Kind::Bool => {
                fields.push(Field::new(name, DataType::Boolean, true));
                arrays.push(Arc::new(
                    rows.iter().map(|r| r.get(name).and_then(Value::as_bool)).collect::<BooleanArray>(),
                ));
            }
            Kind::Int => {
                fields.push(Field::new(name, DataType::Int64, true));
                arrays.push(Arc::new(rows.iter().map(|r| r.get(name).and_then(Value::as_i64)).collect::<Int64Array>()));
            }
            Kind::Float => {
                fields.push(Field::new(name, DataType::Float64, true));
                arrays
                    .push(Arc::new(rows.iter().map(|r| r.get(name).and_then(Value::as_f64)).collect::<Float64Array>()));
            }
            Kind::Str | Kind::Null => {
                fields.push(Field::new(name, DataType::Utf8, true));
                arrays.push(Arc::new(
                    rows.iter()
                        .map(|r| match r.get(name) {
                            None | Some(Value::Null) => None,
                            Some(Value::String(s)) => Some(s.clone()),
                            Some(other) => Some(other.to_string()),
                        })
                        .collect::<StringArray>(),
                ));
            }
        }
    }

    let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)?;
    Ok((simplify(&batch)?, truncated))
}

#[async_trait]
impl SqlEngine for DuckDbSqlEngine {
    fn name(&self) -> &'static str {
        "duckdb"
    }

    fn capabilities(&self) -> SqlCapabilities {
        SqlCapabilities { raw_scalars: false, cross_run: false, traces: false, exact_pinned_snapshot: true }
    }

    async fn ping(&self) -> Result<()> {
        let out = tokio::process::Command::new(&self.binary)
            .arg("--version")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .await
            .map_err(|e| {
                if e.kind() == std::io::ErrorKind::NotFound {
                    Error::Unsupported(format!(
                        "DuckDB binary '{}' not found; install duckdb or pass --duckdb-binary",
                        self.binary.display()
                    ))
                } else {
                    Error::Unavailable(format!("cannot execute DuckDB binary: {e}"))
                }
            })?;
        if out.success() {
            Ok(())
        } else {
            Err(Error::Unavailable("DuckDB binary returned non-zero status on --version".into()))
        }
    }

    async fn query(&self, request: &SqlRequest) -> Result<Answer> {
        let sql = request.sql.clone();
        let checked = apart(move || guard::check(&sql)).await?;
        let known: BTreeSet<&str> = tables::NAMES.into();
        if let Some(t) = checked.tables.iter().find(|t| !known.contains(t.as_str())) {
            let names = tables::NAMES.join(", ");
            return Err(Error::Invalid(format!("table '{t}' not found; there are {names}")));
        }

        let loaded = tokio::time::timeout(self.limits.time, self.tables.load(&self.store, request, &checked.tables))
            .await
            .map_err(|_| {
                Error::TooLarge(format!("the query ran longer than {} s", self.limits.time.as_secs_f64()))
            })??;
        let snapshot = loaded.snapshot;

        let tmp = tempfile::tempdir()
            .map_err(|e| Error::Unavailable(format!("failed to create temp staging dir for DuckDB: {e}")))?;
        let mut staged_paths: Vec<(&'static str, PathBuf)> = Vec::with_capacity(loaded.tables.len());
        for (name, batch) in &loaded.tables {
            let p = tmp.path().join(format!("{name}.parquet"));
            let batch_clone = batch.clone();
            let p_clone = p.clone();
            tokio::task::spawn_blocking(move || write_parquet(&p_clone, &batch_clone))
                .await
                .map_err(|e| Error::Unavailable(format!("staging task failed: {e}")))??;
            staged_paths.push((name, p));
        }
        let staged_refs: Vec<(&str, &Path)> = staged_paths.iter().map(|(n, p)| (*n, p.as_path())).collect();
        let script = build_duckdb_script(&staged_refs, &request.sql, &self.limits);

        let mut child = tokio::process::Command::new(&self.binary)
            .args(["-batch", "-jsonlines", ":memory:"])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .map_err(|e| {
                if e.kind() == std::io::ErrorKind::NotFound {
                    Error::Unsupported(format!(
                        "DuckDB binary '{}' not found; install duckdb or pass --duckdb-binary",
                        self.binary.display()
                    ))
                } else {
                    Error::Unavailable(format!("failed to spawn DuckDB worker: {e}"))
                }
            })?;

        if let Some(mut stdin) = child.stdin.take() {
            stdin
                .write_all(script.as_bytes())
                .await
                .map_err(|e| Error::Unavailable(format!("failed to write script to DuckDB worker: {e}")))?;
            let _ = stdin.shutdown().await;
        }

        let stdout = child.stdout.take().ok_or_else(|| Error::Unavailable("DuckDB stdout missing".into()))?;
        let stderr = child.stderr.take().ok_or_else(|| Error::Unavailable("DuckDB stderr missing".into()))?;
        let max_bytes = self.limits.bytes;

        let exec = async {
            let (out_res, err_res) = tokio::join!(read_bounded(stdout, max_bytes), read_bounded(stderr, 16 << 10));
            let Some(out_bytes) =
                out_res.map_err(|e| Error::Unavailable(format!("reading DuckDB stdout failed: {e}")))?
            else {
                let _ = child.kill().await;
                return Err(Error::TooLarge(format!("the result is larger than {} MiB", max_bytes >> 20)));
            };
            let err_bytes = err_res.ok().flatten().unwrap_or_default();
            let status =
                child.wait().await.map_err(|e| Error::Unavailable(format!("waiting for DuckDB worker failed: {e}")))?;
            if !status.success() {
                let msg = String::from_utf8_lossy(&err_bytes);
                let first = msg.lines().next().unwrap_or("DuckDB query failed").trim();
                if msg.contains("Out of Memory") || msg.contains("Memory") {
                    return Err(Error::TooLarge(format!("DuckDB memory limit exceeded: {first}")));
                }
                return Err(Error::Invalid(format!("DuckDB query error: {first}")));
            }
            parse_json_output(&out_bytes, self.limits.rows)
        };

        let (batch, truncated) = match tokio::time::timeout(self.limits.time, exec).await {
            Ok(res) => res?,
            Err(_) => {
                let _ = child.kill().await;
                return Err(Error::TooLarge(format!("the query ran longer than {} s", self.limits.time.as_secs_f64())));
            }
        };

        Ok(Answer { batch, snapshot, truncated })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn script_locks_external_access_uses_native_stdout_and_guards_trailing_comments() {
        let p = Path::new("/tmp/stage/runs.parquet");
        let limits = Limits { rows: 100, memory: 64 << 20, ..Limits::default() };
        let script = build_duckdb_script(&[("runs", p)], "SELECT name FROM runs -- trailing comment;", &limits);

        // Must NOT use COPY ... TO '/dev/stdout' (blocked by enable_external_access = false).
        assert!(!script.to_ascii_uppercase().contains("COPY "), "{script}");
        assert!(!script.contains("/dev/stdout"), "{script}");

        // Must load staged Parquet BEFORE locking down enable_external_access.
        let load_pos = script.find("read_parquet").unwrap();
        let lock_pos = script.find("SET enable_external_access = false;").unwrap();
        let query_pos = script.find("SELECT * FROM (\n").unwrap();
        assert!(load_pos < lock_pos && lock_pos < query_pos, "{script}");

        // Trailing `--` comment must be separated by a newline from `) AS _trk_q LIMIT 101;`.
        assert!(script.contains("-- trailing comment\n) AS _trk_q LIMIT 101;"), "{script}");
    }

    #[test]
    fn json_output_parses_jsonlines_and_detects_truncation() {
        let ndjson = b"{\"name\":\"r1\",\"step\":10,\"loss\":1.5,\"ok\":true}\n{\"name\":\"r2\",\"step\":20,\"loss\":null,\"ok\":false}\n{\"name\":\"r3\",\"step\":30,\"loss\":0.5,\"ok\":true}\n";
        let (batch, truncated) = parse_json_output(ndjson, 2).unwrap();
        assert!(truncated);
        assert_eq!(batch.num_rows(), 2);
        assert_eq!(batch.num_columns(), 4);
    }
}
