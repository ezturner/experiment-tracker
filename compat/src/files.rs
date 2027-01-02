//! Files the client saves with a run: its config, requirements, summary, tables and console log.

use crate::{Adapter, Failure, Shared, base_url, raw_download_response, table_slug};
use axum::{
    body::Bytes,
    extract::{Path, State},
    http::{HeaderMap, StatusCode, header},
    response::Response,
};
use serde_json::{Value, json};
use trk_core::Result;

pub(crate) fn encode(segment: &str) -> String {
    let mut out = String::with_capacity(segment.len());
    for b in segment.bytes() {
        if b.is_ascii_alphanumeric() || b"-._~/".contains(&b) {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

impl Adapter {
    /// Tells the client where to upload each file: back to this server, by the name it reached it.
    pub async fn create_files(
        &self,
        principal: &trk_core::auth::Principal,
        input: &Value,
        headers: &HeaderMap,
    ) -> Result<Value> {
        let text = |k: &str| input.get(k).and_then(Value::as_str).unwrap_or("");
        let (entity, project, run) = (text("entityName"), text("projectName"), text("runName"));
        principal.require_project(&crate::project_slug(entity, project), trk_core::auth::ProjectAction::Write)?;
        let found = self.run(entity, project, run).await?;
        let header = |name: &str| headers.get(name).and_then(|v| v.to_str().ok());
        let entity = if entity.is_empty() { crate::LOCAL } else { entity };
        let part = |s: &str| encode(s).replace('/', "%2F");
        let base = format!("{}/files/{}/{}/{}/upload", base_url(headers), part(entity), part(project), part(run));
        let names = input.get("files").and_then(Value::as_array).into_iter().flatten().filter_map(Value::as_str);
        let files: Vec<Value> = names
            .map(|n| json!({ "id": n, "name": n, "displayName": n, "uploadUrl": format!("{base}/{}", encode(n)) }))
            .collect();
        // Uploads carry no credentials of their own; hand back the ones this request came with.
        let auth = header(header::AUTHORIZATION.as_str()).map(|v| format!("Authorization:{v}"));
        Ok(json!({ "runID": found.name, "uploadHeaders": auth.into_iter().collect::<Vec<_>>(), "files": files }))
    }
}

struct ParsedTableFile {
    name: String,
    step: i64,
    columns: Vec<String>,
    rows: Vec<Vec<Value>>,
}

/// If `name` is a wandb table JSON (`media/table/<key>_<step>_<hash>.table.json`), extracts the
/// table key and step, parses `columns` + `data`, and registers it as a queryable Parquet table.
fn parse_wandb_table_file(name: &str, body: &[u8]) -> Option<ParsedTableFile> {
    let base = name.rsplit('/').next()?;
    let stem = base.strip_suffix(".table.json")?;
    let v: Value = serde_json::from_slice(body).ok()?;
    let cols = v.get("columns")?.as_array()?;
    let columns: Vec<String> = cols.iter().map(|c| c.as_str().map(str::to_owned)).collect::<Option<_>>()?;
    if columns.is_empty() {
        return None;
    }
    let data = v.get("data")?.as_array()?;
    let mut rows = Vec::with_capacity(data.len());
    for r in data {
        let arr = r.as_array()?;
        if arr.len() != columns.len() {
            return None;
        }
        rows.push(arr.clone());
    }
    // wandb names uploaded tables like `eval_table_100_abcdef12.table.json` or `eval_table.table.json`.
    let parts: Vec<&str> = stem.rsplitn(3, '_').collect();
    let (table_key, step) = if parts.len() == 3
        && let Ok(s) = parts[1].parse::<i64>()
        && s >= 0
    {
        (parts[2], s)
    } else {
        (stem, 0)
    };
    Some(ParsedTableFile { name: table_slug(table_key), step, columns, rows })
}

pub async fn upload(
    State(app): State<Shared>,
    extensions: axum::http::Extensions,
    Path((entity, project, run, name)): Path<(String, String, String, String)>,
    body: Bytes,
) -> Result<StatusCode, Failure> {
    crate::principal_from(&extensions)?
        .require_project(&crate::project_slug(&entity, &project), trk_core::auth::ProjectAction::Write)?;
    let run = app.run(&entity, &project, &run).await?;
    app.store.save_file(run.id, &name, body.clone()).await?;
    if name.ends_with(".table.json")
        && let Some(t) = parse_wandb_table_file(&name, &body)
        && let Ok(batch) = trk_store::json_table_to_batch(&t.columns, &t.rows)
    {
        let _ = app.store.put_custom_table(run.id, &t.name, t.step, batch).await;
    }
    Ok(StatusCode::OK)
}

pub async fn download(
    State(app): State<Shared>,
    extensions: axum::http::Extensions,
    Path((entity, project, run, name)): Path<(String, String, String, String)>,
) -> Result<Response, Failure> {
    crate::principal_from(&extensions)?
        .require_project(&crate::project_slug(&entity, &project), trk_core::auth::ProjectAction::Read)?;
    let run = app.run(&entity, &project, &run).await?;
    let bytes = app.store.read_file(run.id, &name).await?;
    let kind = if name.ends_with(".json") || name.ends_with(".jsonl") {
        "application/json"
    } else if name.ends_with(".log") || name.ends_with(".txt") || name.ends_with(".yaml") || name.ends_with(".yml") {
        "text/plain; charset=utf-8"
    } else {
        "application/octet-stream"
    };
    Ok(raw_download_response(kind, bytes))
}

#[cfg(test)]
mod tests {
    #[test]
    fn upload_paths_are_escaped() {
        assert_eq!(super::encode("media/a b?#é.png"), "media/a%20b%3F%23%C3%A9.png");
    }

    #[test]
    fn wandb_table_json_is_parsed() {
        let body = br#"{"columns":["prompt","score"],"data":[["hi",1.0],["yo",0.5]]}"#;
        let t = super::parse_wandb_table_file("media/table/evals_250_deadbeef.table.json", body).unwrap();
        assert_eq!((t.name.as_str(), t.step, t.columns.len(), t.rows.len()), ("evals", 250, 2, 2));
    }
}
