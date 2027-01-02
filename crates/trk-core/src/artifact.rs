//! Content-addressed blobs, versioned artifacts with mutable aliases, run DAG edges, and sweeps.

use crate::{Error, ProjectId, Result, RunId, check_slug, check_text};
use serde::{Deserialize, Serialize};
use serde_json::Value as Json;
use std::collections::BTreeMap;

/// Validates a 64-character hex BLAKE3 digest and returns its canonical lowercase form.
pub fn check_blake3(raw: &str) -> Result<String> {
    if raw.len() != 64 || !raw.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(Error::Invalid("blake3 digest must be 64 hexadecimal characters".into()));
    }
    Ok(raw.to_ascii_lowercase())
}

/// Validates a relative path inside an artifact or run file tree.
pub fn check_rel_path(kind: &str, path: &str) -> Result<()> {
    let safe = |part: &str| {
        !matches!(part, "" | "." | "..") && part.len() <= 200 && !part.contains(|c: char| c == '\\' || c.is_control())
    };
    if path.is_empty() || path.len() > 1024 || !path.split('/').all(safe) {
        return Err(Error::Invalid(format!("{kind} must be a clean relative path")));
    }
    Ok(())
}

/// True when `alias` has the shape of a version number (`0`, `1`, `v0`, `v1`, ...).
pub fn is_reserved_version_alias(alias: &str) -> bool {
    let digits = alias.strip_prefix(['v', 'V']).unwrap_or(alias);
    !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit())
}

/// Validates an artifact alias (e.g. `latest`, `best`, `prod-v2`).
pub fn check_alias(alias: &str) -> Result<()> {
    check_slug("alias", alias)?;
    if is_reserved_version_alias(alias) {
        return Err(Error::Invalid(format!("alias '{alias}' is reserved for immutable version numbers (e.g. v1, v2)")));
    }
    Ok(())
}

/// Validates an HTTP `Content-Type` header value stored on a blob or artifact file.
pub fn check_content_type(ct: &str) -> Result<()> {
    check_text("content_type", ct, 256)?;
    if ct.is_empty() || !ct.bytes().all(|b| b == b'\t' || (0x20..=0x7E).contains(&b)) {
        return Err(Error::Invalid("content_type must be visible ASCII".into()));
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ArtifactId(pub i64);

impl std::fmt::Display for ArtifactId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ArtifactVersionId(pub i64);

impl std::fmt::Display for ArtifactVersionId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

/// Catalog record of an org-scoped content-addressed blob.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlobRecord {
    pub org: String,
    pub blake3: String,
    pub size: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_type: Option<String>,
    pub created_at: i64,
    /// Temporary pin timestamp (epoch ms) so GC does not reclaim an uploaded blob before commit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_until_ms: Option<i64>,
}

/// `POST /v1/projects/{project}/blobs/presign`.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BlobPresignRequest {
    pub blake3: String,
    pub size: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_type: Option<String>,
}

/// Response of `POST /v1/projects/{project}/blobs/presign`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct BlobPresignResponse {
    pub exists: bool,
    pub blake3: String,
    pub size: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub upload_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub method: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at_ms: Option<i64>,
}

/// Response of `PUT /v1/blobs/upload/{token}`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct BlobUploaded {
    pub blake3: String,
    pub size: u64,
    pub stored: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ArtifactKind {
    #[default]
    Model,
    Checkpoint,
    Dataset,
    Table,
    Trace,
    #[serde(untagged)]
    Custom(String),
}

impl ArtifactKind {
    pub fn as_str(&self) -> &str {
        match self {
            Self::Model => "model",
            Self::Checkpoint => "checkpoint",
            Self::Dataset => "dataset",
            Self::Table => "table",
            Self::Trace => "trace",
            Self::Custom(s) => s,
        }
    }

    pub fn parse(s: &str) -> Self {
        match s {
            "model" => Self::Model,
            "checkpoint" => Self::Checkpoint,
            "dataset" => Self::Dataset,
            "table" => Self::Table,
            "trace" => Self::Trace,
            other => Self::Custom(other.to_owned()),
        }
    }
}

/// One entry in an artifact version's manifest.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArtifactFile {
    pub path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blake3: Option<String>,
    #[serde(default)]
    pub size: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_type: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub uri: Option<String>,
}

impl ArtifactFile {
    pub fn check(&mut self) -> Result<()> {
        check_rel_path("artifact file path", &self.path)?;
        if let Some(h) = &self.blake3 {
            self.blake3 = Some(check_blake3(h)?);
        }
        if let Some(ct) = &self.content_type {
            check_content_type(ct)?;
        }
        if let Some(uri) = &self.uri {
            check_text("uri", uri, 2048)?;
        }
        Ok(())
    }
}

/// Computes a deterministic BLAKE3 digest for a list of artifact files.
pub fn manifest_digest(files: &[ArtifactFile]) -> String {
    let mut sorted: Vec<&ArtifactFile> = files.iter().collect();
    sorted.sort_by(|a, b| a.path.cmp(&b.path));
    let mut h = blake3::Hasher::new();
    for f in sorted {
        h.update(f.path.as_bytes());
        h.update(&[0]);
        if let Some(b) = &f.blake3 {
            h.update(b.as_bytes());
        }
        h.update(&[0]);
        h.update(&f.size.to_le_bytes());
        if let Some(u) = &f.uri {
            h.update(u.as_bytes());
        }
        h.update(&[1]);
    }
    h.finalize().to_hex().to_string()
}

/// Named artifact collection inside a project.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct ArtifactRecord {
    pub id: ArtifactId,
    pub project: ProjectId,
    pub name: String,
    pub kind: ArtifactKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    pub created_at: i64,
    pub updated_at: i64,
}

fn default_committed() -> String {
    "committed".into()
}

/// One immutable version of an artifact (`v1`, `v2`, ...).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct ArtifactVersionRecord {
    pub id: ArtifactVersionId,
    pub artifact: ArtifactId,
    pub project: ProjectId,
    pub version_num: i32,
    pub digest_blake3: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub manifest_blob: Option<String>,
    #[serde(default)]
    pub files: Vec<ArtifactFile>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub producer_run: Option<RunId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub producer_step: Option<i64>,
    #[serde(default)]
    pub metadata: Json,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default = "default_committed")]
    pub state: String,
    pub created_at: i64,
}

/// Mutable pointer (`latest`, `best`, ...) to an immutable version number of an artifact.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArtifactAlias {
    pub artifact: ArtifactId,
    pub alias: String,
    pub version_num: i32,
    pub updated_at: i64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ArtifactEdgeDirection {
    Logged,
    Used,
}

impl ArtifactEdgeDirection {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Logged => "logged",
            Self::Used => "used",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "logged" => Some(Self::Logged),
            "used" => Some(Self::Used),
            _ => None,
        }
    }
}

/// Producer (`logged`) or consumer (`used`) edge between a run and an artifact version.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArtifactEdge {
    pub run: RunId,
    pub version: ArtifactVersionId,
    pub direction: ArtifactEdgeDirection,
    pub created_at: i64,
}

/// `POST /v1/projects/{project}/artifacts`.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateArtifact {
    pub name: String,
    #[serde(default)]
    pub kind: ArtifactKind,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub metadata: Json,
    #[serde(default)]
    pub files: Vec<ArtifactFile>,
    #[serde(default)]
    pub digest_blake3: Option<String>,
    #[serde(default)]
    pub manifest_blob: Option<String>,
    #[serde(default)]
    pub producer_run: Option<String>,
    #[serde(default)]
    pub producer_step: Option<i64>,
    #[serde(default)]
    pub consumer_runs: Vec<String>,
    #[serde(default)]
    pub aliases: Vec<String>,
    /// When false (default), the mutable `"latest"` alias is automatically moved to this version.
    #[serde(default)]
    pub skip_latest: bool,
    /// Optional initial state (`"committed"` or `"pending"`). Defaults to `"committed"`.
    #[serde(default)]
    pub state: Option<String>,
}

/// `PATCH /v1/projects/{project}/artifacts/{name}/{version_or_alias}`.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PatchArtifact {
    #[serde(default)]
    pub aliases_add: Vec<String>,
    #[serde(default)]
    pub aliases_remove: Vec<String>,
    #[serde(default)]
    pub used_by_runs: Vec<String>,
    #[serde(default)]
    pub logged_by_run: Option<String>,
    #[serde(default)]
    pub metadata: Option<Json>,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub state: Option<String>,
    #[serde(default)]
    pub files: Option<Vec<ArtifactFile>>,
    #[serde(default)]
    pub digest_blake3: Option<String>,
    #[serde(default)]
    pub manifest_blob: Option<String>,
}

/// Edge in an artifact DAG response, enriched with the run's name.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArtifactEdgeInfo {
    pub run_id: i64,
    pub run_name: String,
    pub direction: ArtifactEdgeDirection,
    pub created_at: i64,
}

/// Response of `POST /v1/projects/{project}/artifacts` and `GET .../{name}/{version_or_alias}`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ArtifactDetail {
    pub artifact: ArtifactRecord,
    pub version: ArtifactVersionRecord,
    pub version_label: String,
    pub aliases: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub producer_run_name: Option<String>,
    #[serde(default)]
    pub edges: Vec<ArtifactEdgeInfo>,
}

/// One entry in `GET /v1/projects/{project}/artifacts`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ArtifactSummary {
    pub artifact: ArtifactRecord,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub latest_version: Option<i32>,
    pub version_count: usize,
    #[serde(default)]
    pub aliases: BTreeMap<String, i32>,
}

/// One media asset, file, or artifact entry associated with a run (`GET .../runs/{run}/media`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct RunMediaItem {
    pub path: String,
    /// Coarse media category: `"image"`, `"audio"`, `"video"`, `"html"`, `"table"`, `"artifact"`, or `"file"`.
    pub kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub step: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_type: Option<String>,
    #[serde(default)]
    pub bytes: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blake3: Option<String>,
    /// Direct API or external URI for `Rerun`, `marimo`, or UI download/handoff.
    pub url: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub caption: Option<String>,
    /// Origin: `"event"`, `"file"`, or `"artifact"`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
}

/// Response of `GET /v1/projects/{project}/runs/{run}/media`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct RunMediaList {
    pub items: Vec<RunMediaItem>,
    /// Total matching media items before applying the response limit.
    #[serde(default)]
    pub total: usize,
    /// True when more media items exist than returned in `items`.
    #[serde(default)]
    pub truncated: bool,
}

/// Hyperparameter sweep record (persisted in catalog for compatibility and reproducibility).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct SweepRecord {
    pub id: i64,
    pub project: ProjectId,
    pub name: String,
    pub state: String,
    #[serde(default)]
    pub config: Json,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default)]
    pub run_count: i64,
    pub created_at: i64,
    pub updated_at: i64,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn blake3_validation_normalizes_hex() {
        let hex = "A".repeat(64);
        assert_eq!(check_blake3(&hex).unwrap(), "a".repeat(64));
        for bad in ["", "abc", &"g".repeat(64), &"a".repeat(63), &"a".repeat(65)] {
            assert!(check_blake3(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn manifest_digest_is_order_independent() {
        let a = ArtifactFile { path: "a.bin".into(), blake3: Some("0".repeat(64)), size: 10, ..Default::default() };
        let b = ArtifactFile { path: "b.bin".into(), blake3: Some("1".repeat(64)), size: 20, ..Default::default() };
        assert_eq!(manifest_digest(&[a.clone(), b.clone()]), manifest_digest(&[b, a]));
    }

    #[test]
    fn aliases_reject_version_labels_and_accept_named_tags() {
        for ok in ["latest", "best", "prod-v2", "v1-rc1", "v2.0"] {
            assert!(check_alias(ok).is_ok(), "{ok}");
        }
        for bad in ["v0", "v1", "v42", "V1", "0", "12", "", "a/b"] {
            assert!(check_alias(bad).is_err(), "{bad}");
        }
        assert!(check_content_type("application/octet-stream").is_ok());
        assert!(check_content_type("text/plain; charset=utf-8").is_ok());
        assert!(check_content_type("").is_err());
        assert!(check_content_type("text/plain; name=é").is_err());
    }
}
