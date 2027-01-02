//! Authentication and authorization domain types, RBAC evaluation, and wire DTOs.
//!
//! Compiles on `wasm32-unknown-unknown` and without optional features so `trk-server`,
//! `trk-store`, `trk-compat`, `trk-cli`, and `trk-ui` share one model.

use crate::{Error, Result, check_slug, check_text};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, fmt};

/// Prefix for issued API keys (`trk_k_<random>`).
pub const API_KEY_PREFIX: &str = "trk_k_";
/// Prefix for issued session tokens (`trk_s_<random>`).
pub const SESSION_TOKEN_PREFIX: &str = "trk_s_";
/// Name of the `HttpOnly` session cookie set after interactive sign-in.
pub const SESSION_COOKIE: &str = "trk_session";
/// Maximum allowed explicit API key lifetime (10 years).
pub const MAX_API_KEY_TTL_SECS: u64 = 10 * 365 * 86_400;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct UserId(pub i64);

impl fmt::Display for UserId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ApiKeyId(pub i64);

impl fmt::Display for ApiKeyId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// Ordered authorization role (`None < Viewer < Writer < Admin`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Role {
    /// No default project access unless granted via an explicit [`ProjectMembership`].
    None,
    /// Read-only access to runs, queries, traces, rollouts, logs, SQL, MCP, and watch streams.
    #[default]
    Viewer,
    /// Read + write access (create/update runs, ingest batches, upload tables/blobs/artifacts).
    Writer,
    /// Full access (delete runs, manage project memberships; global `Admin` manages users/system).
    Admin,
}

impl Role {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Viewer => "viewer",
            Self::Writer => "writer",
            Self::Admin => "admin",
        }
    }

    pub fn parse(raw: &str) -> Result<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "none" => Ok(Self::None),
            "viewer" | "read" | "reader" => Ok(Self::Viewer),
            "writer" | "write" | "editor" => Ok(Self::Writer),
            "admin" | "owner" => Ok(Self::Admin),
            other => Err(Error::Invalid(format!("unknown role '{other}'; expected none, viewer, writer, or admin"))),
        }
    }

    pub fn allows(self, required: Self) -> bool {
        self >= required
    }
}

impl fmt::Display for Role {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Action checked against a project scope.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ProjectAction {
    Read,
    Write,
    Admin,
}

impl ProjectAction {
    pub fn required_role(self) -> Role {
        match self {
            Self::Read => Role::Viewer,
            Self::Write => Role::Writer,
            Self::Admin => Role::Admin,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Read => "read",
            Self::Write => "write",
            Self::Admin => "admin",
        }
    }
}

/// Persisted user identity.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct UserRecord {
    pub id: UserId,
    /// Normalized lowercase email address (unique across users).
    pub email: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub picture: Option<String>,
    /// Identity provider (`"google"` or `"local"`).
    pub provider: String,
    /// Provider-scoped immutable subject identifier (e.g. Google OIDC `sub`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider_sub: Option<String>,
    /// Global role across projects (`Admin` also grants system administration).
    pub role: Role,
    #[serde(default)]
    pub disabled: bool,
    pub created_at: i64,
    pub updated_at: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_login_at: Option<i64>,
}

/// Explicit per-project role override for a user.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProjectMembership {
    pub project: String,
    pub user_id: UserId,
    pub role: Role,
    pub updated_at: i64,
}

/// Persisted API key record. Only `key_hash` (BLAKE3 hex) is stored; raw keys are returned once.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApiKeyRecord {
    pub id: ApiKeyId,
    pub user_id: UserId,
    pub name: String,
    /// Non-secret display prefix (e.g. `trk_k_ab12cd34`).
    pub prefix: String,
    /// Hex-encoded 32-byte BLAKE3 hash of the full raw key.
    pub key_hash: String,
    /// Maximum role cap for this key (`min(owner_effective_role, key.role)`).
    pub role: Role,
    /// When empty, inherits all projects accessible by the owning user.
    /// When non-empty, strictly restricts access to these project slugs.
    #[serde(default)]
    pub projects: Vec<String>,
    pub created_at: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_used_at: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revoked_at: Option<i64>,
}

impl ApiKeyRecord {
    pub fn is_active(&self, now_ms: i64) -> bool {
        self.revoked_at.is_none() && self.expires_at.is_none_or(|exp| now_ms < exp)
    }
}

/// Persisted interactive session record. Only `token_hash` (BLAKE3 hex) is stored.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionRecord {
    /// Non-secret opaque session ID (safe to display and revoke).
    pub id: String,
    pub user_id: UserId,
    /// Hex-encoded 32-byte BLAKE3 hash of the raw session cookie/token.
    pub token_hash: String,
    pub created_at: i64,
    pub expires_at: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_seen_at: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revoked_at: Option<i64>,
}

impl SessionRecord {
    pub fn is_active(&self, now_ms: i64) -> bool {
        self.revoked_at.is_none() && now_ms < self.expires_at
    }
}

/// How the caller authenticated.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AuthKind {
    /// Loopback server with no authentication configured.
    LocalOpen,
    /// Static bootstrap bearer/basic token (`--token` / `TRK_TOKEN`).
    StaticToken,
    /// Interactive session created via Google OAuth or login.
    Session,
    /// Scoped API key (`trk_k_...`).
    ApiKey,
}

/// HTTP transport that carried the caller's credential (drives CSRF checks for cookies).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AuthTransport {
    None,
    Header,
    Cookie,
}

/// Resolved identity and effective permissions attached to every authenticated request.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Principal {
    pub kind: AuthKind,
    pub transport: AuthTransport,
    pub user_id: Option<UserId>,
    pub email: Option<String>,
    pub name: Option<String>,
    pub picture: Option<String>,
    /// Effective global role across projects (already capped by API key `role`).
    pub global_role: Role,
    /// True only for full system administrators (never true for project-scoped or downgraded keys).
    pub is_system_admin: bool,
    /// Effective per-project role overrides (already capped by API key `role`).
    pub project_roles: BTreeMap<String, Role>,
    /// When `Some`, credential access is restricted strictly to these project slugs.
    pub scoped_projects: Option<Vec<String>>,
    pub api_key_id: Option<ApiKeyId>,
    pub session_id: Option<String>,
}

impl Principal {
    /// Unrestricted local loopback principal when auth is disabled.
    pub fn local_open() -> Self {
        Self {
            kind: AuthKind::LocalOpen,
            transport: AuthTransport::None,
            user_id: None,
            email: None,
            name: Some("local".into()),
            picture: None,
            global_role: Role::Admin,
            is_system_admin: true,
            project_roles: BTreeMap::new(),
            scoped_projects: None,
            api_key_id: None,
            session_id: None,
        }
    }

    /// Super-admin principal for the static `--token` / `TRK_TOKEN` credential.
    pub fn static_token() -> Self {
        Self {
            kind: AuthKind::StaticToken,
            transport: AuthTransport::Header,
            user_id: None,
            email: None,
            name: Some("token-admin".into()),
            picture: None,
            global_role: Role::Admin,
            is_system_admin: true,
            project_roles: BTreeMap::new(),
            scoped_projects: None,
            api_key_id: None,
            session_id: None,
        }
    }

    /// Builds a principal from a persisted user and their project memberships for a session.
    pub fn from_session(
        user: &UserRecord,
        memberships: &[ProjectMembership],
        session_id: String,
        transport: AuthTransport,
    ) -> Self {
        let project_roles = memberships.iter().map(|m| (m.project.clone(), m.role)).collect();
        Self {
            kind: AuthKind::Session,
            transport,
            user_id: Some(user.id),
            email: Some(user.email.clone()),
            name: user.name.clone(),
            picture: user.picture.clone(),
            global_role: user.role,
            is_system_admin: user.role == Role::Admin,
            project_roles,
            scoped_projects: None,
            api_key_id: None,
            session_id: Some(session_id),
        }
    }

    /// Builds a principal from a persisted user, memberships, and scoped API key.
    ///
    /// Effective permissions are always dynamically bounded by `min(current_user_role, key.role)`
    /// and intersected with `key.projects`, so demoting a user immediately downgrades their keys.
    pub fn from_api_key(
        user: &UserRecord,
        memberships: &[ProjectMembership],
        key: &ApiKeyRecord,
        transport: AuthTransport,
    ) -> Self {
        let scoped = !key.projects.is_empty();
        let cap = key.role;
        let global_role = user.role.min(cap);
        let project_roles = if user.role == Role::Admin {
            // A global admin has Admin on all projects; cap applies uniformly via `global_role`.
            BTreeMap::new()
        } else {
            memberships.iter().map(|m| (m.project.clone(), m.role.min(cap))).collect()
        };
        Self {
            kind: AuthKind::ApiKey,
            transport,
            user_id: Some(user.id),
            email: Some(user.email.clone()),
            name: user.name.clone(),
            picture: user.picture.clone(),
            global_role,
            is_system_admin: user.role == Role::Admin && cap == Role::Admin && !scoped,
            project_roles,
            scoped_projects: scoped.then(|| key.projects.clone()),
            api_key_id: Some(key.id),
            session_id: None,
        }
    }

    /// Effective role for a specific project slug.
    pub fn role_for_project(&self, project: &str) -> Role {
        if let Some(allowed) = &self.scoped_projects
            && !allowed.iter().any(|p| p == project)
        {
            return Role::None;
        }
        if self.is_system_admin {
            return Role::Admin;
        }
        self.project_roles.get(project).copied().unwrap_or(self.global_role)
    }

    pub fn can_project(&self, project: &str, action: ProjectAction) -> bool {
        self.role_for_project(project).allows(action.required_role())
    }

    pub fn require_project(&self, project: &str, action: ProjectAction) -> Result<()> {
        if self.can_project(project, action) {
            Ok(())
        } else {
            Err(Error::Forbidden(format!("insufficient permissions ({}) for project '{project}'", action.as_str())))
        }
    }

    pub fn require_system_admin(&self) -> Result<()> {
        if self.is_system_admin { Ok(()) } else { Err(Error::Forbidden("system admin role is required".into())) }
    }
}

/// Validates and normalizes an email address.
pub fn normalize_email(raw: &str) -> Result<String> {
    let email = raw.trim().to_ascii_lowercase();
    if email.len() < 3 || email.len() > 254 || email.chars().any(|c| c.is_control() || c.is_whitespace()) {
        return Err(Error::Invalid("invalid email address".into()));
    }
    let Some((local, domain)) = email.split_once('@') else {
        return Err(Error::Invalid("invalid email address".into()));
    };
    if local.is_empty() || domain.is_empty() || domain.contains('@') || !domain.contains('.') {
        return Err(Error::Invalid("invalid email address".into()));
    }
    Ok(email)
}

/// Validates a display name for an API key.
pub fn check_api_key_name(name: &str) -> Result<String> {
    let trimmed = name.trim();
    if trimmed.is_empty() {
        return Err(Error::Invalid("api key name must not be empty".into()));
    }
    check_text("name", trimmed, 128)?;
    Ok(trimmed.to_owned())
}

/// Validates a list of project slugs for API key scoping (deduplicated and sorted).
pub fn normalize_project_scopes(projects: &[String]) -> Result<Vec<String>> {
    let mut out = Vec::with_capacity(projects.len());
    for raw in projects {
        check_slug("project", raw)?;
        out.push(raw.clone());
    }
    out.sort();
    out.dedup();
    Ok(out)
}

/// Computes a validated API key expiration timestamp (`now_ms + ttl_secs * 1000`).
pub fn compute_api_key_expiry(now_ms: i64, ttl_secs: u64) -> Result<i64> {
    if ttl_secs == 0 {
        return Err(Error::Invalid("API key expiration must be positive".into()));
    }
    if ttl_secs > MAX_API_KEY_TTL_SECS {
        return Err(Error::Invalid(format!("API key expiration cannot exceed {} days", MAX_API_KEY_TTL_SECS / 86_400)));
    }
    let delta_ms = i64::try_from(ttl_secs)
        .ok()
        .and_then(|s| s.checked_mul(1000))
        .ok_or_else(|| Error::Invalid("API key expiration overflow".into()))?;
    now_ms.checked_add(delta_ms).ok_or_else(|| Error::Invalid("API key expiration overflow".into()))
}

/// Computes the hex-encoded BLAKE3 digest of a credential secret (API key or session token).
pub fn hash_secret(secret: &str) -> String {
    blake3::hash(secret.as_bytes()).to_hex().to_string()
}

// ------------------------------------------------------------------------------- wire DTOs

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct GoogleProviderInfo {
    pub enabled: bool,
    pub login_url: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AuthProvidersResponse {
    pub auth_required: bool,
    pub static_token_enabled: bool,
    pub providers: Vec<String>,
    pub google: GoogleProviderInfo,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct MeResponse {
    pub kind: AuthKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user_id: Option<UserId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub email: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub picture: Option<String>,
    pub role: Role,
    pub is_system_admin: bool,
    #[serde(default)]
    pub project_roles: BTreeMap<String, Role>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scoped_projects: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api_key_id: Option<ApiKeyId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
}

impl From<&Principal> for MeResponse {
    fn from(p: &Principal) -> Self {
        Self {
            kind: p.kind,
            user_id: p.user_id,
            email: p.email.clone(),
            name: p.name.clone(),
            picture: p.picture.clone(),
            role: p.global_role,
            is_system_admin: p.is_system_admin,
            project_roles: p.project_roles.clone(),
            scoped_projects: p.scoped_projects.clone(),
            api_key_id: p.api_key_id,
            session_id: p.session_id.clone(),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CreateUserRequest {
    pub email: String,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub role: Role,
    #[serde(default)]
    pub disabled: bool,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct PatchUserRequest {
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub role: Option<Role>,
    #[serde(default)]
    pub disabled: Option<bool>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SetProjectMemberRequest {
    pub role: Role,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ProjectMemberInfo {
    pub project: String,
    pub user_id: UserId,
    pub email: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    pub role: Role,
    pub updated_at: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CreateApiKeyRequest {
    pub name: String,
    #[serde(default)]
    pub role: Option<Role>,
    #[serde(default)]
    pub projects: Vec<String>,
    #[serde(default)]
    pub expires_in_secs: Option<u64>,
    /// System admins may mint keys on behalf of another user.
    #[serde(default)]
    pub user_id: Option<UserId>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApiKeyInfo {
    pub id: ApiKeyId,
    pub user_id: UserId,
    pub name: String,
    pub prefix: String,
    pub role: Role,
    #[serde(default)]
    pub projects: Vec<String>,
    pub created_at: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_used_at: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revoked_at: Option<i64>,
}

impl From<&ApiKeyRecord> for ApiKeyInfo {
    fn from(k: &ApiKeyRecord) -> Self {
        Self {
            id: k.id,
            user_id: k.user_id,
            name: k.name.clone(),
            prefix: k.prefix.clone(),
            role: k.role,
            projects: k.projects.clone(),
            created_at: k.created_at,
            expires_at: k.expires_at,
            last_used_at: k.last_used_at,
            revoked_at: k.revoked_at,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CreateApiKeyResponse {
    pub api_key: ApiKeyInfo,
    /// Full secret key value; returned exactly once on creation.
    pub token: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionInfo {
    pub id: String,
    pub user_id: UserId,
    pub created_at: i64,
    pub expires_at: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_seen_at: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revoked_at: Option<i64>,
}

impl From<&SessionRecord> for SessionInfo {
    fn from(s: &SessionRecord) -> Self {
        Self {
            id: s.id.clone(),
            user_id: s.user_id,
            created_at: s.created_at,
            expires_at: s.expires_at,
            last_seen_at: s.last_seen_at,
            revoked_at: s.revoked_at,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn user(role: Role) -> UserRecord {
        UserRecord {
            id: UserId(1),
            email: "alice@example.com".into(),
            name: Some("Alice".into()),
            picture: None,
            provider: "google".into(),
            provider_sub: Some("sub-1".into()),
            role,
            disabled: false,
            created_at: 1000,
            updated_at: 1000,
            last_login_at: Some(1000),
        }
    }

    #[test]
    fn role_ordering_and_parsing() {
        assert!(Role::None < Role::Viewer);
        assert!(Role::Viewer < Role::Writer);
        assert!(Role::Writer < Role::Admin);
        assert_eq!(Role::parse("ADMIN").unwrap(), Role::Admin);
        assert_eq!(Role::parse("writer").unwrap(), Role::Writer);
        assert_eq!(Role::parse("viewer").unwrap(), Role::Viewer);
        assert_eq!(Role::parse("none").unwrap(), Role::None);
        assert!(Role::parse("superuser").is_err());
    }

    #[test]
    fn rbac_effective_permissions_and_key_caps() {
        let m = vec![
            ProjectMembership { project: "alpha".into(), user_id: UserId(1), role: Role::Admin, updated_at: 1 },
            ProjectMembership { project: "beta".into(), user_id: UserId(1), role: Role::None, updated_at: 1 },
        ];
        let u = user(Role::Viewer);
        let sess = Principal::from_session(&u, &m, "sid-1".into(), AuthTransport::Cookie);
        assert!(!sess.is_system_admin);
        assert_eq!(sess.role_for_project("alpha"), Role::Admin);
        assert_eq!(sess.role_for_project("beta"), Role::None);
        assert_eq!(sess.role_for_project("gamma"), Role::Viewer);
        assert!(sess.can_project("alpha", ProjectAction::Admin));
        assert!(!sess.can_project("beta", ProjectAction::Read));
        assert!(sess.can_project("gamma", ProjectAction::Read));
        assert!(!sess.can_project("gamma", ProjectAction::Write));

        // API key scoped to `alpha` with Writer cap cannot exceed Writer or access `gamma`.
        let key = ApiKeyRecord {
            id: ApiKeyId(7),
            user_id: UserId(1),
            name: "ci".into(),
            prefix: "trk_k_12345678".into(),
            key_hash: "deadbeef".into(),
            role: Role::Writer,
            projects: vec!["alpha".into()],
            created_at: 1,
            expires_at: None,
            last_used_at: None,
            revoked_at: None,
        };
        let p = Principal::from_api_key(&u, &m, &key, AuthTransport::Header);
        assert!(!p.is_system_admin);
        assert_eq!(p.role_for_project("alpha"), Role::Writer);
        assert_eq!(p.role_for_project("gamma"), Role::None);

        // Even an Admin user's project-scoped Admin key is NOT a system admin.
        let admin = user(Role::Admin);
        let scoped_admin_key = ApiKeyRecord { role: Role::Admin, ..key };
        let pa = Principal::from_api_key(&admin, &[], &scoped_admin_key, AuthTransport::Header);
        assert!(!pa.is_system_admin);
        assert!(pa.require_system_admin().is_err());
        assert_eq!(pa.role_for_project("alpha"), Role::Admin);
        assert_eq!(pa.role_for_project("gamma"), Role::None);
    }

    #[test]
    fn email_normalization_and_validation() {
        assert_eq!(normalize_email("  Alice@Example.COM ").unwrap(), "alice@example.com");
        for bad in ["", "alice", "alice@", "@example.com", "a@b", "a b@example.com", "a@b@c.com"] {
            assert!(normalize_email(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn api_key_expiry_validation() {
        assert!(compute_api_key_expiry(1_000, 0).is_err());
        assert_eq!(compute_api_key_expiry(1_000, 60).unwrap(), 61_000);
        assert!(compute_api_key_expiry(1_000, MAX_API_KEY_TTL_SECS).is_ok());
        assert!(compute_api_key_expiry(1_000, MAX_API_KEY_TTL_SECS + 1).is_err());
        assert!(compute_api_key_expiry(i64::MAX, 1).is_err());
    }
}
