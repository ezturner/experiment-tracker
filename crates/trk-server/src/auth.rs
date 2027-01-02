//! Authentication (Google OAuth 2.0 / OIDC, sessions, scoped API keys, static token) and RBAC
//! management endpoints.

use crate::{
    Shared,
    error::{ApiError, ApiResult},
    routes::{Body, Named, Params},
};
use axum::{
    Json,
    extract::{FromRequestParts, State},
    http::{
        HeaderMap, HeaderValue, StatusCode,
        header::{CACHE_CONTROL, CONTENT_SECURITY_POLICY, CONTENT_TYPE, COOKIE, LOCATION, SET_COOKIE, X_FRAME_OPTIONS},
        request::Parts,
    },
    response::{IntoResponse, Response},
};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD as B64URL};
use ring::{
    aead::{AES_256_GCM, Aad, LessSafeKey, Nonce, UnboundKey},
    digest,
    rand::{SecureRandom, SystemRandom},
    signature,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    time::{Duration, Instant},
};
use tokio::sync::RwLock;
use trk_core::{
    Error, Result,
    auth::{
        API_KEY_PREFIX, ApiKeyId, ApiKeyInfo, ApiKeyRecord, AuthKind, AuthProvidersResponse, CreateApiKeyRequest,
        CreateApiKeyResponse, CreateUserRequest, GoogleProviderInfo, MeResponse, PatchUserRequest, Principal,
        ProjectAction, ProjectMemberInfo, Role, SESSION_COOKIE, SESSION_TOKEN_PREFIX, SessionInfo, SessionRecord,
        SetProjectMemberRequest, UserId, UserRecord, check_api_key_name, compute_api_key_expiry, hash_secret,
        normalize_email, normalize_project_scopes,
    },
    check_slug,
};

pub const GOOGLE_AUTH_URL: &str = "https://accounts.google.com/o/oauth2/v2/auth";
pub const GOOGLE_TOKEN_URL: &str = "https://oauth2.googleapis.com/token";
pub const GOOGLE_JWKS_URL: &str = "https://www.googleapis.com/oauth2/v3/certs";
pub const GOOGLE_ISSUER: &str = "https://accounts.google.com";
const OAUTH_TX_COOKIE: &str = "trk_oauth_tx";
const OAUTH_TX_AAD: &[u8] = b"trk-oauth-tx-v1";
const OAUTH_TX_TTL_MS: i64 = 10 * 60 * 1000;
const JWKS_REFRESH_COOLDOWN: Duration = Duration::from_secs(10);

/// Google OAuth 2.0 / OIDC configuration.
#[derive(Clone, Debug)]
pub struct GoogleOAuthConfig {
    pub client_id: String,
    pub client_secret: String,
    /// Explicit callback URL. Defaults to `<public_url>/v1/auth/google/callback` or request Host.
    pub redirect_uri: Option<String>,
    /// Optional email domain allowlist (case-insensitive, e.g. `company.com`).
    pub allowed_domains: Vec<String>,
    /// Optional explicit email allowlist (case-insensitive).
    pub allowed_emails: Vec<String>,
    /// Emails automatically promoted to `Role::Admin` on sign-in.
    pub admin_emails: Vec<String>,
    pub auth_url: String,
    pub token_url: String,
    pub jwks_url: String,
    pub issuer: String,
}

impl GoogleOAuthConfig {
    pub fn new(client_id: impl Into<String>, client_secret: impl Into<String>) -> Self {
        Self {
            client_id: client_id.into(),
            client_secret: client_secret.into(),
            redirect_uri: None,
            allowed_domains: vec![],
            allowed_emails: vec![],
            admin_emails: vec![],
            auth_url: GOOGLE_AUTH_URL.into(),
            token_url: GOOGLE_TOKEN_URL.into(),
            jwks_url: GOOGLE_JWKS_URL.into(),
            issuer: GOOGLE_ISSUER.into(),
        }
    }

    pub fn validate(&self) -> Result<()> {
        if self.client_id.trim().is_empty() {
            return Err(Error::invalid("Google OAuth requires --google-client-id (TRK_GOOGLE_CLIENT_ID)"));
        }
        if self.client_secret.trim().is_empty() {
            return Err(Error::invalid("Google OAuth requires --google-client-secret (TRK_GOOGLE_CLIENT_SECRET)"));
        }
        if let Some(uri) = &self.redirect_uri {
            let parsed = url::Url::parse(uri)
                .map_err(|e| Error::Invalid(format!("invalid --google-redirect-uri '{uri}': {e}")))?;
            if !matches!(parsed.scheme(), "http" | "https") {
                return Err(Error::invalid("--google-redirect-uri must use http:// or https://"));
            }
        }
        for (name, raw) in [("auth_url", &self.auth_url), ("token_url", &self.token_url), ("jwks_url", &self.jwks_url)]
        {
            let parsed = url::Url::parse(raw)
                .map_err(|e| Error::Invalid(format!("invalid Google OAuth {name} '{raw}': {e}")))?;
            if !matches!(parsed.scheme(), "http" | "https") {
                return Err(Error::Invalid(format!("Google OAuth {name} must use http:// or https://")));
            }
        }
        Ok(())
    }

    fn is_email_allowed(&self, email: &str, hd: Option<&str>) -> bool {
        let domain = email.split_once('@').map(|(_, d)| d).unwrap_or("");
        if self.allowed_emails.is_empty() && self.allowed_domains.is_empty() {
            return true;
        }
        if self.allowed_emails.iter().any(|e| e.trim().eq_ignore_ascii_case(email)) {
            return true;
        }
        let is_consumer_domain =
            |d: &str| d.eq_ignore_ascii_case("gmail.com") || d.eq_ignore_ascii_case("googlemail.com");
        self.allowed_domains.iter().any(|allowed| {
            let allowed = allowed.trim();
            if allowed.is_empty() {
                return false;
            }
            if is_consumer_domain(allowed) {
                hd.is_none() && domain.eq_ignore_ascii_case(allowed)
            } else {
                // Google Workspace domain restrictions MUST verify the `hd` claim so personal
                // Google accounts registered with a corporate email address cannot bypass policy.
                hd.is_some_and(|h| h.eq_ignore_ascii_case(allowed))
            }
        })
    }

    fn is_admin_email(&self, email: &str) -> bool {
        self.admin_emails.iter().any(|e| e.trim().eq_ignore_ascii_case(email))
    }
}

/// Server-wide authentication and authorization settings.
#[derive(Clone, Debug)]
pub struct AuthConfig {
    /// Enforce authentication even on loopback without `--token` or Google OAuth.
    pub required: bool,
    pub google: Option<GoogleOAuthConfig>,
    /// Canonical external origin (e.g. `https://trk.example.com`) for OAuth callbacks and cookies.
    pub public_url: Option<String>,
    /// Explicit shared signing secret (recommended for multi-replica cluster deployments).
    pub secret: Option<String>,
    /// Role granted to newly provisioned OAuth users not listed in `google.admin_emails`.
    pub default_role: Role,
    /// Interactive session lifetime in seconds (default 7 days).
    pub session_ttl_secs: u64,
    /// Force `Secure` cookie attribute (`None` auto-detects from HTTPS / `public_url`).
    pub cookie_secure: Option<bool>,
}

impl Default for AuthConfig {
    fn default() -> Self {
        Self {
            required: false,
            google: None,
            public_url: None,
            secret: None,
            default_role: Role::Viewer,
            session_ttl_secs: 7 * 24 * 3600,
            cookie_secure: None,
        }
    }
}

impl AuthConfig {
    pub fn is_enabled(&self, static_token: &Option<String>) -> bool {
        self.required || static_token.is_some() || self.google.is_some()
    }

    pub fn validate(&self) -> Result<()> {
        if self.default_role == Role::Admin {
            return Err(Error::invalid(
                "default role for new OAuth users cannot be 'admin'; use --google-admin-emails instead",
            ));
        }
        if self.session_ttl_secs < 60 {
            return Err(Error::invalid("session TTL must be at least 60 seconds"));
        }
        if self.secret.as_deref().is_some_and(|s| s.trim().len() < 16) {
            return Err(Error::invalid("--auth-secret (TRK_AUTH_SECRET) must have at least 16 characters"));
        }
        if let Some(url) = &self.public_url {
            let trimmed = url.trim_end_matches('/');
            if !crate::routes::is_origin(trimmed) {
                return Err(Error::Invalid(format!("'{}' is not an origin such as https://trk.example.com", url)));
            }
        }
        if let Some(google) = &self.google {
            google.validate()?;
        }
        Ok(())
    }
}

/// Axum extractor retrieving the authenticated [`Principal`] inserted by [`crate::guard::check`].
#[derive(Clone, Debug)]
pub struct Auth(pub Principal);

impl<S: Send + Sync> FromRequestParts<S> for Auth {
    type Rejection = ApiError;

    async fn from_request_parts(parts: &mut Parts, _state: &S) -> ApiResult<Self> {
        parts.extensions.get::<Principal>().cloned().map(Self).ok_or(ApiError::Unauthorized)
    }
}

/// Runtime auth state held on `App` (signing key, HTTP client for OAuth/JWKS, JWKS cache).
pub(crate) struct AuthRuntime {
    pub config: AuthConfig,
    /// Shared secret string for blob presigning and OAuth transaction AEAD key derivation.
    pub signing_secret: String,
    aead_key: LessSafeKey,
    http: Option<reqwest::Client>,
    jwks: RwLock<CachedJwks>,
}

#[derive(Default)]
struct CachedJwks {
    keys: Vec<Jwk>,
    expires_at: Option<Instant>,
    last_refresh: Option<Instant>,
}

#[derive(Clone, Debug, Deserialize)]
struct JwksDoc {
    keys: Vec<Jwk>,
}

#[derive(Clone, Debug, Deserialize)]
struct Jwk {
    #[serde(default)]
    kid: Option<String>,
    kty: String,
    #[serde(default, rename = "use")]
    key_use: Option<String>,
    #[serde(default)]
    alg: Option<String>,
    #[serde(default)]
    n: Option<String>,
    #[serde(default)]
    e: Option<String>,
    #[serde(default)]
    crv: Option<String>,
    #[serde(default)]
    x: Option<String>,
    #[serde(default)]
    y: Option<String>,
}

impl AuthRuntime {
    pub fn new(config: AuthConfig, static_token: Option<&str>) -> Self {
        let signing_secret = config
            .secret
            .clone()
            .or_else(|| static_token.map(str::to_owned))
            .or_else(|| config.google.as_ref().map(|g| g.client_secret.clone()))
            .unwrap_or_else(|| random_b64url::<32>().expect("system CSPRNG must be available"));
        let raw_key = blake3::derive_key("trk-oauth-tx-v1", signing_secret.as_bytes());
        let aead_key = LessSafeKey::new(UnboundKey::new(&AES_256_GCM, &raw_key).expect("32-byte AES-256 key"));
        let http = config.google.as_ref().and_then(|g| {
            match trk_core::http::build_client(&g.token_url, Duration::from_secs(5), Some(Duration::from_secs(15))) {
                Ok(c) => Some(c),
                Err(e) => {
                    tracing::error!("failed to build Google OAuth HTTP client: {e}");
                    None
                }
            }
        });
        Self { config, signing_secret, aead_key, http, jwks: RwLock::new(CachedJwks::default()) }
    }

    pub fn is_enabled(&self, static_token: &Option<String>) -> bool {
        self.config.is_enabled(static_token)
    }

    fn seal_tx(&self, tx: &OAuthTx) -> Result<String> {
        let mut plaintext = serde_json::to_vec(tx).map_err(|e| Error::Invalid(format!("oauth tx: {e}")))?;
        let nonce_bytes = random_bytes::<12>()?;
        let nonce = Nonce::assume_unique_for_key(nonce_bytes);
        self.aead_key
            .seal_in_place_append_tag(nonce, Aad::from(OAUTH_TX_AAD), &mut plaintext)
            .map_err(|_| Error::Unavailable("failed to encrypt oauth state".into()))?;
        let mut blob = Vec::with_capacity(12 + plaintext.len());
        blob.extend_from_slice(&nonce_bytes);
        blob.extend_from_slice(&plaintext);
        Ok(B64URL.encode(blob))
    }

    fn open_tx(&self, cookie_val: &str, now_ms: i64) -> Option<OAuthTx> {
        let mut raw = B64URL.decode(cookie_val.trim()).ok()?;
        if raw.len() <= 12 + AES_256_GCM.tag_len() {
            return None;
        }
        let nonce_bytes: [u8; 12] = raw[..12].try_into().ok()?;
        let mut ct = raw.split_off(12);
        let nonce = Nonce::assume_unique_for_key(nonce_bytes);
        let pt = self.aead_key.open_in_place(nonce, Aad::from(OAUTH_TX_AAD), &mut ct).ok()?;
        let tx: OAuthTx = serde_json::from_slice(pt).ok()?;
        if now_ms > tx.exp_ms {
            return None;
        }
        Some(tx)
    }

    async fn fetch_jwks(&self, google: &GoogleOAuthConfig, force: bool) -> Result<Vec<Jwk>> {
        let now = Instant::now();
        {
            let cache = self.jwks.read().await;
            if !force && cache.expires_at.is_some_and(|exp| now < exp) && !cache.keys.is_empty() {
                return Ok(cache.keys.clone());
            }
            if force
                && cache.last_refresh.is_some_and(|t| now.saturating_duration_since(t) < JWKS_REFRESH_COOLDOWN)
                && !cache.keys.is_empty()
            {
                return Ok(cache.keys.clone());
            }
        }
        let http =
            self.http.as_ref().ok_or_else(|| Error::Unavailable("Google OAuth HTTP client unavailable".into()))?;
        let resp = http
            .get(&google.jwks_url)
            .send()
            .await
            .map_err(|e| Error::Unavailable(format!("failed to fetch Google JWKS: {e}")))?;
        if !resp.status().is_success() {
            return Err(Error::Unavailable(format!("Google JWKS returned HTTP {}", resp.status())));
        }
        let ttl = parse_cache_max_age(resp.headers()).unwrap_or(Duration::from_secs(3600));
        let doc: JwksDoc =
            resp.json().await.map_err(|e| Error::Unavailable(format!("invalid Google JWKS JSON: {e}")))?;
        if doc.keys.is_empty() {
            return Err(Error::Unavailable("Google JWKS returned zero keys".into()));
        }
        let mut cache = self.jwks.write().await;
        cache.keys = doc.keys.clone();
        cache.expires_at = Some(now + ttl);
        cache.last_refresh = Some(now);
        Ok(doc.keys)
    }
}

#[derive(Debug, Serialize, Deserialize)]
struct OAuthTx {
    state: String,
    nonce: String,
    pkce_verifier: String,
    next: String,
    redirect_uri: String,
    exp_ms: i64,
}

fn parse_cache_max_age(headers: &HeaderMap) -> Option<Duration> {
    let cc = headers.get(CACHE_CONTROL)?.to_str().ok()?;
    for part in cc.split(',') {
        let part = part.trim();
        if let Some(secs) = part.strip_prefix("max-age=").and_then(|s| s.trim().parse::<u64>().ok()) {
            return Some(Duration::from_secs(secs.clamp(300, 3600)));
        }
    }
    None
}

pub fn random_bytes<const N: usize>() -> Result<[u8; N]> {
    let rng = SystemRandom::new();
    let mut buf = [0u8; N];
    rng.fill(&mut buf).map_err(|_| Error::Unavailable("system randomness unavailable".into()))?;
    Ok(buf)
}

fn random_b64url<const N: usize>() -> Result<String> {
    Ok(B64URL.encode(random_bytes::<N>()?))
}

pub fn mint_api_key() -> Result<(String, String, String)> {
    let raw = format!("{API_KEY_PREFIX}{}", random_b64url::<32>()?);
    let prefix = raw.chars().take(14).collect();
    let hash = hash_secret(&raw);
    Ok((raw, prefix, hash))
}

pub fn mint_session_token() -> Result<(String, String, String)> {
    let id = format!("sess_{}", random_b64url::<12>()?);
    let raw = format!("{SESSION_TOKEN_PREFIX}{}", random_b64url::<32>()?);
    let hash = hash_secret(&raw);
    Ok((id, raw, hash))
}

pub fn pkce_s256(verifier: &str) -> String {
    let digest = digest::digest(&digest::SHA256, verifier.as_bytes());
    B64URL.encode(digest.as_ref())
}

pub fn constant_time_eq(a: &str, b: &str) -> bool {
    blake3::hash(a.as_bytes()) == blake3::hash(b.as_bytes())
}

/// Extracts a named cookie value from the HTTP `Cookie` header.
pub fn cookie_value(headers: &HeaderMap, name: &str) -> Option<String> {
    for raw in headers.get_all(COOKIE) {
        let Ok(text) = raw.to_str() else { continue };
        for pair in text.split(';') {
            let Some((k, v)) = pair.trim().split_once('=') else { continue };
            if k.trim() == name {
                let val = v.trim();
                if !val.is_empty() {
                    return Some(val.to_owned());
                }
            }
        }
    }
    None
}

/// Validates a post-login redirect path so it can never redirect to another origin.
pub fn sanitize_next(next: Option<&str>) -> String {
    let Some(raw) = next.map(str::trim) else {
        return "/".into();
    };
    if !raw.starts_with('/')
        || raw.starts_with("//")
        || raw.starts_with("/\\")
        || raw.contains('\\')
        || raw.bytes().any(|b| b < 0x20 || b == 0x7f)
    {
        return "/".into();
    }
    raw.to_owned()
}

pub(crate) fn cookie_is_secure(app: &Shared, headers: &HeaderMap) -> bool {
    if let Some(secure) = app.auth.config.cookie_secure {
        return secure;
    }
    if let Some(public_url) = &app.auth.config.public_url {
        return public_url.starts_with("https://");
    }
    headers
        .get("x-forwarded-proto")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.split(',').next())
        .is_some_and(|s| s.trim().eq_ignore_ascii_case("https"))
}

fn build_cookie(name: &str, value: &str, path: &str, max_age: u64, secure: bool) -> Result<HeaderValue> {
    let sec = if secure { "; Secure" } else { "" };
    let raw = format!("{name}={value}; HttpOnly; SameSite=Lax; Path={path}; Max-Age={max_age}{sec}");
    HeaderValue::from_str(&raw).map_err(|_| Error::Invalid("invalid cookie header".into()))
}

fn clear_cookie(name: &str, path: &str, secure: bool) -> HeaderValue {
    let sec = if secure { "; Secure" } else { "" };
    HeaderValue::from_str(&format!("{name}=; HttpOnly; SameSite=Lax; Path={path}; Max-Age=0{sec}"))
        .unwrap_or_else(|_| HeaderValue::from_static(""))
}

fn resolve_redirect_uri(app: &Shared, google: &GoogleOAuthConfig, headers: &HeaderMap) -> String {
    if let Some(uri) = &google.redirect_uri {
        return uri.clone();
    }
    let base = match &app.auth.config.public_url {
        Some(url) => url.trim_end_matches('/').to_owned(),
        None => crate::routes::request_base_url(headers),
    };
    format!("{base}/v1/auth/google/callback")
}

// ------------------------------------------------------------------------------- OIDC JWT verification

#[derive(Deserialize)]
struct JwtHeader {
    alg: String,
    #[serde(default)]
    kid: Option<String>,
}

#[derive(Debug, Deserialize)]
struct GoogleIdClaims {
    iss: String,
    sub: String,
    aud: Value,
    #[serde(default)]
    azp: Option<String>,
    exp: i64,
    #[serde(default)]
    iat: Option<i64>,
    #[serde(default)]
    nbf: Option<i64>,
    #[serde(default)]
    nonce: Option<String>,
    #[serde(default)]
    email: Option<String>,
    #[serde(default)]
    email_verified: Option<Value>,
    #[serde(default)]
    hd: Option<String>,
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    picture: Option<String>,
}

#[derive(Debug)]
struct VerifiedGoogleUser {
    sub: String,
    email: String,
    hd: Option<String>,
    name: Option<String>,
    picture: Option<String>,
}

fn verify_jwk_signature(alg: &str, jwk: &Jwk, signing_input: &[u8], sig: &[u8]) -> bool {
    if jwk.key_use.as_deref().is_some_and(|u| u != "sig") {
        return false;
    }
    if jwk.alg.as_deref().is_some_and(|a| a != alg) {
        return false;
    }
    match (alg, jwk.kty.as_str()) {
        ("RS256", "RSA") => {
            let (Some(n_b64), Some(e_b64)) = (&jwk.n, &jwk.e) else { return false };
            let (Ok(n), Ok(e)) = (B64URL.decode(n_b64), B64URL.decode(e_b64)) else { return false };
            let pk = signature::RsaPublicKeyComponents { n, e };
            pk.verify(&signature::RSA_PKCS1_2048_8192_SHA256, signing_input, sig).is_ok()
        }
        ("ES256", "EC") => {
            if jwk.crv.as_deref() != Some("P-256") {
                return false;
            }
            let (Some(x_b64), Some(y_b64)) = (&jwk.x, &jwk.y) else { return false };
            let (Ok(x), Ok(y)) = (B64URL.decode(x_b64), B64URL.decode(y_b64)) else { return false };
            if x.len() != 32 || y.len() != 32 {
                return false;
            }
            let mut uncompressed = Vec::with_capacity(65);
            uncompressed.push(0x04);
            uncompressed.extend_from_slice(&x);
            uncompressed.extend_from_slice(&y);
            let pk = signature::UnparsedPublicKey::new(&signature::ECDSA_P256_SHA256_FIXED, uncompressed);
            pk.verify(signing_input, sig).is_ok()
        }
        _ => false,
    }
}

fn audience_matches(aud: &Value, azp: Option<&str>, client_id: &str) -> bool {
    if azp.is_some_and(|a| a != client_id) {
        return false;
    }
    match aud {
        Value::String(s) => s == client_id,
        Value::Array(arr) => {
            let contains = arr.iter().any(|v| v.as_str() == Some(client_id));
            contains && (arr.len() == 1 || azp == Some(client_id))
        }
        _ => false,
    }
}

fn issuer_matches(configured: &str, actual: &str) -> bool {
    if actual == configured {
        return true;
    }
    configured == GOOGLE_ISSUER && actual == "accounts.google.com"
}

fn email_is_verified(v: Option<&Value>) -> bool {
    match v {
        Some(Value::Bool(b)) => *b,
        Some(Value::String(s)) => s.eq_ignore_ascii_case("true"),
        _ => false,
    }
}

async fn verify_google_id_token(
    app: &Shared,
    google: &GoogleOAuthConfig,
    id_token: &str,
    expected_nonce: &str,
    now_secs: i64,
) -> Result<VerifiedGoogleUser> {
    let mut parts = id_token.split('.');
    let (Some(h_b64), Some(p_b64), Some(s_b64), None) = (parts.next(), parts.next(), parts.next(), parts.next()) else {
        return Err(Error::Invalid("malformed Google ID token".into()));
    };
    let header_bytes = B64URL.decode(h_b64).map_err(|_| Error::Invalid("invalid ID token header".into()))?;
    let header: JwtHeader =
        serde_json::from_slice(&header_bytes).map_err(|_| Error::Invalid("invalid ID token header JSON".into()))?;
    if !matches!(header.alg.as_str(), "RS256" | "ES256") {
        return Err(Error::Invalid(format!("unsupported ID token algorithm '{}'", header.alg)));
    }
    let sig_bytes = B64URL.decode(s_b64).map_err(|_| Error::Invalid("invalid ID token signature".into()))?;
    let signing_input = format!("{h_b64}.{p_b64}");

    let mut keys = app.auth.fetch_jwks(google, false).await?;
    let find_key = |keys: &[Jwk], kid: Option<&str>| -> Option<Jwk> {
        match kid {
            Some(kid) => keys.iter().find(|k| k.kid.as_deref() == Some(kid)).cloned(),
            None if keys.len() == 1 => keys.first().cloned(),
            None => None,
        }
    };
    let jwk = match find_key(&keys, header.kid.as_deref()) {
        Some(k) => k,
        None => {
            keys = app.auth.fetch_jwks(google, true).await?;
            find_key(&keys, header.kid.as_deref())
                .ok_or_else(|| Error::Invalid("unknown Google signing key id (kid)".into()))?
        }
    };
    if !verify_jwk_signature(&header.alg, &jwk, signing_input.as_bytes(), &sig_bytes) {
        return Err(Error::Invalid("Google ID token signature verification failed".into()));
    }

    let payload_bytes = B64URL.decode(p_b64).map_err(|_| Error::Invalid("invalid ID token payload".into()))?;
    let claims: GoogleIdClaims =
        serde_json::from_slice(&payload_bytes).map_err(|_| Error::Invalid("invalid ID token claims".into()))?;

    if !issuer_matches(&google.issuer, &claims.iss) {
        return Err(Error::Invalid("Google ID token issuer mismatch".into()));
    }
    if !audience_matches(&claims.aud, claims.azp.as_deref(), &google.client_id) {
        return Err(Error::Invalid("Google ID token audience mismatch".into()));
    }
    if now_secs > claims.exp.saturating_add(60) {
        return Err(Error::Invalid("Google ID token has expired".into()));
    }
    if let Some(iat) = claims.iat
        && iat > now_secs.saturating_add(300)
    {
        return Err(Error::Invalid("Google ID token issued in the future".into()));
    }
    if let Some(nbf) = claims.nbf
        && now_secs.saturating_add(60) < nbf
    {
        return Err(Error::Invalid("Google ID token is not valid yet".into()));
    }
    let Some(nonce) = claims.nonce.as_deref() else {
        return Err(Error::Invalid("Google ID token is missing nonce".into()));
    };
    if !constant_time_eq(nonce, expected_nonce) {
        return Err(Error::Invalid("Google ID token nonce mismatch".into()));
    }
    if claims.sub.trim().is_empty() {
        return Err(Error::Invalid("Google ID token subject is empty".into()));
    }
    let raw_email = claims.email.as_deref().ok_or_else(|| Error::Invalid("Google ID token is missing email".into()))?;
    if !email_is_verified(claims.email_verified.as_ref()) {
        return Err(Error::Forbidden("Google account email must be verified".into()));
    }
    let email = normalize_email(raw_email)?;
    Ok(VerifiedGoogleUser { sub: claims.sub, email, hd: claims.hd, name: claims.name, picture: claims.picture })
}

// ------------------------------------------------------------------------------- HTTP handlers

/// `GET /v1/auth/providers`: unauthenticated discovery of auth mode and Google OAuth.
pub(crate) async fn providers(State(app): State<Shared>) -> Json<AuthProvidersResponse> {
    let google_enabled = app.auth.config.google.is_some();
    let mut list = vec![];
    if google_enabled {
        list.push("google".into());
    }
    Json(AuthProvidersResponse {
        auth_required: app.auth.is_enabled(&app.options.token),
        static_token_enabled: app.options.token.is_some(),
        providers: list,
        google: GoogleProviderInfo { enabled: google_enabled, login_url: "/v1/auth/google/login".into() },
    })
}

/// `GET /auth/login`: self-contained HTML sign-in and API key helper page.
pub(crate) async fn login_page() -> Response {
    let policy = "default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; connect-src 'self'; \
                  img-src 'self' https: data:; base-uri 'none'; form-action 'self'; frame-ancestors 'none'";
    let mut resp = ([(CONTENT_TYPE, "text/html; charset=utf-8")], include_str!("login.html")).into_response();
    let h = resp.headers_mut();
    h.insert(CONTENT_SECURITY_POLICY, HeaderValue::from_static(policy));
    h.insert(X_FRAME_OPTIONS, HeaderValue::from_static("DENY"));
    h.insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
    resp
}

#[derive(Deserialize)]
pub(crate) struct LoginQuery {
    #[serde(default)]
    next: Option<String>,
}

/// `GET /v1/auth/google/login`: starts Google OAuth 2.0 + OIDC Authorization Code + PKCE flow.
pub(crate) async fn google_login(
    State(app): State<Shared>,
    headers: HeaderMap,
    Params(q): Params<LoginQuery>,
) -> ApiResult<Response> {
    let google = app
        .auth
        .config
        .google
        .as_ref()
        .ok_or_else(|| Error::Unsupported("Google OAuth is not configured on this server".into()))?;
    let state = random_b64url::<32>()?;
    let nonce = random_b64url::<32>()?;
    let pkce_verifier = random_b64url::<32>()?;
    let challenge = pkce_s256(&pkce_verifier);
    let next = sanitize_next(q.next.as_deref());
    let redirect_uri = resolve_redirect_uri(&app, google, &headers);
    let exp_ms = trk_store::now_ms().saturating_add(OAUTH_TX_TTL_MS);

    let tx = OAuthTx {
        state: state.clone(),
        nonce: nonce.clone(),
        pkce_verifier,
        next,
        redirect_uri: redirect_uri.clone(),
        exp_ms,
    };
    let sealed = app.auth.seal_tx(&tx)?;

    let mut auth_url =
        url::Url::parse(&google.auth_url).map_err(|e| Error::Unavailable(format!("invalid Google auth URL: {e}")))?;
    {
        let mut pairs = auth_url.query_pairs_mut();
        pairs
            .append_pair("client_id", &google.client_id)
            .append_pair("redirect_uri", &redirect_uri)
            .append_pair("response_type", "code")
            .append_pair("scope", "openid email profile")
            .append_pair("state", &state)
            .append_pair("nonce", &nonce)
            .append_pair("code_challenge", &challenge)
            .append_pair("code_challenge_method", "S256")
            .append_pair("prompt", "select_account");
        if google.allowed_domains.len() == 1 && google.allowed_emails.is_empty() {
            pairs.append_pair("hd", google.allowed_domains[0].trim());
        }
    }

    let secure = cookie_is_secure(&app, &headers);
    let tx_cookie = build_cookie(OAUTH_TX_COOKIE, &sealed, "/v1/auth/google", 600, secure)?;
    let location = HeaderValue::from_str(auth_url.as_str())
        .map_err(|_| Error::Unavailable("invalid Google authorization redirect URL".into()))?;
    let mut resp = StatusCode::FOUND.into_response();
    let h = resp.headers_mut();
    h.insert(LOCATION, location);
    h.insert(SET_COOKIE, tx_cookie);
    h.insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
    Ok(resp)
}

#[derive(Deserialize)]
pub(crate) struct CallbackQuery {
    #[serde(default)]
    code: Option<String>,
    #[serde(default)]
    state: Option<String>,
    #[serde(default)]
    error: Option<String>,
    #[serde(default)]
    error_description: Option<String>,
}

#[derive(Deserialize)]
struct TokenResponse {
    #[serde(default)]
    id_token: Option<String>,
}

/// `GET /v1/auth/google/callback`: verifies state, exchanges code+PKCE, verifies OIDC ID token,
/// provisions user, mints durable session, sets `HttpOnly` cookie, and redirects.
pub(crate) async fn google_callback(
    State(app): State<Shared>,
    headers: HeaderMap,
    Params(q): Params<CallbackQuery>,
) -> ApiResult<Response> {
    let google = app
        .auth
        .config
        .google
        .as_ref()
        .ok_or_else(|| Error::Unsupported("Google OAuth is not configured on this server".into()))?;
    let secure = cookie_is_secure(&app, &headers);
    let clear_tx = clear_cookie(OAUTH_TX_COOKIE, "/v1/auth/google", secure);

    if let Some(err) = q.error {
        let desc = q.error_description.unwrap_or(err);
        let mut resp = ApiError::Store(Error::Invalid(format!("Google sign-in failed: {desc}"))).into_response();
        resp.headers_mut().append(SET_COOKIE, clear_tx);
        return Ok(resp);
    }

    let (Some(code), Some(state)) = (q.code.as_deref(), q.state.as_deref()) else {
        let mut resp = ApiError::Store(Error::Invalid("missing OAuth code or state".into())).into_response();
        resp.headers_mut().append(SET_COOKIE, clear_tx);
        return Ok(resp);
    };
    let now_ms = trk_store::now_ms();
    let Some(tx) = cookie_value(&headers, OAUTH_TX_COOKIE).and_then(|v| app.auth.open_tx(&v, now_ms)) else {
        let mut resp = ApiError::Store(Error::Invalid("missing or expired OAuth state cookie".into())).into_response();
        resp.headers_mut().append(SET_COOKIE, clear_tx);
        return Ok(resp);
    };
    if !constant_time_eq(state, &tx.state) {
        let mut resp = ApiError::Store(Error::Forbidden("OAuth state mismatch (possible CSRF)".into())).into_response();
        resp.headers_mut().append(SET_COOKIE, clear_tx);
        return Ok(resp);
    }

    let http =
        app.auth.http.as_ref().ok_or_else(|| Error::Unavailable("Google OAuth HTTP client unavailable".into()))?;
    let form = [
        ("code", code),
        ("client_id", google.client_id.as_str()),
        ("client_secret", google.client_secret.as_str()),
        ("redirect_uri", tx.redirect_uri.as_str()),
        ("grant_type", "authorization_code"),
        ("code_verifier", tx.pkce_verifier.as_str()),
    ];
    let body = url::form_urlencoded::Serializer::new(String::new()).extend_pairs(form).finish();
    let token_resp = http
        .post(&google.token_url)
        .header(CONTENT_TYPE, "application/x-www-form-urlencoded")
        .body(body)
        .send()
        .await
        .map_err(|e| Error::Unavailable(format!("Google token exchange failed: {e}")))?;
    if !token_resp.status().is_success() {
        tracing::warn!("Google token exchange returned HTTP {}", token_resp.status());
        let mut resp =
            ApiError::Store(Error::Invalid("Google authorization code exchange failed".into())).into_response();
        resp.headers_mut().append(SET_COOKIE, clear_tx);
        return Ok(resp);
    }
    let tokens: TokenResponse =
        token_resp.json().await.map_err(|e| Error::Unavailable(format!("invalid Google token response: {e}")))?;
    let Some(id_token) = tokens.id_token.as_deref() else {
        let mut resp =
            ApiError::Store(Error::Invalid("Google response did not include an id_token".into())).into_response();
        resp.headers_mut().append(SET_COOKIE, clear_tx);
        return Ok(resp);
    };

    let verified = match verify_google_id_token(&app, google, id_token, &tx.nonce, now_ms / 1000).await {
        Ok(v) => v,
        Err(e) => {
            let mut resp = ApiError::Store(e).into_response();
            resp.headers_mut().append(SET_COOKIE, clear_tx);
            return Ok(resp);
        }
    };
    if !google.is_email_allowed(&verified.email, verified.hd.as_deref()) {
        let mut resp = ApiError::Forbidden("this Google account is not allowed on this server").into_response();
        resp.headers_mut().append(SET_COOKIE, clear_tx);
        return Ok(resp);
    }

    let promote_admin = google.is_admin_email(&verified.email);
    let user = match app
        .store
        .runs
        .upsert_oauth_user(
            "google",
            &verified.sub,
            &verified.email,
            verified.name,
            verified.picture,
            app.auth.config.default_role,
            promote_admin,
        )
        .await
    {
        Ok(u) => u,
        Err(e) => {
            let mut resp = ApiError::Store(e).into_response();
            resp.headers_mut().append(SET_COOKIE, clear_tx);
            return Ok(resp);
        }
    };
    if user.disabled {
        let mut resp = ApiError::Forbidden("user account is disabled").into_response();
        resp.headers_mut().append(SET_COOKIE, clear_tx);
        return Ok(resp);
    }

    let (session_id, raw_session, token_hash) = match mint_session_token() {
        Ok(v) => v,
        Err(e) => {
            let mut resp = ApiError::Store(e).into_response();
            resp.headers_mut().append(SET_COOKIE, clear_tx);
            return Ok(resp);
        }
    };
    let ttl_secs = app.auth.config.session_ttl_secs;
    let expires_at = now_ms.saturating_add((ttl_secs as i64).saturating_mul(1000));
    let session = SessionRecord {
        id: session_id,
        user_id: user.id,
        token_hash,
        created_at: now_ms,
        expires_at,
        last_seen_at: Some(now_ms),
        revoked_at: None,
    };
    if let Err(e) = app.store.runs.create_session(&session).await {
        let mut resp = ApiError::Store(e).into_response();
        resp.headers_mut().append(SET_COOKIE, clear_tx);
        return Ok(resp);
    }

    let sess_cookie = build_cookie(SESSION_COOKIE, &raw_session, "/", ttl_secs, secure)?;
    let next = sanitize_next(Some(&tx.next));
    let location = HeaderValue::from_str(&next).unwrap_or_else(|_| HeaderValue::from_static("/"));
    let mut resp = StatusCode::FOUND.into_response();
    let h = resp.headers_mut();
    h.insert(LOCATION, location);
    h.append(SET_COOKIE, clear_tx);
    h.append(SET_COOKIE, sess_cookie);
    h.insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
    Ok(resp)
}

/// `POST /v1/auth/logout`: revokes active session (header and/or cookie) and clears the session cookie.
pub(crate) async fn logout(State(app): State<Shared>, headers: HeaderMap) -> ApiResult<Response> {
    let secure = cookie_is_secure(&app, &headers);
    let clear = clear_cookie(SESSION_COOKIE, "/", secure);
    let mut revoke_err: Option<Error> = None;
    for raw in [crate::guard::secret(&headers), cookie_value(&headers, SESSION_COOKIE)].into_iter().flatten() {
        match app.store.runs.find_session_by_hash(&hash_secret(&raw)).await {
            Ok(Some(sess)) => {
                if let Err(e) = app.store.runs.revoke_session(&sess.id).await {
                    tracing::error!("logout failed to revoke session {}: {e}", sess.id);
                    revoke_err = Some(e);
                }
            }
            Ok(None) => {}
            Err(e) => {
                tracing::error!("logout failed to look up session: {e}");
                revoke_err = Some(e);
            }
        }
    }
    let mut resp = match revoke_err {
        Some(e) => ApiError::Store(e).into_response(),
        None => Json(json!({ "logged_out": true })).into_response(),
    };
    resp.headers_mut().append(SET_COOKIE, clear);
    resp.headers_mut().insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
    Ok(resp)
}

/// `GET /v1/auth/me`: returns the caller's resolved identity and permissions.
pub(crate) async fn me(Auth(principal): Auth) -> Json<MeResponse> {
    Json(MeResponse::from(&principal))
}

// ------------------------------------------------------------------------------- API keys

#[derive(Deserialize)]
pub(crate) struct ListScope {
    #[serde(default)]
    all: bool,
}

pub(crate) async fn list_api_keys(
    State(app): State<Shared>,
    Auth(principal): Auth,
    Params(q): Params<ListScope>,
) -> ApiResult<Json<Vec<ApiKeyInfo>>> {
    let filter_user = if q.all {
        principal.require_system_admin()?;
        None
    } else if let Some(uid) = principal.user_id {
        Some(uid)
    } else {
        principal.require_system_admin()?;
        None
    };
    let keys = app.store.runs.list_api_keys(filter_user).await?;
    Ok(Json(keys.iter().map(ApiKeyInfo::from).collect()))
}

pub(crate) async fn create_api_key(
    State(app): State<Shared>,
    Auth(principal): Auth,
    Body(req): Body<CreateApiKeyRequest>,
) -> ApiResult<Response> {
    if principal.kind == AuthKind::ApiKey {
        return Err(ApiError::Forbidden(
            "API keys cannot mint new API keys; use an interactive session or admin token",
        ));
    }
    let name = check_api_key_name(&req.name)?;
    let projects = normalize_project_scopes(&req.projects)?;
    let target_user_id = match (req.user_id, principal.user_id) {
        (Some(uid), Some(me)) if uid == me => uid,
        (Some(uid), _) => {
            principal.require_system_admin()?;
            uid
        }
        (None, Some(me)) => me,
        (None, None) => {
            return Err(Error::Invalid("specify user_id when creating an API key with a static token".into()).into());
        }
    };

    let target_user = app.store.runs.get_user(target_user_id).await?;
    if target_user.disabled {
        return Err(Error::Forbidden("cannot create API key for a disabled user".into()).into());
    }

    let requested_role = req.role.unwrap_or_else(|| {
        if principal.is_system_admin {
            if target_user.role == Role::None { Role::Viewer } else { target_user.role }
        } else if principal.global_role == Role::None {
            Role::Viewer
        } else {
            principal.global_role
        }
    });
    if requested_role == Role::None {
        return Err(Error::Invalid("api key role must be viewer, writer, or admin".into()).into());
    }

    // Enforce least privilege: a non-system-admin caller cannot mint a key with broader scope than they hold.
    if !principal.is_system_admin {
        if projects.is_empty() {
            if principal.scoped_projects.is_some() {
                return Err(
                    Error::Forbidden("a project-scoped credential cannot mint an unscoped API key".into()).into()
                );
            }
            if !principal.global_role.allows(requested_role) {
                return Err(Error::Forbidden(format!(
                    "cannot mint unscoped '{requested_role}' key with global role '{}'",
                    principal.global_role
                ))
                .into());
            }
        } else {
            for proj in &projects {
                if !principal.role_for_project(proj).allows(requested_role) {
                    return Err(
                        Error::Forbidden(format!("cannot mint '{requested_role}' key for project '{proj}'")).into()
                    );
                }
            }
        }
    }

    let now_ms = trk_store::now_ms();
    let expires_at = req.expires_in_secs.map(|secs| compute_api_key_expiry(now_ms, secs)).transpose()?;

    let (raw_token, prefix, key_hash) = mint_api_key()?;
    let rec = ApiKeyRecord {
        id: ApiKeyId(0),
        user_id: target_user_id,
        name,
        prefix,
        key_hash,
        role: requested_role,
        projects,
        created_at: now_ms,
        expires_at,
        last_used_at: None,
        revoked_at: None,
    };
    let created = app.store.runs.create_api_key(&rec).await?;
    let mut resp =
        (StatusCode::CREATED, Json(CreateApiKeyResponse { api_key: ApiKeyInfo::from(&created), token: raw_token }))
            .into_response();
    resp.headers_mut().insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
    Ok(resp)
}

pub(crate) async fn revoke_api_key(
    State(app): State<Shared>,
    Auth(principal): Auth,
    Named(id): Named<i64>,
) -> ApiResult<Json<ApiKeyInfo>> {
    let existing = app.store.runs.get_api_key(ApiKeyId(id)).await?;
    if !principal.is_system_admin {
        if principal.user_id != Some(existing.user_id) {
            return Err(ApiError::Forbidden("you may only revoke your own API keys"));
        }
        if principal.kind == AuthKind::ApiKey && principal.api_key_id != Some(existing.id) {
            return Err(ApiError::Forbidden("an API key may only revoke itself; use a session to revoke other keys"));
        }
    }
    let revoked = app.store.runs.revoke_api_key(ApiKeyId(id)).await?;
    Ok(Json(ApiKeyInfo::from(&revoked)))
}

// ------------------------------------------------------------------------------- Sessions

pub(crate) async fn list_sessions(
    State(app): State<Shared>,
    Auth(principal): Auth,
    Params(q): Params<ListScope>,
) -> ApiResult<Json<Vec<SessionInfo>>> {
    if principal.kind == AuthKind::ApiKey && !principal.is_system_admin {
        return Err(ApiError::Forbidden("API keys cannot list interactive sessions"));
    }
    let filter_user = if q.all {
        principal.require_system_admin()?;
        None
    } else if let Some(uid) = principal.user_id {
        Some(uid)
    } else {
        principal.require_system_admin()?;
        None
    };
    let sessions = app.store.runs.list_sessions(filter_user).await?;
    Ok(Json(sessions.iter().map(SessionInfo::from).collect()))
}

pub(crate) async fn revoke_session(
    State(app): State<Shared>,
    Auth(principal): Auth,
    Named(id): Named<String>,
) -> ApiResult<Json<SessionInfo>> {
    if principal.kind == AuthKind::ApiKey && !principal.is_system_admin {
        return Err(ApiError::Forbidden("API keys cannot revoke interactive sessions"));
    }
    let existing = app.store.runs.get_session(&id).await?;
    if !principal.is_system_admin && principal.user_id != Some(existing.user_id) {
        return Err(ApiError::Forbidden("you may only revoke your own sessions"));
    }
    let revoked = app.store.runs.revoke_session(&id).await?;
    Ok(Json(SessionInfo::from(&revoked)))
}

// ------------------------------------------------------------------------------- Users & project members

pub(crate) async fn list_users(State(app): State<Shared>, Auth(principal): Auth) -> ApiResult<Json<Vec<UserRecord>>> {
    principal.require_system_admin()?;
    Ok(Json(app.store.runs.list_users().await?))
}

pub(crate) async fn create_user(
    State(app): State<Shared>,
    Auth(principal): Auth,
    Body(req): Body<CreateUserRequest>,
) -> ApiResult<Response> {
    principal.require_system_admin()?;
    let user = app.store.runs.create_user(&req).await?;
    Ok((StatusCode::CREATED, Json(user)).into_response())
}

pub(crate) async fn patch_user(
    State(app): State<Shared>,
    Auth(principal): Auth,
    Named(id): Named<i64>,
    Body(patch): Body<PatchUserRequest>,
) -> ApiResult<Json<UserRecord>> {
    principal.require_system_admin()?;
    let forbid_last_admin = app.options.token.is_none() && app.auth.is_enabled(&app.options.token);
    let updated = app.store.runs.patch_user_guarded(UserId(id), &patch, forbid_last_admin).await?;
    Ok(Json(updated))
}

pub(crate) async fn list_project_members(
    State(app): State<Shared>,
    Auth(principal): Auth,
    Named(project): Named<String>,
) -> ApiResult<Json<Vec<ProjectMemberInfo>>> {
    check_slug("project", &project)?;
    principal.require_project(&project, ProjectAction::Admin)?;
    let members = app.store.runs.list_project_members(&project).await?;
    let users: HashMap<UserId, UserRecord> =
        app.store.runs.list_users().await?.into_iter().map(|u| (u.id, u)).collect();
    let out = members
        .into_iter()
        .filter_map(|m| {
            let u = users.get(&m.user_id)?;
            Some(ProjectMemberInfo {
                project: m.project,
                user_id: m.user_id,
                email: u.email.clone(),
                name: u.name.clone(),
                role: m.role,
                updated_at: m.updated_at,
            })
        })
        .collect();
    Ok(Json(out))
}

pub(crate) async fn set_project_member(
    State(app): State<Shared>,
    Auth(principal): Auth,
    Named((project, user_id)): Named<(String, i64)>,
    Body(req): Body<SetProjectMemberRequest>,
) -> ApiResult<Json<ProjectMemberInfo>> {
    check_slug("project", &project)?;
    principal.require_project(&project, ProjectAction::Admin)?;
    let uid = UserId(user_id);
    let user = app.store.runs.get_user(uid).await?;
    let m = app.store.runs.set_project_member(&project, uid, req.role).await?;
    Ok(Json(ProjectMemberInfo {
        project: m.project,
        user_id: m.user_id,
        email: user.email,
        name: user.name,
        role: m.role,
        updated_at: m.updated_at,
    }))
}

pub(crate) async fn remove_project_member(
    State(app): State<Shared>,
    Auth(principal): Auth,
    Named((project, user_id)): Named<(String, i64)>,
) -> ApiResult<Json<Value>> {
    check_slug("project", &project)?;
    principal.require_project(&project, ProjectAction::Admin)?;
    app.store.runs.remove_project_member(&project, UserId(user_id)).await?;
    Ok(Json(json!({ "removed": true })))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sanitize_next_blocks_open_redirects() {
        assert_eq!(sanitize_next(None), "/");
        assert_eq!(sanitize_next(Some("/")), "/");
        assert_eq!(sanitize_next(Some("/?project=east&run=hero")), "/?project=east&run=hero");
        for bad in ["https://evil.com", "//evil.com", "/\\evil.com", "javascript:alert(1)", "/a\r\nb"] {
            assert_eq!(sanitize_next(Some(bad)), "/", "{bad}");
        }
    }

    #[test]
    fn google_allowlist_checks_domain_email_and_hd() {
        let mut cfg = GoogleOAuthConfig::new("cid", "csec");
        assert!(cfg.is_email_allowed("anyone@gmail.com", None));

        cfg.allowed_domains = vec!["acme.ai".into()];
        assert!(cfg.is_email_allowed("alice@acme.ai", Some("acme.ai")));
        // Personal Google account with corporate email (hd = None) MUST be rejected!
        assert!(!cfg.is_email_allowed("alice@acme.ai", None));
        assert!(!cfg.is_email_allowed("alice@acme.ai", Some("evil.ai")));
        assert!(!cfg.is_email_allowed("bob@gmail.com", None));
        // Secondary Workspace alias domain with matching Workspace `hd` is accepted.
        assert!(cfg.is_email_allowed("alice@alias.acme.ai", Some("acme.ai")));

        cfg.allowed_emails = vec!["guest@gmail.com".into()];
        assert!(cfg.is_email_allowed("guest@gmail.com", None));
        assert!(!cfg.is_email_allowed("other@gmail.com", None));
    }

    #[test]
    fn oauth_tx_seal_and_open_roundtrip() {
        let rt = AuthRuntime::new(AuthConfig::default(), Some("super-secret-signing-token"));
        let tx = OAuthTx {
            state: "st-1".into(),
            nonce: "nn-1".into(),
            pkce_verifier: "pkce-1".into(),
            next: "/?p=demo".into(),
            redirect_uri: "http://127.0.0.1:8080/v1/auth/google/callback".into(),
            exp_ms: 2_000,
        };
        let sealed = rt.seal_tx(&tx).unwrap();
        let opened = rt.open_tx(&sealed, 1_500).unwrap();
        assert_eq!(opened.state, "st-1");
        assert_eq!(opened.nonce, "nn-1");
        assert_eq!(opened.pkce_verifier, "pkce-1");
        // Expired tx is rejected.
        assert!(rt.open_tx(&sealed, 2_001).is_none());
        // Tampered ciphertext is rejected.
        let mut bad = sealed.into_bytes();
        let last = bad.len() - 1;
        bad[last] ^= 0x01;
        assert!(rt.open_tx(&String::from_utf8(bad).unwrap(), 1_500).is_none());
    }
}
