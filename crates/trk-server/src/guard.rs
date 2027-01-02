//! Request authentication, CSRF verification, and store-identity guard.
//!
//! - When authentication is enabled (`--token`, Google OAuth, or `--auth-required`), every API
//!   request resolves a [`Principal`] from `Authorization: Bearer/Basic` or the `trk_session`
//!   cookie and attaches it to request extensions for downstream RBAC checks.
//! - Cookie-authenticated state-changing requests (`POST`, `PUT`, `PATCH`, `DELETE`) are checked
//!   against `Origin` / `Referer` / `Sec-Fetch-Site` to defeat CSRF.
//! - When authentication is disabled (loopback-only local mode), only loopback `Host` and allowed
//!   `Origin` values are served with [`Principal::local_open`].

use crate::{Shared, auth, error::ApiError};
use axum::{
    Json,
    extract::{Request, State},
    http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode, header},
    middleware::Next,
    response::{IntoResponse, Response},
};
use base64::{Engine as _, engine::general_purpose::STANDARD as B64};
use serde_json::json;
use trk_core::{
    api::headers as api_headers,
    auth::{AuthTransport, Principal, SESSION_COOKIE, hash_secret},
};

fn host_of(url: &str) -> &str {
    let rest = url.split_once("://").map_or(url, |(_, r)| r);
    match rest.strip_prefix('[') {
        Some(v6) => v6.split(']').next().unwrap_or(""),
        None => rest.split([':', '/']).next().unwrap_or(""),
    }
}

fn origin_of(url: &str) -> Option<String> {
    let parsed = url::Url::parse(url).ok()?;
    let host = parsed.host_str()?;
    let scheme = parsed.scheme();
    let host_part = if host.contains(':') { format!("[{host}]") } else { host.to_owned() };
    Some(match parsed.port() {
        Some(port) => format!("{scheme}://{host_part}:{port}"),
        None => format!("{scheme}://{host_part}"),
    })
}

fn is_local(host: &str) -> bool {
    host.eq_ignore_ascii_case("localhost")
        || host.to_ascii_lowercase().ends_with(".localhost")
        || host.parse::<std::net::IpAddr>().is_ok_and(|ip| ip.is_loopback())
}

pub fn origin_allowed(allowed: &[String], origin: &HeaderValue) -> bool {
    let Ok(origin) = origin.to_str() else { return false };
    if allowed.is_empty() { is_local(host_of(origin)) } else { allowed.iter().any(|a| a == "*" || a == origin) }
}

/// The secret from `Bearer <token>`, or the password of basic auth.
pub(crate) fn secret(headers: &HeaderMap) -> Option<String> {
    let value = headers.get(header::AUTHORIZATION)?.to_str().ok()?;
    let (scheme, rest) = value.split_once(' ')?;
    if scheme.eq_ignore_ascii_case("bearer") {
        let tok = rest.trim();
        return (!tok.is_empty()).then(|| tok.to_owned());
    }
    let decoded = scheme.eq_ignore_ascii_case("basic").then(|| B64.decode(rest.trim()).ok())??;
    let text = String::from_utf8(decoded).ok()?;
    text.split_once(':').map(|(_, password)| password.to_owned()).filter(|p| !p.is_empty())
}

/// Comparing digests takes the same time wherever the first difference is.
fn same(a: &str, b: &str) -> bool {
    blake3::hash(a.as_bytes()) == blake3::hash(b.as_bytes())
}

fn is_public_auth_route(method: &Method, path: &str) -> bool {
    matches!(
        (method, path),
        (&Method::GET, "/v1/auth/providers")
            | (&Method::GET, "/v1/auth/google/login")
            | (&Method::GET, "/v1/auth/google/callback")
            | (&Method::POST, "/v1/auth/logout")
            | (&Method::GET, "/auth/login")
    )
}

fn csrf_origin_ok(app: &Shared, headers: &HeaderMap, authority: Option<&str>) -> bool {
    if let Some(site) = headers.get("sec-fetch-site").and_then(|v| v.to_str().ok())
        && site.eq_ignore_ascii_case("cross-site")
    {
        return false;
    }
    let candidate = headers
        .get(header::ORIGIN)
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned)
        .or_else(|| headers.get(header::REFERER).and_then(|v| v.to_str().ok()).and_then(origin_of));
    let Some(origin) = candidate else {
        // Browsers always send Origin or Sec-Fetch-Site on same-origin mutations.
        return headers
            .get("sec-fetch-site")
            .and_then(|v| v.to_str().ok())
            .is_some_and(|s| s.eq_ignore_ascii_case("same-origin"));
    };
    if app.options.cors_origin.iter().any(|allowed| allowed != "*" && allowed.eq_ignore_ascii_case(&origin)) {
        return true;
    }
    if let Some(pub_url) = &app.auth.config.public_url {
        return origin.eq_ignore_ascii_case(pub_url.trim_end_matches('/'));
    }
    let host = headers.get(header::HOST).and_then(|v| v.to_str().ok()).or(authority);
    if let Some(host) = host {
        let expected_scheme = if auth::cookie_is_secure(app, headers) { "https" } else { "http" };
        let expected = format!("{expected_scheme}://{host}");
        if origin.eq_ignore_ascii_case(&expected) {
            return true;
        }
    }
    false
}

async fn resolve_principal(app: &Shared, headers: &HeaderMap) -> Option<Principal> {
    let (raw, transport) = match secret(headers) {
        Some(s) => (s, AuthTransport::Header),
        None => (auth::cookie_value(headers, SESSION_COOKIE)?, AuthTransport::Cookie),
    };

    if transport == AuthTransport::Header
        && let Some(static_token) = &app.options.token
        && same(&raw, static_token)
    {
        return Some(Principal::static_token());
    }

    // In multi-node cluster mode, ensure revocations, disabled users, and role demotions
    // committed on other replicas are visible immediately before authorizing this request.
    // Fail closed if catalog synchronization fails so stale credentials cannot be accepted.
    if app.store.runs.is_shared() {
        app.store.runs.sync().await.ok()?;
    }

    let now_ms = trk_store::now_ms();
    let hashed = hash_secret(&raw);

    // Check API keys (header-only; API keys are never accepted via cookies).
    if transport == AuthTransport::Header
        && let Ok(Some(key)) = app.store.runs.find_api_key_by_hash(&hashed).await
    {
        if !key.is_active(now_ms) {
            return None;
        }
        let user = app.store.runs.get_user(key.user_id).await.ok()?;
        if user.disabled {
            return None;
        }
        let memberships = app.store.runs.user_memberships(user.id).await.ok()?;
        let _ = app.store.runs.touch_api_key(key.id, now_ms).await;
        return Some(Principal::from_api_key(&user, &memberships, &key, transport));
    }

    // Check interactive sessions (cookie or bearer session token).
    if let Ok(Some(sess)) = app.store.runs.find_session_by_hash(&hashed).await {
        if !sess.is_active(now_ms) {
            return None;
        }
        let user = app.store.runs.get_user(sess.user_id).await.ok()?;
        if user.disabled {
            return None;
        }
        let memberships = app.store.runs.user_memberships(user.id).await.ok()?;
        let _ = app.store.runs.touch_session(&sess.id, now_ms).await;
        return Some(Principal::from_session(&user, &memberships, sess.id, transport));
    }

    None
}

pub async fn check(State(app): State<Shared>, mut request: Request, next: Next) -> Response {
    let path = request.uri().path().to_owned();
    let method = request.method().clone();
    let api = path.starts_with("/v1/");
    #[cfg(feature = "compat")]
    let api = api || trk_compat::is_api_path(&path);
    let metrics_guarded = app.options.expose_metrics_on_main && path == "/metrics";
    let signed_blob_upload = method == Method::PUT && path.starts_with("/v1/blobs/upload/");
    let open = (!api && !metrics_guarded)
        || path == "/v1/stats"
        || signed_blob_upload
        || method == Method::OPTIONS
        || is_public_auth_route(&method, &path);

    let auth_enabled = app.auth.is_enabled(&app.options.token);
    if !auth_enabled {
        let headers = request.headers();
        let host = headers.get(header::HOST).and_then(|h| h.to_str().ok());
        let origin = headers.get(header::ORIGIN);
        // A hostname that resolves to 127.0.0.1 is how a web page would get around CORS.
        if host.is_some_and(|h| !is_local(host_of(h))) {
            return ApiError::Forbidden("without a token, only http://localhost is served").into_response();
        }
        if origin.is_some_and(|o| !origin_allowed(&app.options.cors_origin, o)) {
            return ApiError::Forbidden("this origin may not call the API; see --cors-origin").into_response();
        }
        request.extensions_mut().insert(Principal::local_open());
    } else if !open || path == "/v1/auth/logout" {
        let has_cookie = auth::cookie_value(request.headers(), SESSION_COOKIE).is_some();
        let is_state_changing = !matches!(method, Method::GET | Method::HEAD | Method::OPTIONS);

        let authority = request.uri().authority().map(|a| a.as_str().to_owned());
        if path == "/v1/auth/logout" {
            // Protect cookie-driven logout against login/logout CSRF whenever a session cookie is sent.
            if has_cookie && !csrf_origin_ok(&app, request.headers(), authority.as_deref()) {
                return ApiError::Forbidden("cross-site cookie request rejected").into_response();
            }
        } else {
            let Some(principal) = resolve_principal(&app, request.headers()).await else {
                return ApiError::Unauthorized.into_response();
            };
            if metrics_guarded && let Err(err) = principal.require_system_admin() {
                return ApiError::from(err).into_response();
            }
            if principal.transport == AuthTransport::Cookie
                && is_state_changing
                && !csrf_origin_ok(&app, request.headers(), authority.as_deref())
            {
                return ApiError::Forbidden("cross-site cookie request rejected").into_response();
            }
            request.extensions_mut().insert(principal);
        }
    }

    let store_header = HeaderName::from_static(api_headers::STORE_ID);
    let store_val = HeaderValue::from_str(&app.store.store_id).ok();
    if api
        && path != "/v1/stats"
        && let Some(expected) = request.headers().get(&store_header).and_then(|v| v.to_str().ok())
        && expected != app.store.store_id
    {
        let mut resp = (
            StatusCode::PRECONDITION_FAILED,
            Json(json!({
                "error": "StoreMismatch",
                "message": "server store identity changed; re-register run and metrics",
                "store_id": app.store.store_id,
            })),
        )
            .into_response();
        if let Some(val) = store_val {
            resp.headers_mut().insert(store_header, val);
        }
        return resp;
    }
    let mut resp = next.run(request).await;
    if api && let Some(val) = store_val {
        resp.headers_mut().insert(store_header, val);
    }
    resp
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn local_hosts_and_origins() {
        for ok in ["localhost:8080", "127.0.0.1", "127.0.0.1:1", "[::1]:8080", "http://localhost:5173", "app.localhost"]
        {
            assert!(is_local(host_of(ok)), "{ok}");
        }
        for bad in
            ["evil.com", "localhost.evil.com:8080", "http://127.0.0.1.evil.com", "10.0.0.4:8080", "[2001:db8::1]", ""]
        {
            assert!(!is_local(host_of(bad)), "{bad}");
        }
        let origin = |o: &'static str| HeaderValue::from_static(o);
        assert!(origin_allowed(&[], &origin("http://localhost:3000")));
        assert!(!origin_allowed(&[], &origin("null")));
        assert!(origin_allowed(&["https://trk.example".into()], &origin("https://trk.example")));
        assert!(!origin_allowed(&["https://trk.example".into()], &origin("http://localhost:3000")));
    }

    #[test]
    fn secrets_from_either_scheme() {
        let with = |v: &str| HeaderMap::from_iter([(header::AUTHORIZATION, HeaderValue::from_str(v).unwrap())]);
        assert_eq!(secret(&with("Bearer abc")).as_deref(), Some("abc"));
        assert_eq!(secret(&with(&format!("Basic {}", B64.encode("api:abc")))).as_deref(), Some("abc"));
        assert_eq!(secret(&with("Basic %%%")), None);
        assert_eq!(secret(&HeaderMap::new()), None);
    }
}
