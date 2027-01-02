//! Who may call. With a token, whoever knows it. Without one, only programs on this machine: the
//! server listens on loopback, and web pages elsewhere cannot reach it through the user's browser.

use crate::{Shared, error::ApiError};
use axum::{
    Json,
    extract::{Request, State},
    http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode, header},
    middleware::Next,
    response::{IntoResponse, Response},
};
use base64::{Engine as _, engine::general_purpose::STANDARD as B64};
use serde_json::json;
use trk_core::api::headers as api_headers;

fn host_of(url: &str) -> &str {
    let rest = url.split_once("://").map_or(url, |(_, r)| r);
    match rest.strip_prefix('[') {
        Some(v6) => v6.split(']').next().unwrap_or(""),
        None => rest.split([':', '/']).next().unwrap_or(""),
    }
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
fn secret(headers: &HeaderMap) -> Option<String> {
    let value = headers.get(header::AUTHORIZATION)?.to_str().ok()?;
    let (scheme, rest) = value.split_once(' ')?;
    if scheme.eq_ignore_ascii_case("bearer") {
        return Some(rest.trim().to_owned());
    }
    let decoded = scheme.eq_ignore_ascii_case("basic").then(|| B64.decode(rest.trim()).ok())??;
    let text = String::from_utf8(decoded).ok()?;
    text.split_once(':').map(|(_, password)| password.to_owned())
}

/// Comparing digests takes the same time wherever the first difference is.
fn same(a: &str, b: &str) -> bool {
    blake3::hash(a.as_bytes()) == blake3::hash(b.as_bytes())
}

pub async fn check(State(app): State<Shared>, request: Request, next: Next) -> Response {
    let path = request.uri().path();
    let api = path.starts_with("/v1/");
    #[cfg(feature = "compat")]
    let api = api || trk_compat::is_api_path(path);
    let metrics_guarded = app.options.expose_metrics_on_main && path == "/metrics";
    let signed_blob_upload = request.method() == Method::PUT && path.starts_with("/v1/blobs/upload/");
    let open =
        (!api && !metrics_guarded) || path == "/v1/stats" || signed_blob_upload || request.method() == Method::OPTIONS;
    let headers = request.headers();
    let refused = match &app.options.token {
        Some(token) if !open && !secret(headers).is_some_and(|s| same(&s, token)) => Some(ApiError::Unauthorized),
        Some(_) => None,
        None => {
            let host = headers.get(header::HOST).and_then(|h| h.to_str().ok());
            let origin = headers.get(header::ORIGIN);
            // A hostname that resolves to 127.0.0.1 is how a web page would get around CORS.
            if host.is_some_and(|h| !is_local(host_of(h))) {
                Some(ApiError::Forbidden("without a token, only http://localhost is served"))
            } else if origin.is_some_and(|o| !origin_allowed(&app.options.cors_origin, o)) {
                Some(ApiError::Forbidden("this origin may not call the API; see --cors-origin"))
            } else {
                None
            }
        }
    };
    if let Some(e) = refused {
        return e.into_response();
    }
    let store_header = HeaderName::from_static(api_headers::STORE_ID);
    let store_val = HeaderValue::from_str(&app.store.store_id).ok();
    if api
        && path != "/v1/stats"
        && let Some(expected) = headers.get(&store_header).and_then(|v| v.to_str().ok())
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
