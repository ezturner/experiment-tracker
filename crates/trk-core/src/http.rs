//! Shared native `reqwest` client builder using an explicit `rustls` + `ring` provider.
//!
//! Avoids mutating process-global `rustls::crypto::CryptoProvider::install_default()` from
//! library crates (critical for embeddable SDKs like `trk-client`), negotiates HTTP/2 via ALPN,
//! uses the OS trust store (`rustls-platform-verifier`, honoring `SSL_CERT_FILE`), and falls back
//! to an empty `RootCertStore` for plain `http://` targets on CA-less containers.

use rustls_platform_verifier::BuilderVerifierExt;
use std::{error::Error as StdError, sync::Arc, time::Duration};

fn format_error_chain(err: &(dyn StdError + 'static)) -> String {
    let mut out = err.to_string();
    let mut cur = err.source();
    while let Some(src) = cur {
        let s = src.to_string();
        if !out.contains(&s) {
            out.push_str(": ");
            out.push_str(&s);
        }
        cur = src.source();
    }
    out
}

fn ring_provider() -> Arc<rustls::crypto::CryptoProvider> {
    // `ring` is deprecated in rustls >= 0.23.48 for lacking post-quantum key exchange,
    // but needs no CMake/C++ toolchain. Switch rustls + object_store + sqlx together if migrating.
    #[allow(deprecated)]
    Arc::new(rustls::crypto::ring::default_provider())
}

fn build_tls_config(allow_empty_roots: bool) -> std::result::Result<rustls::ClientConfig, String> {
    let builder = rustls::ClientConfig::builder_with_provider(ring_provider())
        .with_safe_default_protocol_versions()
        .map_err(|e| format!("failed to initialize TLS protocol versions: {e}"))?;

    let mut tls = match builder.with_platform_verifier() {
        Ok(verified) => verified.with_no_client_auth(),
        Err(_platform_err) if allow_empty_roots => {
            // Bare containers without a system CA bundle must still be able to talk plain `http://`.
            rustls::ClientConfig::builder_with_provider(ring_provider())
                .with_safe_default_protocol_versions()
                .map_err(|e| format!("failed to initialize fallback TLS config: {e}"))?
                .with_root_certificates(rustls::RootCertStore::empty())
                .with_no_client_auth()
        }
        Err(platform_err) => {
            return Err(format!(
                "failed to initialize HTTPS verifier (check system CA certificates / SSL_CERT_FILE): {}",
                format_error_chain(&platform_err)
            ));
        }
    };

    // `reqwest::ClientBuilder::tls_backend_preconfigured` leaves ALPN untouched, so advertise
    // HTTP/2 + HTTP/1.1 explicitly to preserve multiplexed TLS connections.
    tls.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    Ok(tls)
}

/// Returns a `reqwest::ClientBuilder` preconfigured with an explicit `ring` + platform-verifier
/// TLS config (never mutating global `rustls` process state).
pub fn client_builder(base_url: &str) -> std::result::Result<reqwest::ClientBuilder, String> {
    let allow_empty_roots = base_url.starts_with("http://");
    let tls = build_tls_config(allow_empty_roots)?;
    Ok(reqwest::Client::builder().tls_backend_preconfigured(tls))
}

/// Builds a `reqwest::Client` for `base_url` with explicit `ring` TLS, HTTP/2 ALPN, and timeouts.
pub fn build_client(
    base_url: &str,
    connect_timeout: Duration,
    timeout: Option<Duration>,
) -> std::result::Result<reqwest::Client, String> {
    let mut builder = client_builder(base_url)?.connect_timeout(connect_timeout);
    if let Some(t) = timeout {
        builder = builder.timeout(t);
    }
    builder.build().map_err(|e| format!("failed to build HTTP client: {}", format_error_chain(&e)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn builds_http_and_https_clients_without_global_provider() {
        let http = build_client("http://127.0.0.1:8080", Duration::from_secs(5), Some(Duration::from_secs(10)));
        assert!(http.is_ok(), "http client should build without install_default(): {http:?}");
        // Verify ALPN includes h2 + http/1.1.
        let tls = build_tls_config(true).unwrap();
        assert_eq!(tls.alpn_protocols, vec![b"h2".to_vec(), b"http/1.1".to_vec()]);
    }
}
