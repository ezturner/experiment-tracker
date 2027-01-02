//! End-to-end authentication, RBAC authorization, scoped API keys, CSRF protection, and
//! Google OAuth 2.0 / OIDC (PKCE + RS256/ES256 JWKS) integration tests.

mod common;

use axum::{
    Json, Router,
    extract::State,
    http::{StatusCode, header::SET_COOKIE},
    routing::{get, post},
};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD as B64URL};
use parking_lot::Mutex;
use reqwest::{Method, redirect::Policy};
use ring::{
    rand::SystemRandom,
    signature::{ECDSA_P256_SHA256_FIXED_SIGNING, EcdsaKeyPair, KeyPair, RSA_PKCS1_SHA256, RsaKeyPair},
};
use serde_json::{Value, json};
use std::{collections::HashMap, net::SocketAddr, sync::Arc};
use tokio::net::TcpListener;
use trk_core::auth::Role;
use trk_server::{AuthConfig, GoogleOAuthConfig, Options};

// ----------------------------------------------------------------------- Mock Google OIDC IdP

struct MockClaimsSpec {
    sub: String,
    email: String,
    email_verified: bool,
    hd: Option<String>,
    name: Option<String>,
    picture: Option<String>,
    aud_override: Option<Value>,
    iss_override: Option<String>,
    nonce_override: Option<String>,
    exp_offset_secs: i64,
    alg: String,
    tamper_sig: bool,
}

impl MockClaimsSpec {
    fn google_user(sub: &str, email: &str) -> Self {
        Self {
            sub: sub.into(),
            email: email.into(),
            email_verified: true,
            hd: None,
            name: Some("Test User".into()),
            picture: Some("https://lh3.googleusercontent.com/test".into()),
            aud_override: None,
            iss_override: None,
            nonce_override: None,
            exp_offset_secs: 3600,
            alg: "ES256".into(),
            tamper_sig: false,
        }
    }
}

struct MockIdpState {
    client_id: String,
    client_secret: String,
    ec_key: EcdsaKeyPair,
    rsa_key: Option<RsaKeyPair>,
    /// Issued auth codes: `code -> (expected_challenge, nonce, redirect_uri, spec)`
    codes: Mutex<HashMap<String, (String, String, String, MockClaimsSpec)>>,
    jwks_hits: std::sync::atomic::AtomicUsize,
}

struct MockGoogleIdp {
    base: String,
    state: Arc<MockIdpState>,
    task: tokio::task::JoinHandle<()>,
}

impl MockGoogleIdp {
    async fn start(client_id: &str, client_secret: &str) -> Self {
        let rng = SystemRandom::new();
        let pkcs8 = EcdsaKeyPair::generate_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, &rng).unwrap();
        let ec_key = EcdsaKeyPair::from_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, pkcs8.as_ref(), &rng).unwrap();

        // Generate an ephemeral RSA-2048 keypair via `openssl` when available so we also test RS256 end-to-end.
        let rsa_key = std::process::Command::new("openssl")
            .args(["genpkey", "-algorithm", "RSA", "-pkeyopt", "rsa_keygen_bits:2048", "-outform", "DER"])
            .output()
            .ok()
            .filter(|o| o.status.success())
            .and_then(|o| RsaKeyPair::from_pkcs8(&o.stdout).ok());

        let state = Arc::new(MockIdpState {
            client_id: client_id.into(),
            client_secret: client_secret.into(),
            ec_key,
            rsa_key,
            codes: Mutex::new(HashMap::new()),
            jwks_hits: std::sync::atomic::AtomicUsize::new(0),
        });

        let app =
            Router::new().route("/jwks", get(idp_jwks)).route("/token", post(idp_token)).with_state(state.clone());

        let listener = TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], 0))).await.unwrap();
        let addr = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        Self { base: format!("http://{addr}"), state, task }
    }

    fn google_config(&self) -> GoogleOAuthConfig {
        GoogleOAuthConfig {
            auth_url: format!("{}/authorize", self.base),
            token_url: format!("{}/token", self.base),
            jwks_url: format!("{}/jwks", self.base),
            issuer: trk_server::auth::GOOGLE_ISSUER.into(),
            ..GoogleOAuthConfig::new(self.state.client_id.clone(), self.state.client_secret.clone())
        }
    }

    fn register_code(&self, code: &str, challenge: &str, nonce: &str, redirect_uri: &str, spec: MockClaimsSpec) {
        self.state.codes.lock().insert(code.into(), (challenge.into(), nonce.into(), redirect_uri.into(), spec));
    }

    fn has_rsa(&self) -> bool {
        self.state.rsa_key.is_some()
    }
}

impl Drop for MockGoogleIdp {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// Extracts `(n, e)` big-endian unsigned bytes from a PKCS#1 DER `RSAPublicKey`.
fn parse_pkcs1_rsa_pub(der: &[u8]) -> (Vec<u8>, Vec<u8>) {
    fn read_len(b: &[u8], i: &mut usize) -> usize {
        let first = b[*i];
        *i += 1;
        if first & 0x80 == 0 {
            usize::from(first)
        } else {
            let n = usize::from(first & 0x7f);
            let mut len = 0usize;
            for _ in 0..n {
                len = (len << 8) | usize::from(b[*i]);
                *i += 1;
            }
            len
        }
    }
    fn read_uint(b: &[u8], i: &mut usize) -> Vec<u8> {
        assert_eq!(b[*i], 0x02, "expected ASN.1 INTEGER");
        *i += 1;
        let len = read_len(b, i);
        let slice = &b[*i..*i + len];
        *i += len;
        slice.strip_prefix(&[0]).unwrap_or(slice).to_vec()
    }
    let mut i = 0;
    assert_eq!(der[i], 0x30, "expected ASN.1 SEQUENCE");
    i += 1;
    let _seq_len = read_len(der, &mut i);
    (read_uint(der, &mut i), read_uint(der, &mut i))
}

async fn idp_jwks(State(idp): State<Arc<MockIdpState>>) -> Json<Value> {
    idp.jwks_hits.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let pub_bytes = idp.ec_key.public_key().as_ref();
    assert_eq!(pub_bytes.len(), 65);
    assert_eq!(pub_bytes[0], 0x04);
    let mut keys = vec![json!({
        "kty": "EC",
        "crv": "P-256",
        "use": "sig",
        "alg": "ES256",
        "kid": "mock-ec-1",
        "x": B64URL.encode(&pub_bytes[1..33]),
        "y": B64URL.encode(&pub_bytes[33..65]),
    })];
    if let Some(rsa) = &idp.rsa_key {
        let (n, e) = parse_pkcs1_rsa_pub(rsa.public().as_ref());
        keys.push(json!({
            "kty": "RSA",
            "use": "sig",
            "alg": "RS256",
            "kid": "mock-rsa-1",
            "n": B64URL.encode(n),
            "e": B64URL.encode(e),
        }));
    }
    Json(json!({ "keys": keys }))
}

async fn idp_token(State(idp): State<Arc<MockIdpState>>, body: String) -> (StatusCode, Json<Value>) {
    let form: HashMap<String, String> = url::form_urlencoded::parse(body.as_bytes()).into_owned().collect();
    if form.get("grant_type").map(String::as_str) != Some("authorization_code")
        || form.get("client_id").map(String::as_str) != Some(idp.client_id.as_str())
        || form.get("client_secret").map(String::as_str) != Some(idp.client_secret.as_str())
    {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "invalid_client" })));
    }
    let Some(code) = form.get("code") else {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "invalid_grant" })));
    };
    let Some((expected_challenge, nonce, redirect_uri, spec)) = idp.codes.lock().remove(code) else {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "invalid_grant" })));
    };
    if form.get("redirect_uri").map(String::as_str) != Some(redirect_uri.as_str()) {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "redirect_uri_mismatch" })));
    }
    let Some(verifier) = form.get("code_verifier") else {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "missing_pkce" })));
    };
    if trk_server::auth::pkce_s256(verifier) != expected_challenge {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "pkce_mismatch" })));
    }

    let now_secs = trk_store::now_ms() / 1000;
    let mut claims = json!({
        "iss": spec.iss_override.unwrap_or_else(|| trk_server::auth::GOOGLE_ISSUER.into()),
        "sub": spec.sub,
        "aud": spec.aud_override.unwrap_or_else(|| Value::String(idp.client_id.clone())),
        "iat": now_secs,
        "exp": now_secs + spec.exp_offset_secs,
        "nonce": spec.nonce_override.unwrap_or(nonce),
        "email": spec.email,
        "email_verified": spec.email_verified,
        "name": spec.name,
        "picture": spec.picture,
    });
    if let Some(hd) = spec.hd {
        claims["hd"] = json!(hd);
    }

    let (kid, header_alg) = match spec.alg.as_str() {
        "RS256" => ("mock-rsa-1", "RS256"),
        "none" => ("mock-ec-1", "none"),
        _ => ("mock-ec-1", "ES256"),
    };
    let header = B64URL.encode(json!({ "alg": header_alg, "typ": "JWT", "kid": kid }).to_string());
    let payload = B64URL.encode(claims.to_string());
    let signing_input = format!("{header}.{payload}");
    let rng = SystemRandom::new();

    let mut sig = match header_alg {
        "RS256" => {
            let rsa = idp.rsa_key.as_ref().expect("RSA key required for RS256 test");
            let mut out = vec![0u8; rsa.public().modulus_len()];
            rsa.sign(&RSA_PKCS1_SHA256, &rng, signing_input.as_bytes(), &mut out).unwrap();
            out
        }
        "none" => vec![],
        _ => idp.ec_key.sign(&rng, signing_input.as_bytes()).unwrap().as_ref().to_vec(),
    };
    if spec.tamper_sig && !sig.is_empty() {
        sig[0] ^= 0xff;
    }
    let id_token = format!("{signing_input}.{}", B64URL.encode(&sig));
    (
        StatusCode::OK,
        Json(json!({
            "access_token": "mock-access-token",
            "token_type": "Bearer",
            "expires_in": 3600,
            "id_token": id_token,
        })),
    )
}

fn no_redirect_client() -> reqwest::Client {
    trk_core::http::client_builder("http://127.0.0.1").unwrap().redirect(Policy::none()).build().unwrap()
}

fn extract_cookie_pair(headers: &reqwest::header::HeaderMap, name: &str) -> Option<String> {
    for val in headers.get_all(SET_COOKIE) {
        let Ok(s) = val.to_str() else { continue };
        let first = s.split(';').next()?.trim();
        if let Some((k, v)) = first.split_once('=')
            && k == name
            && !v.is_empty()
        {
            return Some(format!("{k}={v}"));
        }
    }
    None
}

async fn run_google_login(
    http: &reqwest::Client,
    server_base: &str,
    idp: &MockGoogleIdp,
    next: Option<&str>,
    spec: MockClaimsSpec,
) -> reqwest::Response {
    let login_url = match next {
        Some(n) => format!(
            "{server_base}/v1/auth/google/login?next={}",
            url::form_urlencoded::byte_serialize(n.as_bytes()).collect::<String>()
        ),
        None => format!("{server_base}/v1/auth/google/login"),
    };
    let start = http.get(&login_url).send().await.unwrap();
    assert_eq!(start.status(), StatusCode::FOUND);
    let tx_cookie = extract_cookie_pair(start.headers(), "trk_oauth_tx").expect("trk_oauth_tx cookie");
    let loc = start.headers().get("location").unwrap().to_str().unwrap();
    let parsed = url::Url::parse(loc).unwrap();
    let qp: HashMap<String, String> = parsed.query_pairs().into_owned().collect();
    assert_eq!(qp.get("code_challenge_method").map(String::as_str), Some("S256"));
    let state = qp["state"].clone();
    let nonce = qp["nonce"].clone();
    let challenge = qp["code_challenge"].clone();
    let redirect_uri = qp["redirect_uri"].clone();

    let code = format!("code-{}", trk_store::now_ms());
    idp.register_code(&code, &challenge, &nonce, &redirect_uri, spec);

    let cb_url = format!("{server_base}/v1/auth/google/callback?code={code}&state={state}");
    http.get(&cb_url).header("cookie", tx_cookie).send().await.unwrap()
}

// ----------------------------------------------------------------------- Tests

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn google_oauth_full_pkce_oidc_flow_csrf_and_logout() {
    let env = common::Env { dir: tempfile::tempdir().unwrap(), pg: None };
    let idp = MockGoogleIdp::start("google-client-123", "google-secret-xyz").await;
    let mut google = idp.google_config();
    google.allowed_domains = vec!["acme.ai".into()];
    google.admin_emails = vec!["alice@acme.ai".into()];

    let api = env
        .serve(Options {
            auth: AuthConfig {
                required: true,
                google: Some(google),
                default_role: Role::Viewer,
                ..AuthConfig::default()
            },
            ..Options::default()
        })
        .await;
    let http = no_redirect_client();

    // Public discovery & login page work without credentials.
    let prov = api.get("/v1/auth/providers").await.ok().json();
    assert_eq!(prov["auth_required"], true);
    assert_eq!(prov["google"]["enabled"], true);
    assert_eq!(prov["static_token_enabled"], false);
    let login_html = api.get("/auth/login").await.ok();
    assert!(std::str::from_utf8(&login_html.body).unwrap().contains("Continue with Google"));

    // Unauthenticated API access is rejected with 401 + WWW-Authenticate: Bearer.
    let unauth = api.get("/v1/projects").await;
    unauth.error(401, "Unauthorized");
    assert_eq!(unauth.header("www-authenticate"), "Bearer");

    // Open-redirect attempt in `?next=` is sanitized to `/`.
    let mut admin_spec = MockClaimsSpec::google_user("g-sub-alice", "alice@acme.ai");
    admin_spec.hd = Some("acme.ai".into());
    if idp.has_rsa() {
        admin_spec.alg = "RS256".into();
    }
    let cb = run_google_login(&http, &api.base, &idp, Some("https://evil.example/steal"), admin_spec).await;
    assert_eq!(cb.status(), StatusCode::FOUND);
    assert_eq!(cb.headers().get("location").unwrap().to_str().unwrap(), "/");
    let sess_cookie = extract_cookie_pair(cb.headers(), "trk_session").expect("trk_session cookie");

    // Verify `HttpOnly` and `SameSite=Lax` on the issued session cookie.
    let set_cookies: Vec<String> =
        cb.headers().get_all(SET_COOKIE).iter().filter_map(|v| v.to_str().ok().map(str::to_owned)).collect();
    assert!(
        set_cookies
            .iter()
            .any(|c| c.starts_with("trk_session=") && c.contains("HttpOnly") && c.contains("SameSite=Lax")),
        "{set_cookies:?}"
    );
    // OAuth transaction cookie must be cleared immediately.
    assert!(set_cookies.iter().any(|c| c.starts_with("trk_oauth_tx=;") && c.contains("Max-Age=0")), "{set_cookies:?}");

    // Authenticated GET `/v1/auth/me` via session cookie works and shows promoted Admin role.
    let me = api.send(api.request(Method::GET, "/v1/auth/me").header("cookie", &sess_cookie)).await.ok().json();
    assert_eq!(me["kind"], "session");
    assert_eq!(me["email"], "alice@acme.ai");
    assert_eq!(me["role"], "admin");
    assert_eq!(me["is_system_admin"], true);

    // CSRF protection: cookie-authenticated mutations without same-origin Origin or from cross-site Origin are blocked!
    api.send(
        api.request(Method::POST, "/v1/projects/alpha/runs")
            .header("cookie", &sess_cookie)
            .header("origin", "https://evil.example")
            .json(&json!({ "name": "csrf-run" })),
    )
    .await
    .error(403, "Forbidden");
    api.send(
        api.request(Method::POST, "/v1/projects/alpha/runs")
            .header("cookie", &sess_cookie)
            .json(&json!({ "name": "csrf-run-no-origin" })),
    )
    .await
    .error(403, "Forbidden");

    // Same-origin Origin succeeds with cookie!
    api.send(
        api.request(Method::POST, "/v1/projects/alpha/runs")
            .header("cookie", &sess_cookie)
            .header("origin", &api.base)
            .json(&json!({ "name": "legit-run" })),
    )
    .await
    .ok();

    // Logout revokes the session and clears the cookie; reusing the old cookie fails with 401!
    let lo = api
        .send(api.request(Method::POST, "/v1/auth/logout").header("cookie", &sess_cookie).header("origin", &api.base))
        .await
        .ok();
    assert_eq!(lo.json()["logged_out"], true);
    api.send(api.request(Method::GET, "/v1/auth/me").header("cookie", &sess_cookie)).await.error(401, "Unauthorized");

    // Valid relative `next` path is preserved through login.
    let mut viewer_spec = MockClaimsSpec::google_user("g-sub-bob", "bob@acme.ai");
    viewer_spec.hd = Some("acme.ai".into());
    let cb2 = run_google_login(&http, &api.base, &idp, Some("/?project=alpha"), viewer_spec).await;
    assert_eq!(cb2.status(), StatusCode::FOUND);
    assert_eq!(cb2.headers().get("location").unwrap().to_str().unwrap(), "/?project=alpha");
    let bob_cookie = extract_cookie_pair(cb2.headers(), "trk_session").unwrap();
    let bob_me = api.send(api.request(Method::GET, "/v1/auth/me").header("cookie", &bob_cookie)).await.ok().json();
    assert_eq!(bob_me["email"], "bob@acme.ai");
    assert_eq!(bob_me["role"], "viewer");
    assert_eq!(bob_me["is_system_admin"], false);

    api.server.stop().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn google_oauth_rejects_forged_expired_wrong_domain_and_csrf_callbacks() {
    let env = common::Env { dir: tempfile::tempdir().unwrap(), pg: None };
    let idp = MockGoogleIdp::start("google-client-sec", "google-secret-sec").await;
    let mut google = idp.google_config();
    google.allowed_domains = vec!["acme.ai".into()];
    google.allowed_emails = vec!["vip@partner.org".into()];

    let api = env
        .serve(Options {
            auth: AuthConfig { required: true, google: Some(google), ..AuthConfig::default() },
            ..Options::default()
        })
        .await;
    let http = no_redirect_client();

    // Missing cookie / state mismatch (Login CSRF).
    let no_cookie = http.get(format!("{}/v1/auth/google/callback?code=x&state=y", api.base)).send().await.unwrap();
    assert_eq!(no_cookie.status(), StatusCode::BAD_REQUEST);

    let start = http.get(format!("{}/v1/auth/google/login", api.base)).send().await.unwrap();
    let tx_cookie = extract_cookie_pair(start.headers(), "trk_oauth_tx").unwrap();
    let wrong_state = http
        .get(format!("{}/v1/auth/google/callback?code=x&state=wrong-state", api.base))
        .header("cookie", tx_cookie)
        .send()
        .await
        .unwrap();
    assert_eq!(wrong_state.status(), StatusCode::FORBIDDEN);

    // Unverified email -> 403.
    let mut unverified = MockClaimsSpec::google_user("sub-1", "u@acme.ai");
    unverified.email_verified = false;
    let r = run_google_login(&http, &api.base, &idp, None, unverified).await;
    assert_eq!(r.status(), StatusCode::FORBIDDEN);

    // Disallowed domain -> 403.
    let outsider = MockClaimsSpec::google_user("sub-2", "mallory@evil.com");
    let r = run_google_login(&http, &api.base, &idp, None, outsider).await;
    assert_eq!(r.status(), StatusCode::FORBIDDEN);

    // Mismatched `hd` claim -> 403.
    let mut bad_hd = MockClaimsSpec::google_user("sub-3", "user@acme.ai");
    bad_hd.hd = Some("other.ai".into());
    let r = run_google_login(&http, &api.base, &idp, None, bad_hd).await;
    assert_eq!(r.status(), StatusCode::FORBIDDEN);
    // Error callbacks must clear `trk_oauth_tx` so stale transactions cannot be replayed.
    assert!(
        r.headers()
            .get_all(SET_COOKIE)
            .iter()
            .filter_map(|v| v.to_str().ok())
            .any(|c| c.starts_with("trk_oauth_tx=;") && c.contains("Max-Age=0"))
    );

    // Missing `hd` claim for a Workspace domain in `allowed_domains` (e.g. consumer Google account) -> 403!
    let mut missing_hd = MockClaimsSpec::google_user("sub-3b", "personal@acme.ai");
    missing_hd.hd = None;
    let r = run_google_login(&http, &api.base, &idp, None, missing_hd).await;
    assert_eq!(r.status(), StatusCode::FORBIDDEN);

    // Wrong nonce -> 400.
    let mut bad_nonce = MockClaimsSpec::google_user("sub-4", "user@acme.ai");
    bad_nonce.nonce_override = Some("forged-nonce".into());
    let r = run_google_login(&http, &api.base, &idp, None, bad_nonce).await;
    assert_eq!(r.status(), StatusCode::BAD_REQUEST);

    // Wrong audience -> 400.
    let mut bad_aud = MockClaimsSpec::google_user("sub-5", "user@acme.ai");
    bad_aud.aud_override = Some(json!("some-other-app"));
    let r = run_google_login(&http, &api.base, &idp, None, bad_aud).await;
    assert_eq!(r.status(), StatusCode::BAD_REQUEST);

    // Expired ID token -> 400.
    let mut expired = MockClaimsSpec::google_user("sub-6", "user@acme.ai");
    expired.exp_offset_secs = -600;
    let r = run_google_login(&http, &api.base, &idp, None, expired).await;
    assert_eq!(r.status(), StatusCode::BAD_REQUEST);

    // Tampered signature -> 400.
    let mut tampered = MockClaimsSpec::google_user("sub-7", "user@acme.ai");
    tampered.tamper_sig = true;
    let r = run_google_login(&http, &api.base, &idp, None, tampered).await;
    assert_eq!(r.status(), StatusCode::BAD_REQUEST);

    // alg=none -> 400.
    let mut alg_none = MockClaimsSpec::google_user("sub-8", "user@acme.ai");
    alg_none.alg = "none".into();
    let r = run_google_login(&http, &api.base, &idp, None, alg_none).await;
    assert_eq!(r.status(), StatusCode::BAD_REQUEST);

    // Explicitly allowlisted email outside allowed_domains succeeds!
    let vip = MockClaimsSpec::google_user("sub-vip", "vip@partner.org");
    let r = run_google_login(&http, &api.base, &idp, None, vip).await;
    assert_eq!(r.status(), StatusCode::FOUND);

    api.server.stop().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rbac_project_memberships_scoped_api_keys_sql_mcp_and_compat() {
    let env = common::Env { dir: tempfile::tempdir().unwrap(), pg: None };
    let admin_tok = "bootstrap-super-admin-secret-token";
    let api = env.serve(Options { token: Some(admin_tok.into()), ..Options::default() }).await;

    let bearer = |method: Method, path: &str, tok: &str| {
        api.request(method, path).header("authorization", format!("Bearer {tok}"))
    };

    // Bootstrap two projects (`alpha` and `beta`) with runs as static admin token.
    api.send(bearer(Method::POST, "/v1/projects/alpha/runs", admin_tok).json(&json!({ "name": "a1" }))).await.ok();
    api.send(bearer(Method::POST, "/v1/projects/beta/runs", admin_tok).json(&json!({ "name": "b1" }))).await.ok();

    // Create three users: Alice (viewer), Bob (writer), Carol (none).
    let alice = api
        .send(
            bearer(Method::POST, "/v1/auth/users", admin_tok)
                .json(&json!({ "email": "alice@lab.ai", "name": "Alice", "role": "viewer" })),
        )
        .await
        .ok()
        .json();
    let bob = api
        .send(
            bearer(Method::POST, "/v1/auth/users", admin_tok)
                .json(&json!({ "email": "bob@lab.ai", "name": "Bob", "role": "writer" })),
        )
        .await
        .ok()
        .json();
    let carol = api
        .send(
            bearer(Method::POST, "/v1/auth/users", admin_tok)
                .json(&json!({ "email": "carol@lab.ai", "name": "Carol", "role": "none" })),
        )
        .await
        .ok()
        .json();
    let (alice_id, bob_id, carol_id) =
        (alice["id"].as_i64().unwrap(), bob["id"].as_i64().unwrap(), carol["id"].as_i64().unwrap());

    // Mint API keys for each user.
    let mint = |uid: i64, name: &str, role: &str, projects: Vec<&str>| {
        let req = bearer(Method::POST, "/v1/auth/api-keys", admin_tok).json(&json!({
            "user_id": uid,
            "name": name,
            "role": role,
            "projects": projects,
        }));
        api.send(req)
    };
    let alice_key_resp = mint(alice_id, "alice-ro", "viewer", vec![]).await.ok().json();
    let alice_key = alice_key_resp["token"].as_str().unwrap().to_owned();
    assert!(alice_key.starts_with("trk_k_"));
    let bob_key = mint(bob_id, "bob-rw", "writer", vec![]).await.ok().json()["token"].as_str().unwrap().to_owned();
    let carol_key =
        mint(carol_id, "carol-rw", "writer", vec![]).await.ok().json()["token"].as_str().unwrap().to_owned();

    // Listing keys must NEVER expose raw secret or key_hash.
    let keys = api.send(bearer(Method::GET, "/v1/auth/api-keys", &alice_key)).await.ok().json();
    assert_eq!(keys.as_array().unwrap().len(), 1);
    assert!(keys[0].get("key_hash").is_none());
    assert!(keys[0].get("token").is_none());

    // Alice (viewer): can read both projects, run SQL, call MCP; CANNOT write or delete or manage users.
    let projs = api.send(bearer(Method::GET, "/v1/projects", &alice_key)).await.ok().json();
    assert_eq!(projs["projects"].as_array().unwrap().len(), 2);
    api.send(bearer(Method::GET, "/v1/projects/alpha/runs/a1", &alice_key)).await.ok();
    api.send(
        bearer(Method::POST, "/v1/query/sql", &alice_key)
            .header("accept", "application/json")
            .json(&json!({ "project": "alpha", "sql": "SELECT name FROM runs" })),
    )
    .await
    .ok();
    api.send(bearer(Method::POST, "/v1/projects/alpha/runs", &alice_key).json(&json!({ "name": "a2" })))
        .await
        .error(403, "Forbidden");
    api.send(bearer(Method::DELETE, "/v1/projects/alpha/runs/a1", &alice_key)).await.error(403, "Forbidden");
    api.send(bearer(Method::GET, "/v1/auth/users", &alice_key)).await.error(403, "Forbidden");

    // Viewer cannot self-mint a Writer key (least privilege).
    api.send(
        bearer(Method::POST, "/v1/auth/api-keys", &alice_key).json(&json!({ "name": "escalate", "role": "writer" })),
    )
    .await
    .error(403, "Forbidden");

    // Bob (writer): can create/patch runs, CANNOT delete runs or manage members/users.
    api.send(bearer(Method::POST, "/v1/projects/alpha/runs", &bob_key).json(&json!({ "name": "a2" }))).await.ok();
    api.send(bearer(Method::DELETE, "/v1/projects/alpha/runs/a2", &bob_key)).await.error(403, "Forbidden");
    api.send(bearer(Method::GET, "/v1/projects/alpha/members", &bob_key)).await.error(403, "Forbidden");

    // Carol (global role=none): sees 0 projects and cannot read alpha or beta.
    let carol_projs = api.send(bearer(Method::GET, "/v1/projects", &carol_key)).await.ok().json();
    assert_eq!(carol_projs["projects"].as_array().unwrap().len(), 0);
    api.send(bearer(Method::GET, "/v1/projects/alpha/runs/a1", &carol_key)).await.error(403, "Forbidden");
    api.send(
        bearer(Method::POST, "/v1/query/sql", &carol_key)
            .header("accept", "application/json")
            .json(&json!({ "sql": "SELECT name FROM runs" })),
    )
    .await
    .error(403, "Forbidden");

    // Grant Carol `writer` on `alpha` only!
    api.send(
        bearer(Method::PUT, &format!("/v1/projects/alpha/members/{carol_id}"), admin_tok)
            .json(&json!({ "role": "writer" })),
    )
    .await
    .ok();
    let carol_projs = api.send(bearer(Method::GET, "/v1/projects", &carol_key)).await.ok().json();
    assert_eq!(carol_projs["projects"].as_array().unwrap().len(), 1);
    assert_eq!(carol_projs["projects"][0]["slug"], "alpha");
    // Carol can now write to `alpha`, read `alpha` via SQL & MCP (even omitting `project`), still 403 on `beta`!
    api.send(bearer(Method::POST, "/v1/projects/alpha/runs", &carol_key).json(&json!({ "name": "a3" }))).await.ok();
    api.send(bearer(Method::GET, "/v1/projects/beta/runs/b1", &carol_key)).await.error(403, "Forbidden");
    api.send(
        bearer(Method::POST, "/v1/query/sql", &carol_key)
            .header("accept", "application/json")
            .json(&json!({ "project": "beta", "sql": "SELECT name FROM runs" })),
    )
    .await
    .error(403, "Forbidden");
    let auto_sql = api
        .send(
            bearer(Method::POST, "/v1/query/sql", &carol_key)
                .header("accept", "application/json")
                .json(&json!({ "sql": "SELECT name FROM runs" })),
        )
        .await
        .ok()
        .json();
    assert!(auto_sql["rows"].as_array().unwrap().len() >= 3);
    // MCP blocks unauthorized project `beta` and allows `alpha`.
    api.send(bearer(Method::POST, "/v1/mcp", &carol_key).json(&json!({
        "jsonrpc": "2.0", "id": 1, "method": "tools/call",
        "params": { "name": "list_runs", "arguments": { "project": "beta" } }
    })))
    .await
    .error(403, "Forbidden");
    api.send(bearer(Method::POST, "/v1/mcp", &carol_key).json(&json!({
        "jsonrpc": "2.0", "id": 2, "method": "tools/call",
        "params": { "name": "list_runs", "arguments": { "project": "alpha" } }
    })))
    .await
    .ok();
    // Mixed JSON-RPC 2.0 MCP batch evaluates each entry independently (authorized + unauthorized + notification).
    let batch = api
        .send(bearer(Method::POST, "/v1/mcp", &carol_key).json(&json!([
            { "jsonrpc": "2.0", "id": 10, "method": "tools/call", "params": { "name": "list_runs", "arguments": { "project": "alpha" } } },
            { "jsonrpc": "2.0", "id": 11, "method": "tools/call", "params": { "name": "list_runs", "arguments": { "project": "beta" } } },
            { "jsonrpc": "2.0", "method": "notifications/initialized" }
        ])))
        .await
        .ok()
        .json();
    let arr = batch.as_array().expect("JSON-RPC batch array");
    assert_eq!(arr.len(), 2, "notification produces no response: {batch}");
    assert_eq!(arr[0]["id"], 10);
    assert!(arr[0].get("result").is_some(), "authorized call succeeded: {batch}");
    assert_eq!(arr[1]["id"], 11);
    assert_eq!(arr[1]["error"]["code"], -32003, "unauthorized call returned per-item JSON-RPC error: {batch}");
    // Empty and oversized (>32) batches must be rejected directly with -32600 without ever bypassing RBAC.
    let empty_batch = api.send(bearer(Method::POST, "/v1/mcp", &carol_key).json(&json!([]))).await.ok().json();
    assert_eq!(empty_batch["error"]["code"], -32600, "empty batch rejected: {empty_batch}");
    let mut oversized = vec![json!({
        "jsonrpc": "2.0", "id": 100, "method": "tools/call",
        "params": { "name": "list_runs", "arguments": { "project": "beta" } }
    })];
    for i in 1..=32 {
        oversized.push(json!({ "jsonrpc": "2.0", "id": 100 + i, "method": "ping" }));
    }
    let oversized_resp = api.send(bearer(Method::POST, "/v1/mcp", &carol_key).json(&oversized)).await.ok().json();
    assert_eq!(oversized_resp["error"]["code"], -32600, "oversized batch rejected: {oversized_resp}");
    assert!(oversized_resp.get("result").is_none(), "oversized batch must not execute tools: {oversized_resp}");
    // Nested batches `[[tools/call]]` and non-object items must be rejected directly with -32600 (never bypassing RBAC).
    let nested = api
        .send(bearer(Method::POST, "/v1/mcp", &carol_key).json(&json!([
            [{
                "jsonrpc": "2.0", "id": 200, "method": "tools/call",
                "params": { "name": "list_runs", "arguments": { "project": "beta" } }
            }],
            42
        ])))
        .await
        .ok()
        .json();
    let nested_arr = nested.as_array().expect("nested batch returns JSON-RPC error array");
    assert_eq!(nested_arr.len(), 2, "each non-object item returns -32600: {nested}");
    assert_eq!(nested_arr[0]["error"]["code"], -32600, "nested array rejected: {nested}");
    assert!(nested_arr[0].get("result").is_none(), "nested array must not execute tools: {nested}");
    assert_eq!(nested_arr[1]["error"]["code"], -32600, "primitive item rejected: {nested}");
    let primitive_top = api.send(bearer(Method::POST, "/v1/mcp", &carol_key).json(&json!("hello"))).await.ok().json();
    assert_eq!(primitive_top["error"]["code"], -32600, "non-object top-level rejected: {primitive_top}");
    // Non-string `arguments.project` is rejected as Invalid rather than silently falling back to default project.
    api.send(bearer(Method::POST, "/v1/mcp", &carol_key).json(&json!({
        "jsonrpc": "2.0", "id": 12, "method": "tools/call",
        "params": { "name": "list_runs", "arguments": { "project": 123 } }
    })))
    .await
    .error(400, "Invalid");

    // Project-scoped Admin grant for Alice on `alpha`:
    // 1) Using her `viewer`-capped API key (`alice_key`), she STILL cannot mint a `writer` key (no escalation!).
    api.send(
        bearer(Method::PUT, &format!("/v1/projects/alpha/members/{alice_id}"), admin_tok)
            .json(&json!({ "role": "admin" })),
    )
    .await
    .ok();
    api.send(
        bearer(Method::POST, "/v1/auth/api-keys", &alice_key)
            .json(&json!({ "name": "escalate-from-ro-key", "role": "writer", "projects": ["alpha"] })),
    )
    .await
    .error(403, "Forbidden");
    // 2) Even an `admin`-capped API key cannot mint new API keys (key minting requires an interactive session or
    //    system-admin static token so a leaked API key cannot self-propagate), nor list/revoke interactive sessions.
    let alice_admin_key = mint(alice_id, "alice-alpha-admin", "admin", vec!["alpha"]).await.ok().json()["token"]
        .as_str()
        .unwrap()
        .to_owned();
    api.send(
        bearer(Method::POST, "/v1/auth/api-keys", &alice_admin_key)
            .json(&json!({ "name": "alpha-ci-blocked", "role": "writer", "projects": ["alpha"] })),
    )
    .await
    .error(403, "Forbidden");
    api.send(bearer(Method::GET, "/v1/auth/sessions", &alice_key)).await.error(403, "Forbidden");
    // Mint an `alpha`-scoped Writer key for Alice via admin token.
    let alice_alpha_key_resp = mint(alice_id, "alpha-ci", "writer", vec!["alpha"]).await.ok().json();
    let alice_alpha_key = alice_alpha_key_resp["token"].as_str().unwrap().to_owned();
    let alice_alpha_key_id = alice_alpha_key_resp["api_key"]["id"].as_i64().unwrap();
    // Scoped Writer key can write `alpha`, CANNOT delete `alpha`, CANNOT read `beta`.
    api.send(bearer(Method::POST, "/v1/projects/alpha/runs", &alice_alpha_key).json(&json!({ "name": "a4" })))
        .await
        .ok();
    api.send(bearer(Method::DELETE, "/v1/projects/alpha/runs/a4", &alice_alpha_key)).await.error(403, "Forbidden");
    api.send(bearer(Method::GET, "/v1/projects/beta/runs/b1", &alice_alpha_key)).await.error(403, "Forbidden");
    // Meanwhile Alice's `alpha`-scoped Admin key CAN delete in `alpha`, still CANNOT access `beta` or `/v1/auth/users`.
    api.send(bearer(Method::DELETE, "/v1/projects/alpha/runs/a4", &alice_admin_key)).await.ok();
    api.send(bearer(Method::GET, "/v1/auth/users", &alice_admin_key)).await.error(403, "Forbidden");
    api.send(bearer(Method::GET, "/v1/projects/beta/runs/b1", &alice_admin_key)).await.error(403, "Forbidden");

    // Dynamic downgrade: demoting Alice on `alpha` to `viewer` IMMEDIATELY downgrades her existing `alpha-ci` Writer key!
    api.send(
        bearer(Method::PUT, &format!("/v1/projects/alpha/members/{alice_id}"), admin_tok)
            .json(&json!({ "role": "viewer" })),
    )
    .await
    .ok();
    api.send(bearer(Method::POST, "/v1/projects/alpha/runs", &alice_alpha_key).json(&json!({ "name": "a5" })))
        .await
        .error(403, "Forbidden");
    api.send(bearer(Method::GET, "/v1/projects/alpha/runs/a1", &alice_alpha_key)).await.ok();

    // Compat GraphQL & file_stream enforce project RBAC when enabled.
    #[cfg(feature = "compat")]
    {
        // Viewer key can query `viewer`, cannot mutate `upsertBucket`.
        let v = api
            .send(bearer(Method::POST, "/graphql", &alice_key).json(&json!({
                "query": "{ viewer { email admin } }"
            })))
            .await
            .ok()
            .json();
        assert_eq!(v["data"]["viewer"]["email"], "alice@lab.ai");
        assert_eq!(v["data"]["viewer"]["admin"], false);
        api.send(bearer(Method::POST, "/graphql", &alice_key).json(&json!({
            "query": "mutation { upsertBucket(input: { entityName: \"local\", modelName: \"alpha\", name: \"w1\" }) { inserted } }"
        })))
        .await
        .error(403, "Forbidden");
        // Carol (writer on alpha, none on beta) can query alpha, 403 on beta.
        api.send(bearer(Method::POST, "/graphql", &carol_key).json(&json!({
            "query": "{ project(entityName: \"local\", name: \"beta\") { name } }"
        })))
        .await
        .error(403, "Forbidden");
        api.send(bearer(Method::POST, "/graphql", &carol_key).json(&json!({
            "query": "{ project(entityName: \"local\", name: \"alpha\") { name } }"
        })))
        .await
        .ok();
    }

    // A non-admin API key CANNOT revoke another key of the same user, but CAN self-revoke!
    api.send(bearer(Method::DELETE, &format!("/v1/auth/api-keys/{alice_alpha_key_id}"), &alice_key))
        .await
        .error(403, "Forbidden");
    // Self-revoking key immediately rejects with 401.
    api.send(bearer(Method::DELETE, &format!("/v1/auth/api-keys/{alice_alpha_key_id}"), &alice_alpha_key)).await.ok();
    api.send(bearer(Method::GET, "/v1/auth/me", &alice_alpha_key)).await.error(401, "Unauthorized");

    // Disabling user immediately rejects all their remaining keys with 401.
    api.send(bearer(Method::PATCH, &format!("/v1/auth/users/{bob_id}"), admin_tok).json(&json!({ "disabled": true })))
        .await
        .ok();
    api.send(bearer(Method::GET, "/v1/auth/me", &bob_key)).await.error(401, "Unauthorized");

    api.server.stop().await.unwrap();
}

both_modes!(auth_state_persists_across_restarts, env, {
    let cfg = env.config();
    let admin_tok = "persist-admin-secret-token";

    // Start 1: create user, project membership, and API key.
    let api1 = env.serve_with(cfg.clone(), Options { token: Some(admin_tok.into()), ..Options::default() }).await;
    let user = api1
        .send(
            api1.request(Method::POST, "/v1/auth/users")
                .header("authorization", format!("Bearer {admin_tok}"))
                .json(&json!({ "email": "persist@lab.ai", "name": "Persist", "role": "none" })),
        )
        .await
        .ok()
        .json();
    let uid = user["id"].as_i64().unwrap();
    api1.send(
        api1.request(Method::PUT, &format!("/v1/projects/p1/members/{uid}"))
            .header("authorization", format!("Bearer {admin_tok}"))
            .json(&json!({ "role": "writer" })),
    )
    .await
    .ok();
    let raw_key = api1
        .send(
            api1.request(Method::POST, "/v1/auth/api-keys")
                .header("authorization", format!("Bearer {admin_tok}"))
                .json(&json!({ "user_id": uid, "name": "runner", "role": "writer", "projects": ["p1"] })),
        )
        .await
        .ok()
        .json()["token"]
        .as_str()
        .unwrap()
        .to_owned();
    api1.server.stop().await.unwrap();

    // Start 2 (without static token — pure `--auth-required` mode!): persisted key and membership still work!
    let api2 = env
        .serve_with(cfg, Options { auth: AuthConfig { required: true, ..AuthConfig::default() }, ..Options::default() })
        .await;
    let me = api2
        .send(api2.request(Method::GET, "/v1/auth/me").header("authorization", format!("Bearer {raw_key}")))
        .await
        .ok()
        .json();
    assert_eq!(me["email"], "persist@lab.ai");
    assert_eq!(me["project_roles"]["p1"], "writer");
    api2.send(
        api2.request(Method::POST, "/v1/projects/p1/runs")
            .header("authorization", format!("Bearer {raw_key}"))
            .json(&json!({ "name": "after-restart" })),
    )
    .await
    .ok();
    api2.send(api2.request(Method::GET, "/v1/projects/p2/runs/x").header("authorization", format!("Bearer {raw_key}")))
        .await
        .error(403, "Forbidden");
    api2.server.stop().await.unwrap();
});

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn last_admin_safeguard_and_startup_validation() {
    let env = common::Env { dir: tempfile::tempdir().unwrap(), pg: None };
    // Non-loopback without token or OAuth or auth_required must fail.
    assert!(
        trk_server::start(env.config(), Options { listen: "0.0.0.0:0".parse().unwrap(), ..Options::default() },)
            .await
            .is_err()
    );
    // Default role `admin` for OAuth must fail validation.
    assert!(
        trk_server::start(
            env.config(),
            Options { auth: AuthConfig { default_role: Role::Admin, ..AuthConfig::default() }, ..Options::default() },
        )
        .await
        .is_err()
    );
    // Non-loopback WITH Google OAuth configured succeeds validation (bind to loopback for test safety).
    let idp = MockGoogleIdp::start("cid", "csec").await;
    let mut google = idp.google_config();
    google.admin_emails = vec!["sole-admin@acme.ai".into()];
    let api = env
        .serve(Options {
            auth: AuthConfig { required: true, google: Some(google), ..AuthConfig::default() },
            ..Options::default()
        })
        .await;
    let http = no_redirect_client();
    let cb =
        run_google_login(&http, &api.base, &idp, None, MockClaimsSpec::google_user("sub-sole", "sole-admin@acme.ai"))
            .await;
    assert_eq!(cb.status(), StatusCode::FOUND);
    let sess = extract_cookie_pair(cb.headers(), "trk_session").unwrap();
    let me = api.send(api.request(Method::GET, "/v1/auth/me").header("cookie", &sess)).await.ok().json();
    let uid = me["user_id"].as_i64().unwrap();
    // Cannot demote or disable the last active system admin when no static token is configured!
    api.send(
        api.request(Method::PATCH, &format!("/v1/auth/users/{uid}"))
            .header("cookie", &sess)
            .header("origin", &api.base)
            .json(&json!({ "role": "viewer" })),
    )
    .await
    .error(409, "Conflict");
    api.server.stop().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn metrics_on_main_requires_admin_while_dedicated_listener_is_internal() {
    let env = common::Env { dir: tempfile::tempdir().unwrap(), pg: None };
    let admin_tok = "metrics-static-admin-secret";
    let api = env
        .serve(Options {
            token: Some(admin_tok.into()),
            expose_metrics_on_main: true,
            metrics_listen: Some("127.0.0.1:0".parse().unwrap()),
            ..Options::default()
        })
        .await;

    // Create a viewer user and a system admin user with API keys.
    let viewer_id = api
        .send(
            api.request(Method::POST, "/v1/auth/users")
                .header("authorization", format!("Bearer {admin_tok}"))
                .json(&json!({ "email": "m-viewer@lab.ai", "role": "viewer" })),
        )
        .await
        .ok()
        .json()["id"]
        .as_i64()
        .unwrap();
    let viewer_key = api
        .send(
            api.request(Method::POST, "/v1/auth/api-keys")
                .header("authorization", format!("Bearer {admin_tok}"))
                .json(&json!({ "user_id": viewer_id, "name": "vk", "role": "viewer", "projects": [] })),
        )
        .await
        .ok()
        .json()["token"]
        .as_str()
        .unwrap()
        .to_owned();
    let sys_admin_id = api
        .send(
            api.request(Method::POST, "/v1/auth/users")
                .header("authorization", format!("Bearer {admin_tok}"))
                .json(&json!({ "email": "m-admin@lab.ai", "role": "admin" })),
        )
        .await
        .ok()
        .json()["id"]
        .as_i64()
        .unwrap();
    let sys_admin_key = api
        .send(
            api.request(Method::POST, "/v1/auth/api-keys")
                .header("authorization", format!("Bearer {admin_tok}"))
                .json(&json!({ "user_id": sys_admin_id, "name": "ak", "role": "admin", "projects": [] })),
        )
        .await
        .ok()
        .json()["token"]
        .as_str()
        .unwrap()
        .to_owned();
    let scoped_admin_key = api
        .send(
            api.request(Method::POST, "/v1/auth/api-keys")
                .header("authorization", format!("Bearer {admin_tok}"))
                .json(&json!({ "user_id": sys_admin_id, "name": "sak", "role": "admin", "projects": ["p1"] })),
        )
        .await
        .ok()
        .json()["token"]
        .as_str()
        .unwrap()
        .to_owned();

    // Main listener `/metrics`: 401 unauthenticated, 403 viewer or project-scoped admin, 200 system admin / static token.
    api.send(api.request(Method::GET, "/metrics")).await.error(401, "Unauthorized");
    api.send(api.request(Method::GET, "/metrics").header("authorization", format!("Bearer {viewer_key}")))
        .await
        .error(403, "Forbidden");
    api.send(api.request(Method::GET, "/metrics").header("authorization", format!("Bearer {scoped_admin_key}")))
        .await
        .error(403, "Forbidden");
    let resp_static = api
        .send(api.request(Method::GET, "/metrics").header("authorization", format!("Bearer {admin_tok}")))
        .await
        .ok();
    assert!(std::str::from_utf8(&resp_static.body).unwrap().contains("trk_http_requests_total"));
    let resp_admin = api
        .send(api.request(Method::GET, "/metrics").header("authorization", format!("Bearer {sys_admin_key}")))
        .await
        .ok();
    assert!(std::str::from_utf8(&resp_admin.body).unwrap().contains("trk_http_requests_total"));

    // Dedicated internal `--metrics-listen` serves `/metrics` without auth.
    let m_addr = api.server.metrics_addr().expect("dedicated metrics listener bound");
    let resp = api.http.get(format!("http://{m_addr}/metrics")).send().await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert!(resp.text().await.unwrap().contains("trk_http_requests_total"));

    api.server.stop().await.unwrap();
}
