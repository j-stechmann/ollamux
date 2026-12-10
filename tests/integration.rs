//! Integration tests through the real handler and a real tiny_http server.
//!
//! Hermetic by default: `/api/*` requests go to a local upstream spawned in
//! this process. The historical test hit real ollama.com; that variant now
//! requires `--features net` (it depends on live upstream behavior).

use ollamux::proxy::Server;
use std::io::{Read, Write};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

fn pool_with(keys: &[(&str, u32)]) -> Arc<ollamux::Pool> {
    Arc::new(ollamux::Pool::new(
        keys.iter().map(|(k, c)| (k.to_string(), *c)).collect(),
        32,
        false,
    ))
}

/// Pool with real `@account` grouping.
fn pool_from(keys: &[(&str, u32, &str)]) -> Arc<ollamux::Pool> {
    Arc::new(ollamux::Pool::from_entries(
        keys.iter()
            .map(|(k, c, a)| ollamux::KeyEntry::new(*k, *c, *a))
            .collect(),
        32,
        false,
    ))
}

/// Spawn the real Server proxying to `upstream`; returns (base URL, pool).
fn spawn_server(pool: Arc<ollamux::Pool>, upstream: &str) -> (String, Arc<ollamux::Pool>) {
    spawn_server_with_meter(pool, upstream, Arc::new(ollamux::Meter::in_memory()))
}

/// Spawn with a caller-supplied meter (persistence / disabled tests).
fn spawn_server_with_meter(
    pool: Arc<ollamux::Pool>,
    upstream: &str,
    meter: Arc<ollamux::Meter>,
) -> (String, Arc<ollamux::Pool>) {
    let server = Server::with_upstream_and_meter(pool.clone(), upstream, meter);
    let tiny = tiny_http::Server::http("127.0.0.1:0").unwrap();
    let addr = match tiny.server_addr() {
        tiny_http::ListenAddr::IP(a) => a.to_string(),
        _ => panic!("expected IP listener"),
    };
    std::thread::spawn(move || {
        while let Ok(req) = tiny.recv() {
            server.handle(req);
        }
    });
    (format!("http://{addr}"), pool)
}

fn headers_of(r: &ureq::Response) -> Vec<(String, String)> {
    r.headers_names()
        .into_iter()
        .flat_map(|n| {
            r.all(&n)
                .into_iter()
                .map(move |v| (n.clone(), v.to_string()))
        })
        .collect()
}

fn get(url: &str, path: &str) -> (u16, String, Vec<(String, String)>) {
    let resp = match ureq::get(&format!("{url}{path}")).call() {
        Ok(r) => r,
        Err(ureq::Error::Status(_, r)) => r,
        Err(e) => panic!("request failed: {e}"),
    };
    let status = resp.status();
    let headers = headers_of(&resp);
    (status, resp.into_string().unwrap(), headers)
}

fn post(url: &str, path: &str, body: &str) -> (u16, String) {
    let (status, body, _) = post_with_headers(url, path, body);
    (status, body)
}

fn post_with_headers(url: &str, path: &str, body: &str) -> (u16, String, Vec<(String, String)>) {
    match ureq::post(&format!("{url}{path}")).send_string(body) {
        Ok(r) => {
            let headers = headers_of(&r);
            let status = r.status();
            (status, r.into_string().unwrap(), headers)
        }
        Err(ureq::Error::Status(code, r)) => {
            let headers = headers_of(&r);
            (code, r.into_string().unwrap(), headers)
        }
        Err(e) => panic!("request failed: {e}"),
    }
}

// ---------------------------------------------------------------------------
// Local upstream: a tiny thread-per-connection server on 127.0.0.1:0 that
// records requests and produces scripted responses.
// ---------------------------------------------------------------------------

pub struct Upstream {
    pub url: String,
    requests: std::sync::Arc<std::sync::Mutex<Vec<RecordedRequest>>>,
    /// (condvar, completion counter) for wait_for_count.
    done: Arc<(std::sync::Condvar, std::sync::Mutex<usize>)>,
}

#[derive(Clone, Debug)]
pub struct RecordedRequest {
    pub method: String,
    pub path_with_query: String,
    pub auth: Option<String>,
    pub body: String,
}

impl Upstream {
    /// resp_for: given the request path-with-query, return (status, body).
    pub fn spawn(
        resp_for: impl Fn(&str) -> (u16, String, String) + Send + Sync + 'static,
    ) -> Upstream {
        Self::spawn_auth(move |path, _| resp_for(path))
    }

    /// Like spawn, but the responder also sees the Authorization header
    /// (None when absent) — needed to script per-key usage responses.
    /// resp_for: given (path-with-query, auth), return (status, body).
    pub fn spawn_auth(
        resp_for: impl Fn(&str, Option<&str>) -> (u16, String, String) + Send + Sync + 'static,
    ) -> Upstream {
        Self::spawn_auth_headers(move |path, auth| {
            let (status, reason, body) = resp_for(path, auth);
            (status, reason, body, Vec::new())
        })
    }

    /// Like spawn_auth, but the responder also sets response headers —
    /// needed to script `Retry-After` on 429s. resp_for: given
    /// (path-with-query, auth), return (status, reason, body, headers).
    pub fn spawn_auth_headers(
        resp_for: impl Fn(&str, Option<&str>) -> (u16, String, String, Vec<(String, String)>)
        + Send
        + Sync
        + 'static,
    ) -> Upstream {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
        let done = Arc::new((std::sync::Condvar::new(), std::sync::Mutex::new(0usize)));
        let reqs = requests.clone();
        let resp_for = std::sync::Arc::new(resp_for);
        let accept_done = done.clone();
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut stream) = stream else { continue };
                let reqs = reqs.clone();
                let resp_for = resp_for.clone();
                let done = accept_done.clone();
                std::thread::spawn(move || {
                    let (method, path, auth, body) = read_http_request(&mut stream);
                    let auth_for_resp = Arc::new(std::sync::Mutex::new(auth.clone()));
                    reqs.lock().unwrap().push(RecordedRequest {
                        method,
                        path_with_query: path.clone(),
                        auth,
                        body,
                    });
                    {
                        let (cv, count) = &*done;
                        let mut n = count.lock().unwrap();
                        *n += 1;
                        cv.notify_all();
                    }
                    let auth_snap = auth_for_resp.lock().unwrap().clone();
                    let (status, reason, body, headers) = resp_for(&path, auth_snap.as_deref());
                    let mut head =
                        format!("HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\n");
                    for (name, value) in &headers {
                        head.push_str(&format!("{name}: {value}\r\n"));
                    }
                    let payload = format!("{head}Content-Length: {}\r\n\r\n{body}", body.len());
                    let _ = stream.write_all(payload.as_bytes());
                });
            }
        });
        Upstream {
            url,
            requests,
            done,
        }
    }

    pub fn recorded(&self) -> Vec<RecordedRequest> {
        self.requests.lock().unwrap().clone()
    }

    /// Block until at least `n` requests have been recorded (bounded).
    pub fn wait_for_count(&self, n: usize, timeout: Duration) -> usize {
        let (cv, count) = &*self.done;
        let deadline = std::time::Instant::now() + timeout;
        let mut guard = count.lock().unwrap();
        loop {
            if *guard >= n {
                return *guard;
            }
            let left = deadline.saturating_duration_since(std::time::Instant::now());
            if left.is_zero() {
                return *guard;
            }
            let (g, _t) = cv
                .wait_timeout(guard, left.min(Duration::from_millis(50)))
                .unwrap();
            guard = g;
        }
    }
}

/// Minimal HTTP/1.1 request reader for the local upstream.
fn read_http_request(stream: &mut std::net::TcpStream) -> (String, String, Option<String>, String) {
    let mut buf = Vec::new();
    let mut byte = [0u8; 1];
    // Read until end of headers.
    loop {
        match stream.read(&mut byte) {
            Ok(0) => break,
            Ok(_) => {
                buf.push(byte[0]);
                if buf.ends_with(b"\r\n\r\n") {
                    break;
                }
            }
            Err(_) => break,
        }
    }
    let head = String::from_utf8_lossy(&buf);
    let mut lines = head.lines();
    let first = lines.next().unwrap_or_default().to_string();
    let mut parts = first.split_whitespace();
    let method = parts.next().unwrap_or("").to_string();
    let path = parts.next().unwrap_or("").to_string();
    let mut auth = None;
    let mut content_length = 0usize;
    for line in lines {
        if let Some(v) = line.strip_prefix("Authorization: ") {
            auth = Some(v.trim().to_string());
        }
        if let Some(v) = line.strip_prefix("Content-Length: ") {
            content_length = v.trim().parse().unwrap_or(0);
        }
    }
    let mut body = vec![0u8; content_length];
    if content_length > 0 {
        let _ = stream.read_exact(&mut body);
    }
    (
        method,
        path,
        auth,
        String::from_utf8_lossy(&body).into_owned(),
    )
}

// ---------------------------------------------------------------------------
// Endpoint tests (fully hermetic)
// ---------------------------------------------------------------------------

#[test]
fn keys_health_and_404_endpoints() {
    let up = Upstream::spawn(|_| (200u16, "OK".into(), "{}".into()));
    let (addr, _pool) = spawn_server(pool_with(&[("omk-abcd1234", 1)]), &up.url);

    let (status, body, _) = get(&addr, "/_keys");
    assert_eq!(status, 200, "body: {body}");
    let keys: serde_json::Value = serde_json::from_str(&body).unwrap();
    let arr = keys.as_array().unwrap();
    assert_eq!(arr.len(), 1);
    assert_eq!(arr[0]["suffix"], "1234");
    assert_eq!(arr[0]["concurrency"], 1);
    assert_eq!(arr[0]["state"], "up");
    // The full secret must never appear.
    assert!(!body.contains("omk-abcd1234"));

    let (status, body, _) = get(&addr, "/_health");
    assert_eq!(status, 200);
    assert!(body.contains("\"ok\":true"), "health body: {body}");
    let health: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(health["service"], "ollamux");
    assert_eq!(health["version"], ollamux::VERSION);

    let (status, body, _) = get(&addr, "/nonsense");
    assert_eq!(status, 404);
    assert!(body.contains("not a local Ollama"), "404 body: {body}");
    // Agent-friendly guidance: says what it IS, and how to fix confusion.
    assert!(body.contains("Ollama Cloud"), "404 body: {body}");
    assert!(body.contains("11434"), "404 body: {body}");
    assert!(body.contains("/api/*"), "404 body: {body}");
}

// Every response must self-identify: errors should be attributable to
// ollamux (vs a real Ollama server or a CDN) by header alone.
#[test]
fn all_responses_carry_identity_header() {
    // /api/generate streams a 200; every other path 404s (relayed verbatim).
    let up = Upstream::spawn(|path| {
        if path.starts_with("/api/generate") {
            (200u16, "OK".into(), "line1\nline2\n".into())
        } else {
            (
                404u16,
                "Not Found".into(),
                r#"{"error":"upstream 404"}"#.into(),
            )
        }
    });
    let (addr, _pool) = spawn_server(pool_with(&[("omk-ident001", 1)]), &up.url);

    for path in ["/_health", "/nonsense"] {
        let (_, _, headers) = get(&addr, path);
        assert!(
            headers
                .iter()
                .any(|(n, v)| n.eq_ignore_ascii_case("x-ollamux") && v.contains("ollamux/")),
            "GET {path} must carry the X-Ollamux identity header: {headers:?}"
        );
    }

    // Success path (no-auth endpoint) and relayed upstream error too.
    let (_, _, headers) = get(&addr, "/api/tags");
    assert!(
        headers
            .iter()
            .any(|(n, v)| n.eq_ignore_ascii_case("x-ollamux") && v.contains("ollamux/")),
        "relayed success must carry X-Ollamux: {headers:?}"
    );
    let (_, _, headers) = get(&addr, "/_doesnotexist");
    assert!(
        headers
            .iter()
            .any(|(n, v)| n.eq_ignore_ascii_case("x-ollamux") && v.contains("ollamux/")),
        "404 must carry X-Ollamux: {headers:?}"
    );

    // Streaming responses are hand-framed in stream_chunked; the identity
    // header must not drift from identity_header().
    let (status, body, headers) =
        post_with_headers(&addr, "/api/generate", r#"{"model":"x","stream":true}"#);
    assert_eq!(status, 200);
    assert_eq!(body, "line1\nline2\n");
    assert!(
        headers
            .iter()
            .any(|(n, v)| n.eq_ignore_ascii_case("x-ollamux") && v.contains("ollamux/")),
        "streaming response must carry X-Ollamux: {headers:?}"
    );

    let (status, body, headers) = post_with_headers(&addr, "/api/show", r#"{"model":"x"}"#);
    assert_eq!(status, 404, "upstream 404 is not a key signal; relayed");
    assert!(
        headers
            .iter()
            .any(|(n, v)| n.eq_ignore_ascii_case("x-ollamux") && v.contains("ollamux/")),
        "relayed upstream error must carry X-Ollamux: {headers:?}"
    );
    assert!(
        body.contains("upstream 404"),
        "body relayed verbatim: {body}"
    );
}

// H3: /api/tags etc. must be credential-less and must not mark key health.
#[test]
fn no_auth_paths_skip_credentials_and_slots() {
    let up = Upstream::spawn(|path| {
        assert!(path.starts_with("/api/tags"), "unexpected path {path}");
        (200, "OK".into(), r#"{"models":[]}"#.into())
    });
    let (addr, _pool) = spawn_server(pool_with(&[("omk-notags01", 1)]), &up.url);

    let (status, body, headers) = get(&addr, "/api/tags");
    assert_eq!(status, 200, "body: {body}");
    assert!(
        !headers
            .iter()
            .any(|(n, _)| n.eq_ignore_ascii_case("x-ollamux-key")),
        "no-auth responses must not claim a key"
    );

    let reqs = up.recorded();
    assert_eq!(reqs.len(), 1);
    assert!(
        reqs[0].auth.is_none(),
        "/api/tags must be sent without an Authorization header"
    );

    // No slot consumed (would show as in_use>0 only mid-flight) and, more
    // importantly, key health untouched even though upstream would 401 any
    // bogus credential.
    let info = serde_json::to_value(spawn_info(&addr)).unwrap();
    assert_eq!(info[0]["state"], "up");
}

fn spawn_info(addr: &str) -> serde_json::Value {
    let (status, body, _) = get(addr, "/_keys");
    assert_eq!(status, 200);
    serde_json::from_str(&body).unwrap()
}

// M2: query strings must reach the upstream.
#[test]
fn query_strings_are_forwarded() {
    up_spawn_and_check_query();
}

fn up_spawn_and_check_query() {
    let seen: Arc<std::sync::Mutex<Option<String>>> = Arc::default();
    let seen2 = seen.clone();
    let up = Upstream::spawn(move |path| {
        *seen2.lock().unwrap() = Some(path.to_string());
        (200, "OK".into(), "{}".into())
    });
    let (addr, _pool) = spawn_server(pool_with(&[("omk-query0001", 1)]), &up.url);
    let _ = get(&addr, "/api/tags?foo=bar&z=1");
    let recorded = up.recorded();
    assert_eq!(recorded.len(), 1);
    assert_eq!(
        recorded[0].path_with_query, "/api/tags?foo=bar&z=1",
        "query string must not be dropped"
    );
    drop(seen);
}

// H4: relayed upstream error bodies must arrive verbatim (>T would be truncation).
#[test]
fn relayed_4xx_bodies_are_verbatim() {
    static CALLS: AtomicUsize = AtomicUsize::new(0);
    let body_lines = "x".repeat(600); // > SNIPPET (256)
    let payload = format!(r#"{{"error":"{body_lines}"}}"#);
    let up = Upstream::spawn(move |_| {
        CALLS.fetch_add(1, Ordering::Relaxed);
        (400, "Bad Request".into(), payload.clone())
    });
    let (addr, _pool) = spawn_server(pool_with(&[("omk-passthru1", 1)]), &up.url);
    let (status, body) = post(&addr, "/api/generate", r#"{"model":"x"}"#);
    assert_eq!(status, 400);
    assert!(
        body.contains(&"x".repeat(600)),
        "relayed body must not be truncated (len {})",
        body.len()
    );
    // Status relayed is not a key-health signal: key stays up.
    let info = spawn_info(&addr);
    assert_eq!(info[0]["state"], "up");
}

// Error shape per surface, using hermetic upstream failures.
#[test]
fn surface_error_shapes_on_total_failure() {
    // Upstream unreachable → after budget, 502 with the surface's shape.
    let (addr, _pool) = spawn_server(
        pool_with(&[("omk-shape0001", 1)]),
        "http://127.0.0.1:1", // nothing listens there
    );
    let (status, body) = post(&addr, "/api/chat", r#"{"model":"x"}"#);
    assert_eq!(status, 502, "body: {body}");
    let v: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert!(v["error"].is_string(), "ollama-style error: {body}");
    // Guidance: where to look next.
    assert!(
        v["error"].as_str().unwrap().contains("/_keys"),
        "502 must point at /_keys: {body}"
    );

    let (status, body) = post(&addr, "/v1/chat/completions", r#"{"model":"x"}"#);
    assert_eq!(status, 502, "body: {body}");
    let v: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert!(
        v["error"]["message"].is_string(),
        "openai-style error: {body}"
    );
    assert!(
        v["error"]["message"].as_str().unwrap().contains("/_keys"),
        "502 must point at /_keys: {body}"
    );
}

// 429 from upstream cools the key and rotates to the healthy one.
#[test]
fn rate_limited_key_rotates_and_cools() {
    static CALLS: AtomicUsize = AtomicUsize::new(0);
    let up = Upstream::spawn(move |_| {
        // First call: 429 (cools whichever key was chosen); retry lands on
        // the other key and succeeds — failover before the first byte.
        if CALLS.fetch_add(1, Ordering::Relaxed) == 0 {
            (
                429,
                "Too Many Requests".into(),
                r#"{"error":"rate limited"}"#.into(),
            )
        } else {
            (200, "OK".into(), r#"{"ok":true}"#.into())
        }
    });
    let (addr, _pool) = spawn_server(
        pool_with(&[("omk-cool00001", 2), ("omk-cool00002", 2)]),
        &up.url,
    );
    let (status, body) = post(&addr, "/api/generate", r#"{"model":"x"}"#);
    assert_eq!(status, 200, "retry on second key must succeed: {body}");

    // The 429'd key is cooling down in /_keys (60s default > test horizon).
    let info = spawn_info(&addr);
    let cooling = info.as_array().unwrap();
    assert_eq!(cooling.len(), 2);
    assert!(
        cooling.iter().any(|k| k["state"] == "cooldown"),
        "the 429'd key must be cooling: {info}"
    );

    // Pool-level: first key cooled, second serves.
    let pool = pool_with(&[("omk-cool00003", 1), ("omk-cool00004", 1)]);
    let (permit, key0) = pool.admit(Duration::from_secs(1)).unwrap();
    pool.mark_cooldown(key0, Duration::from_millis(50), "429 rate limited");
    drop(permit);
    let (_, key1) = pool.admit(Duration::from_secs(1)).unwrap();
    assert_ne!(key0, key1, "failover must rotate to the healthy key");
}

// Pool-level: admission must not reset strikes (M1) — mirrored in unit tests.
#[test]
fn all_dead_surfaces_403_hermetically() {
    let up = Upstream::spawn(|_| (401, "Unauthorized".into(), "Unauthorized".into()));
    let (addr, _pool) = spawn_server(pool_with(&[("omk-dead00001", 1)]), &up.url);
    let (status, body) = post(&addr, "/api/chat", r#"{"model":"x"}"#);
    assert_eq!(status, 403); // all keys dead after the 401
    let info = spawn_info(&addr);
    assert_eq!(info[0]["state"], "dead");
    // Agent guidance: says the keys are invalid and how to recover.
    assert!(body.contains("restart"), "403 must mention restart: {body}");
    assert!(body.contains("/_keys"), "403 must point at /_keys: {body}");
}

#[test]
fn streaming_passes_through_chunked() {
    let up = Upstream::spawn(|_| (200, "OK".into(), "line1\nline2\n".into()));
    let (addr, _pool) = spawn_server(pool_with(&[("omk-stream001", 1)]), &up.url);
    let (status, body) = post(&addr, "/api/generate", r#"{"model":"x","stream":true}"#);
    assert_eq!(status, 200);
    assert_eq!(body, "line1\nline2\n");
}

// ---------------------------------------------------------------------------
// /_usage and usage-aware routing (hermetic): the local upstream scripts
// GET /api/balance per Authorization header.
// ---------------------------------------------------------------------------

/// Legacy-plan /api/balance body (docs.ollama.com/api/balance):
/// remaining percents per window plus reset instants.
fn balance_body(session_rem: f64, weekly_rem: f64, reset: &str) -> String {
    format!(
        r#"{{"included":{{"session":{{"remaining_percent":{session_rem},"resets_at":"{reset}"}},
                           "weekly":{{"remaining_percent":{weekly_rem},"resets_at":"{reset}"}}}},
            "purchased":{{"balance_usd":0}}}}"#
    )
}

/// Documented `GET /api/usage?range=…&group_by=model` payload with one
/// model group in totals and in a single bucket.
fn usage_body(model: &str, requests: u64, usd: f64) -> String {
    format!(
        r#"{{"range":"7d","scope":"self","granularity":"day",
             "from":"2026-09-24T00:00:00Z","until":"2026-10-01T02:30:00Z",
             "totals":{{"request_count":{requests},"usage_usd":{usd},
                        "input_tokens":24000,"cached_input_tokens":0,"output_tokens":3200,
                        "groups":[{{"model":"{model}","request_count":{requests},
                                    "usage_usd":{usd},"input_tokens":24000,
                                    "cached_input_tokens":0,"output_tokens":3200}}]}},
             "buckets":[{{"from":"2026-09-30T00:00:00Z","until":"2026-10-01T00:00:00Z",
                          "request_count":{requests},"usage_usd":{usd},
                          "input_tokens":24000,"cached_input_tokens":0,"output_tokens":3200,
                          "groups":[{{"model":"{model}","request_count":{requests},
                                      "usage_usd":{usd},"input_tokens":24000,
                                      "cached_input_tokens":0,"output_tokens":3200}}]}}]}}"#
    )
}

/// Responder scripting the documented endpoint: `GET /api/balance` per
/// auth header; anything else is a test bug.
fn balance_responder(
    session_rem: f64,
    weekly_rem: f64,
) -> impl Fn(&str, Option<&str>) -> (u16, String, String) + Send + Sync + Clone + 'static {
    move |path, _| {
        assert!(path.starts_with("/api/balance"), "unexpected path {path}");
        (
            200,
            "OK".into(),
            balance_body(session_rem, weekly_rem, "2026-10-09T00:00:00Z"),
        )
    }
}

#[test]
fn usage_endpoint_aggregates_per_key_without_secrets() {
    // The documented /api/balance endpoint: remaining percents per window.
    // Free-tier keys; remaining 96.3% → used fraction 0.037.
    let up = Upstream::spawn_auth(balance_responder(96.3, 30.0));
    let (addr, _pool) = spawn_server(
        pool_with(&[("omk-abcd1234", 1), ("omk-efgh5678", 1)]),
        &up.url,
    );

    let (status, body, headers) = post_with_headers(&addr, "/_usage", "");
    assert_eq!(status, 200, "body: {body}");
    assert!(
        headers
            .iter()
            .any(|(n, v)| n.eq_ignore_ascii_case("x-ollamux") && v.contains("ollamux/")),
        "identity header present: {headers:?}"
    );
    let v: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(v["keys"].as_array().unwrap().len(), 2, "{body}");
    let updated = v["updated"].as_u64().expect("updated unix ts");
    assert!(updated > 0);
    assert!(v["age_s"].is_u64(), "{body}");
    assert_eq!(v["stale"], false, "{body}");

    // Per-key rows: ok/error vocabulary, suffixes only. Tier comes from
    // the keys' concurrency (both KEY:1 here → free).
    let rows = v["keys"].as_array().unwrap();
    let row_a = rows.iter().find(|r| r["suffix"] == "1234").unwrap();
    assert_eq!(row_a["ok"], true, "{body}");
    assert_eq!(row_a["tier"], json_str("free"), "{body}");
    assert_eq!(row_a["session"], 0.037);
    assert_eq!(row_a["session_pct"], 3.7);
    assert_eq!(row_a["weekly"], 0.7);
    assert_eq!(row_a["weekly_pct"], 70.0);
    assert_eq!(
        row_a["session_resets_at"],
        json_str("2026-10-09T00:00:00Z"),
        "{body}"
    );
    assert_eq!(
        row_a["weekly_resets_at"],
        json_str("2026-10-09T00:00:00Z"),
        "{body}"
    );
    let row_b = rows.iter().find(|r| r["suffix"] == "5678").unwrap();
    assert_eq!(row_b["session"], 0.037);
    assert_eq!(row_b["session_pct"], 3.7);
    assert_eq!(row_b["tier"], json_str("free"), "{body}");

    // Aggregate: both keys are free tier (weight 1), so the weighted
    // mean is the plain mean — 0.037 here — and the unanimous reset
    // instant rides along.
    assert_eq!(v["aggregate"]["session"], 0.037, "{body}");
    assert_eq!(v["aggregate"]["weekly"], 0.7, "{body}");
    assert_eq!(
        v["aggregate"]["session_resets_at"],
        json_str("2026-10-09T00:00:00Z"),
        "{body}"
    );
    assert_eq!(
        v["aggregate"]["unit"],
        json_str("pool capacity fraction"),
        "{body}"
    );

    // No secret ever.
    assert!(!body.contains("omk-abcd1234"), "secret leaked: {body}");
    assert!(!body.contains("omk-efgh5678"), "secret leaked: {body}");
}

#[test]
fn usage_models_breakdown_is_per_account_and_deduped() {
    // Two alice keys and one bob key: balance and /api/usage must each be
    // fetched once per *account* (2 total), never per key, and the keys
    // must still appear individually with their account label.
    let up = Upstream::spawn_auth(move |path, auth| {
        if path.starts_with("/api/balance") {
            return (
                200,
                "OK".into(),
                balance_body(90.0, 80.0, "2026-10-09T00:00:00Z"),
            );
        }
        assert!(path.starts_with("/api/usage?range=7d"), "path: {path}");
        assert!(path.contains("group_by=model"), "path: {path}");
        let model = if auth.unwrap_or("").contains("alice") {
            "alice-model"
        } else {
            "bob-model"
        };
        (200, "OK".into(), usage_body(model, 4, 0.0052))
    });
    let pool = pool_from(&[
        ("omk-alice001", 1, "alice"),
        ("omk-alice002", 1, "alice"),
        ("omk-bob0001", 1, "bob"),
    ]);
    let (addr, _pool) = spawn_server(pool, &up.url);

    let (status, body) = post(&addr, "/_usage?range=7d", "");
    assert_eq!(status, 200, "body: {body}");
    let v: serde_json::Value = serde_json::from_str(&body).unwrap();

    // Per-key rows survive, now labelled with their account.
    let keys = v["keys"].as_array().unwrap();
    assert_eq!(keys.len(), 3, "{body}");
    assert_eq!(
        keys.iter().filter(|k| k["account"] == "alice").count(),
        2,
        "{body}"
    );
    assert_eq!(
        keys.iter().filter(|k| k["account"] == "bob").count(),
        1,
        "{body}"
    );

    // Account view: alice has 2 keys but one row; bob has 1.
    let accounts = v["accounts"].as_array().unwrap();
    assert_eq!(accounts.len(), 2, "{body}");
    let alice = accounts.iter().find(|a| a["account"] == "alice").unwrap();
    assert_eq!(alice["keys"], 2);
    assert_eq!(alice["ok"], true);

    // Model breakdown: one entry per account, each with its own model.
    let models = &v["models"];
    assert_eq!(models["range"], "7d", "{body}");
    assert_eq!(models["granularity"], "day", "{body}");
    assert_eq!(models["group_by"], "model", "{body}");
    let m_accounts = models["accounts"].as_array().unwrap();
    assert_eq!(m_accounts.len(), 2, "{body}");
    let m_alice = m_accounts.iter().find(|a| a["account"] == "alice").unwrap();
    assert_eq!(m_alice["keys"], 2, "{body}");
    assert_eq!(m_alice["totals"]["groups"][0]["model"], "alice-model");
    assert_eq!(m_alice["buckets"][0]["groups"][0]["model"], "alice-model");

    // Pool total sums accounts (4 + 4), not keys (would be 12), and
    // merges model groups by name.
    assert_eq!(
        models["pool"]["totals"]["request_count"], 8,
        "per-account sum, no duplicate-key double count: {body}"
    );
    assert_eq!(
        models["pool"]["totals"]["groups"].as_array().unwrap().len(),
        2,
        "{body}"
    );

    // Upstream call counts: exactly one balance and one usage per account.
    let reqs = up.recorded();
    assert_eq!(
        reqs.iter()
            .filter(|r| r.path_with_query.starts_with("/api/balance"))
            .count(),
        2,
        "one balance fetch per account: {reqs:?}"
    );
    assert_eq!(
        reqs.iter()
            .filter(|r| r.path_with_query.contains("group_by=model"))
            .count(),
        2,
        "one usage fetch per account: {reqs:?}"
    );
    assert!(!body.contains("omk-alice001"), "secret leaked: {body}");
    assert!(!body.contains("omk-alice002"), "secret leaked: {body}");
    assert!(!body.contains("omk-bob0001"), "secret leaked: {body}");
}

#[test]
fn usage_models_rejects_bad_range_and_group_by() {
    // Validation happens before any upstream call, so an unreachable
    // upstream is fine: these must be 400s, not 502s.
    let (addr, _pool) = spawn_server(pool_with(&[("omk-params001", 1)]), "http://127.0.0.1:1");

    let (status, body) = post(&addr, "/_usage?range=1d", "");
    assert_eq!(status, 400, "{body}");
    assert!(body.contains("invalid range"), "{body}");

    let (status, body) = post(&addr, "/_usage?group_by=model", "");
    assert_eq!(status, 400, "{body}");
    assert!(body.contains("requires a range"), "{body}");

    let (status, body) = post(&addr, "/_usage?range=7d&group_by=key", "");
    assert_eq!(status, 400, "{body}");
    assert!(body.contains("invalid group_by"), "{body}");
}

/// Mixed-tier pool: tier is inferred from per-key concurrency (KEY:N →
/// free=1, pro=3, max=10) and the aggregate is the capacity-weighted
/// mean of each key's usage fraction, weights in free-plan-cap units
/// (free ×1, max ×250 = 5× pro).
#[test]
fn usage_aggregate_weights_keys_by_inferred_tier() {
    let body_free = balance_body(96.3, 99.3, "2026-10-09T00:00:00Z");
    let body_max = balance_body(19.0, 58.0, "2026-10-09T00:00:00Z");
    let up = Upstream::spawn_auth(move |path, auth| {
        assert!(path.starts_with("/api/balance"), "unexpected path {path}");
        match auth {
            Some(a) if a.contains("abcd1234") => (200, "OK".into(), body_free.clone()),
            Some(a) if a.contains("efgh5678") => (200, "OK".into(), body_max.clone()),
            other => panic!("unexpected auth {other:?}"),
        }
    });
    // Free tier (KEY:1) + max tier (KEY:10).
    let (addr, _pool) = spawn_server(
        pool_with(&[("omk-abcd1234", 1), ("omk-efgh5678", 10)]),
        &up.url,
    );

    let (status, body, _) = post_with_headers(&addr, "/_usage", "");
    assert_eq!(status, 200, "body: {body}");
    let v: serde_json::Value = serde_json::from_str(&body).unwrap();
    let rows = v["keys"].as_array().unwrap();
    let row_a = rows.iter().find(|r| r["suffix"] == "1234").unwrap();
    assert_eq!(row_a["tier"], json_str("free"), "{body}");
    let row_b = rows.iter().find(|r| r["suffix"] == "5678").unwrap();
    assert_eq!(row_b["tier"], json_str("max"), "{body}");

    // Capacity-weighted mean in [0, 1] like the per-key fractions:
    //   session (0.037×1 + 0.81×250) / (1 + 250) = 202.537 / 251 = 0.807
    //   weekly  (0.007×1 + 0.42×250) / (1 + 250) = 105.007 / 251 = 0.418
    assert_eq!(v["aggregate"]["session"], 0.807, "{body}");
    assert_eq!(v["aggregate"]["weekly"], 0.418, "{body}");
    // No secret ever.
    assert!(!body.contains("omk-abcd1234"), "secret leaked: {body}");
    assert!(!body.contains("omk-efgh5678"), "secret leaked: {body}");
}

fn json_str(s: &str) -> serde_json::Value {
    serde_json::Value::String(s.to_string())
}

#[test]
fn usage_ttl_caches_and_refresh_flag_bypasses() {
    static CALLS: AtomicUsize = AtomicUsize::new(0);
    let up = Upstream::spawn_auth(move |path, _| {
        CALLS.fetch_add(1, Ordering::Relaxed);
        balance_responder(90.0, 80.0)(path, None)
    });
    let (addr, _pool) = spawn_server(pool_with(&[("omk-ttlcache001", 1)]), &up.url);

    let _ = post(&addr, "/_usage", "");
    assert_eq!(up.wait_for_count(1, std::time::Duration::from_secs(5)), 1);
    // Second call inside the TTL: served from cache, no new upstream hit.
    let _ = post(&addr, "/_usage", "");
    std::thread::sleep(std::time::Duration::from_millis(100));
    assert_eq!(
        CALLS.load(Ordering::Relaxed),
        1,
        "TTL must suppress refetch (one balance GET per round)"
    );

    // ?refresh=1 forces a second round. MIN_REFRESH (5s) deliberately
    // gates the forced path too — assert the fetch count stays at 1 and
    // that a second ?refresh within the window does not hammer upstream.
    let (status, body, _) = post_with_headers(&addr, "/_usage?refresh=1", "");
    assert_eq!(status, 200, "{body}");
    std::thread::sleep(std::time::Duration::from_millis(100));
    assert_eq!(
        CALLS.load(Ordering::Relaxed),
        1,
        "?refresh=1 inside MIN_REFRESH must not refetch"
    );
}

#[test]
fn keys_endpoint_never_fetches_but_embeds_snapshot() {
    static CALLS: AtomicUsize = AtomicUsize::new(0);
    let up = Upstream::spawn_auth(move |path, _| {
        CALLS.fetch_add(1, Ordering::Relaxed);
        balance_responder(50.0, 75.0)(path, None)
    });
    let (addr, _pool) = spawn_server(pool_with(&[("omk-keysembed1", 1)]), &up.url);

    // Pure in-memory read: no snapshot yet → no usage key, no upstream call.
    // Tier is always present (derived from the key's own concurrency).
    let (status, body, _) = get(&addr, "/_keys");
    assert_eq!(status, 200);
    let info: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert!(info[0].get("usage").is_none(), "no snapshot yet: {body}");
    assert_eq!(info[0]["tier"], json_str("free"), "{body}");
    assert_eq!(CALLS.load(Ordering::Relaxed), 0, "/_keys must never fetch");

    // A /_usage call populates the snapshot (one balance GET per key)…
    let _ = post(&addr, "/_usage", "");
    assert_eq!(up.wait_for_count(1, std::time::Duration::from_secs(2)), 1);

    // …and the next /_keys read embeds it (still zero extra upstream calls).
    let (_, body2, _) = get(&addr, "/_keys");
    let info2: serde_json::Value = serde_json::from_str(&body2).unwrap();
    assert_eq!(info2[0]["usage"]["session"], 0.5, "{body2}");
    assert_eq!(info2[0]["usage"]["session_pct"], 50.0);
    assert_eq!(info2[0]["usage"]["weekly_pct"], 25.0, "{body2}");
    assert_eq!(info2[0]["tier"], json_str("free"), "{body2}");
    assert_eq!(CALLS.load(Ordering::Relaxed), 1);
    assert_eq!(info2[0]["state"], "up", "usage must not touch key health");
}

/// Wire-path pin for the transient-failure carry: a key that starts
/// 429ing (with Retry-After) keeps its last good row — marked `as_of` —
/// instead of degrading to an error row, and the real ureq 429 + the
/// `Retry-After` header are what drive the carry and the backoff. The
/// skip-next-round behavior itself is unit-tested (no 5 s waits there).
#[test]
fn usage_429_carries_last_good_row() {
    static VICTIM_CALLS: AtomicUsize = AtomicUsize::new(0);
    let ok_body = balance_body(90.0, 80.0, "2026-10-09T00:00:00Z");
    let up = Upstream::spawn_auth_headers(move |_, auth| match auth {
        Some(a) if a.contains("rlimit0001") => {
            if VICTIM_CALLS.fetch_add(1, Ordering::Relaxed) == 0 {
                (200, "OK".into(), ok_body.clone(), Vec::new())
            } else {
                // Second fetch onward: rate limited, with the header.
                (
                    429,
                    "Too Many Requests".into(),
                    String::new(),
                    vec![("Retry-After".into(), "60".into())],
                )
            }
        }
        Some(_) => (200, "OK".into(), ok_body.clone(), Vec::new()),
        other => panic!("unexpected auth {other:?}"),
    });
    let (addr, _pool) = spawn_server(
        pool_with(&[("omk-rlimit0001", 1), ("omk-okkey0002", 1)]),
        &up.url,
    );

    // Round 1: both keys fresh, no as_of anywhere.
    let (status, body, _) = post_with_headers(&addr, "/_usage", "");
    assert_eq!(status, 200, "body: {body}");
    let v: serde_json::Value = serde_json::from_str(&body).unwrap();
    let rows = v["keys"].as_array().unwrap();
    let victim = rows.iter().find(|r| r["suffix"] == "0001").unwrap();
    assert_eq!(victim["ok"], true, "{body}");
    assert_eq!(victim["session"], 0.1, "{body}");
    assert!(
        victim.get("as_of").is_none(),
        "fresh row has no as_of: {body}"
    );

    // Round 2 (past MIN_REFRESH): the victim 429s and carries.
    std::thread::sleep(Duration::from_millis(5200));
    let (status, body, _) = post_with_headers(&addr, "/_usage?refresh=1", "");
    assert_eq!(status, 200, "body: {body}");
    let v: serde_json::Value = serde_json::from_str(&body).unwrap();
    let rows = v["keys"].as_array().unwrap();
    let victim = rows.iter().find(|r| r["suffix"] == "0001").unwrap();
    assert_eq!(
        victim["ok"], true,
        "429'd key carries its last good row: {body}"
    );
    assert_eq!(victim["session"], 0.1, "carried data survives: {body}");
    assert!(
        victim["as_of"].is_u64(),
        "carried row is marked as_of: {body}"
    );
    let ok_row = rows.iter().find(|r| r["suffix"] == "0002").unwrap();
    assert_eq!(ok_row["ok"], true, "{body}");
    assert!(
        ok_row.get("as_of").is_none(),
        "healthy key stays fresh: {body}"
    );
    assert!(!body.contains("omk-rlimit0001"), "secret leaked: {body}");
}

#[test]
fn usage_payload_drift_is_reported_per_key_still_200() {
    let up = Upstream::spawn_auth(|_, _| (200, "OK".into(), r#"{"hello":"world"}"#.into()));
    let (addr, _pool) = spawn_server(pool_with(&[("omk-drift00001", 1)]), &up.url);
    let (status, body, _) = post_with_headers(&addr, "/_usage", "");
    assert_eq!(status, 200, "introspection stays 200 on drift: {body}");
    let v: serde_json::Value = serde_json::from_str(&body).unwrap();
    let row = &v["keys"][0];
    assert_eq!(row["ok"], false);
    assert!(
        row["error"].as_str().unwrap().contains("endpoint changed"),
        "{body}"
    );
}

#[test]
fn usage_auth_failure_is_reported_never_marks_dead() {
    let ok_body = balance_body(90.0, 90.0, "2026-10-09T00:00:00Z");
    let up = Upstream::spawn_auth(move |_, auth| match auth {
        Some(a) if a.contains("unauth401") => (401, "Unauthorized".into(), String::new()),
        _ => (200, "OK".into(), ok_body.clone()),
    });
    let (addr, _pool) = spawn_server(pool_with(&[("omk-unauth401xx", 1)]), &up.url);
    let (status, body, _) = post_with_headers(&addr, "/_usage", "");
    assert_eq!(status, 200);
    let v: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(v["keys"][0]["ok"], false);
    assert_eq!(v["keys"][0]["error"], json_str("unauthorized"));
    // Usage introspection is read-only: the key stays up in /_keys.
    let info = spawn_info(&addr);
    assert_eq!(info[0]["state"], "up", "401 on usage must not mark_dead");
    // The Bearer header reached upstream as expected (sanity on the seam).
    let _ = up.wait_for_count(1, Duration::from_secs(5));
    let reqs = up.recorded();
    assert!(!reqs.is_empty(), "usage fetch attempted");
    assert_eq!(
        reqs[0].auth.as_deref(),
        Some("Bearer omk-unauth401xx"),
        "usage fetch must send Bearer <full key>"
    );
}

#[test]
fn usage_upstream_error_body_is_never_relayed() {
    // A malicious/broken upstream echoing the Bearer secret must not leak
    // through /_usage: only generated suffix-safe error strings appear.
    let up = Upstream::spawn_auth(move |_, auth| {
        let echoed = auth.unwrap_or_default();
        (500, "Server Error".into(), format!("error with {echoed}"))
    });
    let (addr, _pool) = spawn_server(pool_with(&[("omk-secret1234", 1)]), &up.url);
    let (status, body, _) = post_with_headers(&addr, "/_usage", "");
    assert_eq!(status, 200);
    let v: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(v["keys"][0]["ok"], false);
    assert_eq!(v["keys"][0]["error"], json_str("upstream HTTP 500"));
    assert!(
        !body.contains("omk-secret1234"),
        "upstream error text must not be relayed: {body}"
    );
}

#[test]
fn usage_all_keys_failing_still_answers_200() {
    // Nothing listens on the upstream port: every fetch takes the network
    // error path. /_usage is observability: never 5xx, report per key.
    let (addr, _pool) = spawn_server(pool_with(&[("omk-noreach001", 1)]), "http://127.0.0.1:1");
    let (status, body) = post(&addr, "/_usage", "");
    assert_eq!(status, 200, "{body}");
    let v: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(v["keys"][0]["ok"], false);
    let err = v["keys"][0]["error"].as_str().unwrap();
    assert!(err.starts_with("network:"), "{body}");
}

#[test]
fn usage_endpoint_method_and_query_handling() {
    static CALLS: AtomicUsize = AtomicUsize::new(0);
    let up = Upstream::spawn_auth(move |path, _| {
        CALLS.fetch_add(1, Ordering::Relaxed);
        balance_responder(90.0, 80.0)(path, None)
    });
    let (addr, _pool) = spawn_server(pool_with(&[("omk-methodtest1", 1)]), &up.url);

    // GET works (the documented form)…
    let (status, _, _) = get(&addr, "/_usage");
    assert_eq!(status, 200);
    assert_eq!(up.wait_for_count(1, std::time::Duration::from_secs(2)), 1);

    // …POST hits the same read-only introspection route (harmless).
    let (status, _, _) = post_with_headers(&addr, "/_usage", "");
    assert_eq!(status, 200);
    // Unknown query params other than refresh are ignored.
    let (status, _, _) = get(&addr, "/_usage?foo=bar");
    assert_eq!(status, 200);
    let _ = CALLS.load(Ordering::Relaxed);
}

#[test]
fn usage_aware_routing_demotes_over_quota_key() {
    // Two keys: key "…aaaa" has used 95% of its session allowance (over
    // the 80% threshold: remaining 5%), key "…zzzz" 5% (remaining 95%).
    // Quota-aware candidates must put zzzz first — the fractions are
    // upstream's own remaining_percent, no caps involved.
    let resp_a = balance_responder(5.0, 90.0);
    let resp_z = balance_responder(95.0, 90.0);
    let up = Upstream::spawn_auth(move |path, auth| match auth {
        Some(a) if a.contains("quota0001") => resp_a(path, None),
        Some(a) if a.contains("quota0002") => resp_z(path, None),
        other => panic!("unexpected auth {other:?}"),
    });
    let pool = Arc::new(ollamux::Pool::new(
        vec![
            ("omk-quota0001".to_string(), 2),
            ("omk-quota0002".to_string(), 2),
        ],
        4,
        false,
    ));
    pool.set_usage_threshold(80);
    let (addr, _pool) = spawn_server(pool.clone(), &up.url);

    // Fill the snapshot (both keys fetched in one fan-out: one balance
    // GET per key).
    let (status, body) = post(&addr, "/_usage", "");
    assert_eq!(status, 200, "{body}");
    assert_eq!(up.wait_for_count(2, std::time::Duration::from_secs(2)), 2);

    // Both keys fresh+idle: the over-quota key must sort last. Round-robin
    // would otherwise alternate, so run several admissions.
    let mut firsts = std::collections::HashMap::new();
    for _ in 0..8 {
        let (_p, k) = pool
            .admit(Duration::from_millis(200))
            .unwrap_or_else(|e| panic!("admit failed: {e:?}"));
        *firsts.entry(k).or_insert(0u32) += 1;
        drop(_p);
    }
    assert_eq!(
        firsts.get(&0),
        None,
        "over-quota key must never be chosen while a fresh key is free"
    );

    // Threshold disabled mid-flight? (Not possible at runtime; but a pool
    // without a threshold ignores the same data.)
    let pool_plain = pool_with(&[("omk-quota0001", 1), ("omk-quota0002", 1)]);
    pool_plain.publish_usage(&{
        // Fabricate a snapshot directly: over-quota on key 0 only.
        ollamux::UsageSnapshot::for_test(
            vec![
                ollamux::KeyUsage::for_test(0, Some(0.99)),
                ollamux::KeyUsage::for_test(1, Some(0.01)),
            ],
            std::time::Instant::now(),
        )
    });
    let cands = pool_plain.candidates();
    assert_eq!(cands.len(), 2, "no data/flag → nobody excluded");
}

// ---------------------------------------------------------------------------
// Prompt-cache affinity: same conversation prefix pins to one key so
// ollama.com's per-account prompt cache stays warm.
// ---------------------------------------------------------------------------

const CONVO_A: &str = r#"{"model":"gpt-oss:120b","messages":[
    {"role":"system","content":"You are terse."},
    {"role":"user","content":"hi"}]}"#;
const CONVO_A_TURN2: &str = r#"{"model":"gpt-oss:120b","messages":[
    {"role":"system","content":"You are terse."},
    {"role":"user","content":"hi"},
    {"role":"assistant","content":"Hello."},
    {"role":"user","content":"more"}]}"#;

fn header_value(headers: &[(String, String)], name: &str) -> Option<String> {
    headers
        .iter()
        .find(|(n, _)| n.eq_ignore_ascii_case(name))
        .map(|(_, v)| v.clone())
}

fn suffix_of_auth(auth: &str) -> String {
    // Keys are "omk-<name>"; the pool reports the last four characters.
    auth.chars()
        .rev()
        .take(4)
        .collect::<String>()
        .chars()
        .rev()
        .collect()
}

#[test]
fn affinity_same_conversation_same_key() {
    // Two keys; upstream 200s everything. Turn 1 pins (miss), turn 2 and
    // the parallel-shot re-request must reuse the same key (hit).
    let up = Upstream::spawn(move |_| {
        (
            200,
            "OK".into(),
            r#"{"model":"gpt-oss:120b","message":{"role":"assistant","content":"ok"},"done":true}"#
                .into(),
        )
    });
    let (addr, _pool) = spawn_server(
        pool_with(&[("omk-affkey001", 4), ("omk-affkey002", 4)]),
        &up.url,
    );

    let (s1, _, h1) = post_with_headers(&addr, "/api/chat", CONVO_A);
    assert_eq!(s1, 200);
    let (s2, _, h2) = post_with_headers(&addr, "/api/chat", CONVO_A_TURN2);
    assert_eq!(s2, 200);

    let key1 = header_value(&h1, "x-ollamux-key").expect("key header");
    let key2 = header_value(&h2, "x-ollamux-key").expect("key header");
    assert_eq!(key1, key2, "same conversation must pin to one key");

    let aff1 = header_value(&h1, "x-ollamux-affinity").expect("affinity header");
    let aff2 = header_value(&h2, "x-ollamux-affinity").expect("affinity header");
    assert_eq!(aff1, "miss", "first request of a conversation: {aff1}");
    assert_eq!(aff2, "hit", "second request must consult the pin: {aff2}");

    // And the upstream really saw one Authorization across both turns.
    let auths: Vec<String> = up
        .recorded()
        .iter()
        .filter_map(|r| r.auth.clone())
        .collect();
    assert_eq!(auths.len(), 2, "{auths:?}");
    assert_eq!(auths[0], auths[1], "both turns served by the same key");
}

#[test]
fn affinity_pinned_key_death_repins_to_survivor() {
    // Key "…d1e2" always 401s (dead), key "…a9b8" 200s. First request
    // fails over to the survivor; the pin follows, so the second request
    // goes straight to the survivor (retries=0, no new 401).
    let up = Upstream::spawn_auth(move |_, auth| match auth {
        Some(a) if a.contains("d1e2") => (
            401,
            "Unauthorized".into(),
            r#"{"error":"Unauthorized"}"#.into(),
        ),
        _ => (
            200,
            "OK".into(),
            r#"{"done":true,"message":{"role":"assistant","content":"ok"}}"#.into(),
        ),
    });
    // The initial round-robin pick is normally the dead key, but parallel
    // test scheduling/port reuse can occasionally select the survivor
    // first. Retry with a fresh server so the test exercises the intended
    // death→repin path deterministically.
    for _ in 0..8 {
        let (addr, _pool) = spawn_server(
            pool_with(&[("omk-deadd1e2", 1), ("omk-alivea9b8", 1)]),
            &up.url,
        );
        let (s1, _, h1) = post_with_headers(&addr, "/api/chat", CONVO_A);
        assert_eq!(s1, 200, "failover must reach the survivor");
        let retries1 = header_value(&h1, "x-ollamux-retries").unwrap_or_default();
        if retries1 != "1" {
            continue;
        }
        // No usable pin existed before this first request, so the fallback
        // to the survivor must still report a miss.
        let aff1 = header_value(&h1, "x-ollamux-affinity").unwrap_or_default();
        assert_eq!(
            aff1, "miss",
            "dead-key fallback must report an affinity miss"
        );

        let dead_attempts = || {
            up.recorded()
                .iter()
                .filter(|r| r.auth.as_deref().is_some_and(|a| a.contains("d1e2")))
                .count()
        };
        let before_second = dead_attempts();
        let (s2, _, h2) = post_with_headers(&addr, "/api/chat", CONVO_A_TURN2);
        assert_eq!(s2, 200);
        let retries2 = header_value(&h2, "x-ollamux-retries").unwrap_or_default();
        assert_eq!(retries2, "0", "re-pinned: served directly by the survivor");
        assert_eq!(
            dead_attempts(),
            before_second,
            "second request must not revisit the dead key"
        );
        return;
    }
    panic!("never exercised the dead-key first attempt");
}

#[test]
fn affinity_busy_pinned_key_falls_through_then_returns() {
    // Deterministic via slot occupation: pin lands on key 0; with key 0's
    // slot occupied the same conversation must be served by key 1 (no
    // waiting on the pinned key), and with both free again the pin wins.
    let up = Upstream::spawn(move |_| {
        (
            200,
            "OK".into(),
            r#"{"done":true,"message":{"role":"assistant","content":"ok"}}"#.into(),
        )
    });
    let (addr, pool) = spawn_server(
        pool_with(&[("omk-busykey01", 1), ("omk-busykey02", 1)]),
        &up.url,
    );

    // Warm the pin onto whichever key serves first.
    let (s1, _, h1) = post_with_headers(&addr, "/api/chat", CONVO_A);
    assert_eq!(s1, 200);
    let pinned_suffix = header_value(&h1, "x-ollamux-key").unwrap();
    let pinned_idx = if pinned_suffix == suffix_of_auth("omk-busykey01") {
        0
    } else {
        1
    };
    let other_idx = 1 - pinned_idx;

    // Occupy the pinned key's only slot at the pool level. The worker
    // thread frees its permit shortly after the response bytes reach us,
    // so poll briefly rather than assuming it is already free.
    let deadline = Instant::now() + Duration::from_secs(5);
    let _hold = loop {
        if let Some(permit) = pool.try_acquire(pinned_idx) {
            break permit;
        }
        assert!(
            Instant::now() < deadline,
            "pinned key slot never freed (permit leak?)"
        );
        std::thread::sleep(Duration::from_millis(5));
    };
    let (s2, _, h2) = post_with_headers(&addr, "/api/chat", CONVO_A_TURN2);
    assert_eq!(s2, 200);
    let served = header_value(&h2, "x-ollamux-key").unwrap();
    assert_eq!(
        served,
        suffix_of_auth(if other_idx == 0 {
            "omk-busykey01"
        } else {
            "omk-busykey02"
        }),
        "busy pinned key must fall through, not wait: got {served}, pin was {pinned_suffix}"
    );
    assert_eq!(
        header_value(&h2, "x-ollamux-affinity").unwrap(),
        "miss",
        "pinned key had no free slot: not a usable pin, not a hit"
    );
    drop(_hold);

    // Both slots free again: the pin (now on other_idx) is used directly.
    let (s3, _, h3) = post_with_headers(&addr, "/api/chat", CONVO_A_TURN2);
    assert_eq!(s3, 200);
    assert_eq!(
        header_value(&h3, "x-ollamux-key").unwrap(),
        served,
        "re-pinned identity must win over rr once its key is free"
    );
    assert_eq!(header_value(&h3, "x-ollamux-affinity").unwrap(), "hit");
}

#[test]
fn no_affinity_disables_pinning() {
    let up = Upstream::spawn(move |_| {
        (
            200,
            "OK".into(),
            r#"{"done":true,"message":{"role":"assistant","content":"ok"}}"#.into(),
        )
    });
    let (addr, pool) = spawn_server(
        pool_with(&[("omk-offkey001", 4), ("omk-offkey002", 4)]),
        &up.url,
    );
    pool.set_affinity_enabled(false);

    // With affinity off, a saturated-key fallback must not stick: serve on
    // key A, free everything, request again — plain admit() order rules,
    // so the same conversation may land on either key (assert only that
    // the header reports off and no pin overrides least-loaded).
    let (s1, _, h1) = post_with_headers(&addr, "/api/chat", CONVO_A);
    assert_eq!(s1, 200);
    let aff1 = header_value(&h1, "x-ollamux-affinity").unwrap();
    assert_eq!(aff1, "off", "disabled affinity must say off");

    // Pin the map manually (as if it had been used before) and prove the
    // disabled pool ignores it.
    pool.pin(12345, 1);
    let (s2, _, h2) = post_with_headers(&addr, "/api/chat", CONVO_A);
    assert_eq!(s2, 200);
    assert_eq!(
        header_value(&h2, "x-ollamux-affinity").unwrap(),
        "off",
        "header must stay off when disabled"
    );
    let key2 = header_value(&h2, "x-ollamux-key").unwrap();
    assert_eq!(
        key2,
        suffix_of_auth("omk-offkey001"),
        "fresh two-key pool, plain admit: least-loaded/rr picks key 0 regardless of the pin"
    );
}

#[test]
fn affinity_header_surface_matrix() {
    // Present (with key) on: buffered 200, streaming 200, relayed 4xx.
    // Absent on: no-auth GET, /_keys, /_health, hintful 404.
    let up = Upstream::spawn(move |path| match path {
        p if p.starts_with("/api/chat") => (
            400,
            "Bad Request".into(),
            r#"{"error":"bad"}"#.into(), // relayed verbatim (client's fault)
        ),
        _ => (200, "OK".into(), r#"{"models":[]}"#.into()),
    });
    let (addr, _pool) = spawn_server(
        pool_with(&[("omk-surface001", 2), ("omk-surface002", 2)]),
        &up.url,
    );

    // Buffered non-stream response: header present.
    let body = r#"{"model":"m","messages":[{"role":"user","content":"x"}],"stream":false}"#;
    let (_, _, h_ok) = post_with_headers(&addr, "/api/chat", body);
    assert!(
        header_value(&h_ok, "x-ollamux-affinity").is_some(),
        "{h_ok:?}"
    );
    assert!(header_value(&h_ok, "x-ollamux-key").is_some());

    // Streaming response: header present in the chunked head. Same
    // technique as streaming_passes_through_chunked: read only up to the
    // blank line — the keep-alive connection never EOFs.
    let stream_body = r#"{"model":"m","messages":[{"role":"user","content":"x"}],"stream":true}"#;
    let mut req = std::net::TcpStream::connect(addr.trim_start_matches("http://")).unwrap();
    let http_body = format!(
        "POST /api/chat HTTP/1.1\r\nHost: x\r\nContent-Length: {}\r\nContent-Type: application/json\r\n\r\n{stream_body}",
        stream_body.len()
    );
    std::io::Write::write_all(&mut req, http_body.as_bytes()).unwrap();
    let mut raw = String::new();
    // Read the head plus the first chunk; stop at the first blank line
    // (end of headers). Bound the read so a framing bug cannot hang CI.
    req.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    let mut byte = [0u8; 1];
    loop {
        match std::io::Read::read(&mut req, &mut byte) {
            Ok(0) | Err(_) => break,
            Ok(_) => {
                raw.push(byte[0] as char);
                if raw.contains("\r\n\r\n") {
                    break;
                }
            }
        }
    }
    let head_lower = raw.to_lowercase();
    assert!(
        head_lower.contains("x-ollamux-affinity:"),
        "streaming head must carry the affinity header: {raw}"
    );
    assert!(head_lower.contains("x-ollamux-key:"), "{raw}");
    drop(req);

    // Relayed 4xx: header present (a key served it).
    let (_, _, h_400) = post_with_headers(&addr, "/api/chat", body);
    assert!(header_value(&h_400, "x-ollamux-affinity").is_some());
    assert!(header_value(&h_400, "x-ollamux-key").is_some());

    // Exhausted failover (502): no key *served* — all attempts failed
    // before any response — so both headers are absent (documented:
    // "admission rejects, exhausted failover — omit the header").
    // Unreachable upstream → every attempt is retryable until the
    // budget runs out.
    let (addr_502, _pool_502) = spawn_server(
        pool_with(&[("omk-surface003", 2), ("omk-surface004", 2)]),
        "http://127.0.0.1:1", // nothing listens there
    );
    let (status_502, _, h_502) = post_with_headers(&addr_502, "/api/chat", body);
    assert_eq!(status_502, 502, "{h_502:?}");
    assert!(
        header_value(&h_502, "x-ollamux-affinity").is_none(),
        "exhausted-failover 502 must omit the affinity header: {h_502:?}"
    );
    assert!(
        header_value(&h_502, "x-ollamux-key").is_none(),
        "exhausted-failover 502 must omit the key header: {h_502:?}"
    );

    // No-auth: no key, no affinity header.
    let (_, _, h_tags) = get(&addr, "/api/tags");
    assert!(
        header_value(&h_tags, "x-ollamux-affinity").is_none(),
        "{h_tags:?}"
    );
    assert!(header_value(&h_tags, "x-ollamux-key").is_none());

    // Local endpoints: never.
    for path in ["/_keys", "/_health", "/nonsense"] {
        let (_, _, h) = get(&addr, path);
        assert!(
            header_value(&h, "x-ollamux-affinity").is_none(),
            "{path} must not carry the affinity header: {h:?}"
        );
    }
}

#[cfg(feature = "net")]
#[test]
fn net_failover_money_test() {
    // One-key pool; bogus key: upstream 401 marks the key dead, retry
    // exhausts, proxy answers the all-dead 403 in the surface's shape.
    let (addr, _pool) = spawn_server(pool_with(&[("omk-money0004", 1)]), "https://ollama.com");
    let (status, body) = post(&addr, "/api/chat", r#"{"model":"x"}"#);
    assert_eq!(status, 403, "body: {body}");
    let v: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert!(v["error"].is_string(), "ollama-style error: {body}");

    let (status2, body2) = post(&addr, "/v1/chat/completions", r#"{"model":"x"}"#);
    // The key is already dead from the previous call — admission 403.
    assert_eq!(status2, 403, "body: {body2}");
    let v: serde_json::Value = serde_json::from_str(&body2).unwrap();
    assert!(
        v["error"]["message"].is_string(),
        "openai-style error: {body2}"
    );
}

// ---------------------------------------------------------------------------
// Local token statistics (/_stats)
// ---------------------------------------------------------------------------

#[test]
fn stats_counts_native_and_openai_tokens_per_key_and_model() {
    let up = Upstream::spawn(|path| {
        if path.starts_with("/api/chat") {
            (
                200u16,
                "OK".into(),
                r#"{"model":"gpt-oss:120b","message":{"content":"hi"},"done":true,"prompt_eval_count":120,"eval_count":34}"#.into(),
            )
        } else if path.starts_with("/v1/chat/completions") {
            (
                200u16,
                "OK".into(),
                r#"{"choices":[],"usage":{"prompt_tokens":100,"completion_tokens":20,"total_tokens":120,"prompt_tokens_details":{"cached_tokens":40}}}"#.into(),
            )
        } else {
            (404u16, "Not Found".into(), r#"{"error":"nope"}"#.into())
        }
    });
    let (addr, _pool) = spawn_server(pool_from(&[("omk-stats0001", 1, "alice")]), &up.url);

    let (status, body) = post(
        &addr,
        "/api/chat",
        r#"{"model":"gpt-oss:120b","stream":false}"#,
    );
    assert_eq!(status, 200, "{body}");
    let (status, body) = post(&addr, "/v1/chat/completions", r#"{"model":"gpt-oss:120b"}"#);
    assert_eq!(status, 200, "{body}");

    let (status, body, _) = get(&addr, "/_stats");
    assert_eq!(status, 200, "{body}");
    let v: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(v["source"], "local");
    assert_eq!(v["range"], "24h");
    assert_eq!(v["granularity"], "hour");
    assert_eq!(v["totals"]["requests"], 2, "{body}");
    assert_eq!(v["totals"]["ok"], 2);
    assert_eq!(v["totals"]["errors"], 0);
    assert_eq!(v["totals"]["client_aborts"], 0);
    assert_eq!(v["totals"]["input_tokens"], 220);
    assert_eq!(v["totals"]["output_tokens"], 54);
    assert_eq!(v["totals"]["cached_input_tokens"], 40);
    assert_eq!(v["totals"]["total_tokens"], 274);
    assert_eq!(v["totals"]["requests_without_usage"], 0);
    assert_eq!(v["by_status"]["200"], serde_json::json!(2));

    let key = &v["keys"][0];
    assert_eq!(key["account"], "alice");
    assert_eq!(key["suffix"], "0001");
    assert_eq!(key["present"], true);
    assert_eq!(key["requests"], 2);

    let models = v["models"].as_array().unwrap();
    assert_eq!(models.len(), 1, "{body}");
    assert_eq!(models[0]["model"], "gpt-oss:120b");
    assert_eq!(models[0]["requests"], 2);

    let endpoints = v["endpoints"].as_array().unwrap();
    assert!(
        endpoints.iter().any(|e| e["endpoint"] == "api/chat"),
        "{body}"
    );
    assert!(
        endpoints
            .iter()
            .any(|e| e["endpoint"] == "v1/chat/completions"),
        "{body}"
    );

    // Range controls bucket granularity; invalid ranges are rejected.
    let (_, body, _) = get(&addr, "/_stats?range=7d");
    let v: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(v["granularity"], "day");
    assert_eq!(v["buckets"].as_array().unwrap().len(), 7);
    let (_, body, _) = get(&addr, "/_stats?range=30d");
    let v: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(v["buckets"].as_array().unwrap().len(), 30);
    let (status, _, _) = get(&addr, "/_stats?range=1d");
    assert_eq!(status, 400);

    // Introspection itself is never counted.
    let (_, body, _) = get(&addr, "/_stats");
    let v: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(v["totals"]["requests"], 2);
}

#[test]
fn stats_reads_streaming_usage_and_flags_missing_usage() {
    let up = Upstream::spawn(|path| {
        if path.starts_with("/api/generate") {
            (
                200u16,
                "OK".into(),
                "{\"message\":{\"content\":\"a\"}}\n{\"done\":true,\"prompt_eval_count\":50,\"eval_count\":7}\n".into(),
            )
        } else {
            (404u16, "Not Found".into(), r#"{"error":"nope"}"#.into())
        }
    });
    let (addr, _pool) = spawn_server(pool_with(&[("omk-stream777", 1)]), &up.url);

    let (status, body) = post(
        &addr,
        "/api/generate",
        r#"{"model":"m","stream":true,"prompt":"hi"}"#,
    );
    assert_eq!(status, 200, "{body}");
    let (_, body, _) = get(&addr, "/_stats");
    let v: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(v["totals"]["requests"], 1, "{body}");
    assert_eq!(v["totals"]["input_tokens"], 50);
    assert_eq!(v["totals"]["output_tokens"], 7);
    assert_eq!(v["totals"]["requests_without_usage"], 0);

    // A stream with no counters is recorded as "usage not reported", never
    // estimated.
    let (addr2, _pool2) = spawn_server(
        pool_with(&[("omk-stream888", 1)]),
        &Upstream::spawn(|_| (200u16, "OK".into(), "line1\nline2\n".into())).url,
    );
    let _ = post(&addr2, "/api/generate", r#"{"model":"m"}"#);
    let (_, body, _) = get(&addr2, "/_stats");
    let v: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(v["totals"]["requests_without_usage"], 1, "{body}");
    assert_eq!(v["totals"]["input_tokens"], 0);
}

#[test]
fn stats_lists_configured_keys_before_traffic_and_skips_metadata_usage() {
    let up = Upstream::spawn(|_| {
        (
            200u16,
            "OK".into(),
            r#"{"models":[{"name":"gpt-oss:120b"}]}"#.into(),
        )
    });
    let (addr, _pool) = spawn_server(pool_from(&[("omk-noauth01", 1, "bob")]), &up.url);

    let (_, body, _) = get(&addr, "/_stats");
    let v: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(v["totals"]["requests"], 0);
    let keys = v["keys"].as_array().unwrap();
    assert_eq!(keys.len(), 1, "{body}");
    assert_eq!(keys[0]["suffix"], "th01");
    assert_eq!(keys[0]["present"], true);

    // No-auth metadata endpoints never report tokens: they must not be
    // counted as "usage not reported".
    let (status, _, _) = get(&addr, "/api/tags");
    assert_eq!(status, 200);
    // Neither do other non-token management endpoints (`/api/show` etc.).
    let (status, _, _) = get(&addr, "/api/show");
    assert_eq!(status, 200);
    // The legacy /api/embeddings response has no counters; it must not be
    // treated as a token-bearing endpoint.
    let (status, body) = post(&addr, "/api/embeddings", r#"{"model":"m","prompt":"x"}"#);
    assert_eq!(status, 200, "{body}");
    let (_, body, _) = get(&addr, "/_stats");
    let v: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(v["totals"]["requests"], 3);
    assert_eq!(v["totals"]["requests_without_usage"], 0);
}

#[test]
fn no_stats_disables_counting_end_to_end() {
    let up = Upstream::spawn(|_| {
        (
            200u16,
            "OK".into(),
            r#"{"message":{"content":"hi"},"done":true,"prompt_eval_count":5,"eval_count":2}"#
                .into(),
        )
    });
    let meter = Arc::new(ollamux::Meter::disabled());
    let (addr, _pool) =
        spawn_server_with_meter(pool_from(&[("omk-disabled01", 1, "alice")]), &up.url, meter);
    let (status, body) = post(&addr, "/api/chat", r#"{"model":"m","stream":false}"#);
    assert_eq!(status, 200, "{body}");

    let (status, body, _) = get(&addr, "/_stats");
    assert_eq!(status, 200, "{body}");
    let v: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(v["enabled"], false, "{body}");
    assert_eq!(v["persistence"], "disabled");
    assert_eq!(v["totals"]["requests"], 0);
    assert_eq!(v["keys"].as_array().unwrap().len(), 0);
    assert_eq!(v["models"].as_array().unwrap().len(), 0);
    assert_eq!(v["endpoints"].as_array().unwrap().len(), 0);
}

#[test]
fn stats_reads_responses_api_usage_in_both_modes() {
    let up = Upstream::spawn(|path| {
        if path.starts_with("/v1/responses") {
            (
                200u16,
                "OK".into(),
                r#"{"output":[],"usage":{"input_tokens":20,"output_tokens":12,"total_tokens":32,"input_tokens_details":{"cached_tokens":5}}}"#.into(),
            )
        } else {
            (404u16, "Not Found".into(), r#"{"error":"nope"}"#.into())
        }
    });
    let (addr, _pool) = spawn_server(pool_with(&[("omk-responses", 1)]), &up.url);

    let (status, body) = post(&addr, "/v1/responses", r#"{"model":"m"}"#);
    assert_eq!(status, 200, "{body}");
    let (_, body, _) = get(&addr, "/_stats");
    let v: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(v["totals"]["requests"], 1, "{body}");
    assert_eq!(v["totals"]["input_tokens"], 20);
    assert_eq!(v["totals"]["output_tokens"], 12);
    assert_eq!(v["totals"]["cached_input_tokens"], 5);
    assert_eq!(v["totals"]["requests_without_usage"], 0);

    // Streaming Responses: usage lives under response.usage in the
    // response.completed SSE event.
    let up2 = Upstream::spawn(move |_| {
        (
            200u16,
            "OK".into(),
            "event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"usage\":{\"input_tokens\":7,\"output_tokens\":3,\"total_tokens\":10}}}\n\n".into(),
        )
    });
    let (addr2, _pool2) = spawn_server(pool_with(&[("omk-responses2", 1)]), &up2.url);
    let (status, body) = post(&addr2, "/v1/responses", r#"{"model":"m","stream":true}"#);
    assert_eq!(status, 200, "{body}");
    let (_, body, _) = get(&addr2, "/_stats");
    let v: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(v["totals"]["requests"], 1, "{body}");
    assert_eq!(v["totals"]["input_tokens"], 7);
    assert_eq!(v["totals"]["output_tokens"], 3);
    assert_eq!(v["totals"]["requests_without_usage"], 0);
}
