//! Request handling: routing, upstream dispatch with key failover,
//! streaming passthrough, and proxy-generated error responses.
//!
//! Ownership: `tiny_http::Request` is consumed by `respond()` and
//! `into_writer()`. The request lives in an ` Option`-like slot and is
//! `std::mem::replace`d out exactly once, at the moment a response is
//! sent. Until then it can be reused across failover attempts.

use crate::meter::{
    Meter, Sample, TeeReader, UsageCounts, UsageSniffer, captured_usage, key_fingerprint,
};
use crate::pool::{Pool, Reject};
use crate::stats::{Range as StatsRange, STATS_TTL, StatsSnapshot, StatsTracker};
use crate::usage::UsageTracker;
use std::io::{Read, Write};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

/// Request body cap. Failover needs a replayable buffer; generous for
/// base64 images in /api/chat. 413 beyond this.
const MAX_BODY: usize = 16 * 1024 * 1024;
/// Upstream attempts per request before returning 502 (bounds the
/// per-request failover budget).
const MAX_ATTEMPTS: usize = 3;
/// How long one request may wait for a free slot before 429.
const WAIT_TIMEOUT: Duration = Duration::from_secs(30);
/// Per-op upstream timeouts — never a whole-request timeout (would kill
/// long streams). The generous read bound reaps half-dead connections.
const UP_READ_TIMEOUT: Duration = Duration::from_secs(300);
const UP_WRITE_TIMEOUT: Duration = Duration::from_secs(30);
const UP_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
/// Cap on honoring an upstream Retry-After.
const RETRY_AFTER_CAP: Duration = Duration::from_secs(300);
/// Response relay chunk size.
const CHUNK: usize = 16 * 1024;
/// Bytes of an error body kept for the stderr snippet.
const SNIPPET: u64 = 256;

const UPSTREAM: &str = "https://ollama.com";

/// Upstream for the binary constructors. Debug builds honor
/// `OLLAMUX_UPSTREAM` so integration tests can exercise shutdown with a
/// local slow server; release builds always use the real endpoint unless
/// built with the test-only `test-upstream` feature.
fn default_upstream() -> String {
    #[cfg(any(debug_assertions, feature = "test-upstream"))]
    {
        std::env::var("OLLAMUX_UPSTREAM").unwrap_or_else(|_| UPSTREAM.to_string())
    }
    #[cfg(not(any(debug_assertions, feature = "test-upstream")))]
    {
        UPSTREAM.to_string()
    }
}

/// Self-identification for every response: lets an agent (or human with
/// curl) tell ollamux apart from a real Ollama server or a CDN error page.
fn identity_header() -> tiny_http::Header {
    hv("X-Ollamux", &format!("ollamux/{}", crate::VERSION))
}

/// Prompt-cache affinity header (present iff a pool key served the request
/// — the same gate as X-Ollamux-Key).
const AFFINITY_HEADER: &str = "X-Ollamux-Affinity";

/// Render the X-Ollamux-Affinity value. Emitted only when a pool key
/// serves the request (the X-Ollamux-Key gate):
/// - "off" — affinity disabled, or the body gave no identity (unparseable,
///   non-affine path): nothing to consult.
/// - "hit" — a pin existed for this identity and was usable at admission
///   (healthy, under quota, free slot — the same test admit_affine applies).
/// - "miss" — no usable pin: first request of a conversation, evicted, or
///   the pinned key could not serve so we fell through.
fn affinity_header_value(hit: bool, enabled: bool, identity: Option<u64>) -> &'static str {
    if !enabled || identity.is_none() {
        return "off";
    }
    if hit { "hit" } else { "miss" }
}

/// No-auth upstream paths: single attempt; never rotate, never mark keys.
/// Stored WITH a leading slash; route() passes trimmed paths, so matching
/// normalizes both (an earlier build compared trimmed to untrimmed and the
/// fast path never fired).
const NO_AUTH_PATHS: &[&str] = &["/api/tags", "/api/version", "/v1/models"];

fn is_no_auth_path(path: &str) -> bool {
    NO_AUTH_PATHS
        .iter()
        .any(|p| p.trim_start_matches('/') == path)
}

/// Paths whose successful responses are expected to carry token counters.
/// This is deliberately a whitelist: any other proxied path (`/api/show`,
/// `/api/ps`, `/api/pull`, arbitrary `/api/...`) legitimately returns no
/// usage, and must not inflate `requests_without_usage`.
fn expects_usage(path: &str) -> bool {
    crate::meter::is_token_endpoint(path)
}

/// Whether a client-visible outcome should credit the serving key with a
/// success. A client abort (499) is the client going away after the upstream
/// response had already started (mid-stream, or a buffered delivery cut
/// short): the key did not fail, so it must clear any pending strikes just
/// like a 2xx rather than leaving them to trigger an unrelated cooldown
/// later.
fn key_outcome_is_success(status: u16) -> bool {
    status < 400 || status == 499
}

static REQ_ID: AtomicUsize = AtomicUsize::new(1);

/// RAII counter for in-flight `handle` calls.
struct ActiveGuard<'a>(&'a AtomicUsize);

impl Drop for ActiveGuard<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Counts bytes pulled through a relay. `tiny_http` reports a client
/// disconnect during a buffered response as `Ok` (it swallows broken-pipe
/// errors), so a short delivery can only be inferred from a partial read
/// against upstream's `Content-Length`. This is best-effort: a body small
/// enough for the copy/socket buffers to swallow is read in full and looks
/// like a success.
struct CountingReader<R> {
    inner: R,
    read: Arc<AtomicU64>,
}

impl<R: Read> Read for CountingReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = self.inner.read(buf)?;
        self.read.fetch_add(n as u64, Ordering::Relaxed);
        Ok(n)
    }
}

/// Client-visible status for a buffered relay. When the relay stops reading
/// before the advertised `Content-Length` is consumed, the client went away
/// mid-body: record the conventional 499 rather than a false success (which
/// would also inflate `requests_without_usage`, since the untransmitted tail
/// carried the counters).
fn buffered_status(sent_ok: bool, expected_len: Option<u64>, bytes_read: u64, status: u16) -> u16 {
    if !sent_ok {
        return 502;
    }
    match expected_len {
        Some(expected) if bytes_read < expected => 499,
        _ => status,
    }
}

pub struct Server {
    pub pool: Arc<Pool>,
    /// Balance introspection (/_usage). Always present; fetches only when
    /// /_usage / ?refresh / --usage-aware actually run.
    pub usage: Arc<UsageTracker>,
    /// Model/time statistics (/_usage?range=…). On-demand only.
    pub stats: Arc<StatsTracker>,
    /// Local per-request token/request accounting (/_stats).
    pub meter: Arc<Meter>,
    /// Requests currently inside `handle` (used by shutdown to flush only
    /// after in-flight work has recorded its counters).
    active: AtomicUsize,
    agent: ureq::Agent,
    /// Base URL of the upstream ("https://ollama.com"); injectable so tests
    /// can run hermetically against a local server.
    upstream: String,
}

impl Server {
    /// Production constructor with in-memory local statistics. The CLI
    /// wires persistence explicitly through [`Server::with_meter`], so
    /// embedding this server never writes to a user's state directory.
    pub fn new(pool: Arc<Pool>) -> Server {
        Self::build(pool, &default_upstream(), Arc::new(Meter::in_memory()))
    }

    /// Constructor with an explicit meter (the CLI resolves --stats-file /
    /// --no-stats before building the server). The caller owns the
    /// persistence lifecycle: call [`Meter::spawn_flusher`] and
    /// [`Meter::flush`] on shutdown (the CLI does both). A Meter should be
    /// owned by one Server: `build` applies that Server's present-key set.
    pub fn with_meter(pool: Arc<Pool>, meter: Arc<Meter>) -> Server {
        Self::build(pool, &default_upstream(), meter)
    }

    /// Test seam: custom upstream plus an explicit meter (used to exercise
    /// `--no-stats` and persistence end-to-end).
    #[doc(hidden)]
    pub fn with_upstream_and_meter(pool: Arc<Pool>, upstream: &str, meter: Arc<Meter>) -> Server {
        Self::build(pool, upstream, meter)
    }

    /// Spawn the quota-aware background poller (opt-in via --usage-aware):
    /// refresh the usage snapshot at the TTL cadence until `stop` is set.
    /// Fetch failures are non-fatal — the previous snapshot is kept and
    /// the failure surfaces per-key in /_usage.
    pub fn spawn_usage_poller(self: &Arc<Self>, stop: Arc<std::sync::atomic::AtomicBool>) {
        let server = Arc::clone(self);
        std::thread::spawn(move || {
            while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                // tick() is a no-op while the snapshot is fresh, so an
                // on-demand /_usage refresh is never duplicated here.
                server.usage.tick();
                // Wake frequently enough to observe `stop` promptly.
                let deadline = Instant::now() + crate::usage::USAGE_TTL;
                while Instant::now() < deadline {
                    if stop.load(std::sync::atomic::Ordering::Relaxed) {
                        return;
                    }
                    std::thread::sleep(Duration::from_millis(250));
                }
            }
        });
    }

    /// Test seam: point the proxy at a different (e.g. local) upstream.
    /// HTTPS-only enforcement follows the scheme of `upstream`. Tests get
    /// an in-memory meter so they never touch the user's stats file.
    #[doc(hidden)]
    pub fn with_upstream(pool: Arc<Pool>, upstream: &str) -> Server {
        Self::build(pool, upstream, Arc::new(Meter::in_memory()))
    }

    fn build(pool: Arc<Pool>, upstream: &str, meter: Arc<Meter>) -> Server {
        let slots = pool.total_slots().max(4) as usize;
        let https_only = upstream.starts_with("https://");
        let agent = ureq::AgentBuilder::new()
            .timeout_connect(UP_CONNECT_TIMEOUT)
            .timeout_read(UP_READ_TIMEOUT)
            .timeout_write(UP_WRITE_TIMEOUT)
            // Failover semantics require 3xx to be an error, not a followed
            // redirect: a hop to a CDN login page or another host must be
            // classified/relayed explicitly, and Authorization must never
            // ride an off-site redirect.
            .redirects(0)
            .max_idle_connections(slots.next_power_of_two() * 2)
            .max_idle_connections_per_host(slots)
            .https_only(https_only)
            .build();
        let usage = Arc::new(UsageTracker::new(pool.clone(), upstream));
        let stats = Arc::new(StatsTracker::new(pool.clone(), upstream));
        let present: Vec<(String, String, String)> = (0..pool.len())
            .map(|i| {
                (
                    pool.account_of(i).to_string(),
                    key_fingerprint(pool.secret_of(i)),
                    pool.suffix_of(i),
                )
            })
            .collect();
        meter.set_present(&present);
        Server {
            pool,
            usage,
            stats,
            meter,
            active: AtomicUsize::new(0),
            agent,
            upstream: upstream.trim_end_matches('/').to_string(),
        }
    }

    /// Handle a single incoming request: route, proxy, and record usage.
    pub fn handle(&self, req: tiny_http::Request) {
        self.active.fetch_add(1, Ordering::SeqCst);
        let _active = ActiveGuard(&self.active);
        let id = REQ_ID.fetch_add(1, Ordering::Relaxed);
        let started = Instant::now();
        let method = req.method().as_str().to_string();
        let full_url = req.url().to_string();
        let (path, query) = match full_url.split_once('?') {
            Some((p, q)) => (p.to_string(), Some(q.to_string())),
            None => (full_url, None),
        };

        let (status, retries, key, aff) = self.route(req, &path, query.as_deref());

        if self.pool.verbose() {
            eprintln!(
                "ollamux: #{id} {method} {path} -> {status}{}{}{} dur={}ms",
                if retries > 0 {
                    format!(" retries={retries}")
                } else {
                    String::new()
                },
                key.map(|s| format!(" key={s}")).unwrap_or_default(),
                aff.map(|a| format!(" aff={a}")).unwrap_or_default(),
                started.elapsed().as_millis(),
            );
        }
    }

    /// Number of requests currently inside `handle` (shutdown waits for
    /// this to reach zero before its final stats flush).
    pub fn active_requests(&self) -> usize {
        self.active.load(Ordering::SeqCst)
    }

    /// Returns (client-visible status, retries used, key suffix if proxied,
    /// affinity verdict if a key was used).
    fn route(
        &self,
        req: tiny_http::Request,
        path: &str,
        query: Option<&str>,
    ) -> (u16, usize, Option<String>, Option<&'static str>) {
        let path = path.trim_start_matches('/');
        if path == "_keys" {
            // Pure in-memory read: /_keys must never trigger an upstream
            // usage fetch (incident readers rely on it being instant).
            // Usage columns appear only when a snapshot already exists.
            let body = match self.usage.peek() {
                Some(snap) => {
                    let rows = self.pool.info_with_usage(&snap);
                    let values: Vec<serde_json::Value> = rows
                        .into_iter()
                        .map(|(info, brief)| {
                            let mut v = serde_json::to_value(&info).unwrap_or_default();
                            if let Some(b) = brief {
                                v["usage"] = serde_json::to_value(b).unwrap_or_default();
                            }
                            v
                        })
                        .collect();
                    serde_json::to_string(&values).unwrap_or_else(|_| "[]".to_string())
                }
                None => serde_json::to_value(self.pool.info())
                    .map(|v| v.to_string())
                    .unwrap_or_else(|_| "[]".to_string()),
            };
            json_response(req, 200, &body, None);
            return (200, 0, None, None);
        }
        if path == "_usage" {
            let force = query_param(query, "refresh").is_some_and(|v| v != "0" && v != "false");
            let range = match query_param(query, "range") {
                None => None,
                Some(raw) => match StatsRange::parse(raw) {
                    Some(r) => Some(r),
                    None => {
                        let body = serde_json::json!({
                            "error": format!(
                                "invalid range {raw:?} (want one of 24h, 7d, 30d)"
                            )
                        })
                        .to_string();
                        json_response(req, 400, &body, None);
                        return (400, 0, None, None);
                    }
                },
            };
            if let Some(group_by) = query_param(query, "group_by") {
                if range.is_none() {
                    let body = serde_json::json!({
                        "error": "group_by requires a range (24h, 7d or 30d)"
                    })
                    .to_string();
                    json_response(req, 400, &body, None);
                    return (400, 0, None, None);
                }
                if group_by != "model" {
                    let body = serde_json::json!({
                        "error": format!(
                            "invalid group_by {group_by:?} (the only supported value is \"model\")"
                        )
                    })
                    .to_string();
                    json_response(req, 400, &body, None);
                    return (400, 0, None, None);
                }
            }
            let snap = if force {
                self.usage.refresh()
            } else {
                self.usage.get()
            };
            let stats = range.map(|r| self.stats.get(r, force));
            let body = usage_json(&snap, &self.pool, stats.as_deref());
            json_response(req, 200, &body, None);
            return (200, 0, None, None);
        }
        if path == "_stats" {
            let range = match query_param(query, "range") {
                None => StatsRange::H24,
                Some(raw) => match StatsRange::parse(raw) {
                    Some(r) => r,
                    None => {
                        let body = serde_json::json!({
                            "error": format!(
                                "invalid range {raw:?} (want one of 24h, 7d, 30d)"
                            )
                        })
                        .to_string();
                        json_response(req, 400, &body, None);
                        return (400, 0, None, None);
                    }
                },
            };
            let present: Vec<(String, String, String)> = if self.meter.enabled() {
                (0..self.pool.len())
                    .map(|i| {
                        (
                            self.pool.account_of(i).to_string(),
                            key_fingerprint(self.pool.secret_of(i)),
                            self.pool.suffix_of(i),
                        )
                    })
                    .collect()
            } else {
                Vec::new()
            };
            let body = self.meter.render(range, &present).to_string();
            json_response(req, 200, &body, None);
            return (200, 0, None, None);
        }
        if path == "_health" {
            let body = serde_json::json!({
                "service": "ollamux",
                "version": crate::VERSION,
                "ok": self.pool.healthy_any(),
                "keys": self.pool.len(),
                "total_slots": self.pool.total_slots(),
            });
            json_response(req, 200, &body.to_string(), None);
            return (200, 0, None, None);
        }
        if path.starts_with("api/") {
            return self.proxy(req, path, query, false);
        }
        if path.starts_with("v1/") {
            return self.proxy(req, path, query, true);
        }
        // Hintful 404: top confusion is expecting a local Ollama server.
        json_response(
            req,
            404,
            r#"{"error":"ollamux (key-rotating proxy for Ollama Cloud, https://ollama.com) serves only /api/*, /v1/*, /_keys, /_usage, /_stats, /_health — this is not a local Ollama server and has no local models. If you meant a local Ollama, point your client at port 11434 instead; for Ollama Cloud, use /api/… or /v1/… here (models: GET /api/tags; per-key usage: GET /_usage)."}"#,
            None,
        );
        (404, 0, None, None)
    }

    // ----- proxy core -----

    fn proxy(
        &self,
        mut req: tiny_http::Request,
        sub_path: &str,
        query: Option<&str>,
        is_v1: bool,
    ) -> (u16, usize, Option<String>, Option<&'static str>) {
        let started = Instant::now();
        let no_auth = is_no_auth_path(sub_path);

        // 1. Buffer the body (needed for replay across failover attempts).
        let body = match read_body(&mut req) {
            Ok(b) => b,
            Err(too_large) => {
                let (status, msg) = if too_large {
                    (
                        413u16,
                        format!(
                            "request body exceeds ollamux's {} MiB limit (bodies are buffered in memory so they can be replayed across key failover); reduce attachments/images or send the model a URL instead",
                            MAX_BODY / (1024 * 1024)
                        ),
                    )
                } else {
                    (
                        400u16,
                        "ollamux failed to read the request body (client disconnected or sent a malformed/truncated request); retry the request".to_string(),
                    )
                };
                let json = error_json(is_v1, &msg, status);
                json_response(req, status, &json, None);
                self.record_request(
                    None,
                    None,
                    sub_path,
                    status,
                    0,
                    started,
                    UsageCounts::default(),
                );
                return (status, 0, None, None);
            }
        };
        // Parse the body once; both streaming detection and affinity
        // identity read the same tree.
        let parsed: Option<serde_json::Value> = serde_json::from_slice(&body).ok();
        let streaming = wants_stream(parsed.as_ref(), is_v1);
        // Local accounting label: the model actually requested, before the
        // 16 MiB body tree is dropped.
        let model = parsed
            .as_ref()
            .and_then(|v| v.get("model"))
            .and_then(|m| m.as_str())
            .map(str::to_string);

        // 2. Conversation identity for prompt-cache affinity. `None` =
        // no affinity (non-affine path, unparseable body, missing
        // model/prompt). `parsed` is dropped at scope end — a 16 MiB
        // body must not linger as a serde_json tree.
        let identity = crate::affinity::identity_from(parsed.as_ref(), sub_path);
        // Whether a *usable* pin existed *before* this admission (for the
        // X-Ollamux-Affinity header) — same test admit_affine applies, so
        // "hit" always means the pinned key could serve and was chosen.
        // Read pre-admission, so a pin written by an in-flight parallel
        // request counts as a hit on the next one, not retroactively on
        // this one.
        let pinned_before = identity.is_some_and(|id| self.pool.pin_usable(id));

        // 2. Admission before dispatch. The permit is held across the whole
        // request and freed by RAII when this function returns.
        let mut retries = 0usize;

        // No-auth endpoints never consume a concurrency slot: they are valid
        // upstream without credentials, and blocking them on dead-key pool
        // state would wrongly take down /api/tags even when ollama.com works.
        if no_auth {
            // No-auth never pins: there is no key to pin to, and identity
            // (if any body parsed) is meaningless without one.
            let cx = AttemptCx {
                body: &body,
                sub_path,
                query,
                key: None,
                no_auth: true,
                streaming,
                capture_usage: self.meter.enabled() && expects_usage(sub_path),
                retries: 0,
                identity: None,
                pinned_before: false,
            };
            return match self.attempt(&cx, &mut req) {
                Attempt::Sent { status, usage } => {
                    self.record_request(
                        None,
                        model.as_deref(),
                        sub_path,
                        status,
                        0,
                        started,
                        usage,
                    );
                    (status, 0, None, None)
                }
                Attempt::Retryable(reason) => {
                    let json = error_json(
                        is_v1,
                        &format!(
                            "ollamux could not reach the upstream ({}): {reason}. Check network access and per-key state via GET /_keys; no automatic retry applies to this endpoint — repeat the request.",
                            self.upstream
                        ),
                        502,
                    );
                    json_response(req, 502, &json, None);
                    self.record_request(
                        None,
                        model.as_deref(),
                        sub_path,
                        502,
                        0,
                        started,
                        UsageCounts::default(),
                    );
                    (502, 0, None, None)
                }
            };
        }

        let (mut permit, mut key) = match self.pool.admit_affine(WAIT_TIMEOUT, identity) {
            Ok(a) => a,
            Err(rej) => {
                let status = rej.status;
                send_reject(req, &rej, is_v1);
                self.record_request(
                    None,
                    model.as_deref(),
                    sub_path,
                    status,
                    0,
                    started,
                    UsageCounts::default(),
                );
                return (status, 0, None, None);
            }
        };

        let mut cx = AttemptCx {
            body: &body,
            sub_path,
            query,
            key: Some(key),
            no_auth,
            streaming,
            capture_usage: self.meter.enabled() && expects_usage(sub_path),
            retries,
            identity,
            pinned_before,
        };
        loop {
            match self.attempt(&cx, &mut req) {
                Attempt::Sent { status, usage } => {
                    if let Some(k) = cx.key {
                        self.pool.settle(k, key_outcome_is_success(status));
                        // Pin on confirmed success only. A 3xx means the API
                        // never processed the prompt — nothing was cached
                        // upstream — and a 499 client abort means the client
                        // went away without finishing the stream, so neither
                        // re-pins the conversation.
                        if status < 300 {
                            if let Some(id) = identity {
                                self.pool.pin(id, k);
                            }
                        }
                    }
                    let sfx = cx.key.map(|k| self.pool.suffix_of(k));
                    let aff_s = if cx.key.is_some() {
                        Some(affinity_header_value(
                            pinned_before,
                            self.pool.affinity_enabled(),
                            identity,
                        ))
                    } else {
                        None
                    };
                    drop(permit);
                    self.record_request(
                        cx.key,
                        model.as_deref(),
                        sub_path,
                        status,
                        retries,
                        started,
                        usage,
                    );
                    return (status, retries, sfx, aff_s);
                }
                Attempt::Retryable(reason) => {
                    // Unpin the failing key so the flapping key is not
                    // deterministically re-selected for this conversation
                    // until it cools (the next 2xx re-pins whoever serves).
                    if let (Some(id), Some(k)) = (identity, cx.key) {
                        self.pool.unpin(id, k);
                    }
                    if retries + 1 >= MAX_ATTEMPTS || no_auth {
                        let msg = format!(
                            "ollamux exhausted all {} failover attempt(s) against {}; last error: {reason}. Per-key state: GET /_keys. The keys each cool down and recover automatically, so retrying later may succeed.",
                            retries + 1,
                            self.upstream
                        );
                        let json = error_json(is_v1, &msg, 502);
                        json_response(req, 502, &json, None);
                        drop(permit);
                        self.record_request(
                            cx.key,
                            model.as_deref(),
                            sub_path,
                            502,
                            retries,
                            started,
                            UsageCounts::default(),
                        );
                        return (502, retries, Some(self.pool.suffix_of(key)), None);
                    }
                    retries += 1;
                    // Rotate: release this key's slot, admit on another.
                    // Plain admit (not admit_affine): the rotation must
                    // pick the next-best key by health/load, not re-select
                    // via the (just-unpinned) map.
                    drop(permit);
                    match self.pool.admit(WAIT_TIMEOUT) {
                        Ok((p, k)) => {
                            permit = p;
                            key = k;
                            cx.key = Some(k);
                            cx.retries = retries;
                            // Re-pin to the rotation key at admission time
                            // (same rationale as the initial admit).
                            if let Some(id) = identity {
                                self.pool.pin(id, k);
                            }
                        }
                        Err(rej) => {
                            let status = rej.status;
                            send_reject(req, &rej, is_v1);
                            self.record_request(
                                None,
                                model.as_deref(),
                                sub_path,
                                status,
                                retries,
                                started,
                                UsageCounts::default(),
                            );
                            return (status, retries, None, None);
                        }
                    }
                }
            }
        }
    }

    /// Record one client-visible outcome in the local meter. Key identity
    /// is the account label + stable fingerprint (indices shift when the
    /// keys file changes), and token counts are whatever the upstream
    /// reported.
    #[allow(clippy::too_many_arguments)]
    fn record_request(
        &self,
        key: Option<usize>,
        model: Option<&str>,
        endpoint: &str,
        status: u16,
        retries: usize,
        started: Instant,
        usage: UsageCounts,
    ) {
        if !self.meter.enabled() {
            return;
        }
        let key = key.map(|k| {
            (
                self.pool.account_of(k),
                self.pool.suffix_of(k),
                key_fingerprint(self.pool.secret_of(k)),
            )
        });
        let key = key
            .as_ref()
            .map(|(account, suffix, id)| (&account[..], &suffix[..], &id[..]));
        self.meter.record(Sample {
            key,
            model,
            endpoint,
            status,
            retries,
            duration: started.elapsed(),
            usage,
            usage_expected: expects_usage(endpoint),
        });
    }

    /// One upstream attempt. `req` is left intact on `Retryable` (so the
    /// next attempt can reuse it); it is consumed exactly when a response
    /// goes to the client.
    fn attempt(&self, cx: &AttemptCx, req: &mut tiny_http::Request) -> Attempt {
        let AttemptCx {
            body,
            sub_path,
            query,
            key,
            no_auth,
            streaming,
            capture_usage,
            retries,
            identity,
            pinned_before,
        } = cx;
        let url = match query {
            Some(q) if !q.is_empty() => format!("{}/{sub_path}?{q}", self.upstream),
            _ => format!("{}/{sub_path}", self.upstream),
        };
        let mut call = self.agent.request(req.method().as_str(), &url);
        for (name, value) in curated_request_headers(req) {
            call = call.set(&name, &value);
        }
        if let Some(k) = key {
            if !*no_auth {
                call = call.set(
                    "Authorization",
                    &format!("Bearer {}", self.pool.secret_of(*k)),
                );
            }
        }
        // Force identity: with decompression enabled, ureq transparently
        // decompresses and silently rewrites framing.
        call = call.set("Accept-Encoding", "identity");

        let resp = match call.send_bytes(body) {
            Ok(resp) => resp,
            Err(ureq::Error::Status(code, resp)) => return self.classify(cx, code, resp, req),
            Err(e) => return Attempt::Retryable(format!("network: {e}")),
        };

        let status = resp.status();
        // Remember the advertised body length before the header is filtered
        // out of the client-visible set: a buffered relay that reads fewer
        // bytes than this was cut short mid-delivery.
        let expected_len = resp
            .header("content-length")
            .and_then(|v| v.trim().parse::<u64>().ok());
        let headers = curated_response_headers(&resp);
        let reader = resp.into_reader();
        let affinity =
            affinity_header_value(*pinned_before, self.pool.affinity_enabled(), *identity);
        if *streaming {
            Self::stream_chunked(AffOut {
                req: take(req),
                status,
                headers: &headers,
                reader: Box::new(reader),
                key: *key,
                retries: *retries,
                capture_usage: *capture_usage,
                affinity,
                pool: &self.pool,
            })
        } else {
            Self::respond_buffered(
                AffOut {
                    req: take(req),
                    status,
                    headers: &headers,
                    reader: Box::new(reader),
                    key: *key,
                    retries: *retries,
                    capture_usage: *capture_usage,
                    affinity,
                    pool: &self.pool,
                },
                expected_len,
            )
        }
    }

    /// Classify a 3xx/4xx/5xx response: mark key health, then either
    /// rotate (Retryable, nothing sent) or relay verbatim (Sent).
    fn classify(
        &self,
        cx: &AttemptCx,
        status: u16,
        resp: ureq::Response,
        req: &mut tiny_http::Request,
    ) -> Attempt {
        let headers = curated_response_headers(&resp);
        let retry_after = resp.header("retry-after").map(str::to_string);
        let mut reader = resp.into_reader();

        // Small snippet for logs / auth verdicts. The consumed bytes are
        // passed along so `relay_error` can re-prepend them: relaying the
        // remainder alone would hand clients a truncated error body.
        let mut snippet = Vec::new();
        let _ = (&mut reader).take(SNIPPET).read_to_end(&mut snippet);
        let snip = String::from_utf8_lossy(&snippet).into_owned();

        let AttemptCx {
            key,
            retries,
            no_auth,
            identity,
            pinned_before,
            ..
        } = cx;
        let tries = *retries;
        let affinity =
            affinity_header_value(*pinned_before, self.pool.affinity_enabled(), *identity);
        if *no_auth {
            // Nothing to learn about key health; relay verbatim. No key was
            // used, so the affinity header is suppressed (see below).
            return Self::relay_error(
                RelayCx {
                    pool: &self.pool,
                    req: take(req),
                    status,
                    headers: &headers,
                    prefix: snippet,
                    key: *key,
                    retries: tries,
                    affinity: None,
                },
                reader,
            );
        }
        let key = key.expect("classify on non-auth attempt always has a key");

        let unauthorized = match status {
            401 => true,
            // CDN/WAF 403s exist; only the known API shape marks a dead key.
            403 => snip.contains("Unauthorized"),
            _ => false,
        };
        if unauthorized {
            self.pool.mark_dead(key, "upstream says unauthorized");
            return Attempt::Retryable(format!("unauthorized: {snip}"));
        }
        match status {
            429 => {
                let dur = retry_after
                    .as_deref()
                    .and_then(|v| v.trim().parse::<u64>().ok())
                    .map(|s| Duration::from_secs(s.min(RETRY_AFTER_CAP.as_secs())))
                    .unwrap_or(crate::pool::COOLDOWN_429);
                self.pool.mark_cooldown(key, dur, &format!("429: {snip}"));
                Attempt::Retryable(format!("429: {snip}"))
            }
            500..=599 => {
                self.pool
                    .mark_strike(key, &format!("upstream {status}: {snip}"));
                Attempt::Retryable(format!("upstream {status}"))
            }
            _ => {
                // Other 4xx (client's fault) is relayed verbatim; it is not
                // a key-health signal. Nothing reaches here for 3xx: with
                // redirects disabled, ureq returns a 3xx as Ok (unit.rs
                // breaks the loop before the >=400 mapping), so redirects
                // relay via the success path in `attempt` instead.
                Self::relay_error(
                    RelayCx {
                        pool: &self.pool,
                        req: take(req),
                        status,
                        headers: &headers,
                        prefix: snippet,
                        key: Some(key),
                        retries: tries,
                        affinity: Some(affinity),
                    },
                    reader,
                )
            }
        }
    }

    /// Relay small bodies (error statuses, no-auth endpoints): buffer and
    /// answer via tiny_http with correct framing. `prefix` holds the bytes
    /// consumed for the log snippet so the body is relayed verbatim.
    fn relay_error(cx: RelayCx<'_>, mut reader: impl Read) -> Attempt {
        let RelayCx {
            pool,
            req,
            status,
            headers,
            prefix,
            key,
            retries,
            affinity,
        } = cx;
        let mut owned = prefix;
        owned.reserve(1024);
        let read_err = reader.read_to_end(&mut owned).is_err();
        let mut resp = tiny_http::Response::from_data(owned).with_status_code(status);
        for (n, v) in headers {
            if let Ok(h) = tiny_http::Header::from_bytes(n.as_bytes(), v.as_bytes()) {
                resp = resp.with_header(h);
            }
        }
        if let Some(k) = key {
            resp = resp.with_header(hv("X-Ollamux-Key", &pool.suffix_of(k)));
            if let Some(a) = affinity {
                resp = resp.with_header(hv(AFFINITY_HEADER, a));
            }
        }
        resp = resp.with_header(hv("X-Ollamux-Retries", &retries.to_string()));
        resp = resp.with_header(identity_header());
        let _ = req.respond(resp);
        Attempt::Sent {
            status: if read_err { 502 } else { status },
            usage: UsageCounts::default(),
        }
    }

    /// Non-streaming success relay via tiny_http: it sets framing
    /// (Content-Length/chunked) and handles HEAD and `Expect: 100-continue`
    /// correctly. The reader streams directly to the socket.
    fn respond_buffered(cx: AffOut<'_>, expected_len: Option<u64>) -> Attempt {
        let mut hs: Vec<tiny_http::Header> = cx
            .headers
            .iter()
            .filter_map(|(n, v)| tiny_http::Header::from_bytes(n.as_bytes(), v.as_bytes()).ok())
            .collect();
        if let Some(k) = cx.key {
            hs.push(hv("X-Ollamux-Key", &cx.pool.suffix_of(k)));
            hs.push(hv(AFFINITY_HEADER, cx.affinity));
        }
        hs.push(hv("X-Ollamux-Retries", &cx.retries.to_string()));
        hs.push(identity_header());
        // HEAD and bodyless statuses never carry a body: a short read there
        // is normal, so don't treat it as an abort.
        let body_expected = !matches!(cx.req.method(), tiny_http::Method::Head)
            && !matches!(cx.status, 100..=199 | 204 | 304);
        // Tee token-bearing bodies into a bounded tail so counters can be
        // read without changing a byte the client receives. Metadata
        // responses bypass the copy entirely.
        let (reader, captured): (Box<dyn std::io::Read>, _) = if cx.capture_usage {
            let (tee, cap) = TeeReader::new(cx.reader);
            (Box::new(tee), Some(cap))
        } else {
            (cx.reader, None)
        };
        let bytes_read = Arc::new(AtomicU64::new(0));
        let reader: Box<dyn std::io::Read> = Box::new(CountingReader {
            inner: reader,
            read: Arc::clone(&bytes_read),
        });
        let resp =
            tiny_http::Response::new(tiny_http::StatusCode(cx.status), hs, reader, None, None);
        let sent_ok = cx.req.respond(resp).is_ok();
        let expected_len = if body_expected { expected_len } else { None };
        let status = buffered_status(
            sent_ok,
            expected_len,
            bytes_read.load(Ordering::Relaxed),
            cx.status,
        );
        Attempt::Sent {
            status,
            usage: captured
                .as_ref()
                .map(|c| captured_usage(c))
                .unwrap_or_default(),
        }
    }

    /// Streaming relay: raw writer, chunked framing, flush after every
    /// upstream read so SSE/NDJSON arrive token-incrementally. Write errors
    /// mean the client is gone: drop the upstream reader (permit frees via
    /// RAII; ureq discards its socket when dropped mid-body).
    fn stream_chunked(cx: AffOut<'_>) -> Attempt {
        let status = cx.status;
        let retries = cx.retries;
        let http10 = cx.req.http_version() < &tiny_http::HTTPVersion(1, 1);
        let mut w = cx.req.into_writer();
        let mut head = format!("HTTP/1.1 {status} {}\r\n", reason_phrase(status));
        let ident = identity_header();
        head.push_str(&format!(
            "{}: {}\r\n",
            ident.field.as_str(),
            ident.value.as_str()
        ));
        if let Some(k) = cx.key {
            head.push_str(&format!("X-Ollamux-Key: {}\r\n", cx.pool.suffix_of(k)));
            head.push_str(&format!("{AFFINITY_HEADER}: {}\r\n", cx.affinity));
        }
        head.push_str(&format!("X-Ollamux-Retries: {retries}\r\n"));
        for (n, v) in cx.headers {
            if !n.eq_ignore_ascii_case("content-length") {
                head.push_str(&format!("{n}: {v}\r\n"));
            }
        }
        if http10 {
            // HTTP/1.0 has no chunked framing: rely on connection close to
            // delimit the body (tiny_http keeps the writer open for us).
            head.push_str("Connection: close\r\n\r\n");
        } else {
            head.push_str("Transfer-Encoding: chunked\r\n\r\n");
        }
        if w.write_all(head.as_bytes()).is_err() || w.flush().is_err() {
            return Attempt::Sent {
                status: 500,
                usage: UsageCounts::default(),
            };
        }
        let mut reader = cx.reader.take(CHUNK as u64 * 1_000_000);
        let mut buf = vec![0u8; CHUNK];
        let mut sniffer = if cx.capture_usage {
            Some(UsageSniffer::new())
        } else {
            None
        };
        loop {
            match reader.read(&mut buf) {
                Ok(0) => break,
                Ok(n) => {
                    if let Some(sniffer) = sniffer.as_mut() {
                        sniffer.feed(&buf[..n]);
                    }
                    let ok = if http10 {
                        w.write_all(&buf[..n]).is_ok() && w.flush().is_ok()
                    } else {
                        w.write_all(format!("{n:x}\r\n").as_bytes()).is_ok()
                            && w.write_all(&buf[..n]).is_ok()
                            && w.write_all(b"\r\n").is_ok()
                            && w.flush().is_ok()
                    };
                    if !ok {
                        // Client disconnected mid-stream. Headers already
                        // went out, so record the conventional aborted code
                        // rather than a successful 200.
                        if let Some(sniffer) = sniffer.as_mut() {
                            sniffer.finish();
                        }
                        return Attempt::Sent {
                            status: 499,
                            usage: sniffer
                                .as_ref()
                                .map(UsageSniffer::usage)
                                .unwrap_or_default(),
                        };
                    }
                }
                Err(e) => {
                    // Upstream died mid-stream: cannot failover after the
                    // first byte; terminate the chunked body so the client
                    // sees a (truncated) complete response.
                    if !http10 {
                        let _ = w.write_all(b"0\r\n\r\n");
                        let _ = w.flush();
                    }
                    if cx.pool.verbose() {
                        eprintln!("ollamux: upstream died mid-stream: {e}");
                    }
                    if let Some(sniffer) = sniffer.as_mut() {
                        sniffer.finish();
                    }
                    return Attempt::Sent {
                        status: 502,
                        usage: sniffer
                            .as_ref()
                            .map(UsageSniffer::usage)
                            .unwrap_or_default(),
                    };
                }
            }
        }
        if !http10 {
            let _ = w.write_all(b"0\r\n\r\n");
            let _ = w.flush();
        }
        if let Some(sniffer) = sniffer.as_mut() {
            sniffer.finish();
        }
        Attempt::Sent {
            status,
            usage: sniffer
                .as_ref()
                .map(UsageSniffer::usage)
                .unwrap_or_default(),
        }
    }
}

/// Per-attempt context, threaded through dispatch → classify. `key` is
/// `None` for credential-less attempts (no-auth endpoints). `identity` is
/// request-scoped (constant across failover attempts) — only `key` rotates.
struct AttemptCx<'a> {
    body: &'a [u8],
    sub_path: &'a str,
    query: Option<&'a str>,
    key: Option<usize>,
    no_auth: bool,
    streaming: bool,
    /// Only token-bearing endpoints get body sniffing/tailing.
    capture_usage: bool,
    retries: usize,
    identity: Option<u64>,
    /// Whether a usable pin existed before admission (header "hit"/"miss").
    pinned_before: bool,
}

/// Bundled args for `relay_error_impl` (keeps the clippy arg count sane).
struct RelayCx<'a> {
    pool: &'a Pool,
    req: tiny_http::Request,
    status: u16,
    headers: &'a [(String, String)],
    prefix: Vec<u8>,
    key: Option<usize>,
    retries: usize,
    /// Pre-rendered X-Ollamux-Affinity value; `None` suppresses the header
    /// (no-auth / local endpoints).
    affinity: Option<&'a str>,
}

/// Bundled args for the success relays (`respond_buffered` /
/// `stream_chunked`); mirrors RelayCx's arg-count discipline.
struct AffOut<'a> {
    req: tiny_http::Request,
    status: u16,
    headers: &'a [(String, String)],
    reader: Box<dyn std::io::Read>,
    key: Option<usize>,
    retries: usize,
    capture_usage: bool,
    affinity: &'a str,
    /// Pool back-reference for suffix rendering (the relays are free
    /// functions on the impl but must not take `&self` — see arg count).
    pool: &'a Pool,
}

/// One upstream attempt's outcome.
enum Attempt {
    /// The Request was consumed and something was sent (any status).
    /// `usage` is whatever token counters the relay observed (default when
    /// no response body carried any).
    Sent { status: u16, usage: UsageCounts },
    /// Nothing sent to the client; `req` is still usable; try the next key.
    Retryable(String),
}

/// Dummy request used when the real one has already been taken/consumed.
/// Only `respond()`able; never proxied.
fn dummy_request() -> tiny_http::Request {
    tiny_http::TestRequest::new().into()
}

/// Extract the request from its slot, leaving a harmless dummy behind so
/// the slot stays usable (never actually reused for a second response).
fn take(req: &mut tiny_http::Request) -> tiny_http::Request {
    std::mem::replace(req, dummy_request())
}

/// Read the request body into memory. Err(true) = over cap, Err(false) = I/O.
fn read_body(req: &mut tiny_http::Request) -> Result<Vec<u8>, bool> {
    let mut buf = Vec::new();
    {
        let mut reader = req.as_reader().take((MAX_BODY + 1) as u64);
        reader.read_to_end(&mut buf).map_err(|_| false)?;
    }
    if buf.len() > MAX_BODY {
        return Err(true);
    }
    Ok(buf)
}

/// Whether the client asked for a streaming response. Best-effort from the
/// already-parsed body: `"stream": true/false` if present, else the
/// endpoint default (Ollama streams by default; OpenAI-compat does not).
fn wants_stream(parsed: Option<&serde_json::Value>, is_v1: bool) -> bool {
    let Some(v) = parsed else {
        return false;
    };
    match v.get("stream") {
        Some(serde_json::Value::Bool(b)) => *b,
        None => !is_v1,
        _ => false,
    }
}

fn error_json(is_v1: bool, msg: &str, status: u16) -> String {
    if is_v1 {
        serde_json::json!({
            "error": {
                "message": msg,
                "type": "ollamux_error",
                "param": null,
                "code": format!("ollamux_{status}"),
            }
        })
        .to_string()
    } else {
        serde_json::json!({ "error": msg }).to_string()
    }
}

fn json_response(req: tiny_http::Request, status: u16, body: &str, retry_after: Option<u64>) {
    let mut resp = tiny_http::Response::from_string(body.to_string())
        .with_status_code(status)
        .with_header(hv("Content-Type", "application/json"))
        .with_header(identity_header());
    if let Some(secs) = retry_after {
        resp = resp.with_header(hv("Retry-After", &secs.to_string()));
    }
    let _ = req.respond(resp);
}

fn send_reject(req: tiny_http::Request, rej: &Reject, is_v1: bool) {
    let json = error_json(is_v1, rej.reason, rej.status);
    let mut resp = tiny_http::Response::from_string(json)
        .with_status_code(rej.status)
        .with_header(hv("Content-Type", "application/json"))
        .with_header(identity_header());
    if let Some(secs) = rej.retry_after_s {
        resp = resp.with_header(hv("Retry-After", &secs.to_string()));
    }
    let _ = req.respond(resp);
}

/// Forward client headers minus hop-by-hop, framing, credential and
/// compression headers. Framing is re-derived by us; encoding is forced to
/// identity; credentials belong to the pool.
fn curated_request_headers(req: &tiny_http::Request) -> Vec<(String, String)> {
    const SKIP: &[&str] = &[
        "connection",
        "keep-alive",
        "proxy-connection",
        "te",
        "trailer",
        "transfer-encoding",
        "upgrade",
        "expect",
        "host",
        "content-length",
        "authorization",
        "cookie",
        "accept-encoding",
    ];
    req.headers()
        .iter()
        .filter_map(|h| {
            let name = h.field.as_str().as_str().to_ascii_lowercase();
            if SKIP.contains(&name.as_str()) || name.starts_with("proxy-") {
                return None;
            }
            Some((
                h.field.as_str().as_str().to_string(),
                h.value.as_str().to_string(),
            ))
        })
        .collect()
}

/// Relay upstream response headers minus hop-by-hop, cookies, alt-svc, and
/// content-length (we re-derive framing). Date/Server kept: tiny_http only
/// adds its own when absent, so relaying upstream values is duplication-free.
fn curated_response_headers(resp: &ureq::Response) -> Vec<(String, String)> {
    const SKIP: &[&str] = &[
        "connection",
        "keep-alive",
        "transfer-encoding",
        "te",
        "trailer",
        "upgrade",
        "set-cookie",
        "alt-svc",
        "content-length",
    ];
    let mut out = Vec::new();
    for name in resp.headers_names() {
        if SKIP.contains(&name.as_str()) {
            continue;
        }
        for value in resp.all(&name) {
            out.push((name.clone(), value.to_string()));
        }
    }
    out
}

/// First value of `name` in a raw query string (`?a=1&b=2`). No
/// percent-decoding: the values we read (ranges, `model`, flags) are
/// plain ASCII.
fn query_param<'a>(query: Option<&'a str>, name: &str) -> Option<&'a str> {
    query?.split('&').find_map(|kv| {
        let (k, v) = kv.split_once('=').unwrap_or((kv, ""));
        (k == name).then_some(v)
    })
}

/// One account-level row mirroring a key row's numbers, without
/// key-specific fields.
fn account_json(
    account: &crate::pool::AccountInfo,
    snap: &crate::usage::UsageSnapshot,
) -> serde_json::Value {
    let row = account
        .key_indices
        .iter()
        .find_map(|&i| snap.keys.iter().find(|k| k.index == i));
    match row {
        Some(row) => {
            let mut v = serde_json::to_value(row).unwrap_or_default();
            if let Some(o) = v.as_object_mut() {
                o.remove("index");
                o.remove("suffix");
                o.insert("account".into(), serde_json::json!(account.name));
                o.insert("keys".into(), serde_json::json!(account.key_count()));
                o.insert("tier".into(), serde_json::json!(account.tier));
            }
            v
        }
        None => serde_json::json!({
            "account": account.name,
            "keys": account.key_count(),
            "tier": account.tier,
            "ok": false,
            "error": "no usage data",
        }),
    }
}

/// Render the optional `models` section: per-account model × time usage
/// from `/api/usage`, plus a pool total summed per account.
fn models_json(snap: &StatsSnapshot) -> serde_json::Value {
    let updated = snap.updated_unix();
    let age_s = snap.fetched_at.elapsed().as_secs();
    let stale = age_s >= STATS_TTL.as_secs();
    let window = snap.window();
    let accounts: Vec<serde_json::Value> = snap
        .accounts
        .iter()
        .map(|a| {
            let mut v = serde_json::json!({
                "account": a.account,
                "keys": a.keys,
                "ok": a.ok,
            });
            if let Some(as_of) = a.as_of {
                v["as_of"] = serde_json::json!(as_of);
            }
            if let Some(err) = &a.error {
                v["error"] = serde_json::json!(err);
            }
            if let Some(u) = &a.usage {
                v["totals"] = serde_json::to_value(&u.totals).unwrap_or_default();
                v["buckets"] = serde_json::to_value(&u.buckets).unwrap_or_default();
            }
            v
        })
        .collect();
    let (granularity, from, until) = match window {
        Some(w) => (
            serde_json::json!(w.granularity),
            serde_json::json!(w.from),
            serde_json::json!(w.until),
        ),
        None => (
            serde_json::Value::Null,
            serde_json::Value::Null,
            serde_json::Value::Null,
        ),
    };
    let totals = serde_json::to_value(snap.pool_totals()).unwrap_or_default();
    serde_json::json!({
        "range": snap.range.as_str(),
        "granularity": granularity,
        "group_by": "model",
        "from": from,
        "until": until,
        "updated": updated,
        "age_s": age_s,
        "stale": stale,
        "accounts": accounts,
        "pool": { "totals": totals },
    })
}

/// Render a usage snapshot as the /_usage response body: envelope with
/// freshness, per-account rows, one row per pool key (ok:data or
/// ok:false + error), and a pool-wide capacity-weighted aggregate. Key
/// count comes from the pool so a snapshot older than a keys-file change
/// (impossible — keys are fixed at startup, but be defensive) rows as
/// failures rather than truncating silently. When a range was requested,
/// `models` carries the per-account model/time breakdown.
fn usage_json(
    snap: &crate::usage::UsageSnapshot,
    pool: &Pool,
    models: Option<&StatsSnapshot>,
) -> String {
    let updated = snap.updated_unix();
    let age_s = snap.fetched_at.elapsed().as_secs();
    let concurrencies = pool.concurrencies();
    let keys: Vec<serde_json::Value> = snap
        .keys
        .iter()
        .map(|k| {
            // Tier is injected at render time (not a KeyUsage field):
            // the wire model mirrors the upstream payload, while tier is
            // ollamux's own view of the pool — same split as /_keys
            // merging usage briefs into KeyInfo.
            let mut v = serde_json::to_value(k).unwrap_or_default();
            v["tier"] = serde_json::Value::String(
                crate::usage::tier_for(concurrencies.get(k.index).copied().unwrap_or(1))
                    .0
                    .to_string(),
            );
            v
        })
        .chain(
            // Missing rows (pool grew? defensive only) render as failures.
            (snap.keys.len()..pool.total_keys()).map(|i| {
                serde_json::json!({
                    "index": i, "suffix": "?", "ok": false,
                    "tier": crate::usage::tier_for(
                        concurrencies.get(i).copied().unwrap_or(1),
                    ).0,
                    "error": "no usage data",
                })
            }),
        )
        .collect();
    let accounts: Vec<serde_json::Value> = pool
        .accounts()
        .iter()
        .map(|a| account_json(a, snap))
        .collect();
    let agg = crate::usage::aggregate(snap, &concurrencies);
    // Re-fetch when the snapshot is older than the TTL but still served
    // (stale-while-revalidate): tell the client so it can decide.
    let stale = age_s >= crate::usage::USAGE_TTL.as_secs();
    let mut out = serde_json::json!({
        "updated": updated,
        "age_s": age_s,
        "stale": stale,
        "session_window": "plan session window (reset timestamps upstream; poll courtesy 60 s)",
        "aggregate": {
            "session": agg.session,
            "weekly": agg.weekly,
            "session_resets_at": agg.session_resets_at,
            "weekly_resets_at": agg.weekly_resets_at,
            "unit": crate::usage::AGGREGATE_UNIT,
        },
        "accounts": accounts,
        "keys": keys,
    });
    if let Some(m) = models {
        out["models"] = models_json(m);
    }
    out.to_string()
}

fn reason_phrase(status: u16) -> &'static str {
    match status {
        200 => "OK",
        201 => "Created",
        202 => "Accepted",
        204 => "No Content",
        301 => "Moved Permanently",
        302 => "Found",
        304 => "Not Modified",
        400 => "Bad Request",
        401 => "Unauthorized",
        402 => "Payment Required",
        403 => "Forbidden",
        404 => "Not Found",
        408 => "Request Timeout",
        413 => "Payload Too Large",
        422 => "Unprocessable Entity",
        429 => "Too Many Requests",
        500 => "Internal Server Error",
        502 => "Bad Gateway",
        503 => "Service Unavailable",
        504 => "Gateway Timeout",
        _ => "",
    }
}

fn hv(name: &str, value: &str) -> tiny_http::Header {
    tiny_http::Header::from_bytes(name.as_bytes(), value.as_bytes())
        .expect("static header name/value")
}

#[cfg(test)]
mod tests {
    use super::{buffered_status, key_outcome_is_success};

    #[test]
    fn client_abort_still_credits_the_key() {
        // 2xx/3xx are successes; a client abort (499, streaming or buffered)
        // is not the key's fault and must clear strikes; 4xx/5xx are not.
        for status in [200u16, 204, 302, 499] {
            assert!(key_outcome_is_success(status), "{status} should credit");
        }
        for status in [400u16, 401, 429, 500, 502] {
            assert!(
                !key_outcome_is_success(status),
                "{status} should not credit"
            );
        }
    }

    #[test]
    fn buffered_relay_reports_a_short_delivery_as_a_client_abort() {
        // tiny_http returns Ok even when the client disconnected mid-body, so
        // only the byte count reveals the truncation.
        assert_eq!(buffered_status(true, Some(100), 100, 200), 200);
        assert_eq!(buffered_status(true, Some(100), 40, 200), 499);
        // No Content-Length (chunked upstream): nothing to compare.
        assert_eq!(buffered_status(true, None, 0, 200), 200);
        // A real respond error stays a 502.
        assert_eq!(buffered_status(false, Some(100), 40, 200), 502);
        // A fully-read body is never an abort.
        assert_eq!(buffered_status(true, Some(0), 0, 204), 204);
    }
}
