# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.10.0] - 2026-12-10

### Added

- Local per-request statistics at `GET /_stats?range=24h|7d|30d`: request
  counts, upstream-reported input/cached/output tokens, duration, retries
  and status, aggregated per key (account + fingerprint), account, model,
  endpoint, status and UTC hour/day bucket. Unlike `/_usage`, the numbers
  are measured from traffic through ollamux (so they are key-scoped, not
  just account-scoped) and per-model attribution uses the model in the
  request body.
- Token counts come from the upstream response body (`prompt_eval_count`/
  `eval_count`/`prompt_eval_cached_count`; OpenAI-compatible `usage.*`,
  including Chat Completions, embeddings and Responses
  `input_tokens`/`output_tokens` plus cached details). Streaming NDJSON/SSE
  is sniffed incrementally without delaying forwarding (SSE
  `response.completed` usage is included). Token-bearing responses with no
  counters are recorded as `requests_without_usage`; no input/output split
  is synthesized.
- Counters persist by default at `$OLLAMUX_STATS_FILE`, else
  `$XDG_STATE_HOME/ollamux/stats.json`, else
  `~/.local/state/ollamux/stats.json` (HOME-less: `./ollamux-stats.json`),
  written atomically every 5 s and after the shutdown drain (requests
  still in flight when the drain deadline expires are not waited for; they
  may finish during the final flush, but a counter recorded after that
  snapshot can be lost). `--stats-file PATH` overrides the location; `--no-stats`
  / `OLLAMUX_NO_STATS=1` genuinely disables counting and persistence
  (`/_stats` reports `enabled:false` and no rows). Foreign/corrupt/
  newer-versioned files are preserved (see below).
- Retention is bounded: 25 hourly and 31 daily buckets, no per-request log
  and no prompt/completion content. At most 512 historical key rows, 256
  accounts, 256 models and 128 endpoints are retained (overflow folds into
  `<other>`); stats files larger than 16 MiB are left untouched with
  persistence blocked. Key rows survive keys-file changes and are marked
  `present: false` when no longer configured.
- Cardinality is bounded for the client-controlled dimensions too: models
  (256) and endpoints (128) fold overflow into `<other>`, including when
  loading an older file.
- A stats file is adopted only when it carries the
  `"ollamux-stats"` marker and the current schema version. Foreign,
  corrupt, oversized, non-regular or newer-versioned files are left
  untouched and persistence is disabled (`persistence: "blocked"`), so a
  mistyped `--stats-file` (including a keys/config file) cannot silently
  destroy another file. Flushes re-stat the target immediately before the
  rename and re-read its marker/version unless it is still the file this
  process just wrote, and an advisory unix lock gives a second instance
  `blocked` rather than stale last-writer-wins.
- Per-key identity uses a stable non-secret fingerprint of the full key in
  addition to the four-character display suffix, so keys with colliding
  suffixes under one account no longer merge. Unattributed traffic
  (no-auth, admission rejects, body-read errors) has an explicit
  `(unattributed)` key/account row so per-key sums reconcile with totals.
- `range` scopes only the bucket series and new `window_totals`; `totals`
  and dimension rows are lifetime (`totals_scope: "lifetime"`).
- Endpoint/model cardinality caps evict the least-recently-seen unpinned
  row into `<other>` instead of first-come lockout; token-bearing endpoints
  are pinned, and current keys are prioritised when the key history is
  capped.
- SIGINT **and SIGTERM** now share the graceful drain/final flush, so
  systemd/Docker stop persists completed requests. The final flush is
  bounded to 2 s so a wedged stats filesystem cannot hold shutdown open
  (the last complete file stays intact). The shipped systemd
  unit uses `StateDirectory=ollamux` + `/var/lib/ollamux/stats.json` and
  the container image defaults to a writable `/var/lib/ollamux` volume.
- Persistence write failures are logged when the error message changes and
  exposed as `last_flush_error` in `/_stats`, rather than being silently
  discarded. Flushes use a unique temp file per process/attempt so
  concurrent instances cannot tear each other's writes.
- `requests_without_usage` is now limited to successful (2xx) requests to
  token-bearing endpoints (`api/chat`, `api/generate`, `api/embed`, the
  OpenAI-compatible generation/embedding/Responses paths);
  `/api/show`, `/api/ps`, `/api/embeddings` and other management
  endpoints no longer inflate it.
- Client aborts during a non-error (2xx/3xx) response are counted as
  `client_aborts` (status `499`), separately from `errors` (`ok + errors +
  client_aborts` equals `requests`). Streaming responses detect the failed
  write directly; buffered detection is best-effort and only fires when
  the relay's write fails before `tiny_http` has read the whole body, so
  small bodies that fit in the copy/socket buffers (and chunked upstream
  responses) still read as success. An abort still credits the serving key
  with a success, so a client going away cannot leave a key one strike
  away from an unrelated cooldown.
- Explicit `--stats-file` / `--no-stats` flags take precedence over
  `OLLAMUX_NO_STATS`. `Server::new` remains side-effect-free (in-memory
  statistics); the CLI opts into persistence via `Server::with_meter`.

### Fixed

- A zero-length stats file (a common pre-created target) is treated as a
  fresh start instead of blocking persistence; only non-empty
  foreign/corrupt files stay untouched. The stats path must be an ordinary
  file in a writable directory; a file bind-mount cannot be atomically
  replaced (use a directory volume).
- A target that cannot be replaced by the atomic rename (a file
  bind-mount: `rename` returns `EBUSY`) is reported as
  `persistence:"blocked"` instead of retrying a doomed temp-file write
  every 5 s.
- The pre-rename target stamp requires a readable mtime, so a filesystem
  that cannot report one never yields a trusted stamp and every flush
  re-validates the marker/version instead of skipping the check.
- `OLLAMUX_UPSTREAM` is now gated behind the test-only `test-upstream`
  feature in every build profile, so a debug binary can no longer be
  redirected to another upstream by the environment.
- An explicit `--no-stats` now wins over `--stats-file` regardless of
  argument order, instead of the later flag silently re-enabling
  persistence.
- The synthetic `(unattributed)` key and account rows are pinned against
  the key/account cardinality caps, so no-key traffic keeps its own row
  and per-key sums stay reconcilable with totals even when history is
  capped.

## [0.9.0] - 2026-11-24

### Changed

- Breaking: the keys file now requires an account label,
  `KEY[:N]@ACCOUNT` (1–64 chars of `A-Z a-z 0-9 . _ -`). An unlabelled
  line is a startup error with a migration hint, and `OLLAMUX_KEYS` uses
  the same encoding. Keys sharing a label are treated as one ollama.com
  account. Reason: balance and usage are account-scoped upstream, and
  pooling keys from several accounts (e.g. a group of friends) needs a
  stable label to attribute the numbers.
- Balance fetches are now grouped **per account**: one
  `GET /api/balance` per distinct `@ACCOUNT` (healthy key first, rotating
  on 401/403), fanned out to each of the account's key rows. This halves
  upstream calls for multi-key accounts and keeps the 10 req/min-per-user
  budget correct.
- The pool `aggregate` now weights each **account** once instead of each
  key, so duplicate keys under one label cannot double-count capacity.
- `/_usage` gains a top-level `accounts` array (account, key count, tier,
  balance figures) alongside the existing per-key `keys` rows; key rows
  and `/_keys` now carry the `account` label.

### Added

- `GET /_usage?range=24h|7d|30d` (with optional `group_by=model`) reads
  the documented cloud usage endpoint
  (`GET https://ollama.com/api/usage`) once per account and adds a
  `models` section: per-account request counts, tokens and USD cost in
  hourly/daily UTC buckets, broken down by model, plus a per-account
  summed `pool.totals`. Uses the same 60 s TTL, 5 s forced-refresh guard,
  `Retry-After` backoff and carried-row (`as_of`) semantics as balance.
  Invalid ranges/groupings return 400 before any upstream call.
- Startup warning when several keys share one account: slots are still
  per key while Ollama Cloud's concurrency limit is per account.

## [0.8.0] - 2026-10-15

### Changed

- Breaking: `/_usage` now reads the **documented**
  `GET https://ollama.com/api/balance` upstream endpoint
  (docs.ollama.com/api/balance) instead of the undocumented
  `GET /api/usage`, which Ollama Cloud removed in early October 2026
  (rows had been erroring "endpoint changed" since ~Oct 3). Legacy-plan
  rows now report the *used* fraction of each window straight from
  upstream's `remaining_percent` (inverted) with real reset instants:
  `session`/`weekly` in 0.0–1.0, one-decimal `session_pct`/`weekly_pct`
  mirrors, and `session_resets_at`/`weekly_resets_at` for countdowns —
  the plan's own limit, no configured caps, nothing invented. The old
  `models` and `cost` row fields are gone with the old payload.
- Credit-plan keys answer with USD amounts instead of percent windows
  (`included_usd`, `allowance_usd`, `purchased_usd`); their rows carry
  no window fractions and sit out the `aggregate` (their unit is USD,
  not a fraction of an allowance).
- The upstream rate limit (10 requests per minute per user, shared
  across keys — the docs recommend polling once per minute, which the
  60 s cache respects for pools of up to ~10 keys) is now handled: a
  429'd key carries its last good row, stamped `as_of` with its
  original fetch time, and sits out the next round — or the server's
  `Retry-After`, capped at 5 minutes — so larger pools rotate the
  fetch budget across keys instead of losing data. Transient failures
  (429, 5xx, network blips) carry the last good row; persistent ones
  (unauthorized, endpoint gone, payload drift) surface as per-key
  error strings, never a crash.
- The `aggregate` publishes `session_resets_at`/`weekly_resets_at`
  when every reporting key of a window carries the same reset instant
  (envelope and openapi schema updated); windows nobody reported stay
  `null`.
- `--usage-aware` demotion works again on genuine fractions and now
  applies to legacy-plan percent data only: credit-plan keys are
  exempt (no session percent to compare against the threshold) and
  are ordered like unmeasured keys.

## [0.7.0] - 2026-09-09

### Changed

- Breaking: the `/_usage` `aggregate` is now the **capacity-weighted
  mean** of the reporting keys' usage fractions (each fraction weighted
  by its tier's cap — free ×1, pro ×50, max ×250 — summed and divided by
  the summed weights of exactly the keys that reported the window), so
  it stays in 0.0–1.0 like the per-key rows: a single-key pool
  reproduces that key's own fraction and consumers of the per-key range
  need no adjustment. Previously the aggregate was the weighted *sum* in
  free-plan-cap equivalents (e.g. 202.537 for a free key at 3.7% plus a
  max key at 81%; the same pool now reports 0.807, "pool capacity
  fraction"). Error rows still contribute nothing and their weight is
  excluded from the denominator; all other semantics (cooldown keys
  included, unreported windows `null`, 3-decimal rounding) are
  unchanged. The `unit` field changed from `free-plan cap equivalents`
  to `pool capacity fraction`.

## [0.6.0] - 2026-09-06

### Added

- `/_usage` now reports a pool-wide aggregate alongside the per-key rows:
  each key's usage fraction (a fraction of *its own* plan cap) is weighted
  by the plan tier inferred from its per-key concurrency (`KEY:N` — free=1
  → ×1, pro=3 → ×50, max=10 → ×250; more concurrency than normal counts as
  the next tier up) and summed, so the total reads in free-plan-cap
  equivalents. All keys contribute, including ones on cooldown (usage
  fetching never consults key health); dead keys are expected to fail
  their own usage fetch the same way and contribute nothing. Rounded to 3
  decimals; windows nobody reported are `null`, never 0.
- `/_usage` rows and `/_keys` rows now carry the key's inferred plan
  `tier` (`free`/`pro`/`max`).

## [0.5.0] - 2026-09-01

### Added

- Prompt-cache affinity, on by default: conversation identity (model +
  leading system messages + first non-system message for chat; model +
  first 8 KiB of the prompt for generate/completions) is pinned to the
  API key that warmed ollama.com's server-side prompt cache — same-
  conversation requests reuse one key instead of round-robining, for
  faster first tokens. Best-effort: a busy/dead/cooling/over-quota
  pinned key never blocks; the request routes normally and the next
  success re-pins. New `X-Ollamux-Affinity: hit|miss|off` header on
  key-served responses; `aff=` field in verbose logs. Disable via
  `--no-affinity` or `OLLAMUX_NO_AFFINITY=1`.

### Fixed

- `OLLAMUX_NO_AFFINITY=1` is now honored on its own (the env check was
  nested under the `--no-affinity` branch, so the env var alone did
  nothing).
- `X-Ollamux-Affinity` now reports `miss` (not `hit`) when a pin existed
  but its key could not serve (dead, cooling, over-quota, or full) and
  the request fell through — matching the documented semantics.

## [0.4.0] - 2026-09-01

### Added

- `/_usage` endpoint: per-key Ollama Cloud usage (session/weekly
  fractions of the plan cap, percents, top models, 4-week rolling cost)
  via the undocumented `GET /api/usage` upstream endpoint — parallel
  fan-out across all keys, 60 s cache, `?refresh=1` to force a refresh
  (rate-limited to one fetch *attempt* per 5 s, so failed rounds back
  off too), suffixes only (no secrets). Payload drift on the
  undocumented endpoint degrades to a per-key error string, never a
  crash; usage checks never touch key health.
- `/_keys` now embeds the latest known usage per key (`usage` field)
  from the shared snapshot — still a pure in-memory read that never
  triggers upstream calls. Windows absent from the snapshot are omitted
  rather than substituted from the other window.
- Quota-aware key selection behind `--usage-aware[=PCT]` (default 80;
  also `OLLAMUX_USAGE_AWARE`, flag wins): keys at/over the threshold
  session usage are demoted in candidate selection — served last, never
  excluded — with a 60 s background poller; off by default and a no-op
  without usage data.

### Removed

- Obsolete `Ideas.md` document.

## [0.3.0] - 2026-08-30

### Added

- `X-Ollamux` identity header on proxied responses (unified across
  streaming and non-streaming), so clients can confirm when a response
  came through ollamux.
- Agent-friendly error messages: upstream errors are classified into
  actionable text (bad key, rate-limited, upstream unavailable, model
  not found) instead of opaque bodies.

### Changed

- Logging is silent by default; `-v` enables the startup banner, the
  request log and health/state notices.

## [0.2.0] - 2026-08-30

### Changed

- Rebrand: `omlx` is now `ollamux` (Ollama multiplexer).
- Renamed environment variables, HTTP headers, error codes and config
  paths accordingly (`OLLAMUX_KEYS`, `X-Ollamux-*`,
  `~/.config/ollamux`).

## [0.1.0] - 2026-08-30

### Added

- First packaged release.
- Distro packaging: AUR (`ollamux`, `ollamux-bin`), COPR/RPM with
  systemd unit and man page, deb, and container image.
- CI release workflow with secret-gated publishing: AUR, COPR,
  crates.io and GitHub release assets (container + RPM) are skipped
  cleanly when secrets are absent; re-runnable via
  `workflow_dispatch`.

## [0.0.1] - 2026-08-29

### Added

- Initial `omlx`: key-rotating reverse proxy for the Ollama Cloud API —
  round-robin key pool with health tracking, no-auth fast path,
  streaming passthrough.

### Fixed

- Audit findings: SIGINT masking during shutdown, no-auth request
  paths, request body truncation, and health reset semantics.

[Unreleased]: https://github.com/j-stechmann/ollamux/compare/v0.10.0...HEAD
[0.10.0]: https://github.com/j-stechmann/ollamux/compare/v0.9.0...v0.10.0
[0.9.0]: https://github.com/j-stechmann/ollamux/compare/v0.8.0...v0.9.0
[0.8.0]: https://github.com/j-stechmann/ollamux/compare/v0.7.0...v0.8.0
[0.7.0]: https://github.com/j-stechmann/ollamux/compare/v0.6.0...v0.7.0
[0.6.0]: https://github.com/j-stechmann/ollamux/compare/v0.5.0...v0.6.0
[0.5.0]: https://github.com/j-stechmann/ollamux/compare/v0.4.0...v0.5.0
[0.4.0]: https://github.com/j-stechmann/ollamux/compare/v0.3.0...v0.4.0
[0.3.0]: https://github.com/j-stechmann/ollamux/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/j-stechmann/ollamux/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/j-stechmann/ollamux/compare/0.0.1...v0.1.0
[0.0.1]: https://github.com/j-stechmann/ollamux/releases/tag/0.0.1