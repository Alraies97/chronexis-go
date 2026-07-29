# Chronexis Ingest Protocol

**Protocol version: 1.0** (unversioned in the URL and in every request/response
today — see [Versioning](#versioning) below for what that actually means in
practice).

This document describes the wire contract for the trace-ingest path only:
`POST /v1/traces`. It is derived directly from the server implementation
(`target_app/internal/httpapi/handlers.go`, `target_app/internal/ratelimit/`)
and from the collector that consumes the queued payload
(`chronexis_collector/src/redis_consumer.cpp`) in the
[Chronexis-project](https://github.com/) server repo, not from any SDK's
intent. Where the server accepts something no SDK currently sends, or ignores
something an SDK does send, that is called out explicitly rather than
smoothed over.

Every other route on the server (`/trace/{id}`, `/trace/{id}/analysis`,
`/internal/*`, `/health`, `/ready`, etc.) is out of scope for this document.

---

## Endpoint

```
POST /v1/traces
```

No API version is present in the path or in any header today. "Protocol
version 1.0" in this document is a label for the contract described below,
not a value transmitted on the wire. See [Versioning](#versioning).

## Authentication

| Header | Required | Notes |
|---|---|---|
| `X-API-Key` | **Yes** | Opaque tenant API key. Resolved server-side to a `(tenant_id, plan_type)` pair. |

- Missing header → `401` with `{"detail": "Unauthorized: Missing API Key"}`.
- Header present but not resolvable to a valid key → `401` with
  `{"detail": "Unauthorized: Invalid API Key"}`.
- The two 401 cases are distinguished only by `detail` text — there is no
  separate error code field.
- There is no request signing, no HMAC, no timestamp/nonce replay
  protection. Possession of the API key is the entire authentication model.

## Request

### Content type

The handler does not check `Content-Type` at all. It decodes the body
directly as JSON (`json.NewDecoder(r.Body).Decode(&payload)`) regardless of
what `Content-Type` (or lack thereof) was sent.

### Body shape

The body is decoded into an arbitrary JSON object
(`map[string]interface{}` server-side) with **no schema validation**. Any
valid JSON object is accepted, including `{}`. There is no server-side
concept of a "required" field enforced at the HTTP layer — "required" below
means *required for the field to do anything downstream*, not required to
get a `202`.

| Field | Type | Required? | Consumed by | Notes |
|---|---|---|---|---|
| `error` | string | Effectively yes — omitting it means no AI diagnosis | Collector (`redis_consumer.cpp`) | The error message. If empty/absent, the collector logs a warning, skips the AI call entirely, and stores only a WASM-sandbox result. |
| `error_trace` | string | No — legacy/back-compat only | Collector | Checked **before** `error` (same field, higher precedence) but nothing in this codebase produces it anymore. Kept only as a safety net for external producers. Do not use in new SDKs — use `error`. |
| `stack` | string | No | Collector | Folded into the AI prompt after `error`, with the SDK's own instrumentation frames trimmed and the whole thing capped at 8KB before being sent to the model. |
| `timestamp` | string (RFC 3339) | No | Not read by the server or collector | Purely informational today; nothing in the ingest path consumes it. |
| `path` | string | No | Server (`IngestTraceHandler`), for the Postgres trace index only | Used for `auth.InsertTrace(traceID, tenantID, path, method)` — this is what makes `GET /trace/{id}` and `/trace/{id}/analysis` return the trace to its owner later. **Not** read by the collector. |
| `method` | string | No | Server, same as `path` | Same trace-index purpose as `path`. |
| `trace_id` | — | N/A — **ignored if sent** | — | Always overwritten server-side with a freshly generated `trace_<8 hex chars>` before the payload is queued. A client-sent `trace_id` is silently discarded. |
| `tenant_id` | — | N/A — **ignored if sent** | — | Always overwritten server-side from the resolved API key. A client-sent `tenant_id` is silently discarded (and cannot be used to attribute a trace to a different tenant). |
| `status` | — | N/A — **ignored if sent** | — | Always overwritten server-side to the literal string `"failed"` before queueing. The collector does not read this field back out of the queued payload; the trace's real completion status is decided independently by the collector and reported via a separate internal callback (`CompleteTraceHandler`), not derived from anything the SDK sent. |
| any other field | any | No | Passed through into the queued Redis payload verbatim; also passed to the WASM sandbox diagnostics step as part of the raw message | Not read by the ingest handler itself. Extra fields are not rejected. |

The chronexis-go SDK (this repo) sends `error`, `stack`, `timestamp` from
every capture path, plus `path`/`method` when captured via `Middleware`
(panic recovery has an `*http.Request` in scope; direct `CaptureError` calls
do not, so those payloads have no `path`/`method`).

### Size / timeout limits

There is no server-side `MaxBytesReader`, no request body size cap, and no
handler-level read timeout configured for this route today. The only bound
on a slow/huge request from the ingest side is whatever the SDK's own HTTP
client timeout is (chronexis-go defaults to 5s via `WithTimeout`).

## Responses

| Status | When | Body |
|---|---|---|
| `202 Accepted` | Trace authenticated, rate-limit check passed (or rate limiting disabled/fail-open), trial not expired, JSON decoded, and the trace was indexed and queued successfully. | `{"trace_id": "trace_xxxxxxxx", "status": "queued"}` |
| `401 Unauthorized` | Missing `X-API-Key`. | `{"detail": "Unauthorized: Missing API Key"}` |
| `401 Unauthorized` | `X-API-Key` present but does not resolve to a valid tenant. | `{"detail": "Unauthorized: Invalid API Key"}` |
| `402 Payment Required` | API key valid, but the tenant's trial has expired. | `{"detail": "Trial expired. Upgrade to continue sending traces."}` |
| `429 Too Many Requests` | Rate limit exceeded for this tenant. See [Rate limiting](#rate-limiting) below. | See below. |
| `400 Bad Request` | Body is not valid JSON. | `{"detail": "Bad Request: Invalid JSON"}` |
| `500 Internal Server Error` | Trial-expiry check failed *and* the tenant is on a trial/unknown plan (fails closed); or the trace could not be indexed into Postgres after one retry; or the trace could not be pushed onto the Redis queue. | `{"detail": "Internal Server Error"}` or `{"detail": "Failed to queue trace: <err>"}` |

Notes on ordering: auth is checked first, then the rate limit, then trial
expiry, then the body is parsed. A request that is both unauthenticated and
over its rate limit gets `401`, never `429` — the rate limiter is never
consulted for a key that didn't resolve.

Also note: **trial-expiry failures for `pro`/`enterprise` plans fail open**
(the request proceeds as if the trial check had passed) — `500` on this path
is only possible for `trial`/unknown-plan tenants.

`500` is also indistinguishable by status code alone between "indexing
failed" and "queueing failed" — only the `detail` string differs, and it is
not a stable machine-readable value (the queueing-failure variant
interpolates the underlying Go error).

### Rate limiting

Enforced per-tenant (never per-IP) as two independent fixed windows, checked
in this order:

1. **Per-minute window** — keyed by `rl:min:<tenant>:<unix_minute>`, TTL
   120s. If the tenant's plan has no per-minute limit this is skipped (no
   plan currently sets `PerMinute <= 0`, so in practice this is always
   checked).
2. **Per-day window** — keyed by `rl:day:<tenant>:<yyyy-mm-dd>` (UTC), TTL
   48h. **Only incremented if the minute check already passed** — a
   crash-looping tenant burning through the minute limit does not also burn
   its daily quota. `PerDay <= 0` means unlimited (the day key is never
   written at all).

Default plan limits (overridable via server config/env, not part of this
protocol):

| Plan | Per-minute | Per-day |
|---|---|---|
| `trial` | 60 | 5,000 |
| `pro` | 600 | 500,000 |
| `enterprise` | 6,000 | unlimited |

An unknown or empty `plan_type` is treated as `trial`.

**Fail-open on limiter error**: if the Redis/Dragonfly round-trip itself
fails (not a limit being exceeded — an actual infrastructure error), the
request is allowed through unconditionally. In this case **no
`X-RateLimit-*` headers are set at all**, since there is no real
limit/remaining/reset to report. This is silent from the client's
perspective — a `202` with no rate-limit headers is the only externally
visible signal, and it's indistinguishable from a plan with rate limiting
disabled.

#### Success: `X-RateLimit-*` headers

Set only on a `202` where the limiter actually ran and allowed the request
(i.e. not on the fail-open path above):

| Header | Value |
|---|---|
| `X-RateLimit-Limit` | The tenant's per-minute limit (int, as a string). |
| `X-RateLimit-Remaining` | `PerMinute - minuteCount` after this request's increment (int, as a string). |
| `X-RateLimit-Reset` | Unix timestamp (seconds) when the current minute window rolls over. |

There is no `X-RateLimit-*` header for the daily quota at all — only the
minute window is reflected in success headers, even though the day window
can independently cause a `429`.

#### `429` shape

```
HTTP/1.1 429 Too Many Requests
Retry-After: <int seconds, ceil-rounded>
Content-Type: application/json

{
  "detail": "Rate limit exceeded",
  "limit_type": "minute" | "day",
  "retry_after": <int seconds, same value as the Retry-After header>
}
```

- `Retry-After` is **always** present on a `429` from this server, and is
  **always** an integer-seconds string (never an HTTP-date). It is computed
  as `ceil(time until the window resets)` — for `limit_type: "minute"`
  that's time until the top of the next minute; for `limit_type: "day"`
  that's time until UTC midnight.
- `retry_after` in the JSON body is always numerically identical to the
  `Retry-After` header — the header is not a fallback for a different
  value, it's the same value in two places. (An SDK can rely on either, but
  a conformant SDK should not *assume* future server versions keep them in
  sync — see the parse-order requirement in `SDK_SPEC.md`.)
- `limit_type` is exactly `"minute"` or `"day"`, nothing else, and only
  meaningful when the response is a `429`.
- Whichever window trips first wins — if the minute limit is already
  exceeded, the day counter is never even incremented for this request, so
  a tenant camped exactly at their day limit but under their minute limit
  will still get `limit_type: "minute"` on the request that also would have
  tripped the day limit, simply because the minute check runs first and
  returns before the day check is reached.

## Versioning

There is no version identifier anywhere in this protocol today: not in the
URL (`/v1/traces` is a fixed literal, not an actual negotiated version), not
in a header, not in the request or response body. "1.0" at the top of this
document is this document's own label for the contract as observed in the
server at the commit this was written against — it is not a value either
side transmits or checks. A future breaking change to this contract would
have no in-band way to signal itself to an old SDK; it would just start
returning different shapes to a client that isn't expecting them. SDK
authors should not write code that branches on a protocol version, because
there is currently nothing to branch on.
