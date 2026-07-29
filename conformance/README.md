# Chronexis SDK conformance suite

Scripted scenarios that check chronexis-go against every MUST in
[`../SDK_SPEC.md`](../SDK_SPEC.md) that can be observed from outside the
package — driven the way a real host application would drive it, not by
reaching into unexported internals.

## Running

```
go test ./conformance/...
```

As of chronexis-go v0.2.0, this is expected to report **two failures**:

- `TestScenario_FlushDelivers` — genuinely fails. `Flush()`'s completion
  signal (an internal queue reaching length zero) goes false before the
  in-flight HTTP request it's supposed to be waiting on has even been
  dispatched, so `Flush()` routinely reports success before delivery. See
  `SDK_SPEC.md` §4.3.
- `TestScenario_OnCapturePanic_KnownGap_NotRecovered` — expected to
  **pass**: it asserts that a subprocess crashes, which is the current
  (non-conformant) behavior of an `OnCapture` panic. See `SDK_SPEC.md` §6.
  If this SDK is ever fixed to recover `OnCapture` panics, this specific
  test's expectation must be flipped (it says so at the top of the test).

Every other scenario is expected to pass against v0.2.0.

## Structure

- `mockserver/` — a small, scriptable HTTP server standing in for the real
  Chronexis ingest API (`POST /v1/traces`). It records every request it
  receives (headers, body, arrival time) and answers with a scripted
  sequence of responses, repeating the last one once the script is
  exhausted. This is the "harness" in the sense that matters for
  cross-language reuse: it's a real, generic HTTP server any SDK in any
  language can point itself at — nothing about it is Go-specific.
- `scenarios_test.go` — drives chronexis-go against `mockserver` via
  `chronexis.Middleware` installed on a small local app server
  (`appHarness`). Every scenario triggers a capture by sending a real HTTP
  request to that app server (which panics on every request, exercising
  the SDK's real recovery path), then asserts on `mockserver`'s recorded
  requests and/or the SDK's own `OnDrop`/`OnCapture` hooks.
- `panichelper/` — a standalone `package main` used only by the
  `OnCapturePanic` scenario. It exists in a separate process because
  triggering that panic in-process would crash this entire `go test` run
  instead of producing one isolated, reportable result.

## Scenarios covered

| Scenario | SDK_SPEC.md reference |
|---|---|
| `429` pause delivers zero calls during the pause window | §3.1–3.2 |
| Sending resumes once the pause deadline passes | §3.1, §3.3 |
| A `429` with no usable `Retry-After` signal still pauses (never "no pause") | §3.4 |
| Buffer overflow drops the newest payload and fires the hook | §2.2–2.3 |
| `Flush()` delivers what was buffered before returning | §4.3 (currently failing — see above) |
| A panicking `OnDrop` callback does not kill the worker | §1.3 |
| A panicking `OnCapture` callback — documents the known gap | §1.3, §6 |

## Porting this to another language's SDK

1. Stand up an equivalent of `mockserver` (or just reuse this one — it's a
   plain HTTP server, run it standalone and point any SDK at its URL) that
   can be scripted with the response sequences described in `PROTOCOL.md`.
2. Build a tiny host app using your SDK's real integration point (an
   Express/Flask/Rails middleware, a global exception hook, whatever your
   language's idiomatic entry point is) — not your SDK's internal test
   mocks. The point of driving it over real HTTP is that it exercises the
   same code path a production user hits.
3. Reproduce each scenario above, asserting against the mock server's
   recorded requests (timing, count, headers) and your SDK's own
   drop/capture hooks, exactly as this suite does.
4. Write your own language's "what this SDK cannot capture" section in
   your fork of `SDK_SPEC.md` §6, following the Go section's template
   (unrecoverable runtime failures that bypass all user code, not just the
   ordinary exception path).
