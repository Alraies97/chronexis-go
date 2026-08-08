# Changelog

## v0.2.2

Bugfix release. No public API signatures changed; one internal constant did.

- **Fix: `maxRetryAfter` rejected every daily-quota `Retry-After`.**
  `maxRetryAfter` is the ceiling past which a parsed `Retry-After` is treated
  as implausible and skipped (`SDK_SPEC.md` §3.5). It was 1 hour.
  `PROTOCOL.md` defines two `429` shapes: `limit_type: "minute"`, whose
  `Retry-After` runs to the top of the next minute, and `limit_type: "day"`,
  whose `Retry-After` runs to UTC midnight — up to 24 hours. Every day-limit
  `429` outside the final hour of the day therefore failed the check and fell
  back to `defaultRetryAfter`, so the SDK paused 60 seconds when the server
  had said "not for another 20 hours" and resumed into a window that had not
  reset. That is the amplification §3.2 exists to prevent, reintroduced
  through the validator rather than the retry path.

  `maxRetryAfter` is now **24 hours**, sized to the longest pause the
  documented protocol actually asks for. Values past it are still *skipped,
  not clamped*, per §3.3 — a server claiming "wait a week" is malfunctioning,
  not informing you. `defaultRetryAfter` (60s) is unchanged and already
  matched the minute window.

  The same bug existed in chronexis-python, where a 30s ceiling made it
  considerably worse; fixed there in v0.1.1.

Verified end-to-end against a live `429` over real HTTP, not only through
the mock `HTTPDoer`: `Retry-After: 72000` now pauses 20h where it previously
paused 60s, while `200000` is still rejected in favor of the default.

## v0.2.1

Bugfix release. Both issues below were found and precisely reproduced by
the [Chronexis conformance suite](https://github.com/Alraies97/Chronexis/tree/main/conformance)
— a real, end-to-end HTTP harness that drives this SDK through its actual
`Middleware` entry point and checks it against
[`SDK_SPEC.md`](https://github.com/Alraies97/Chronexis/blob/main/SDK_SPEC.md),
the shared behavior spec for any Chronexis SDK. Neither would have been
caught by this repo's own (mock-based) unit tests alone.

- **Fix: `OnCapture` callback panics are now recovered.**
  ([#3](https://github.com/Alraies97/chronexis-go/issues/3)) A panicking
  `OnCapture` callback previously propagated straight out of `capture()` —
  crashing the caller via `CaptureError`, or aborting the connection with a
  raw `EOF` via `Middleware` (since it panicked a second time inside
  `Middleware`'s own already-fired `recover()`). `OnCapture` is now wrapped
  in the same panic-recovery pattern `OnDrop` already had, via a shared
  `recoverCallback` helper. A panicking `OnCapture` is now logged and
  ignored; subsequent captures are unaffected.

- **Fix: `Flush()` now waits for actual delivery, not just an empty queue.**
  ([#4](https://github.com/Alraies97/chronexis-go/issues/4)) `Flush()`
  previously polled the internal send queue's length, which reaches zero
  the instant a worker *dequeues* a payload — before the HTTP request is
  even built, let alone sent. `Flush()` could report success before a
  payload had been dispatched at all (reproduced in ~19/20 local runs
  against a real HTTP mock server). `Flush()` now tracks actual completion
  via an accepted/completed counter pair, incremented only once
  `sendWithRetry` has fully resolved a payload (delivered, permanently
  dropped, or retries exhausted). `Close()` was already correct and is
  unchanged.

No public API signatures changed. `Version` is now `0.2.1`.

## v0.1.1

- Honor `429` `Retry-After` instead of retrying with generic backoff.
- Add `Default()` to retrieve the default service instance.

## v0.1.0

Initial public release.
