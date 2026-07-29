# Chronexis SDK Specification

This document specifies required behavior for any Chronexis SDK, in any
language, that speaks the ingest protocol described in `PROTOCOL.md`. It
uses RFC 2119 language (MUST / MUST NOT / SHOULD / SHOULD NOT / MAY).

Every normative requirement below is written from the same premise: **an
SDK is code that runs inside someone else's production process, uninvited
into their failure budget.** A tracing SDK that itself becomes a source of
crashes, hangs, or amplified load is strictly worse than no SDK at all. Every
MUST in this document exists to rule out one specific way that happens.

Where this document describes what an SDK actually does today, it is
scoped explicitly to **chronexis-go** (this repository), version `0.2.0`,
and is descriptive, not normative — "does" is not "must". Deviations from
a MUST are called out by name, not smoothed over.

---

## 1. General requirements

1.1. An SDK **MUST NOT** crash the host application. Any error the SDK
encounters in its own operation (marshaling, network I/O, an unexpected
response shape) MUST be handled internally (logged, dropped, or retried per
the rules below) and MUST NOT propagate as a panic/exception/unhandled
error out of any public entry point.

1.2. An SDK **MUST NOT** block the host application's request-handling or
business-logic path. Capturing an error and enqueueing it for delivery
MUST be non-blocking (or bounded to a negligible, documented worst case) from
the caller's perspective. Actual network I/O to the ingest endpoint MUST
happen off the caller's goroutine/thread/event-loop turn.

1.3. An SDK **MUST** wrap every user-supplied callback (capture hooks, drop
hooks, and any other extension point invoked on the SDK's behalf) such that
an exception or panic raised inside that callback cannot escape the SDK and
cannot kill the thread/goroutine/worker that invoked it. A callback is
foreign code by definition — the SDK does not get to assume it's well
behaved just because the host application wrote it.

---

## 2. Buffering

2.1. An SDK **MUST** hold captured-but-not-yet-delivered payloads in a
bounded buffer. An unbounded buffer is a memory leak waiting for a
sustained outage or rate-limit pause to trigger it.

2.2. When the buffer is full, an SDK **MUST** drop the *newest* incoming
payload rather than block the caller or evict something already queued.
Blocking the caller violates §1.2; evicting an older, possibly
already-in-flight item reorders delivery for no benefit.

2.3. Every drop — buffer-full or otherwise — **MUST** be observable by the
host application via a hook/callback, and that hook call **MUST** include a
machine-readable reason distinguishing at least "buffer full" from "rate
limited" from any other drop cause the SDK has. A drop the host application
cannot observe is a silent, permanent loss of the exact data the SDK exists
to capture.

---

## 3. Handling `429 Too Many Requests`

3.1. On receiving a `429` from the ingest endpoint, an SDK **MUST** pause
sending — stop making further ingest requests for some duration — rather
than treat it as a retryable error under the SDK's normal retry policy.

3.2. An SDK **MUST NOT** retry a `429` response itself, in place, as part of
the request that received it. Concretely: a `429` MUST consume zero retry
attempts and MUST NOT trigger the SDK's generic backoff-and-retry path.

**Why this is a MUST, not a SHOULD:** this was a real bug in chronexis-go
v0.1.x. Before the fix in `8a603ce` ("Honor 429 Retry-After instead of
retrying with generic backoff"), a `429` was treated as just another
failure and retried using the same exponential-backoff loop as a `500` or a
network error. Under sustained load, this is exactly backwards: the server
is telling every SDK instance across every affected tenant's fleet "stop
now," and each instance responds by immediately sending 1-3 more requests
(the retry budget) against a server that is *already* over its limit. With
enough concurrent hosts hitting the same rate limit, this turns a single
tenant's rate-limit trip into a multiplied burst of retry traffic against
the exact endpoint that just said it's overloaded — the opposite of what a
backoff mechanism is supposed to do. A `429` is not ambiguous like a `500`
or a timeout; the server has told you precisely what happened and
implicitly what it wants (stop for a while), and retrying in place discards
that information.

3.3. An SDK **MUST** determine how long to pause by parsing the response in
this exact precedence order, taking the **first** candidate that parses to
a valid, in-range duration and ignoring all others:

  1. `Retry-After` header, interpreted as an integer number of seconds.
  2. `Retry-After` header, interpreted as an HTTP-date (RFC 7231 format) —
     this is the form a fronting proxy (nginx, Cloudflare, an ALB) is
     likely to emit if it generates its own `429` ahead of the origin, and
     it will not match the origin's integer-seconds or JSON-body
     conventions.
  3. The response body's `retry_after` JSON field (see `PROTOCOL.md` for
     the exact `429` body shape), interpreted as an integer number of
     seconds.
  4. A hardcoded default, defined below.

A candidate is "valid" only if it is strictly greater than zero and no
larger than a defined maximum (see 3.5). An invalid candidate at any stage
MUST be skipped — not clamped, not treated as a shorter pause — falling
through to the next stage exactly as if that stage were absent.

3.4. A missing `Retry-After` header, an unparseable `Retry-After` header
(neither valid integer-seconds nor a valid HTTP-date), and a response body
with no usable `retry_after` field **MUST NOT** be interpreted as "no
pause needed." The absence or corruption of *every* signal in §3.3 MUST
still result in a pause, using the hardcoded default from §3.3.4. Treating
unparseable-as-"don't pause" reintroduces the exact amplification failure
mode §3.2 exists to prevent, just gated behind a malformed header instead
of a missing feature.

3.5. An SDK **MUST** clamp/reject implausible values at both ends: a
candidate duration that is zero, negative, or unreasonably large (larger
than some documented maximum) MUST be treated as invalid per §3.3, not
honored literally. A malformed or buggy server response (or a
misconfigured intermediary) MUST NOT be able to pause an SDK indefinitely
or for a duration disproportionate to the rate-limit window it's
responding to.

3.6. When multiple concurrent requests each independently receive a `429`
(realistic with more than one worker/thread sending at once), the
**longest** resulting pause duration MUST win. A later `429` response
finishing its parse and computing a *shorter* pause than one already in
effect MUST NOT shorten the current pause. Pause-duration updates MUST be
computed as "extend to at least this deadline," never "set to this
deadline" outright, or a benign race between two concurrent `429` handlers
can silently truncate an in-progress pause.

---

## 4. `Flush()` / `Close()` semantics

4.1. An SDK **SHOULD** provide a way for the host application to wait for
currently-buffered payloads to be delivered (a `Flush`) and a way to
shut the SDK down cleanly, delivering what it can first (a `Close`).

4.2. An SDK **MUST** document precisely what `Flush`/`Close` do to buffered
payloads if the SDK is *currently paused* under §3 at the moment
`Flush`/`Close` is called — specifically, whether the call waits out the
remaining pause before attempting delivery, or gives up on paused payloads
immediately. Silence here is not acceptable: a caller invoking `Flush`
before process exit needs to know whether "returned successfully" means
"everything was sent" or "everything was accounted for, some of it as
drops."

4.3. An SDK's `Flush` **MUST** actually wait for delivery of what was
buffered at the time it was called — not merely for some proxy signal that
happens to go false earlier than delivery completes, such as an internal
queue's length reaching zero. A `Flush` that can return success before the
network call it was supposed to wait for has even been dispatched is not a
flush; it's a race that happens to usually look fine in a fast local test.

#### chronexis-go v0.2.0's actual behavior (documented gap)

`Flush(ctx)` (`chronexis.go`) is implemented as: poll `len(s.queue) == 0`
every 20ms, and declare success the moment that's true. This is a **weaker
guarantee than delivery**, and the conformance suite's
`TestScenario_FlushDelivers` demonstrates this concretely and
reproducibly (failing ~19/20 local runs, not an occasional flake): a
worker's `for payload := range s.queue` decrements the channel's length at
the instant the payload is *received* off the channel — which happens
*before* `sendWithRetry` runs, i.e. before the HTTP request is even built,
let alone sent or acknowledged. `len(s.queue) == 0` is therefore true (and
`Flush` can return) the moment a worker has *picked up* the last buffered
item, regardless of whether that worker has gotten anywhere close to
actually sending it. A host application that calls `Flush(ctx)` then exits
(the exact use case `Flush` exists for) can lose the very last payload it
was trying to guarantee delivery of, with `Flush` having reported success.

This is distinct from the already-documented "Flush does not wait out an
active pause" behavior (both are real, but they're different gaps): the
pause behavior is an intentional, documented design choice about *paused*
payloads; this is an unintentional race affecting *unpaused, actively
sending* payloads, and it is not currently documented anywhere in the
SDK's own doc comments.

`Close()` shares the same underlying gap: it calls `close(s.queue)` and
`s.wg.Wait()`, which *does* correctly wait for each worker's `sendWithRetry`
call to return (via the `WaitGroup`) — so `Close()`, unlike `Flush()`, is
not subject to this specific race. A caller that needs an actual delivery
guarantee before exit should prefer `Close()` over `Flush()` against this
version.

---

## 5. Versioning

5.1. An SDK **MUST** expose a version identifier (constant, property, or
equivalent) that matches the SDK's own released version — the tag/release
the code shipped under, not the protocol version from `PROTOCOL.md`, and
not a build/commit hash used as a stand-in. This value SHOULD be sent as
part of every ingest request (e.g. in `User-Agent`) so server-side logs and
future compatibility decisions can be made per-SDK-version.

---

## 6. What each SDK cannot capture

No SDK can observe every way a host process can die. This section is not
optional boilerplate — a host application that assumes "no error was
reported" means "no crash happened" needs to know exactly where that
assumption breaks, per language.

### Go (chronexis-go)

Go's `recover()` only works inside a deferred function, and only catches a
panic that is unwinding *through that same goroutine's* call stack. This
puts a hard, unavoidable boundary around what `chronexis.Middleware` and
`chronexis.CaptureError` can ever see:

- **Panics in a goroutine the SDK did not wrap.** `Middleware`'s `recover()`
  only guards the goroutine `net/http` uses to serve that specific request.
  A panic in any other goroutine the application itself spawned (a
  worker pool, a background job, a goroutine started by `go
  someFunc()` inside a handler) is invisible to this SDK entirely unless
  that application code calls `chronexis.CaptureError` itself from its own
  `recover()`.
- **`runtime.Goexit`.** Terminates the calling goroutine without a panic —
  deferred functions still run, but `recover()` returns `nil`, so
  `Middleware`'s recovery block executes but has nothing to report.
- **Fatal runtime errors bypass `recover()` entirely and this is the
  template every other language's SDK spec should follow when documenting
  its own equivalent.** Conditions the Go runtime classifies as
  unrecoverable — an out-of-memory kill, a stack overflow, a concurrent
  map read/write detected by the race detector at runtime, a deadlock all
  goroutines are asleep, `SIGSEGV`/`SIGBUS` from something like cgo memory
  corruption — terminate the process directly. Deferred functions,
  including this SDK's `recover()` block, **do not run at all** for these.
  There is no code an SDK can add to observe them from inside the process
  that is dying; the only way to catch this class of failure is
  out-of-process (a supervisor, a container orchestrator's restart/crash
  telemetry, an OS-level core dump). Any language whose runtime has an
  equivalent class of unrecoverable-by-user-code termination (a JVM
  `OutOfMemoryError` during stack unwinding, a segfault in native code
  called from Python/Ruby/Node via FFI, a Rust `abort()`-on-panic build)
  MUST document that class explicitly in its own SDK spec, by the same
  reasoning: silence here is the single most misleading thing an SDK can
  produce, because it looks identical to "nothing went wrong."
- **`os.Exit` (direct, or via `log.Fatal`).** Skips all deferred functions
  by design. If application code calls `os.Exit`/`log.Fatal` from inside a
  path this SDK is watching, no capture happens, no matter how the panic
  handler is wired.

#### Known conformance gap in this implementation (v0.2.0)

Per §1.3, every user-supplied callback MUST be panic-safe. As implemented
today, this is only true for one of chronexis-go's two callbacks:

- `OnDropFunc` **is** panic-safe: `notifyDrop` (`chronexis.go`) wraps every
  call in a `defer`/`recover()` and logs instead of propagating. Verified
  by `TestOnDropPanicDoesNotKillWorker` in `retryafter_test.go` and by this
  spec's conformance suite.
- `OnCaptureFunc` is **not** panic-safe. `Service.capture()`
  (`chronexis.go`) invokes `s.onCapture(payload)` directly, with no
  recovery. A panicking `OnCapture` callback propagates to whatever called
  `capture()`:
  - Via `chronexis.CaptureError`, called directly from application code:
    the panic propagates straight into the caller's own stack, with
    whatever consequence that has for the application (verified
    empirically: an unrecovered panic here crashes the calling goroutine,
    and if that goroutine is the process's main goroutine or otherwise
    unguarded, the whole process).
  - Via `chronexis.Middleware`: `capture()` is called from *inside*
    `Middleware`'s own `defer`/`recover()` block, after `recover()` has
    already consumed the original application panic. A second panic
    raised at that point is not caught by the same, already-fired
    `recover()` call. `net/http`'s per-connection recovery logs it
    (`http: panic serving ...`) and aborts that connection — the request
    gets a bare connection drop (`EOF` on the client side) instead of
    `Middleware`'s intended `500 Internal Server Error` response — but the
    host process itself survives, because `net/http` installs its own
    recovery per connection-serving goroutine independent of this SDK.

This is a real deviation from §1.3, not a documentation gap — the fix is a
three-line `defer`/`recover()` around the `OnCaptureFunc` call site
mirroring `notifyDrop`, but per this task's scope, chronexis-go's source is
not modified here. It is captured as a conformance-suite failure (see
`conformance/`) so it's tracked as a known, reproducible gap rather than an
assumption.
