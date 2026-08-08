# chronexis-go

Crash capture and reporting SDK for Go services. Wraps your HTTP handlers,
catches panics, and reports the full stack trace to Chronexis for AI-driven
root-cause diagnosis — without crashing your process or blocking your
request path.

## Install

```bash
go get github.com/Alraies97/chronexis-go
```

## Quickstart

```go
handler := chronexis.Middleware(
    "your-api-key",
    "https://your-chronexis-host/v1/traces",
)(yourExistingHandler)

http.ListenAndServe(":8080", handler)
```

That's it — any panic inside `yourExistingHandler` is now caught, reported
asynchronously, and the original request still fails with a 500, same as
before.

## Manual capture (non-HTTP code paths)

For background jobs, goroutines, or cron tasks with no incoming request:

```go
chronexis.Init("your-api-key", "https://your-chronexis-host/v1/traces")

func runJob() {
    if err := doWork(); err != nil {
        chronexis.CaptureError(err)
    }
}
```

## Graceful shutdown

Reports are sent asynchronously in the background. Flush before your
process exits so nothing queued gets lost:

```go
service := chronexis.New(apiKey, ingestURL)
// ... use service.Flush(ctx) during shutdown, e.g. after http.Server.Shutdown
```

## Options

| Option | Default | Purpose |
|---|---|---|
| `WithTimeout(d)` | 5s | Per-request HTTP timeout |
| `WithMaxRetries(n)` | 2 | Total send attempts before giving up |
| `WithBaseRetryDelay(d)` | 250ms | Initial backoff delay (doubles each retry) |
| `WithBufferSize(n)` | 256 | Pending reports queued before new ones are dropped |
| `WithWorkers(n)` | 4 | Concurrent goroutines sending queued reports |
| `WithOnCapture(fn)` | none | Hook called synchronously the moment a crash is captured |
| `WithHTTPClient(c)` | `*http.Client` | Inject a custom client (testing, proxies) |

## Design notes

- **Never blocks the request path.** Sends happen on a bounded worker pool;
  if the buffer is full, reports are dropped and logged locally rather than
  stalling your service.
- **Retries with exponential backoff**, capped, so a transient network blip
  doesn't lose a report but a persistent outage doesn't retry forever.
- **`OnCapture` fires regardless of network outcome** — your own logging or
  alerting doesn't depend on Chronexis's uptime.
- **A `429` pauses sending rather than consuming retries.** The pause length
  comes from `Retry-After` (integer seconds, then an HTTP-date, then a
  `retry_after` JSON body field), defaulting to 60s — the server's minute
  window — when none of those parse. Values above 24 hours are rejected as
  implausible rather than clamped; 24h is the ceiling because a daily-quota
  `429` pauses until UTC midnight.

## Changelog

See [CHANGELOG.md](./CHANGELOG.md). v0.2.2 raises the `Retry-After` ceiling
to 24 hours so a daily-quota `429` is honored instead of rejected. v0.2.1
fixes two bugs found by the Chronexis conformance suite — a panicking
`OnCapture` callback could crash the caller, and `Flush()` could report
success before a payload was actually delivered.

## License

See [LICENSE](./LICENSE).