// Package conformance runs chronexis-go end to end against a real, local
// HTTP server (conformance/mockserver) scripted to reproduce every server
// behavior documented in ../PROTOCOL.md, and checks every MUST in
// ../SDK_SPEC.md that a Go SDK can be driven to exhibit from the outside.
//
// Every scenario drives the SDK the way a real host application would: by
// installing chronexis.Middleware on a small app server and sending it real
// HTTP requests that panic, never by reaching into unexported fields. That
// keeps this suite honest as a template other language SDKs can follow —
// point your own middleware/hook equivalent at mockserver's IngestURL(),
// trigger captures the way your language's users actually would, and assert
// on mockserver's recorded requests plus your own hook callbacks.
//
// Run with: go test ./conformance/...
package conformance

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	chronexis "github.com/Alraies97/chronexis-go"
	"github.com/Alraies97/chronexis-go/conformance/mockserver"
)

// dropRecorder captures every OnDrop call, in order, for assertions. Safe
// for concurrent use since OnDrop can fire from a worker goroutine.
type dropRecorder struct {
	mu    sync.Mutex
	drops []string
}

func (d *dropRecorder) onDrop(_ map[string]interface{}, reason string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.drops = append(d.drops, reason)
}

func (d *dropRecorder) count(reason string) int {
	d.mu.Lock()
	defer d.mu.Unlock()
	n := 0
	for _, r := range d.drops {
		if r == reason {
			n++
		}
	}
	return n
}

func (d *dropRecorder) total() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return len(d.drops)
}

// appHarness is a tiny host application with chronexis.Middleware installed.
// Every request it receives panics, which is what drives a capture — this
// is the "small HTTP harness" a scenario test talks to; it in turn talks to
// the mockserver.Server standing in for the real Chronexis ingest API.
type appHarness struct {
	*httptest.Server
	svc *chronexis.Service
}

func newAppHarness(ingestURL string, opts ...chronexis.Option) *appHarness {
	mw := chronexis.Middleware("test-api-key", ingestURL, opts...)
	handler := mw(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		panic("simulated application panic")
	}))
	app := httptest.NewServer(handler)
	return &appHarness{Server: app, svc: chronexis.Default()}
}

// trigger sends one request to the app, which panics and is recovered by
// chronexis.Middleware, causing exactly one capture. The app's own HTTP
// response (normally a 500) is discarded; only the resulting capture
// matters to these scenarios.
func (a *appHarness) trigger(t *testing.T) {
	t.Helper()
	resp, err := http.Get(a.URL)
	if err == nil {
		resp.Body.Close()
	}
}

func waitForCondition(t *testing.T, cond func() bool, timeout time.Duration, msg string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for condition: %s", msg)
}

// --- Scenario: 429 pause delivers zero calls during the pause window ---

func TestScenario_429Pause_ZeroCallsDuringPause(t *testing.T) {
	srv := mockserver.New(
		mockserver.Response{Status: 429, Headers: map[string]string{"Retry-After": "5"},
			Body: `{"detail":"Rate limit exceeded","limit_type":"minute","retry_after":5}`},
	)
	defer srv.Close()

	drops := &dropRecorder{}
	app := newAppHarness(srv.IngestURL(),
		chronexis.WithWorkers(1),
		chronexis.WithOnDrop(drops.onDrop),
	)
	defer app.Close()
	defer app.svc.Close()

	// First capture: hits the mock, receives 429, sets a 5s pause, and is
	// itself dropped with reason "rate_limited".
	app.trigger(t)
	waitForCondition(t, func() bool { return srv.RequestCount() == 1 }, time.Second, "first request to reach mock server")
	waitForCondition(t, func() bool { return drops.count("rate_limited") == 1 }, time.Second, "first drop recorded")

	// Second capture, made while well inside the 5s pause window: per
	// SDK_SPEC.md section 3.1-3.2, this MUST be dropped without any further
	// HTTP call to the ingest endpoint.
	app.trigger(t)
	waitForCondition(t, func() bool { return drops.count("rate_limited") == 2 }, time.Second, "second drop recorded")

	if got := srv.RequestCount(); got != 1 {
		t.Fatalf("SDK_SPEC.md section 3.1: zero ingest calls MUST happen while paused; mock server received %d requests, want 1 (only the request that triggered the 429)", got)
	}
}

// --- Scenario: sends resume once the pause deadline has passed ---

func TestScenario_ResumesAfterPauseExpiry(t *testing.T) {
	srv := mockserver.New(
		mockserver.Response{Status: 429, Headers: map[string]string{"Retry-After": "1"},
			Body: `{"detail":"Rate limit exceeded","limit_type":"minute","retry_after":1}`},
		mockserver.Response{Status: 202, Body: `{"trace_id":"trace_mock","status":"queued"}`},
	)
	defer srv.Close()

	drops := &dropRecorder{}
	app := newAppHarness(srv.IngestURL(),
		chronexis.WithWorkers(1),
		chronexis.WithOnDrop(drops.onDrop),
	)
	defer app.Close()
	defer app.svc.Close()

	app.trigger(t)
	waitForCondition(t, func() bool { return drops.count("rate_limited") == 1 }, time.Second, "429 pause engaged")

	// Wait out the 1s pause, then capture again. This MUST reach the mock
	// server as a real second request, proving the pause is time-bounded
	// (not a one-way "stop sending forever" latch).
	time.Sleep(1200 * time.Millisecond)
	app.trigger(t)
	waitForCondition(t, func() bool { return srv.RequestCount() == 2 }, time.Second, "second request after pause expiry")

	if drops.count("rate_limited") != 1 {
		t.Fatalf("expected exactly 1 rate_limited drop (the resumed send should succeed, not drop again), got %d", drops.count("rate_limited"))
	}
}

// --- Scenario: missing Retry-After still pauses (never means "no pause") ---

func TestScenario_MissingRetryAfterHeader_StillPauses(t *testing.T) {
	srv := mockserver.New(
		mockserver.Response{Status: 429}, // no Retry-After header, no body
	)
	defer srv.Close()

	drops := &dropRecorder{}
	app := newAppHarness(srv.IngestURL(),
		chronexis.WithWorkers(1),
		chronexis.WithOnDrop(drops.onDrop),
	)
	defer app.Close()
	defer app.svc.Close()

	app.trigger(t)
	waitForCondition(t, func() bool { return drops.count("rate_limited") == 1 }, time.Second, "429 with no Retry-After still recorded as a rate_limited drop")

	// Immediately capture again. SDK_SPEC.md section 3.4: total absence of a
	// usable Retry-After signal MUST still pause (falling back to the
	// default), never be interpreted as "no pause needed". If it were
	// mis-parsed as "don't pause", this second capture would reach the mock
	// server as a real HTTP call right away.
	app.trigger(t)
	waitForCondition(t, func() bool { return drops.count("rate_limited") == 2 }, time.Second, "second drop recorded")

	if got := srv.RequestCount(); got != 1 {
		t.Fatalf("SDK_SPEC.md section 3.4: a missing Retry-After header MUST still result in a pause (default duration); mock server received %d requests, want 1", got)
	}
}

// --- Scenario: buffer overflow drops the newest payload and fires the hook ---

func TestScenario_BufferOverflow_DropsAndFiresHook(t *testing.T) {
	srv := mockserver.New() // never actually reached: workers=0
	defer srv.Close()

	drops := &dropRecorder{}
	app := newAppHarness(srv.IngestURL(),
		chronexis.WithBufferSize(1),
		chronexis.WithWorkers(0), // nothing drains the queue, forcing overflow
		chronexis.WithOnDrop(drops.onDrop),
	)
	defer app.Close()
	defer app.svc.Close()

	app.trigger(t) // fills the size-1 buffer; not a drop
	app.trigger(t) // buffer is full; MUST be dropped as "buffer_full", not block

	if got := drops.count("buffer_full"); got != 1 {
		t.Fatalf("SDK_SPEC.md section 2.2-2.3: buffer overflow MUST drop the newest payload and fire the hook with reason buffer_full; got %d such drops (total drops recorded: %d)", got, drops.total())
	}
	if got := srv.RequestCount(); got != 0 {
		t.Fatalf("expected zero requests to reach the mock server (workers=0, nothing should ever drain the queue), got %d", got)
	}
}

// --- Scenario: Flush() delivers what's buffered before returning ---
//
// This scenario is reproducibly failing against chronexis-go v0.2.0 (~19/20
// local runs), not flaking occasionally: Flush's own implementation
// (chronexis.go) declares itself done as soon as len(s.queue) == 0, and a
// worker's `for payload := range s.queue` decrements that length at the
// moment the value is *received* off the channel -- before sendWithRetry,
// and therefore before any HTTP request is even built, let alone sent. The
// queue is empty (and Flush returns) before delivery has even been
// attempted, not after it completes. Left as a real, expected-to-fail
// assertion per this task's instruction not to weaken tests to pass them;
// see SDK_SPEC.md section 4 for the documented gap.
func TestScenario_FlushDelivers(t *testing.T) {
	srv := mockserver.New(mockserver.Response{Status: 202, Body: `{"trace_id":"trace_mock","status":"queued"}`})
	defer srv.Close()

	app := newAppHarness(srv.IngestURL())
	defer app.Close()
	defer app.svc.Close()

	app.trigger(t)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := app.svc.Flush(ctx); err != nil {
		t.Fatalf("Flush returned error: %v", err)
	}

	if got := srv.RequestCount(); got != 1 {
		t.Fatalf("SDK_SPEC.md section 4: Flush() MUST have delivered the buffered payload before returning; mock server received %d requests, want 1", got)
	}
}

// --- Scenario: a panicking OnDrop callback does not kill the worker ---

func TestScenario_PanickingOnDropCallback_WorkerSurvives(t *testing.T) {
	srv := mockserver.New(
		mockserver.Response{Status: 429, Headers: map[string]string{"Retry-After": "60"}},
	)
	defer srv.Close()

	drops := &dropRecorder{}
	app := newAppHarness(srv.IngestURL(),
		chronexis.WithWorkers(1),
		chronexis.WithOnDrop(func(payload map[string]interface{}, reason string) {
			// Record first, then panic: this both proves the hook fired
			// (SDK_SPEC.md section 2.3) and exercises the panic-safety this
			// scenario is about.
			drops.onDrop(payload, reason)
			panic("boom from a misbehaving OnDrop callback")
		}),
	)
	defer app.Close()
	defer app.svc.Close()

	// Three captures while paused, each individually causing OnDrop to
	// panic. If the panic ever escaped notifyDrop and killed the single
	// worker goroutine, later captures would never be dequeued/dropped and
	// drops.count would stall below 3 (the waitForCondition below would time
	// out) instead of every one of them getting recorded despite each
	// panicking.
	app.trigger(t)
	waitForCondition(t, func() bool { return srv.RequestCount() == 1 }, time.Second, "first (triggering) request reached mock server")

	app.trigger(t)
	app.trigger(t)
	waitForCondition(t, func() bool { return drops.count("rate_limited") == 3 }, time.Second,
		"SDK_SPEC.md section 1.3: worker must survive a panicking OnDrop and keep processing later drops")
}

// --- Scenario (documents a known gap): an OnCapture panic is NOT recovered ---

// TestScenario_OnCapturePanic_KnownGap_NotRecovered documents the gap
// recorded in SDK_SPEC.md section 6: unlike OnDrop, chronexis-go v0.2.0 does
// not wrap OnCapture in a recover(), so a panicking OnCapture callback
// crashes the calling goroutine (and, when reached via CaptureError from
// unguarded application code, the whole process). This is run in a
// subprocess specifically because triggering it in-process would crash this
// entire conformance suite rather than producing one isolated result.
//
// If chronexis-go is ever fixed to recover OnCapture (mirroring notifyDrop),
// this test's expectation must flip to "the subprocess survives" — that
// flip is the signal the gap in SDK_SPEC.md section 6 has been closed.
func TestScenario_OnCapturePanic_KnownGap_NotRecovered(t *testing.T) {
	bin := buildPanicHelper(t)

	cmd := exec.Command(bin)
	out, err := cmd.CombinedOutput()

	if err == nil {
		t.Fatalf("expected panichelper to crash, documenting chronexis-go v0.2.0's known OnCapture panic-safety gap "+
			"(SDK_SPEC.md section 6) — instead it exited cleanly. If OnCapture is now recovered, update SDK_SPEC.md "+
			"section 6 and flip this test to assert survival. Output:\n%s", out)
	}
	if !strings.Contains(string(out), "onCapture callback panic") {
		t.Fatalf("panichelper exited with %v as expected, but without the expected panic message — investigate before "+
			"treating this as confirmation of the known gap. Output:\n%s", err, out)
	}
	t.Logf("confirmed known gap (SDK_SPEC.md section 6): an OnCapture panic crashed the process instead of being recovered. Subprocess output:\n%s", out)
}

func buildPanicHelper(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	bin := filepath.Join(dir, "panichelper")
	cmd := exec.Command("go", "build", "-o", bin, "github.com/Alraies97/chronexis-go/conformance/panichelper")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("failed to build panichelper: %v\n%s", err, out)
	}
	return bin
}
