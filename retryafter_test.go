package chronexis

import (
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestSend429DoesNotRetryAndDropsWithReason(t *testing.T) {
	mock := &mockDoer{responses: []mockResponse{
		{status: http.StatusTooManyRequests, headers: map[string]string{"Retry-After": "1"}},
	}}
	var gotReason atomic.Value // string

	s := New("test-key", "http://example.invalid/v1/traces",
		WithHTTPClient(mock),
		WithMaxRetries(3),
		WithBaseRetryDelay(1*time.Millisecond),
		WithOnDrop(func(payload map[string]interface{}, reason string) {
			gotReason.Store(reason)
		}),
	)
	defer s.Close()

	s.capture(map[string]interface{}{"error": "boom"})

	waitForCalls(t, mock, 1, 500*time.Millisecond)
	// Give the worker a moment to finish processing (drop happens right
	// after the single HTTP call, no sleep in between).
	deadline := time.Now().Add(200 * time.Millisecond)
	for time.Now().Before(deadline) {
		if gotReason.Load() != nil {
			break
		}
		time.Sleep(2 * time.Millisecond)
	}

	if mock.callCount() != 1 {
		t.Fatalf("expected exactly 1 call (429 must not be retried), got %d", mock.callCount())
	}
	if got, _ := gotReason.Load().(string); got != "rate_limited" {
		t.Fatalf("OnDrop reason = %q, want %q", got, "rate_limited")
	}
}

func TestSend429PausesSubsequentSendsUntilDeadline(t *testing.T) {
	mock := &mockDoer{responses: []mockResponse{
		{status: http.StatusTooManyRequests, headers: map[string]string{"Retry-After": "60"}},
	}}
	var drops int32

	s := New("test-key", "http://example.invalid/v1/traces",
		WithHTTPClient(mock),
		WithBaseRetryDelay(1*time.Millisecond),
		WithOnDrop(func(payload map[string]interface{}, reason string) {
			if reason == "rate_limited" {
				atomic.AddInt32(&drops, 1)
			}
		}),
	)
	defer s.Close()

	s.capture(map[string]interface{}{"i": 1})
	waitForCalls(t, mock, 1, 500*time.Millisecond)
	waitForCondition(t, func() bool { return atomic.LoadInt32(&drops) == 1 }, 500*time.Millisecond)

	// While still paused (Retry-After: 60), a second payload must be
	// dropped instantly with no additional HTTP call.
	s.capture(map[string]interface{}{"i": 2})
	waitForCondition(t, func() bool { return atomic.LoadInt32(&drops) == 2 }, 500*time.Millisecond)

	if mock.callCount() != 1 {
		t.Fatalf("expected no HTTP call while paused, callCount = %d", mock.callCount())
	}
}

func TestSendResumesAfterPauseDeadlinePasses(t *testing.T) {
	mock := &mockDoer{responses: []mockResponse{{status: 200}}}
	s := New("test-key", "http://example.invalid/v1/traces",
		WithHTTPClient(mock),
		WithBaseRetryDelay(1*time.Millisecond),
	)
	defer s.Close()

	// Directly set an already-expired pause deadline (white-box: this test
	// lives in package chronexis) rather than waiting out a real 60s pause.
	s.pausedUntil.Store(time.Now().Add(-1 * time.Second).UnixNano())

	s.capture(map[string]interface{}{"error": "boom"})
	waitForCalls(t, mock, 1, 500*time.Millisecond)

	if mock.callCount() != 1 {
		t.Fatalf("expected the send to go through once the pause deadline has passed, callCount = %d", mock.callCount())
	}
}

func TestParseRetryAfter_MissingHeader_DefaultsTo60s(t *testing.T) {
	resp := &http.Response{
		StatusCode: http.StatusTooManyRequests,
		Header:     make(http.Header),
		Body:       http.NoBody,
	}
	if d := parseRetryAfter(resp); d != defaultRetryAfter {
		t.Fatalf("parseRetryAfter with no header = %v, want %v", d, defaultRetryAfter)
	}
}

func TestParseRetryAfter_GarbageValues_DefaultTo60s(t *testing.T) {
	for _, v := range []string{"soon", "-5", "999999"} {
		t.Run(v, func(t *testing.T) {
			mock := &mockDoer{responses: []mockResponse{
				{status: http.StatusTooManyRequests, headers: map[string]string{"Retry-After": v}},
			}}
			s := New("test-key", "http://example.invalid/v1/traces", WithHTTPClient(mock))
			defer s.Close()

			result := s.attemptSend([]byte(`{}`))
			if !result.rateLimited {
				t.Fatalf("expected rateLimited=true for status 429, got %+v", result)
			}
			if result.retryAfter != defaultRetryAfter {
				t.Fatalf("Retry-After %q parsed to %v, want default %v", v, result.retryAfter, defaultRetryAfter)
			}
		})
	}
}

// PROTOCOL.md's limit_type "day" 429 carries the seconds until UTC
// midnight, so its Retry-After approaches 24h right after a reset. The
// ceiling was 1 hour, which rejected those for all but the last hour of the
// day and fell back to defaultRetryAfter -- pausing 60s when the server had
// said "not for another 20 hours".
func TestParseRetryAfter_DayLimit_IsHonoredNotRejected(t *testing.T) {
	for _, tc := range []struct {
		name string
		secs int
		want time.Duration
	}{
		{"twenty hours", 72000, 72000 * time.Second},
		{"just under the ceiling", 86399, 86399 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := &mockDoer{responses: []mockResponse{
				{status: http.StatusTooManyRequests, headers: map[string]string{
					"Retry-After": strconv.Itoa(tc.secs),
				}},
			}}
			s := New("test-key", "http://example.invalid/v1/traces", WithHTTPClient(mock))
			defer s.Close()

			result := s.attemptSend([]byte(`{}`))
			if !result.rateLimited {
				t.Fatalf("expected rateLimited=true, got %+v", result)
			}
			if result.retryAfter != tc.want {
				t.Fatalf("Retry-After %d parsed to %v, want %v", tc.secs, result.retryAfter, tc.want)
			}
		})
	}
}

// Raising the ceiling must not mean believing anything: a value past it is
// still skipped rather than clamped, so the default applies.
func TestParseRetryAfter_PastCeiling_StillRejected(t *testing.T) {
	mock := &mockDoer{responses: []mockResponse{
		{status: http.StatusTooManyRequests, headers: map[string]string{
			"Retry-After": strconv.Itoa(int(maxRetryAfter/time.Second) + 1),
		}},
	}}
	s := New("test-key", "http://example.invalid/v1/traces", WithHTTPClient(mock))
	defer s.Close()

	result := s.attemptSend([]byte(`{}`))
	if result.retryAfter != defaultRetryAfter {
		t.Fatalf("over-ceiling Retry-After parsed to %v, want default %v", result.retryAfter, defaultRetryAfter)
	}
}

// The ceiling is a property of the protocol, not an arbitrary number: it has
// to cover a full day so no legitimate day-limit value is ever rejected.
func TestMaxRetryAfterCoversAFullDay(t *testing.T) {
	if maxRetryAfter < 24*time.Hour {
		t.Fatalf("maxRetryAfter = %v, too small for a limit_type=\"day\" 429, whose Retry-After runs to UTC midnight (up to 24h)", maxRetryAfter)
	}
}

func TestParseRetryAfter_HTTPDate_ParsedCorrectly(t *testing.T) {
	future := time.Now().Add(30 * time.Second)
	mock := &mockDoer{responses: []mockResponse{
		{status: http.StatusTooManyRequests, headers: map[string]string{
			"Retry-After": future.UTC().Format(http.TimeFormat),
		}},
	}}
	s := New("test-key", "http://example.invalid/v1/traces", WithHTTPClient(mock))
	defer s.Close()

	result := s.attemptSend([]byte(`{}`))
	if !result.rateLimited {
		t.Fatalf("expected rateLimited=true, got %+v", result)
	}
	// http.TimeFormat has second-level precision, so allow a couple of
	// seconds of slack in either direction rather than an exact match.
	if result.retryAfter < 27*time.Second || result.retryAfter > 30*time.Second {
		t.Fatalf("HTTP-date Retry-After parsed to %v, want ~30s", result.retryAfter)
	}
}

func TestParseRetryAfter_JSONBodyFallback(t *testing.T) {
	mock := &mockDoer{responses: []mockResponse{
		{status: http.StatusTooManyRequests, body: `{"detail":"Rate limit exceeded","limit_type":"minute","retry_after":42}`},
	}}
	s := New("test-key", "http://example.invalid/v1/traces", WithHTTPClient(mock))
	defer s.Close()

	result := s.attemptSend([]byte(`{}`))
	if !result.rateLimited {
		t.Fatalf("expected rateLimited=true, got %+v", result)
	}
	if result.retryAfter != 42*time.Second {
		t.Fatalf("JSON body retry_after parsed to %v, want 42s", result.retryAfter)
	}
}

func TestExtendPause_ConcurrentCalls_LongerPauseWinsNeverShortens(t *testing.T) {
	s := New("test-key", "http://example.invalid/v1/traces", WithHTTPClient(&mockDoer{responses: []mockResponse{{status: 200}}}))
	defer s.Close()

	var wg sync.WaitGroup
	durations := []time.Duration{5 * time.Second, 60 * time.Second, 1 * time.Second, 30 * time.Second}
	for _, d := range durations {
		wg.Add(1)
		go func(d time.Duration) {
			defer wg.Done()
			s.extendPause(d)
		}(d)
	}
	wg.Wait()

	got := time.Unix(0, s.pausedUntil.Load())
	wantMin := time.Now().Add(59 * time.Second) // the 60s call, with slack
	if got.Before(wantMin) {
		t.Fatalf("pausedUntil = %v, want at least %v (the longest of the concurrent extendPause calls must win)", got, wantMin)
	}
}

func TestOnDropPanicDoesNotKillWorker(t *testing.T) {
	mock := &mockDoer{responses: []mockResponse{
		{status: http.StatusTooManyRequests, headers: map[string]string{"Retry-After": "60"}},
	}}

	s := New("test-key", "http://example.invalid/v1/traces",
		WithHTTPClient(mock),
		WithWorkers(1),
		WithOnDrop(func(payload map[string]interface{}, reason string) {
			panic("boom from a misbehaving OnDrop callback")
		}),
	)
	defer s.Close()

	// First send triggers the 429, pauses, and panics inside OnDrop.
	s.capture(map[string]interface{}{"i": 1})
	waitForCalls(t, mock, 1, 500*time.Millisecond)

	// If the panic had killed the worker, this second payload (dropped
	// immediately because still paused, also panicking in OnDrop) would
	// never be processed and the queue would back up. Directly clear the
	// pause afterwards and confirm a normal send still goes through,
	// proving the worker goroutine survived both panics.
	s.capture(map[string]interface{}{"i": 2})
	waitForCondition(t, func() bool { return len(s.queue) == 0 }, 500*time.Millisecond)

	s.pausedUntil.Store(0)
	mock.mu.Lock()
	mock.responses = []mockResponse{{status: 200}}
	mock.mu.Unlock()

	s.capture(map[string]interface{}{"i": 3})
	waitForCalls(t, mock, 2, 500*time.Millisecond)
}

func waitForCondition(t *testing.T, cond func() bool, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("timed out waiting for condition")
}
