package chronexis

import (
	"context"
	"testing"
	"time"
)

// TestFlushWaitsForActualDeliveryNotJustQueueDrain reproduces (and, once
// fixed, guards against regressing) the bug tracked as chronexis-go issue
// #4: Flush's completion signal is `len(s.queue) == 0`, which goes false
// the instant a worker *dequeues* a payload -- before sendWithRetry (and
// therefore the HTTP request) has even started. Flush can therefore return
// success before delivery has actually happened. This does not reproduce on
// every single run against the unfixed code (it's a scheduling race, and
// mockDoer.Do returns instantly with no real network latency to widen the
// window), so this test is run with -count=N in verification, not relied on
// as a single deterministic assertion.
func TestFlushWaitsForActualDeliveryNotJustQueueDrain(t *testing.T) {
	mock := &mockDoer{responses: []mockResponse{{status: 200}}}
	s := New("test-key", "http://example.invalid/v1/traces",
		WithHTTPClient(mock),
	)
	defer s.Close()

	s.capture(map[string]interface{}{"i": 1})

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := s.Flush(ctx); err != nil {
		t.Fatalf("Flush returned error: %v", err)
	}

	if got := mock.callCount(); got != 1 {
		t.Fatalf("Flush returned before the payload was actually delivered: callCount = %d, want 1", got)
	}
}

// TestFlushWaitsThroughRetries is a second angle on the same fix: with a
// payload that fails once and succeeds on retry (a real, slower round trip
// through sendWithRetry's backoff loop), Flush must still not return before
// that whole sequence -- including the sleep between attempts -- completes.
// This is much harder to pass by accident than the instant-success case
// above, since the retry delay makes the "queue looks empty but nothing was
// really sent yet" window last much longer.
func TestFlushWaitsThroughRetries(t *testing.T) {
	mock := &mockDoer{responses: []mockResponse{
		{status: 500},
		{status: 200},
	}}
	s := New("test-key", "http://example.invalid/v1/traces",
		WithHTTPClient(mock),
		WithMaxRetries(2),
		WithBaseRetryDelay(100*time.Millisecond),
	)
	defer s.Close()

	s.capture(map[string]interface{}{"i": 1})

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := s.Flush(ctx); err != nil {
		t.Fatalf("Flush returned error: %v", err)
	}

	if got := mock.callCount(); got != 2 {
		t.Fatalf("Flush returned before the retry sequence finished: callCount = %d, want 2 (1 failure + 1 success)", got)
	}
}
