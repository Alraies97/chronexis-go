package chronexis

import (
	"testing"
	"time"
)

// TestOnCapturePanicDoesNotEscapeAndSubsequentCapturesStillWork reproduces
// (and, once fixed, guards against regressing) the bug tracked as
// chronexis-go issue #3: a panicking OnCapture callback is not recovered,
// unlike OnDrop's notifyDrop. On the unfixed code, capture() calls
// s.onCapture(payload) directly with no recover(), so the panic propagates
// straight out of capture() to whatever called it (CaptureError's caller,
// or -- one frame further out -- Middleware's own already-fired recover()).
func TestOnCapturePanicDoesNotEscapeAndSubsequentCapturesStillWork(t *testing.T) {
	mock := &mockDoer{responses: []mockResponse{{status: 200}}}
	s := New("test-key", "http://example.invalid/v1/traces",
		WithHTTPClient(mock),
		WithOnCapture(func(payload map[string]interface{}) {
			panic("boom from a misbehaving OnCapture callback")
		}),
	)
	defer s.Close()

	// capture() is called directly (white-box, package chronexis) so a
	// panic escaping it is caught right here rather than crashing the whole
	// test binary -- this is how "does a panic escape this function" is
	// meant to be tested from outside.
	captureRecovering := func(payload map[string]interface{}) (panicked bool) {
		defer func() {
			if r := recover(); r != nil {
				panicked = true
			}
		}()
		s.capture(payload)
		return false
	}

	if captureRecovering(map[string]interface{}{"i": 1}) {
		t.Fatal("OnCapture panic escaped capture() on the first call -- it must be recovered internally, the same way OnDrop panics already are via notifyDrop")
	}
	if captureRecovering(map[string]interface{}{"i": 2}) {
		t.Fatal("OnCapture panic escaped capture() on the second call -- a panic on one capture must not affect the next")
	}

	waitForCalls(t, mock, 2, 500*time.Millisecond)
	if mock.callCount() != 2 {
		t.Fatalf("expected both captures to still be enqueued and sent despite a panicking OnCapture, callCount = %d, want 2", mock.callCount())
	}
}
