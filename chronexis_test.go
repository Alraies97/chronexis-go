package chronexis

import (
	"context"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type mockDoer struct {
	mu        sync.Mutex
	calls     int32
	responses []mockResponse
}

type mockResponse struct {
	status  int
	err     error
	headers map[string]string
	body    string
}

func (m *mockDoer) Do(req *http.Request) (*http.Response, error) {
	n := atomic.AddInt32(&m.calls, 1)
	m.mu.Lock()
	defer m.mu.Unlock()

	idx := int(n) - 1
	if idx >= len(m.responses) {
		idx = len(m.responses) - 1
	}
	r := m.responses[idx]
	if r.err != nil {
		return nil, r.err
	}
	header := make(http.Header)
	for k, v := range r.headers {
		header.Set(k, v)
	}
	return &http.Response{
		StatusCode: r.status,
		Header:     header,
		Body:       io.NopCloser(strings.NewReader(r.body)),
	}, nil
}

func (m *mockDoer) callCount() int {
	return int(atomic.LoadInt32(&m.calls))
}

func TestSendSucceedsOnFirstAttempt(t *testing.T) {
	mock := &mockDoer{responses: []mockResponse{{status: 200}}}
	s := New("test-key", "http://example.invalid/v1/traces",
		WithHTTPClient(mock),
		WithMaxRetries(3),
		WithBaseRetryDelay(1*time.Millisecond),
	)
	defer s.Close()

	s.capture(map[string]interface{}{"error": "boom"})

	waitForCalls(t, mock, 1, 500*time.Millisecond)
	if mock.callCount() != 1 {
		t.Fatalf("expected 1 call, got %d", mock.callCount())
	}
}

func TestSendRetriesOnFailureThenSucceeds(t *testing.T) {
	mock := &mockDoer{responses: []mockResponse{
		{status: 500},
		{status: 200},
	}}
	s := New("test-key", "http://example.invalid/v1/traces",
		WithHTTPClient(mock),
		WithMaxRetries(3),
		WithBaseRetryDelay(1*time.Millisecond),
	)
	defer s.Close()

	s.capture(map[string]interface{}{"error": "boom"})

	waitForCalls(t, mock, 2, 500*time.Millisecond)
	if mock.callCount() != 2 {
		t.Fatalf("expected 2 calls (1 fail + 1 success), got %d", mock.callCount())
	}
}

func TestSendGivesUpAfterMaxRetries(t *testing.T) {
	mock := &mockDoer{responses: []mockResponse{
		{status: 500}, {status: 500}, {status: 500},
	}}
	s := New("test-key", "http://example.invalid/v1/traces",
		WithHTTPClient(mock),
		WithMaxRetries(3),
		WithBaseRetryDelay(1*time.Millisecond),
	)
	defer s.Close()

	s.capture(map[string]interface{}{"error": "boom"})

	waitForCalls(t, mock, 3, 500*time.Millisecond)
	if mock.callCount() != 3 {
		t.Fatalf("expected exactly 3 attempts, got %d", mock.callCount())
	}
}

func TestBufferFullDropsWithoutBlocking(t *testing.T) {
	mock := &mockDoer{responses: []mockResponse{{status: 200}}}
	var droppedReason atomic.Value // string

	s := New("test-key", "http://example.invalid/v1/traces",
		WithHTTPClient(mock),
		WithBufferSize(1),
		WithWorkers(0),
		WithOnDrop(func(payload map[string]interface{}, reason string) {
			droppedReason.Store(reason)
		}),
	)
	defer func() {

	}()

	s.capture(map[string]interface{}{"i": 1})
	done := make(chan struct{})
	go func() {
		s.capture(map[string]interface{}{"i": 2})
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("capture blocked on a full buffer instead of dropping")
	}

	if got, _ := droppedReason.Load().(string); got != "buffer_full" {
		t.Fatalf("OnDrop reason = %q, want %q", got, "buffer_full")
	}
}

func TestOnCaptureCalledIndependentlyOfSend(t *testing.T) {
	mock := &mockDoer{responses: []mockResponse{{status: 500}}}
	var captured atomic.Bool

	s := New("test-key", "http://example.invalid/v1/traces",
		WithHTTPClient(mock),
		WithMaxRetries(1),
		WithBaseRetryDelay(1*time.Millisecond),
		WithOnCapture(func(payload map[string]interface{}) {
			captured.Store(true)
		}),
	)
	defer s.Close()

	s.capture(map[string]interface{}{"error": "boom"})

	deadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) {
		if captured.Load() {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if !captured.Load() {
		t.Fatal("OnCapture was not called even though send failed (it should fire regardless of send outcome)")
	}
}

func TestFlushReturnsOnceQueueDrains(t *testing.T) {
	mock := &mockDoer{responses: []mockResponse{{status: 200}}}
	s := New("test-key", "http://example.invalid/v1/traces",
		WithHTTPClient(mock),
		WithBaseRetryDelay(1*time.Millisecond),
	)
	defer s.Close()

	s.capture(map[string]interface{}{"error": "boom"})

	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()
	if err := s.Flush(ctx); err != nil {
		t.Fatalf("Flush returned error: %v", err)
	}
}

func waitForCalls(t *testing.T, mock *mockDoer, want int, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if mock.callCount() >= want {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %d calls, got %d", want, mock.callCount())
}
