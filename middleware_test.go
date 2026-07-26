package chronexis

import (
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

func TestMiddlewareRecoversPanicAndReturns500(t *testing.T) {
	mock := &mockDoer{responses: []mockResponse{{status: 200}}}

	handler := Middleware("test-key", "http://example.invalid/v1/traces",
		WithHTTPClient(mock),
		WithBaseRetryDelay(1*time.Millisecond),
	)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		panic("simulated crash")
	}))

	req := httptest.NewRequest(http.MethodGet, "/crash-me", nil)
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("expected 500, got %d", rec.Code)
	}
}

func TestMiddlewareCapturesPathMethodAndStack(t *testing.T) {
	mock := &mockDoer{responses: []mockResponse{{status: 200}}}
	var gotPath, gotMethod string
	var gotStack bool

	handler := Middleware("test-key", "http://example.invalid/v1/traces",
		WithHTTPClient(mock),
		WithBaseRetryDelay(1*time.Millisecond),
		WithOnCapture(func(payload map[string]interface{}) {
			gotPath, _ = payload["path"].(string)
			gotMethod, _ = payload["method"].(string)
			_, hasStack := payload["stack"]
			gotStack = hasStack
		}),
	)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		panic("boom")
	}))

	req := httptest.NewRequest(http.MethodPost, "/api/widgets", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if gotPath != "/api/widgets" {
		t.Errorf("expected path /api/widgets, got %q", gotPath)
	}
	if gotMethod != http.MethodPost {
		t.Errorf("expected method POST, got %q", gotMethod)
	}
	if !gotStack {
		t.Error("expected stack trace field to be present in payload")
	}
}

func TestMiddlewareDoesNotInterfereWithNonPanickingRequests(t *testing.T) {
	var called int32
	handler := Middleware("test-key", "http://example.invalid/v1/traces")(
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			atomic.AddInt32(&called, 1)
			w.WriteHeader(http.StatusOK)
		}),
	)

	req := httptest.NewRequest(http.MethodGet, "/healthy", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 for non-panicking request, got %d", rec.Code)
	}
	if atomic.LoadInt32(&called) != 1 {
		t.Fatal("expected the wrapped handler to be called exactly once")
	}
}
