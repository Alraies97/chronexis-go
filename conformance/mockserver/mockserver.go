// Package mockserver is a small, scriptable mock of the Chronexis ingest
// endpoint (POST /v1/traces), described by ../../PROTOCOL.md. It exists so
// the conformance suite can drive a real SDK against real HTTP responses
// (real headers, real status codes, real timing) instead of a language's
// internal HTTP-client mock — this is the "small HTTP harness" any SDK,
// in any language, can point itself at to run the same scenarios.
package mockserver

import (
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"time"
)

// Response is one scripted HTTP response.
type Response struct {
	Status  int
	Headers map[string]string
	Body    string
}

// Request is a captured inbound request, recorded before the scripted
// response is written, so a scenario can assert on exactly what the SDK
// sent and exactly when.
type Request struct {
	Time    time.Time
	Headers http.Header
	Body    []byte
}

// Server is a scriptable mock ingest server. Each request consumes the next
// entry in the script, in order; once the script is exhausted, the last
// entry repeats for every subsequent request. An empty script answers every
// request with 202 Accepted, matching PROTOCOL.md's success response.
type Server struct {
	*httptest.Server

	mu       sync.Mutex
	script   []Response
	requests []Request
}

// New starts a mock server bound to an OS-assigned local port and begins
// serving immediately. Callers must Close() it (via the embedded
// *httptest.Server) when done.
func New(script ...Response) *Server {
	s := &Server{script: script}
	s.Server = httptest.NewServer(http.HandlerFunc(s.handle))
	return s
}

// IngestURL returns the full POST /v1/traces URL for this server, the value
// an SDK under test should be configured to send traces to.
func (s *Server) IngestURL() string {
	return s.URL + "/v1/traces"
}

func (s *Server) handle(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)

	s.mu.Lock()
	s.requests = append(s.requests, Request{
		Time:    time.Now(),
		Headers: r.Header.Clone(),
		Body:    body,
	})

	resp := Response{Status: http.StatusAccepted, Body: `{"trace_id":"trace_mock","status":"queued"}`}
	if len(s.script) > 0 {
		idx := len(s.requests) - 1
		if idx >= len(s.script) {
			idx = len(s.script) - 1
		}
		resp = s.script[idx]
	}
	s.mu.Unlock()

	for k, v := range resp.Headers {
		w.Header().Set(k, v)
	}
	status := resp.Status
	if status == 0 {
		status = http.StatusAccepted
	}
	w.WriteHeader(status)
	if resp.Body != "" {
		_, _ = w.Write([]byte(resp.Body))
	}
}

// RequestCount returns the number of requests received so far.
func (s *Server) RequestCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.requests)
}

// Requests returns a snapshot copy of every request received so far, in
// arrival order.
func (s *Server) Requests() []Request {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Request, len(s.requests))
	copy(out, s.requests)
	return out
}
