package chronexis

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

const Version = "0.2.2"

type HTTPDoer interface {
	Do(req *http.Request) (*http.Response, error)
}

type OnCaptureFunc func(payload map[string]interface{})

// OnDropFunc is called whenever a captured payload is dropped instead of
// delivered — either the send buffer was full ("buffer_full"), or the
// service is paused after a 429 response ("rate_limited"). It runs on a
// worker goroutine; a panic inside fn is recovered so a misbehaving
// callback can never kill a worker.
type OnDropFunc func(payload map[string]interface{}, reason string)

type Service struct {
	apiKey     string
	ingestURL  string
	httpClient HTTPDoer
	maxRetries int
	baseDelay  time.Duration
	onCapture  OnCaptureFunc
	onDrop     OnDropFunc

	// pausedUntil is a unix-nano deadline: while time.Now() is before it,
	// sends are paused (see extendPause/paused). Set on every 429 response.
	pausedUntil atomic.Int64
	// rateLimitDrops counts payloads dropped because of an active pause,
	// used to log a single aggregate line from Close/Flush rather than one
	// line per dropped payload.
	rateLimitDrops atomic.Int64

	// accepted counts payloads successfully enqueued (capture(), on the
	// s.queue <- payload branch only -- a buffer_full drop never increments
	// this, since it never entered the queue to begin with). completed
	// counts payloads whose processing has fully finished, one way or
	// another: delivered, permanently dropped as rate-limited, or retries
	// exhausted (see sendWithRetry's top-level defer). Flush waits for
	// completed to catch up to the accepted count it saw at call time --
	// this is the actual delivery-or-resolution signal, unlike queue
	// length, which drops to zero the instant a worker *dequeues* an item,
	// before sendWithRetry (and therefore any HTTP request) has even run.
	accepted  atomic.Int64
	completed atomic.Int64

	queue   chan map[string]interface{}
	workers int
	wg      sync.WaitGroup

	closeOnce sync.Once
}

type Option func(*Service)

func WithTimeout(d time.Duration) Option {
	return func(s *Service) {
		if c, ok := s.httpClient.(*http.Client); ok {
			c.Timeout = d
		}
	}
}

func WithHTTPClient(c HTTPDoer) Option {
	return func(s *Service) { s.httpClient = c }
}

func WithMaxRetries(n int) Option {
	return func(s *Service) { s.maxRetries = n }
}

func WithBaseRetryDelay(d time.Duration) Option {
	return func(s *Service) { s.baseDelay = d }
}

func WithOnCapture(fn OnCaptureFunc) Option {
	return func(s *Service) { s.onCapture = fn }
}

func WithOnDrop(fn OnDropFunc) Option {
	return func(s *Service) { s.onDrop = fn }
}

func WithBufferSize(n int) Option {
	return func(s *Service) {
		s.queue = make(chan map[string]interface{}, n)
	}
}

func WithWorkers(n int) Option {
	return func(s *Service) { s.workers = n }
}

func New(apiKey, ingestURL string, opts ...Option) *Service {
	s := &Service{
		apiKey:     apiKey,
		ingestURL:  ingestURL,
		httpClient: &http.Client{Timeout: 5 * time.Second},
		maxRetries: 2,
		baseDelay:  250 * time.Millisecond,
		workers:    4,
	}
	for _, opt := range opts {
		opt(s)
	}
	if s.queue == nil {
		s.queue = make(chan map[string]interface{}, 256)
	}

	for i := 0; i < s.workers; i++ {
		s.wg.Add(1)
		go s.worker()
	}
	return s
}

func (s *Service) worker() {
	defer s.wg.Done()
	for payload := range s.queue {
		s.sendWithRetry(payload)
	}
}

func (s *Service) capture(payload map[string]interface{}) {
	s.notifyCapture(payload)
	select {
	case s.queue <- payload:
		s.accepted.Add(1)
	default:
		log.Printf("chronexis: send buffer full, dropping crash report (path=%v)", payload["path"])
		s.notifyDrop(payload, "buffer_full")
	}
}

// recoverCallback runs fn, recovering and logging any panic that escapes it
// instead of letting it propagate. Both user-supplied hooks (OnCapture,
// OnDrop) are foreign code by contract and must never be able to crash the
// goroutine that invokes them -- OnDrop always runs on a worker goroutine;
// OnCapture runs on whatever goroutine called capture() (a worker never
// calls it), which for Middleware is inside its own already-fired
// recover(), and for CaptureError is the caller's own goroutine directly.
func recoverCallback(name string, fn func()) {
	defer func() {
		if r := recover(); r != nil {
			log.Printf("chronexis: %s callback panicked: %v", name, r)
		}
	}()
	fn()
}

// notifyCapture invokes onCapture, if set, panic-safely. Fires regardless
// of what happens to the payload afterward (buffered, dropped, eventually
// sent) -- that contract is unchanged by the panic recovery here.
func (s *Service) notifyCapture(payload map[string]interface{}) {
	if s.onCapture == nil {
		return
	}
	recoverCallback("onCapture", func() { s.onCapture(payload) })
}

// notifyDrop invokes onDrop, if set, panic-safely. Must never be called
// while holding a lock.
func (s *Service) notifyDrop(payload map[string]interface{}, reason string) {
	if s.onDrop == nil {
		return
	}
	recoverCallback(fmt.Sprintf("onDrop (reason=%s)", reason), func() { s.onDrop(payload, reason) })
}

// paused reports whether sends are currently paused because of a prior 429.
func (s *Service) paused() bool {
	return time.Now().UnixNano() < s.pausedUntil.Load()
}

// extendPause sets pausedUntil to now+d, unless a longer pause is already
// in effect. Implemented as a compare-and-swap loop (not a single CAS
// attempt) so a concurrent extension from another worker can never be lost
// to a lost race, which would silently shorten the pause.
func (s *Service) extendPause(d time.Duration) {
	deadline := time.Now().Add(d).UnixNano()
	for {
		cur := s.pausedUntil.Load()
		if deadline <= cur {
			return
		}
		if s.pausedUntil.CompareAndSwap(cur, deadline) {
			return
		}
	}
}

func (s *Service) sendWithRetry(payload map[string]interface{}) {
	// Marks this payload as fully resolved -- delivered, permanently
	// dropped as rate-limited, or retries exhausted -- on every return path
	// via defer, so Flush's completion count (see accepted/completed above)
	// is accurate regardless of which path is taken.
	defer s.completed.Add(1)

	if s.paused() {
		s.rateLimitDrops.Add(1)
		s.notifyDrop(payload, "rate_limited")
		return
	}

	body, err := json.Marshal(payload)
	if err != nil {
		log.Printf("chronexis: failed to marshal payload: %v", err)
		return
	}

	var lastErr error
	delay := s.baseDelay
	for attempt := 0; attempt < s.maxRetries; attempt++ {
		if attempt > 0 {
			time.Sleep(delay)
			delay *= 2
		}
		result := s.attemptSend(body)
		if result.ok {
			return
		}
		if result.rateLimited {
			// A 429 is never retried in place — the request that just
			// happened is exactly what the server told us to stop doing.
			// Instead we pause future sends until Retry-After elapses and
			// drop this payload now.
			s.extendPause(result.retryAfter)
			s.rateLimitDrops.Add(1)
			s.notifyDrop(payload, "rate_limited")
			return
		}
		lastErr = result.err
	}
	log.Printf("chronexis: failed to report trace after retry: %v", lastErr)
}

type sendResult struct {
	ok          bool
	rateLimited bool
	retryAfter  time.Duration
	err         error
}

func (s *Service) attemptSend(body []byte) sendResult {
	req, err := http.NewRequest(http.MethodPost, s.ingestURL, bytes.NewReader(body))
	if err != nil {
		return sendResult{err: fmt.Errorf("failed to build request: %w", err)}
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-API-Key", s.apiKey)
	req.Header.Set("User-Agent", fmt.Sprintf("chronexis-go/%s", Version))

	resp, err := s.httpClient.Do(req)
	if err != nil {
		return sendResult{err: err}
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return sendResult{ok: true}
	}

	if resp.StatusCode == http.StatusTooManyRequests {
		return sendResult{rateLimited: true, retryAfter: parseRetryAfter(resp)}
	}

	return sendResult{err: fmt.Errorf("ingestion API returned status %d", resp.StatusCode)}
}

const (
	// defaultRetryAfter is used whenever a 429's Retry-After can't be
	// determined at all. It matches the server's minute window rather than
	// some shorter arbitrary value: pausing for less than the window just
	// means hitting the same still-active window again before it rolls
	// over, which is the exact amplification behavior this fix exists to
	// eliminate, just at a lower rate.
	defaultRetryAfter = 60 * time.Second
	// maxRetryAfter rejects implausible values (including ones a server bug
	// could produce) so a malformed but "valid-looking" header can't pause
	// the service for an unreasonable amount of time.
	//
	// Sized to the longest pause the documented protocol actually asks for.
	// PROTOCOL.md defines two 429 shapes: limit_type "minute", whose
	// Retry-After runs to the top of the next minute, and limit_type "day",
	// whose Retry-After runs to UTC midnight -- approaching 24h just after a
	// reset. This was 1 hour, which rejected every day-limit 429 for all but
	// the last hour of the day, falling back to defaultRetryAfter. Pausing
	// 60s when the server said "not for another 20 hours" resumes into a
	// window that has not reset, which is the amplification this whole
	// mechanism exists to prevent, just at a lower rate.
	maxRetryAfter = 24 * time.Hour
)

// parseRetryAfter determines how long to pause after a 429, trying in
// order: (a) Retry-After as integer seconds, (b) Retry-After as an
// HTTP-date (RFC 7231) — the form a fronting proxy (nginx/Cloudflare/an
// ALB) emits, which won't match our server's integer-seconds or JSON body
// conventions, (c) the response body's retry_after JSON field, (d)
// defaultRetryAfter. Any candidate that's negative, zero, or larger than
// maxRetryAfter is treated as untrustworthy and skipped, not just clamped,
// since a garbage/absurd value is as good as no signal at all.
func parseRetryAfter(resp *http.Response) time.Duration {
	if v := resp.Header.Get("Retry-After"); v != "" {
		if secs, err := strconv.Atoi(v); err == nil {
			if d := time.Duration(secs) * time.Second; validRetryAfter(d) {
				return d
			}
		}
		if t, err := time.Parse(http.TimeFormat, v); err == nil {
			if d := time.Until(t); validRetryAfter(d) {
				return d
			}
		}
	}

	var body struct {
		RetryAfter int `json:"retry_after"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err == nil {
		if d := time.Duration(body.RetryAfter) * time.Second; validRetryAfter(d) {
			return d
		}
	}

	return defaultRetryAfter
}

func validRetryAfter(d time.Duration) bool {
	return d > 0 && d <= maxRetryAfter
}

// Flush blocks until every payload accepted before this call was resolved
// -- delivered, permanently dropped (buffer full at capture time, or
// rate-limited), or failed after exhausting retries -- or until ctx is
// done. It snapshots the accepted count at call time, so payloads captured
// concurrently with or after the call are not waited on; that's what makes
// "before this call" well-defined for concurrent callers.
//
// If the service is currently paused after a 429, payloads dequeued during
// the call drain immediately as drops rather than being sent — Flush does
// not wait out the pause, it only waits for that drop itself to be
// recorded as resolved, which happens essentially immediately (no sleep on
// that path). A caller that needs an actual pause to clear before exiting
// should check separately rather than relying on Flush for that.
//
// The number of payloads dropped as rate-limited during the call is logged
// once as a single aggregate line, not once per payload.
func (s *Service) Flush(ctx context.Context) error {
	startDrops := s.rateLimitDrops.Load()
	target := s.accepted.Load()
	done := make(chan struct{})
	go func() {
		for s.completed.Load() < target {
			time.Sleep(5 * time.Millisecond)
		}
		close(done)
	}()

	select {
	case <-done:
		s.logRateLimitDrops(startDrops)
		return nil
	case <-ctx.Done():
		s.logRateLimitDrops(startDrops)
		return ctx.Err()
	}
}

// Close stops accepting new sends and blocks until all workers exit after
// draining the queue. If the service is currently paused after a 429,
// every remaining queued payload drains as an immediate drop rather than
// being sent — Close does not wait out the pause. The number of payloads
// dropped this way is logged once as a single aggregate line before Close
// returns.
func (s *Service) Close() {
	s.closeOnce.Do(func() {
		startDrops := s.rateLimitDrops.Load()
		close(s.queue)
		s.wg.Wait()
		s.logRateLimitDrops(startDrops)
	})
}

func (s *Service) logRateLimitDrops(since int64) {
	if n := s.rateLimitDrops.Load() - since; n > 0 {
		log.Printf("chronexis: dropped %d buffered trace(s) due to an active rate-limit pause", n)
	}
}
