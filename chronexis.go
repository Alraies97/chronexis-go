package chronexis

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"sync"
	"time"
)

const Version = "0.1.0"

type HTTPDoer interface {
	Do(req *http.Request) (*http.Response, error)
}

type OnCaptureFunc func(payload map[string]interface{})

type Service struct {
	apiKey     string
	ingestURL  string
	httpClient HTTPDoer
	maxRetries int
	baseDelay  time.Duration
	onCapture  OnCaptureFunc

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
	if s.onCapture != nil {
		s.onCapture(payload)
	}
	select {
	case s.queue <- payload:
	default:
		log.Printf("chronexis: send buffer full, dropping crash report (path=%v)", payload["path"])
	}
}

func (s *Service) sendWithRetry(payload map[string]interface{}) {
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
		if ok, err := s.attemptSend(body); ok {
			return
		} else {
			lastErr = err
		}
	}
	log.Printf("chronexis: failed to report trace after retry: %v", lastErr)
}

func (s *Service) attemptSend(body []byte) (bool, error) {
	req, err := http.NewRequest(http.MethodPost, s.ingestURL, bytes.NewReader(body))
	if err != nil {
		return false, fmt.Errorf("failed to build request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-API-Key", s.apiKey)
	req.Header.Set("User-Agent", fmt.Sprintf("chronexis-go/%s", Version))

	resp, err := s.httpClient.Do(req)
	if err != nil {
		return false, err
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return true, nil
	}
	return false, fmt.Errorf("ingestion API returned status %d", resp.StatusCode)
}

func (s *Service) Flush(ctx context.Context) error {
	done := make(chan struct{})
	go func() {
		for len(s.queue) > 0 {
			time.Sleep(20 * time.Millisecond)
		}
		close(done)
	}()

	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *Service) Close() {
	s.closeOnce.Do(func() {
		close(s.queue)
		s.wg.Wait()
	})
}