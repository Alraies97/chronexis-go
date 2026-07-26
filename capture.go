package chronexis

import (
	"log"
	"runtime/debug"
	"time"
)

func Init(apiKey, ingestURL string, opts ...Option) *Service {
	s := New(apiKey, ingestURL, opts...)
	defaultService = s
	return s
}

func CaptureError(err error) {
	if defaultService == nil {
		log.Printf("[chronexis] CaptureError called before Middleware/Init; report dropped: %v", err)
		return
	}
	payload := map[string]interface{}{
		"error":     err.Error(),
		"stack":     string(debug.Stack()),
		"timestamp": time.Now().UTC().Format(time.RFC3339),
	}
	defaultService.capture(payload)
}

func Default() *Service {
	return defaultService
}
