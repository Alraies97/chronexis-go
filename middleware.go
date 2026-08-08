package chronexis

import (
	"net/http"
	"runtime/debug"
	"time"
)

var defaultService *Service

func Middleware(apiKey, ingestURL string, opts ...Option) func(http.Handler) http.Handler {
	s := New(apiKey, ingestURL, opts...)
	defaultService = s

	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			defer func() {
				if rec := recover(); rec != nil {
					payload := buildPayload(rec, debug.Stack(), r)
					s.capture(payload)
					http.Error(w, "Internal Server Error", http.StatusInternalServerError)
				}
			}()
			next.ServeHTTP(w, r)
		})
	}
}

func buildPayload(recovered interface{}, stack []byte, r *http.Request) map[string]interface{} {
	errMsg := "unknown panic"
	switch e := recovered.(type) {
	case error:
		errMsg = e.Error()
	case string:
		errMsg = e
	}

	payload := map[string]interface{}{
		"error":     errMsg,
		"stack":     string(stack),
		"timestamp": time.Now().UTC().Format(time.RFC3339),
	}
	if r != nil {
		payload["path"] = r.URL.Path
		payload["method"] = r.Method
	}
	return payload
}
