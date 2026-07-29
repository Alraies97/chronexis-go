// Command panichelper is a standalone process used by the conformance
// suite's OnCapture-panic scenario (see ../scenarios_test.go).
//
// It exists as a separate process on purpose: SDK_SPEC.md section 6 documents
// that chronexis-go v0.2.0 does not recover a panic raised inside an
// OnCapture callback (unlike OnDrop, which is recovered). Triggering that
// panic in-process, inside the conformance test binary itself, would crash
// the entire `go test` run instead of producing one observable, isolated
// test result. Running it here lets the test assert on the subprocess's
// exit code and output instead.
package main

import (
	"fmt"
	"net/http"

	chronexis "github.com/Alraies97/chronexis-go"
)

type noopDoer struct{}

func (noopDoer) Do(*http.Request) (*http.Response, error) {
	return &http.Response{StatusCode: 200, Body: http.NoBody, Header: make(http.Header)}, nil
}

func main() {
	// The ingest URL is never actually dialed: the panic happens inside
	// capture(), before any HTTP request is built, so a noop doer is enough.
	chronexis.Init("test-key", "http://127.0.0.1:1/v1/traces",
		chronexis.WithHTTPClient(noopDoer{}),
		chronexis.WithOnCapture(func(map[string]interface{}) {
			panic("onCapture callback panic - see SDK_SPEC.md section 6")
		}),
	)
	chronexis.CaptureError(fmt.Errorf("triggering error"))
	fmt.Println("SURVIVED: CaptureError returned normally")
}
