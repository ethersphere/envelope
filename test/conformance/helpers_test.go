// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

//go:build conformance

package conformance_test

import (
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"testing"
	"time"
)

// envTarget names the environment variable holding the server under test.
const envTarget = "BEE_API_URL"

// envRequestTimeout names the environment variable that overrides
// defaultRequestTimeout (a Go duration, e.g. 5m).
const envRequestTimeout = "BEE_REQUEST_TIMEOUT"

// defaultRequestTimeout bounds one request. On a node with peers, bee can
// search the network for a missing address for more than 90 s before it
// answers (seen on testnet, 2026-12-10).
const defaultRequestTimeout = 3 * time.Minute

// requestTimeout is the timeout in use; requestTimeoutErr is set when
// BEE_REQUEST_TIMEOUT is not a valid positive duration (reported by target).
var requestTimeout, requestTimeoutErr = parseRequestTimeout(os.Getenv(envRequestTimeout))

func parseRequestTimeout(raw string) (time.Duration, error) {
	if raw == "" {
		return defaultRequestTimeout, nil
	}
	d, err := time.ParseDuration(raw)
	if err != nil || d <= 0 {
		return defaultRequestTimeout, fmt.Errorf("%s = %q: want a positive Go duration such as 5m", envRequestTimeout, raw)
	}
	return d, nil
}

// missingAddr is a valid chunk address that no one stores.
const missingAddr = "0000000000000000000000000000000000000000000000000000000000000001"

// zeroAddr is the all-zero address, which bee rejects as a chunk address.
const zeroAddr = "0000000000000000000000000000000000000000000000000000000000000000"

// client shows what the server sent. It sends only the headers a test sets
// (with compression on, Go would add Accept-Encoding: gzip and decompress the
// reply) and does not follow redirects.
var client = &http.Client{
	Timeout:   requestTimeout,
	Transport: &http.Transport{DisableCompression: true},
	CheckRedirect: func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	},
}

// target returns the base URL of the server under test, or skips the test
// when BEE_API_URL is not set.
func target(t *testing.T) *url.URL {
	t.Helper()
	raw := os.Getenv(envTarget)
	if raw == "" {
		t.Skipf("%s not set: point it at bee or the envelope, e.g. http://127.0.0.1:1733", envTarget)
	}
	if requestTimeoutErr != nil {
		t.Fatal(requestTimeoutErr)
	}
	u, err := url.Parse(strings.TrimRight(raw, "/"))
	if err != nil || u.Scheme == "" || u.Host == "" {
		t.Fatalf("%s = %q: want a URL like http://127.0.0.1:1733", envTarget, raw)
	}
	return u
}

// request describes one call to the server under test.
type request struct {
	method string
	path   string
	host   string // overrides the Host header when set
	header map[string]string
	body   string
}

// response is what came back, with the body already read.
type response struct {
	status        int
	header        http.Header
	contentLength int64 // -1 when the response has no Content-Length
	body          string
}

// do sends req to the server under test and returns the response.
func do(t *testing.T, base *url.URL, req request) response {
	t.Helper()
	method := req.method
	if method == "" {
		method = http.MethodGet
	}
	r, err := http.NewRequestWithContext(t.Context(), method, base.String()+req.path, strings.NewReader(req.body))
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	if req.host != "" {
		r.Host = req.host
	}
	for k, v := range req.header {
		r.Header.Set(k, v)
	}
	recordCoverage(t, method, r.URL.Path)
	resp, err := client.Do(r)
	if err != nil {
		t.Fatalf("%s %s: %v", method, req.path, err)
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("%s %s: read body: %v", method, req.path, err)
	}
	return response{status: resp.StatusCode, header: resp.Header, contentLength: resp.ContentLength, body: string(b)}
}

// wantHeader fails the test unless header name has value want.
func wantHeader(t *testing.T, resp response, name, want string) {
	t.Helper()
	if got := resp.header.Get(name); got != want {
		t.Errorf("%s = %q, want %q (status %d)", name, got, want, resp.status)
	}
}

// mustURL parses a base URL.
func mustURL(t *testing.T, raw string) *url.URL {
	t.Helper()
	u, err := url.Parse(raw)
	if err != nil {
		t.Fatalf("parse %q: %v", raw, err)
	}
	return u
}

// envCoverage names the environment variable holding a file to which every
// request the suite sends is appended as "METHOD path", for the coverage
// report (test/conformance/coverage).
const envCoverage = "BEE_COVERAGE_FILE"

var coverageMu sync.Mutex

// recordCoverage appends the request to the coverage file, if one is set.
func recordCoverage(t *testing.T, method, path string) {
	t.Helper()
	file := os.Getenv(envCoverage)
	if file == "" {
		return
	}
	coverageMu.Lock()
	defer coverageMu.Unlock()
	f, err := os.OpenFile(file, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatalf("%s: %v", envCoverage, err)
	}
	defer f.Close()
	if _, err := fmt.Fprintf(f, "%s %s\n", method, path); err != nil {
		t.Fatalf("%s: %v", envCoverage, err)
	}
}

// skipOwnUploads skips the rest of a test that has bee read a deferred upload
// before it is on the network: with the envelope's own upload store (run.sh
// with ENVELOPE_UPLOAD_STORE=true) bee can't (D13 in docs/differences.md).
func skipOwnUploads(t *testing.T) {
	t.Helper()
	if os.Getenv("BEE_OWN_UPLOADS") == "true" {
		t.Skip("bee can't see the uploads that wait in the envelope's own store")
	}
}
