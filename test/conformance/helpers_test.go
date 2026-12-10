// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

//go:build conformance

package conformance_test

import (
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"
)

// envTarget names the environment variable holding the server under test.
const envTarget = "BEE_API_URL"

// requestTimeout bounds one request. Chunk retrieval on a node with peers can
// take a while before it gives up on an unknown address.
const requestTimeout = 90 * time.Second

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
