// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

//go:build conformance

package conformance_test

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"io"
	"net/http"
	"testing"
)

// TestGzipOnAPIRoutes checks that API responses are gzip-compressed when the
// client accepts it, as bee's full-API handler chain does (pkg/api/router.go,
// EnableFullAPI), and that the compressed body is the JSON it should be.
func TestGzipOnAPIRoutes(t *testing.T) {
	t.Parallel()
	base := target(t)

	for _, p := range []string{"/health", "/readiness", "/node", "/addresses"} {
		t.Run(p, func(t *testing.T) {
			t.Parallel()
			resp := do(t, base, request{path: p, header: map[string]string{"Accept-Encoding": "gzip"}})
			wantHeader(t, resp, "Content-Encoding", "gzip")
			wantHeader(t, resp, "Vary", "Accept-Encoding")

			zr, err := gzip.NewReader(bytes.NewReader([]byte(resp.body)))
			if err != nil {
				t.Fatalf("body is not gzip: %v", err)
			}
			plain, err := io.ReadAll(zr)
			if err != nil {
				t.Fatalf("decompress: %v", err)
			}
			if !json.Valid(plain) {
				t.Fatalf("decompressed body is not JSON: %q", plain)
			}
		})
	}
}

// TestNoGzipOnDownloads checks that GET on download routes is not compressed
// even when the client accepts gzip: bee skips compression there to keep
// Content-Length (pkg/api/router.go, EnableFullAPI).
func TestNoGzipOnDownloads(t *testing.T) {
	t.Parallel()
	base := target(t)

	for _, p := range []string{
		"/chunks/" + missingAddr,
		"/bytes/" + missingAddr,
		"/bzz/" + missingAddr + "/",
	} {
		t.Run(p, func(t *testing.T) {
			t.Parallel()
			resp := do(t, base, request{method: http.MethodGet, path: p, header: map[string]string{"Accept-Encoding": "gzip"}})
			wantHeader(t, resp, "Content-Encoding", "")
		})
	}
}
