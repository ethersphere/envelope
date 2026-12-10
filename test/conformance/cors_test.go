// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

//go:build conformance

package conformance_test

import (
	"net/http"
	"testing"
)

// corsPaths are routes a page on the node's own origin reads. /chunks is
// served by the envelope itself, the others are proxied to bee.
var corsPaths = []string{
	"/health",
	"/chunks/" + missingAddr,
	"/bytes/" + missingAddr,
}

// TestCORSSameOrigin checks that a request whose Origin is the server's own
// scheme and host gets bee's CORS headers, which bee's corsHandler sets even
// with no cors-allowed-origins configured (pkg/api/api.go, checkOrigin).
func TestCORSSameOrigin(t *testing.T) {
	t.Parallel()
	base := target(t)
	origin := base.Scheme + "://" + base.Host

	for _, p := range corsPaths {
		t.Run(p, func(t *testing.T) {
			t.Parallel()
			resp := do(t, base, request{method: http.MethodGet, path: p, header: map[string]string{"Origin": origin}})
			wantHeader(t, resp, "Access-Control-Allow-Origin", origin)
			wantHeader(t, resp, "Access-Control-Allow-Credentials", "true")
			wantHeader(t, resp, "Access-Control-Allow-Methods", "GET, HEAD, OPTIONS, POST, PUT, PATCH, DELETE")
			wantHeader(t, resp, "Access-Control-Max-Age", "3600")
			if resp.header.Get("Access-Control-Allow-Headers") == "" {
				t.Errorf("Access-Control-Allow-Headers missing (status %d)", resp.status)
			}
		})
	}
}

// TestCORSOtherOrigin checks that a request from another origin gets no CORS
// headers. It assumes the node runs without cors-allowed-origins, as run.sh
// starts it.
func TestCORSOtherOrigin(t *testing.T) {
	t.Parallel()
	base := target(t)

	for _, p := range corsPaths {
		t.Run(p, func(t *testing.T) {
			t.Parallel()
			resp := do(t, base, request{method: http.MethodGet, path: p, header: map[string]string{"Origin": "https://other.example"}})
			wantHeader(t, resp, "Access-Control-Allow-Origin", "")
			wantHeader(t, resp, "Access-Control-Allow-Credentials", "")
		})
	}
}
