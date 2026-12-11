// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

//go:build conformance

package conformance_test

import (
	"bufio"
	"crypto/rand"
	"encoding/base64"
	"fmt"
	"net"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"
)

// envAllowedOrigin names an origin the node was started with in
// --cors-allowed-origins (run.sh uses https://allowed.example). Tests that need
// a listed origin skip without it.
const envAllowedOrigin = "BEE_CORS_ALLOWED_ORIGIN"

// otherOrigin is never listed in --cors-allowed-origins.
const otherOrigin = "https://other.example"

// corsAllowHeaders is the Access-Control-Allow-Headers value bee sends, in its
// order (pkg/api/api.go, corsHandler). A header missing here means browsers
// can't send it to the API.
const corsAllowHeaders = "User-Agent, Accept, X-Requested-With, Access-Control-Request-Headers, " +
	"Access-Control-Request-Method, Accept-Ranges, Content-Encoding, Authorization, Accept-Encoding, " +
	"Content-Type, Content-Disposition, Range, Origin, Swarm-Tag, Swarm-Pin, Swarm-Encrypt, " +
	"Swarm-Index-Document, Swarm-Error-Document, Swarm-Collection, Swarm-Postage-Batch-Id, " +
	"Swarm-Postage-Stamp, Swarm-Deferred-Upload, Swarm-Redundancy-Level, Swarm-Redundancy-Strategy, " +
	"Swarm-Redundancy-Fallback-Mode, Swarm-Chunk-Retrieval-Timeout, Swarm-Lookahead-Buffer-Size, " +
	"Swarm-Feed-Index, Swarm-Feed-Index-Next, Swarm-Soc-Signature, Swarm-Only-Root-Chunk, Gas-Price, " +
	"Gas-Limit, Fee-Priority, Gas-Fee-Bump-Percent, Immutable, Swarm-Act, Swarm-Act-Timestamp, " +
	"Swarm-Act-Publisher, Swarm-Act-History-Address, Swarm-Soc-Fields, Swarm-Cache-Wrapped-Chunk, Swarm-Cache"

// allowedOrigin returns the listed origin, or skips the test.
func allowedOrigin(t *testing.T) string {
	t.Helper()
	o := os.Getenv(envAllowedOrigin)
	if o == "" {
		t.Skipf("set %s to an origin the node lists in --cors-allowed-origins", envAllowedOrigin)
	}
	return o
}

// TestCORSAllowHeaders checks the exact list of headers browsers may send, on
// routes the envelope serves itself and on proxied ones.
func TestCORSAllowHeaders(t *testing.T) {
	t.Parallel()
	base := target(t)
	origin := base.Scheme + "://" + base.Host

	for _, p := range corsPaths {
		t.Run(p, func(t *testing.T) {
			t.Parallel()
			resp := do(t, base, request{path: p, header: map[string]string{"Origin": origin}})
			wantHeader(t, resp, "Access-Control-Allow-Headers", corsAllowHeaders)
		})
	}
}

// TestCORSAllowedOrigin checks that an origin listed in --cors-allowed-origins
// gets the same CORS headers as the node's own origin.
func TestCORSAllowedOrigin(t *testing.T) {
	t.Parallel()
	base := target(t)
	origin := allowedOrigin(t)

	for _, p := range corsPaths {
		t.Run(p, func(t *testing.T) {
			t.Parallel()
			resp := do(t, base, request{path: p, header: map[string]string{"Origin": origin}})
			wantHeader(t, resp, "Access-Control-Allow-Origin", origin)
			wantHeader(t, resp, "Access-Control-Allow-Credentials", "true")
			wantHeader(t, resp, "Access-Control-Allow-Headers", corsAllowHeaders)
		})
	}
}

// TestCORSPreflight checks a browser's OPTIONS preflight: 204, and for an
// allowed origin the CORS headers with the route's own methods. Another origin
// gets 204 with only Allow, so the browser blocks the request.
func TestCORSPreflight(t *testing.T) {
	t.Parallel()
	base := target(t)

	routes := []struct {
		path    string
		method  string // Access-Control-Request-Method
		methods string // the route's methods, in Allow and Access-Control-Allow-Methods
	}{
		{"/bytes", http.MethodPost, "POST"},
		{"/chunks", http.MethodPost, "POST"},
		{"/chunks/" + missingAddr, http.MethodGet, "GET, HEAD"},
		{"/bzz", http.MethodPost, "POST"},
	}
	origins := []struct {
		name    string
		origin  func(t *testing.T) string
		allowed bool
	}{
		{"own origin", func(*testing.T) string { return base.Scheme + "://" + base.Host }, true},
		{"listed origin", allowedOrigin, true},
		{"other origin", func(*testing.T) string { return otherOrigin }, false},
	}

	for _, r := range routes {
		for _, o := range origins {
			t.Run(r.path+"/"+o.name, func(t *testing.T) {
				t.Parallel()
				origin := o.origin(t)
				resp := do(t, base, request{method: http.MethodOptions, path: r.path, header: map[string]string{
					"Origin":                         origin,
					"Access-Control-Request-Method":  r.method,
					"Access-Control-Request-Headers": "swarm-postage-batch-id",
				}})
				if resp.status != http.StatusNoContent {
					t.Fatalf("status %d, want 204; body %q", resp.status, resp.body)
				}
				if !o.allowed {
					wantHeader(t, resp, "Access-Control-Allow-Origin", "")
					wantHeader(t, resp, "Allow", r.methods)
					return
				}
				wantHeader(t, resp, "Access-Control-Allow-Origin", origin)
				wantHeader(t, resp, "Access-Control-Allow-Credentials", "true")
				wantHeader(t, resp, "Access-Control-Allow-Methods", r.methods)
				wantHeader(t, resp, "Access-Control-Allow-Headers", corsAllowHeaders)
				wantHeader(t, resp, "Access-Control-Max-Age", "3600")
			})
		}
	}
}

// TestCrossOriginWrite checks bee's rule for state-changing requests
// (pkg/api/api.go, isForbiddenCrossOriginRequest): Sec-Fetch-Site decides when
// present; without it, the Origin host must be the request host or the origin
// must be listed. Rejected requests get 403 before anything else runs.
// POST /chunks carries a well-formed stamp, so the envelope serves it itself.
// Requests that pass fail later (unknown batch); only a 403 matters here.
func TestCrossOriginWrite(t *testing.T) {
	t.Parallel()
	base := target(t)
	self := base.Scheme + "://" + base.Host

	stamp := strings.Repeat("ab", 113) // batch abab…, index, timestamp, signature
	chunk := string(make([]byte, 16))  // span 8 + 8 bytes of data: a valid CAC
	writes := []request{
		{method: http.MethodPost, path: "/bytes", body: "hello"},
		{method: http.MethodPost, path: "/chunks", body: chunk, header: map[string]string{"Swarm-Postage-Stamp": stamp}},
	}
	cases := []struct {
		name      string
		origin    func(t *testing.T) string
		fetchSite string // Sec-Fetch-Site; empty means not sent
		forbidden bool
	}{
		{"other origin", func(*testing.T) string { return otherOrigin }, "", true},
		{"other origin, cross-site", func(*testing.T) string { return otherOrigin }, "cross-site", true},
		{"other origin, same-site", func(*testing.T) string { return otherOrigin }, "same-site", true},
		{"other origin, same-origin", func(*testing.T) string { return otherOrigin }, "same-origin", false},
		{"own origin, same-origin", func(*testing.T) string { return self }, "same-origin", false},
		{"listed origin", allowedOrigin, "", false},
		{"listed origin, cross-site", allowedOrigin, "cross-site", false},
	}

	for _, w := range writes {
		for _, c := range cases {
			t.Run(w.path+"/"+c.name, func(t *testing.T) {
				t.Parallel()
				req := w
				req.header = map[string]string{"Origin": c.origin(t)}
				for k, v := range w.header {
					req.header[k] = v
				}
				if c.fetchSite != "" {
					req.header["Sec-Fetch-Site"] = c.fetchSite
				}
				resp := do(t, base, req)
				switch {
				case c.forbidden && resp.status != http.StatusForbidden:
					t.Fatalf("status %d, want 403; body %q", resp.status, resp.body)
				case c.forbidden && !strings.Contains(resp.body, "cross origin request not allowed"):
					t.Fatalf("403 body %q, want bee's cross-origin message", resp.body)
				case !c.forbidden && resp.status == http.StatusForbidden:
					t.Fatalf("rejected as cross-origin: body %q", resp.body)
				}
			})
		}
	}
}

// TestWebSocketOrigin checks the Origin check of WebSocket upgrades (bee's
// checkOrigin): no Origin, the node's own origin or a listed one upgrade (101);
// any other origin gets 403.
func TestWebSocketOrigin(t *testing.T) {
	t.Parallel()
	base := target(t)

	paths := []string{"/pss/subscribe/conformance", "/chunks/stream"}
	cases := []struct {
		name   string
		origin func(t *testing.T) string
		status int
	}{
		{"no origin", func(*testing.T) string { return "" }, http.StatusSwitchingProtocols},
		{"own origin", func(*testing.T) string { return base.Scheme + "://" + base.Host }, http.StatusSwitchingProtocols},
		{"listed origin", allowedOrigin, http.StatusSwitchingProtocols},
		{"other origin", func(*testing.T) string { return otherOrigin }, http.StatusForbidden},
	}

	for _, p := range paths {
		for _, c := range cases {
			t.Run(p+"/"+c.name, func(t *testing.T) {
				t.Parallel()
				if got := upgradeStatus(t, base.Host, p, c.origin(t)); got != c.status {
					t.Fatalf("status %d, want %d", got, c.status)
				}
			})
		}
	}
}

// upgradeStatus sends a WebSocket upgrade request for path and returns the
// response status. origin is not sent when empty.
func upgradeStatus(t *testing.T, host, path, origin string) int {
	t.Helper()
	recordCoverage(t, http.MethodGet, path)
	conn, err := (&net.Dialer{Timeout: 10 * time.Second}).DialContext(t.Context(), "tcp", host)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()
	if err := conn.SetDeadline(time.Now().Add(30 * time.Second)); err != nil {
		t.Fatalf("set deadline: %v", err)
	}

	key := make([]byte, 16)
	if _, err := rand.Read(key); err != nil {
		t.Fatalf("key: %v", err)
	}
	var b strings.Builder
	fmt.Fprintf(&b, "GET %s HTTP/1.1\r\nHost: %s\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n", path, host)
	fmt.Fprintf(&b, "Sec-WebSocket-Key: %s\r\nSec-WebSocket-Version: 13\r\n", base64.StdEncoding.EncodeToString(key))
	if origin != "" {
		fmt.Fprintf(&b, "Origin: %s\r\n", origin)
	}
	b.WriteString("\r\n")
	if _, err := conn.Write([]byte(b.String())); err != nil {
		t.Fatalf("write: %v", err)
	}

	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatalf("read response: %v", err)
	}
	_ = resp.Body.Close()
	return resp.StatusCode
}
