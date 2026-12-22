// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package envapi

import (
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"testing"
	"time"
)

// TestChunkGetFallsBackToBee checks that GET /chunks/{address} requests the
// in-process handler doesn't implement reach bee, and that the node is not
// asked for them.
func TestChunkGetFallsBackToBee(t *testing.T) {
	const valid = "aa00000000000000000000000000000000000000000000000000000000000000"
	const zero = "0000000000000000000000000000000000000000000000000000000000000000"
	const cid = "bah5acgzaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaq"

	bee := &fakeBee{}
	beeSrv := httptest.NewServer(bee)
	defer beeSrv.Close()
	beeURL, _ := url.Parse(beeSrv.URL)
	// The node fails every read: a request served in-process would get 500.
	api := &Api{beeURL: beeURL, chunks: &fakeChunks{err: io.ErrUnexpectedEOF}}
	env := httptest.NewServer(api.newRouter())
	defer env.Close()

	tests := []struct {
		name, method, addr, header string
	}{
		{"invalid hex", http.MethodGet, "zz", ""},
		{"zero address", http.MethodGet, zero, ""},
		{"cid without a resolver", http.MethodGet, cid, ""},
		{"ens name without a resolver", http.MethodGet, "swarm.eth", ""},
		{"head", http.MethodHead, valid, ""},
		{"stream", http.MethodGet, "stream", ""},
		{"act", http.MethodGet, valid, "Swarm-Act"},
		{"act timestamp", http.MethodGet, valid, "Swarm-Act-Timestamp"},
		{"act publisher", http.MethodGet, valid, "Swarm-Act-Publisher"},
		{"act history", http.MethodGet, valid, "Swarm-Act-History-Address"},
		{"cache", http.MethodGet, valid, "Swarm-Cache"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			*bee = fakeBee{}
			req, _ := http.NewRequestWithContext(t.Context(), tc.method, env.URL+"/chunks/"+tc.addr, nil)
			if tc.header != "" {
				req.Header.Set(tc.header, "false")
			}
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatalf("do: %v", err)
			}
			resp.Body.Close()
			if resp.StatusCode != http.StatusCreated || resp.Header.Get("X-From-Bee") != "yes" {
				t.Fatalf("status = %d, from bee = %q; want bee's 201", resp.StatusCode, resp.Header.Get("X-From-Bee"))
			}
			if bee.method != tc.method || bee.path != "/chunks/"+tc.addr {
				t.Fatalf("bee got %s %s", bee.method, bee.path)
			}
		})
	}
}

// TestOwnRoutesCORS checks that the envelope's own routes answer with bee's
// CORS headers for the same cors-allowed-origins settings.
func TestOwnRoutesCORS(t *testing.T) {
	const listed = "https://app.example"

	tests := []struct {
		name      string
		allowed   []string
		origin    string // "self" means the envelope's own scheme and host
		wantAllow bool
		wantCreds bool
	}{
		{"no origin", nil, "", false, false},
		{"same host", nil, "self", true, true},
		{"same host other case", nil, "SELF", true, true},
		{"other origin", nil, "https://evil.example", false, false},
		{"listed origin", []string{listed}, listed, true, true},
		{"unlisted origin", []string{listed}, "https://evil.example", false, false},
		{"wildcard", []string{"*"}, "https://any.example", true, false},
		{"wildcard and listed", []string{"*", listed}, listed, true, true},
		{"wildcard and same host", []string{"*"}, "self", true, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			api := &Api{beeURL: &url.URL{Scheme: "http", Host: "127.0.0.1:1"}, corsAllowedOrigins: tc.allowed}
			env := httptest.NewServer(api.newRouter())
			defer env.Close()

			origin := tc.origin
			switch origin {
			case "self":
				origin = env.URL
			case "SELF":
				origin = "HTTP://" + env.Listener.Addr().String()
			}
			req, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, env.URL+"/envelope/ping", nil)
			if origin != "" {
				req.Header.Set("Origin", origin)
			}
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatalf("do: %v", err)
			}
			resp.Body.Close()

			gotAllow := resp.Header.Get("Access-Control-Allow-Origin")
			want := ""
			if tc.wantAllow {
				want = origin
			}
			if gotAllow != want {
				t.Fatalf("Access-Control-Allow-Origin = %q, want allowed=%v for %q", gotAllow, tc.wantAllow, origin)
			}
			if got := resp.Header.Get("Access-Control-Allow-Credentials") == "true"; got != tc.wantCreds {
				t.Fatalf("Access-Control-Allow-Credentials set = %v, want %v", got, tc.wantCreds)
			}
			if tc.wantAllow {
				if resp.Header.Get("Access-Control-Allow-Headers") == "" || resp.Header.Get("Access-Control-Max-Age") != "3600" {
					t.Fatalf("missing CORS headers: %v", resp.Header)
				}
			}
			if got := resp.Header.Get("X-Content-Type-Options"); got != "nosniff" {
				t.Fatalf("X-Content-Type-Options = %q, want nosniff", got)
			}
		})
	}
}

// TestProxyKeepsAcceptEncoding checks that the proxy forwards the caller's
// Accept-Encoding as is: it does not ask bee for gzip on its own, so bee's
// Content-Length reaches callers that did not ask for gzip.
func TestProxyKeepsAcceptEncoding(t *testing.T) {
	const body = "plain body from bee"
	var gotAE []string
	bee := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAE = r.Header.Values("Accept-Encoding")
		w.Header().Set("Content-Length", strconv.Itoa(len(body)))
		_, _ = io.WriteString(w, body)
	}))
	defer bee.Close()
	beeURL, _ := url.Parse(bee.URL)
	env := startEnvelopeAgainst(t, beeURL.Host)

	tests := []struct {
		name, acceptEncoding string
	}{
		{"none", ""},
		{"gzip", "gzip"},
		{"identity", "identity"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			gotAE = nil
			// A client that sends only what the test sets.
			client := &http.Client{Transport: &http.Transport{DisableCompression: true}}
			defer client.CloseIdleConnections()
			req, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, env+"/health", nil)
			if tc.acceptEncoding != "" {
				req.Header.Set("Accept-Encoding", tc.acceptEncoding)
			}
			resp, err := client.Do(req)
			if err != nil {
				t.Fatalf("do: %v", err)
			}
			b, _ := io.ReadAll(resp.Body)
			resp.Body.Close()

			want := []string(nil)
			if tc.acceptEncoding != "" {
				want = []string{tc.acceptEncoding}
			}
			if len(gotAE) != len(want) || (len(want) == 1 && gotAE[0] != want[0]) {
				t.Fatalf("bee got Accept-Encoding %q, want %q", gotAE, want)
			}
			if resp.ContentLength != int64(len(body)) || string(b) != body {
				t.Fatalf("Content-Length = %d, body %q; want %d, %q", resp.ContentLength, b, len(body), body)
			}
		})
	}
}

// TestSlowHeadersClosed checks that a client that never finishes its request
// headers is disconnected after the read-header timeout, as bee does.
func TestSlowHeadersClosed(t *testing.T) {
	env := startEnvelopeAgainst(t, "127.0.0.1:1")
	envURL, _ := url.Parse(env)

	conn, err := (&net.Dialer{}).DialContext(t.Context(), "tcp", envURL.Host)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()
	if _, err := io.WriteString(conn, "GET /envelope/ping HTTP/1.1\r\nHost: x\r\n"); err != nil {
		t.Fatalf("write: %v", err)
	}

	start := time.Now()
	_ = conn.SetReadDeadline(start.Add(readHeaderTimeout + 5*time.Second))
	_, _ = io.Copy(io.Discard, conn) // returns when the server closes the connection
	elapsed := time.Since(start)
	if elapsed > readHeaderTimeout+2*time.Second {
		t.Fatalf("connection still open after %v, want closed after about %v", elapsed, readHeaderTimeout)
	}
	if elapsed < readHeaderTimeout-time.Second {
		t.Fatalf("connection closed after %v, before the %v timeout", elapsed, readHeaderTimeout)
	}
}
