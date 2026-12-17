// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package envapi

import (
	"io"
	stdlog "log"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/ethersphere/bee/v2/pkg/log"
)

// TestBeeClosedConnection checks what the caller gets when a bee handler
// fails without answering (a panic: Go's server then closes the connection):
// a 502 that says bee closed the connection, not that bee's API is down. It
// also pins how often the request reaches bee: Go's transport sends an
// idempotent request once more after a reused connection is closed, so a GET
// runs bee's handler at most twice; a POST runs it once.
func TestBeeClosedConnection(t *testing.T) {
	var calls atomic.Int32
	bee := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" {
			w.WriteHeader(http.StatusOK)
			return
		}
		calls.Add(1)
		panic(http.ErrAbortHandler) // closes the connection, like any handler panic
	}))
	bee.Config.ErrorLog = stdlog.New(io.Discard, "", 0)
	bee.Start()
	defer bee.Close()
	beeURL, _ := url.Parse(bee.URL)

	var buf syncBuffer
	logger := log.NewLogger("envelope-test", log.WithSink(&buf), log.WithVerbosity(log.VerbosityInfo))
	env := httptest.NewServer((&Api{logger: logger, beeURL: beeURL}).newRouter())
	defer env.Close()

	// A first request leaves an idle connection to bee, so the next one
	// reuses it, as on a running node.
	resp, err := httpGet(t, env.URL+"/health")
	if err != nil {
		t.Fatalf("get /health: %v", err)
	}
	resp.Body.Close()

	for _, tc := range []struct {
		method   string
		maxCalls int32
	}{
		{method: http.MethodGet, maxCalls: 2},
		{method: http.MethodPost, maxCalls: 1},
	} {
		calls.Store(0)
		var resp *http.Response
		var err error
		if tc.method == http.MethodGet {
			resp, err = httpGet(t, env.URL+"/bytes/00")
		} else {
			resp, err = httpPost(t, env.URL+"/bytes", "application/octet-stream", strings.NewReader("data"))
		}
		if err != nil {
			t.Fatalf("%s: %v", tc.method, err)
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()

		if resp.StatusCode != http.StatusBadGateway {
			t.Fatalf("%s: status %d, want %d", tc.method, resp.StatusCode, http.StatusBadGateway)
		}
		if !strings.Contains(string(body), "bee closed the connection without a response") {
			t.Fatalf("%s: body %q, want it to say bee closed the connection", tc.method, body)
		}
		if n := calls.Load(); n < 1 || n > tc.maxCalls {
			t.Fatalf("%s: bee's handler ran %d times, want 1 to %d", tc.method, n, tc.maxCalls)
		}
	}
	if !strings.Contains(buf.String(), "bee closed the connection without a response") {
		t.Fatalf("log %q does not say bee closed the connection", buf.String())
	}
}

// TestOwnRoutesAccessLogged checks that requests the envelope serves itself
// get an access log entry, and proxied ones don't: bee logs those.
func TestOwnRoutesAccessLogged(t *testing.T) {
	bee := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer bee.Close()
	beeURL, _ := url.Parse(bee.URL)

	var buf syncBuffer
	logger := log.NewLogger("envelope-test", log.WithSink(&buf), log.WithVerbosity(log.VerbosityDebug))
	env := httptest.NewServer((&Api{logger: logger, beeURL: beeURL}).newRouter())
	defer env.Close()

	for _, path := range []string{"/envelope/ping", "/health"} {
		resp, err := httpGet(t, env.URL+path)
		if err != nil {
			t.Fatalf("get %s: %v", path, err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
	}

	got := buf.String()
	for _, want := range []string{`"msg"="envelope api access"`, `"uri"="/envelope/ping"`, `"status"=200`} {
		if !strings.Contains(got, want) {
			t.Errorf("log %q does not contain %q", got, want)
		}
	}
	if strings.Contains(got, `"uri"="/health"`) {
		t.Errorf("proxied /health was access-logged by the envelope: %q", got)
	}
}

// TestProxyIdleBelowBee checks that the proxy drops idle connections to bee
// before bee's API server closes them, so no request goes out on a
// connection bee is closing.
func TestProxyIdleBelowBee(t *testing.T) {
	p := newBeeProxy(&url.URL{Scheme: "http", Host: "127.0.0.1:1"}, log.Noop)
	tr, ok := p.Transport.(*http.Transport)
	if !ok {
		t.Fatalf("transport %T", p.Transport)
	}
	if tr.IdleConnTimeout <= 0 || tr.IdleConnTimeout >= beeIdleTimeout {
		t.Fatalf("idle timeout %s, want it set and below bee's %s", tr.IdleConnTimeout, beeIdleTimeout)
	}
}
