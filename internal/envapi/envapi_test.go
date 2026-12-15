// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package envapi

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/spf13/pflag"
	"github.com/spf13/viper"
)

// TestDefaultListenAddrIsLoopback checks that, without --envelope-api-addr,
// the envelope listens on loopback only, like bee's own API: it forwards bee's
// whole API, including wallet, stake and withdraw endpoints.
func TestDefaultListenAddrIsLoopback(t *testing.T) {
	fs := pflag.NewFlagSet("start", pflag.ContinueOnError)
	Flags(fs)
	f := fs.Lookup(optionEnvelopeAPIAddr)
	if f == nil {
		t.Fatalf("flag --%s not registered", optionEnvelopeAPIAddr)
	}
	host, port, err := net.SplitHostPort(f.DefValue)
	if err != nil {
		t.Fatalf("parse default %q: %v", f.DefValue, err)
	}
	if ip := net.ParseIP(host); ip == nil || !ip.IsLoopback() {
		t.Fatalf("default host = %q, want a loopback address", host)
	}
	if port != "1733" {
		t.Fatalf("default port = %q, want 1733", port)
	}
}

// TestStartServesPingAndShutsDown drives the testable core of the post-node
// hook: it listens on an ephemeral port (nil node, which the test route does
// not use), serves the ping route, then cancels the context and confirms the
// server stops. This proves the envelope exposes its own API in-process and
// tears it down on node shutdown — without booting a full node.
func TestStartServesPingAndShutsDown(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cfg := viper.New()
	cfg.Set(optionEnvelopeAPIAddr, "127.0.0.1:0")

	addr, err := (&Server{}).start(ctx, nil, cfg)
	if err != nil {
		t.Fatalf("start: %v", err)
	}

	url := "http://" + addr + "/envelope/ping"

	resp, err := httpGet(t, url)
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want %d", resp.StatusCode, http.StatusOK)
	}
	if got := strings.TrimSpace(string(body)); got != "pong" {
		t.Fatalf("body = %q, want %q", got, "pong")
	}

	// Cancel the context and confirm the server shuts down (requests fail).
	cancel()

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		resp, err := httpGet(t, url)
		if err != nil {
			return // server stopped accepting — success
		}
		resp.Body.Close()
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("server still serving after context cancel")
}

func TestPingRouteHandler(t *testing.T) {
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/envelope/ping", nil)
	rec := httptest.NewRecorder()
	(&Api{}).newRouter().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusOK)
	}
	if got := strings.TrimSpace(rec.Body.String()); got != "pong" {
		t.Fatalf("body = %q, want %q", got, "pong")
	}
}

// httpGet issues a GET bound to the test's context.
func httpGet(t *testing.T, url string) (*http.Response, error) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, url, nil)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	return http.DefaultClient.Do(req)
}

// httpPost issues a POST bound to the test's context.
func httpPost(t *testing.T, url, contentType string, body io.Reader) (*http.Response, error) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, url, body)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	req.Header.Set("Content-Type", contentType)
	return http.DefaultClient.Do(req)
}

// TestStopWaitsForRequests checks that Stop, bee's pre-node-shutdown hook,
// returns only once the requests the envelope is serving have finished, so
// none of them uses the node's state after the node closes it; and that the
// envelope takes no new requests meanwhile.
func TestStopWaitsForRequests(t *testing.T) {
	arrived, release := make(chan struct{}), make(chan struct{})
	slowBee := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		close(arrived)
		<-release
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(slowBee.Close)
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(unblock) // runs before slowBee.Close, which waits for the handler

	cfg := viper.New()
	cfg.Set(optionEnvelopeAPIAddr, "127.0.0.1:0")
	cfg.Set(optionBeeAPIAddr, strings.TrimPrefix(slowBee.URL, "http://"))
	s := &Server{}
	addr, err := s.start(t.Context(), nil, cfg)
	if err != nil {
		t.Fatal(err)
	}

	status := make(chan int, 1)
	go func() {
		resp, err := httpGet(t, "http://"+addr+"/health")
		if err != nil {
			status <- 0
			return
		}
		resp.Body.Close()
		status <- resp.StatusCode
	}()
	<-arrived

	stopped := make(chan error, 1)
	go func() { stopped <- s.Stop() }()
	select {
	case err := <-stopped:
		t.Fatalf("Stop returned (%v) while a request was in flight", err)
	case <-time.After(200 * time.Millisecond):
	}
	if conn, err := (&net.Dialer{Timeout: time.Second}).DialContext(t.Context(), "tcp", addr); err == nil {
		conn.Close()
		t.Fatal("the envelope still accepts connections while stopping")
	}

	unblock()
	if err := <-stopped; err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if got := <-status; got != http.StatusOK {
		t.Fatalf("in-flight request got %d, want bee's 200", got)
	}
}

// TestStopBeforeStart checks that Stop is a no-op when the envelope never
// started, as when the node fails before the post-start hook.
func TestStopBeforeStart(t *testing.T) {
	if err := (&Server{}).Stop(); err != nil {
		t.Fatal(err)
	}
}
