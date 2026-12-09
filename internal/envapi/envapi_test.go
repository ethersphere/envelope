// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package envapi

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/spf13/viper"
)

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

	addr, err := start(ctx, nil, cfg)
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
