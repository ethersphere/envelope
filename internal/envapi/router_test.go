// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package envapi

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ethersphere/bee/v2/pkg/log"
	"github.com/ethersphere/bee/v2/pkg/node"
	"github.com/ethersphere/bee/v2/pkg/storage"
	"github.com/ethersphere/bee/v2/pkg/swarm"
	"github.com/ethersphere/bee/v2/pkg/topology"
	"github.com/spf13/viper"
)

// fakeBee records what it received and answers with a recognisable response.
type fakeBee struct {
	method, path, query, body, header string
}

func (f *fakeBee) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	b, _ := io.ReadAll(r.Body)
	f.method, f.path, f.query, f.body = r.Method, r.URL.Path, r.URL.RawQuery, string(b)
	f.header = r.Header.Get("Swarm-Postage-Batch-Id")
	w.Header().Set("X-From-Bee", "yes")
	w.Header().Set("Content-Type", "application/octet-stream")
	w.WriteHeader(http.StatusCreated)
	_, _ = w.Write([]byte("bee:" + r.Method + " " + r.URL.Path))
}

func startEnvelopeAgainst(t *testing.T, beeAddr string) string {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	cfg := viper.New()
	cfg.Set(optionEnvelopeAPIAddr, "127.0.0.1:0")
	cfg.Set(optionBeeAPIAddr, beeAddr)
	addr, err := (&Server{}).start(ctx, nil, cfg)
	if err != nil {
		t.Fatalf("start: %v", err)
	}
	return "http://" + addr
}

// TestRequestsForwardedToBee checks that any route the envelope doesn't serve
// itself reaches bee unchanged and bee's response comes back unchanged.
func TestRequestsForwardedToBee(t *testing.T) {
	fb := &fakeBee{}
	bee := httptest.NewServer(fb)
	defer bee.Close()
	beeURL, _ := url.Parse(bee.URL)
	env := startEnvelopeAgainst(t, beeURL.Host)

	tests := []struct {
		method, path, query, body string
	}{
		{http.MethodPost, "/chunks", "", "chunk-data"},
		{http.MethodHead, "/chunks/abcd", "foo=bar", ""},
		{http.MethodGet, "/chunks/stream", "", ""},
		{http.MethodGet, "/health", "", ""},
		{http.MethodPost, "/bytes", "", "some bytes"},
		{http.MethodGet, "/bzz/aabb/dir/index.html", "", ""},
		{http.MethodGet, "/v1/bytes/aabb", "", ""},
		{http.MethodPut, "/pins/aabb", "", ""},
		{http.MethodDelete, "/pins/aabb", "", ""},
		{http.MethodGet, "/stamps", "", ""},
		{http.MethodPost, "/feeds/owner/topic", "type=sequence", ""},
		{http.MethodGet, "/metrics", "", ""},
	}
	for _, tc := range tests {
		t.Run(tc.method+tc.path, func(t *testing.T) {
			*fb = fakeBee{}
			u := env + tc.path
			if tc.query != "" {
				u += "?" + tc.query
			}
			req, _ := http.NewRequestWithContext(t.Context(), tc.method, u, strings.NewReader(tc.body))
			req.Header.Set("Swarm-Postage-Batch-Id", "batch1")
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatalf("do: %v", err)
			}
			got, _ := io.ReadAll(resp.Body)
			resp.Body.Close()

			// bee received the request unchanged
			if fb.method != tc.method || fb.path != tc.path || fb.query != tc.query || fb.body != tc.body {
				t.Fatalf("bee got %s %s?%s body=%q, want %s %s?%s body=%q",
					fb.method, fb.path, fb.query, fb.body, tc.method, tc.path, tc.query, tc.body)
			}
			if fb.header != "batch1" {
				t.Fatalf("bee header = %q, want batch1", fb.header)
			}
			// caller received bee's response unchanged
			if resp.StatusCode != http.StatusCreated {
				t.Fatalf("status = %d, want %d", resp.StatusCode, http.StatusCreated)
			}
			if resp.Header.Get("X-From-Bee") != "yes" {
				t.Fatal("bee response header not relayed")
			}
			want := "bee:" + tc.method + " " + tc.path
			if tc.method == http.MethodHead {
				want = ""
			}
			if string(got) != want {
				t.Fatalf("body = %q, want %q", got, want)
			}
		})
	}
}

// TestChunkWritePassthrough mimics bee's POST /chunks contract: it checks that
// the raw chunk bytes and stamping headers reach bee untouched, and that bee's
// 201 JSON response and Swarm-Tag headers come back to the envelope caller.
// Bee's errors are relayed as-is too.
func TestChunkWritePassthrough(t *testing.T) {
	chunk := []byte{0x03, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0xde, 0xad, 0xbe}

	var gotBody []byte
	var gotBatch, gotTag, gotCT string
	bee := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/chunks" {
			t.Errorf("bee got %s %s, want POST /chunks", r.Method, r.URL.Path)
		}
		gotBody, _ = io.ReadAll(r.Body)
		gotBatch = r.Header.Get("Swarm-Postage-Batch-Id")
		gotTag = r.Header.Get("Swarm-Tag")
		gotCT = r.Header.Get("Content-Type")
		if gotBatch == "" {
			w.Header().Set("Content-Type", "application/json; charset=utf-8")
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"code":400,"message":"batch ID or stamp signature header is required"}`))
			return
		}
		w.Header().Set("Swarm-Tag", gotTag)
		w.Header().Set("Access-Control-Expose-Headers", "Swarm-Tag")
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"reference":"aabb"}`))
	}))
	defer bee.Close()
	beeURL, _ := url.Parse(bee.URL)
	env := startEnvelopeAgainst(t, beeURL.Host)

	t.Run("success", func(t *testing.T) {
		req, _ := http.NewRequestWithContext(t.Context(), http.MethodPost, env+"/chunks", bytes.NewReader(chunk))
		req.Header.Set("Content-Type", "application/octet-stream")
		req.Header.Set("Swarm-Postage-Batch-Id", "ff00")
		req.Header.Set("Swarm-Tag", "7")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("post: %v", err)
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()

		if !bytes.Equal(gotBody, chunk) {
			t.Fatalf("bee body = %x, want %x", gotBody, chunk)
		}
		if gotBatch != "ff00" || gotTag != "7" || gotCT != "application/octet-stream" {
			t.Fatalf("bee headers batch=%q tag=%q ct=%q", gotBatch, gotTag, gotCT)
		}
		if resp.StatusCode != http.StatusCreated {
			t.Fatalf("status = %d, want %d", resp.StatusCode, http.StatusCreated)
		}
		if string(body) != `{"reference":"aabb"}` {
			t.Fatalf("body = %s", body)
		}
		if resp.Header.Get("Swarm-Tag") != "7" || resp.Header.Get("Access-Control-Expose-Headers") != "Swarm-Tag" {
			t.Fatalf("tag headers not relayed: %v", resp.Header)
		}
	})

	t.Run("bee error relayed", func(t *testing.T) {
		resp, err := httpPost(t, env+"/chunks", "application/octet-stream", bytes.NewReader(chunk))
		if err != nil {
			t.Fatalf("post: %v", err)
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusBadRequest {
			t.Fatalf("status = %d, want %d", resp.StatusCode, http.StatusBadRequest)
		}
		if !strings.Contains(string(body), "batch ID or stamp signature header is required") {
			t.Fatalf("body = %s", body)
		}
	})
}

func TestChunksBeeUnavailable(t *testing.T) {
	bee := httptest.NewServer(http.NotFoundHandler())
	beeURL, _ := url.Parse(bee.URL)
	bee.Close() // nothing listening any more
	env := startEnvelopeAgainst(t, beeURL.Host)

	resp, err := httpPost(t, env+"/chunks", "application/octet-stream", strings.NewReader("x"))
	if err != nil {
		t.Fatalf("post: %v", err)
	}
	b, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadGateway {
		t.Fatalf("status = %d, want %d", resp.StatusCode, http.StatusBadGateway)
	}
	// JSON, as every error bee answers.
	var body struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
	}
	if ct := resp.Header.Get("Content-Type"); ct != "application/json; charset=utf-8" {
		t.Fatalf("content type %q, want bee's JSON", ct)
	}
	if err := json.Unmarshal(b, &body); err != nil || body.Code != http.StatusBadGateway || !strings.HasPrefix(body.Message, "bee api unavailable: ") {
		t.Fatalf("body %s: want bee's JSON error with the reason", b)
	}
}

// TestBeeUnavailableLogged checks that a failure to reach bee is logged, not
// only answered with 502.
func TestBeeUnavailableLogged(t *testing.T) {
	bee := httptest.NewServer(http.NotFoundHandler())
	beeURL, _ := url.Parse(bee.URL)
	bee.Close() // nothing listening any more

	var buf bytes.Buffer
	logger := log.NewLogger("envelope-test", log.WithSink(&buf), log.WithVerbosity(log.VerbosityInfo))
	env := httptest.NewServer((&Api{logger: logger, beeURL: beeURL}).newRouter())
	defer env.Close()

	resp, err := httpGet(t, env.URL+"/health")
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadGateway {
		t.Fatalf("status = %d, want %d", resp.StatusCode, http.StatusBadGateway)
	}
	got := buf.String()
	for _, want := range []string{`"level"="error"`, "bee api unavailable", `"path"="/health"`} {
		if !strings.Contains(got, want) {
			t.Errorf("log %q does not contain %q", got, want)
		}
	}
}

// TestBeeBodyCutLogged checks that when bee ends a response before its body is
// complete, the proxy's error goes to the envelope logger (not the standard
// log) and the client sees the body cut short too.
func TestBeeBodyCutLogged(t *testing.T) {
	bee := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Length", "100")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("0123456789"))
		w.(http.Flusher).Flush()
		conn, _, err := w.(http.Hijacker).Hijack()
		if err == nil {
			conn.Close()
		}
	}))
	defer bee.Close()
	beeURL, _ := url.Parse(bee.URL)

	var buf syncBuffer
	logger := log.NewLogger("envelope-test", log.WithSink(&buf), log.WithVerbosity(log.VerbosityInfo))
	env := httptest.NewServer((&Api{logger: logger, beeURL: beeURL}).newRouter())
	defer env.Close()

	// The client sees the response cut too: either no response at all (the
	// envelope had not flushed anything yet) or a short body.
	resp, err := httpGet(t, env.URL+"/bytes/x")
	if err == nil {
		b, rerr := io.ReadAll(resp.Body)
		resp.Body.Close()
		if rerr == nil || len(b) == 100 {
			t.Fatalf("read %d bytes, err %v: want the body cut short", len(b), rerr)
		}
	}

	want := []string{`"level"="error"`, `"msg"="bee api proxy"`, "read error during body copy"}
	deadline := time.Now().Add(2 * time.Second)
	for {
		got := buf.String()
		missing := ""
		for _, w := range want {
			if !strings.Contains(got, w) {
				missing = w
			}
		}
		if missing == "" {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("log %q does not contain %q", got, missing)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// syncBuffer is a bytes.Buffer safe for a logger writing from the server's
// goroutines while the test reads it.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func TestBeeAPIURL(t *testing.T) {
	for addr, want := range map[string]string{
		"":               "http://127.0.0.1:1633",
		":1633":          "http://127.0.0.1:1633",
		"localhost:1634": "http://localhost:1634",
		"0.0.0.0:1700":   "http://127.0.0.1:1700",
	} {
		cfg := viper.New()
		cfg.Set(optionBeeAPIAddr, addr)
		u, err := beeAPIURL(cfg)
		if err != nil {
			t.Fatalf("%q: %v", addr, err)
		}
		if u.String() != want {
			t.Fatalf("%q -> %s, want %s", addr, u, want)
		}
	}
}

// fakeChunks stands in for the node's RPCService.
type fakeChunks struct {
	chunks map[string][]byte
	err    error

	mu sync.Mutex // guards uploads; POST /bytes pushes chunks concurrently

	// Uploads: what Put got, and what it answers.
	uploads   []fakeUpload
	uploadErr error
}

type fakeUpload struct {
	addr        swarm.Address
	data, stamp []byte
}

func (f *fakeChunks) Get(_ context.Context, addr swarm.Address) (swarm.Chunk, error) {
	if f.err != nil {
		return nil, f.err
	}
	data, ok := f.chunks[addr.String()]
	if !ok {
		return nil, storage.ErrNotFound
	}
	return swarm.NewChunk(addr, data), nil
}

func (f *fakeChunks) Put(_ context.Context, addr swarm.Address, data, stamp []byte) (*node.UploadReceipt, error) {
	f.mu.Lock()
	f.uploads = append(f.uploads, fakeUpload{addr: addr, data: data, stamp: stamp})
	f.mu.Unlock()
	if f.uploadErr != nil {
		return nil, f.uploadErr
	}
	return &node.UploadReceipt{Address: addr}, nil
}

// TestChunkGetDirect checks that GET /chunks/{address} is served from the
// node's netstore in-process, without touching bee's HTTP API.
func TestChunkGetDirect(t *testing.T) {
	const found = "aa00000000000000000000000000000000000000000000000000000000000000"
	const missing = "bb00000000000000000000000000000000000000000000000000000000000000"
	data := []byte{0x03, 0, 0, 0, 0, 0, 0, 0, 0xde, 0xad, 0xbe}

	bee := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("bee api called: %s %s", r.Method, r.URL.Path)
	}))
	defer bee.Close()
	beeURL, _ := url.Parse(bee.URL)

	newEnv := func(chunks *fakeChunks) *httptest.Server {
		api := &Api{beeURL: beeURL}
		if chunks != nil {
			api.chunks = chunks
		}
		srv := httptest.NewServer(api.newRouter())
		t.Cleanup(srv.Close)
		return srv
	}
	store := &fakeChunks{chunks: map[string][]byte{found: data}}

	tests := []struct {
		name     string
		chunks   *fakeChunks
		addr     string
		status   int
		wantBody []byte
	}{
		{"found", store, found, http.StatusOK, data},
		{"not found", store, missing, http.StatusNotFound, nil},
		{"no peers", &fakeChunks{err: topology.ErrNotFound}, found, http.StatusServiceUnavailable, nil},
		{"other error", &fakeChunks{err: io.ErrUnexpectedEOF}, found, http.StatusInternalServerError, nil},
		{"no node", nil, found, http.StatusServiceUnavailable, nil},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			env := newEnv(tc.chunks)
			resp, err := httpGet(t, env.URL+"/chunks/"+tc.addr)
			if err != nil {
				t.Fatalf("get: %v", err)
			}
			body, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			if resp.StatusCode != tc.status {
				t.Fatalf("status = %d, want %d (body %s)", resp.StatusCode, tc.status, body)
			}
			if tc.wantBody != nil {
				if !bytes.Equal(body, tc.wantBody) {
					t.Fatalf("body = %x, want %x", body, tc.wantBody)
				}
				if ct := resp.Header.Get("Content-Type"); ct != "binary/octet-stream" {
					t.Fatalf("content-type = %q", ct)
				}
			}
			if got := resp.Header.Get("X-Content-Type-Options"); got != "nosniff" {
				t.Fatalf("X-Content-Type-Options = %q, want nosniff", got)
			}
		})
	}
}

// TestHostForwardedToBee checks that bee sees the Host the caller used, not its
// own address: bee routes <cid>.swarm.localhost sites by Host and compares
// Origin with Host for its same-origin checks.
func TestHostForwardedToBee(t *testing.T) {
	var gotHost string
	bee := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotHost = r.Host
	}))
	defer bee.Close()
	beeURL, _ := url.Parse(bee.URL)
	env := startEnvelopeAgainst(t, beeURL.Host)
	envURL, _ := url.Parse(env)

	tests := []struct {
		name, method, path, host string
	}{
		{"envelope address", http.MethodGet, "/health", envURL.Host},
		{"subdomain site", http.MethodGet, "/", "bah5acgza.swarm.localhost:1733"},
		{"custom domain", http.MethodPost, "/bytes", "swarm.test:8443"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			gotHost = ""
			req, _ := http.NewRequestWithContext(t.Context(), tc.method, env+tc.path, nil)
			req.Host = tc.host
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatalf("do: %v", err)
			}
			resp.Body.Close()
			if gotHost != tc.host {
				t.Fatalf("bee got Host %q, want %q", gotHost, tc.host)
			}
		})
	}
}

// TestUpgradeForwardedToBee checks that a connection upgrade (as used by bee's
// websocket routes, e.g. /pss/subscribe/{topic}) is forwarded to bee with the
// caller's Host, which bee's websocket origin check compares with Origin, and
// that the upgraded connection carries data both ways.
func TestUpgradeForwardedToBee(t *testing.T) {
	var gotPath, gotHost string
	bee := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath, gotHost = r.URL.Path, r.Host
		if !strings.EqualFold(r.Header.Get("Upgrade"), "websocket") {
			http.Error(w, "upgrade required", http.StatusUpgradeRequired)
			return
		}
		conn, rw, err := http.NewResponseController(w).Hijack()
		if err != nil {
			t.Errorf("hijack: %v", err)
			return
		}
		defer conn.Close()
		_, _ = rw.WriteString("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\r\n")
		_ = rw.Flush()
		// echo one line back
		line, err := rw.ReadString('\n')
		if err != nil {
			return
		}
		_, _ = rw.WriteString("echo:" + line)
		_ = rw.Flush()
	}))
	defer bee.Close()
	beeURL, _ := url.Parse(bee.URL)
	env := startEnvelopeAgainst(t, beeURL.Host)
	envURL, _ := url.Parse(env)

	conn, err := (&net.Dialer{}).DialContext(t.Context(), "tcp", envURL.Host)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))

	_, err = io.WriteString(conn, "GET /pss/subscribe/topic HTTP/1.1\r\nHost: "+envURL.Host+
		"\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\r\n")
	if err != nil {
		t.Fatalf("write request: %v", err)
	}
	br := bufio.NewReader(conn)
	resp, err := http.ReadResponse(br, nil)
	if err != nil {
		t.Fatalf("read response: %v", err)
	}
	if resp.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("status = %d, want %d", resp.StatusCode, http.StatusSwitchingProtocols)
	}
	if gotPath != "/pss/subscribe/topic" {
		t.Fatalf("bee got path %q", gotPath)
	}
	if gotHost != envURL.Host {
		t.Fatalf("bee got Host %q, want %q", gotHost, envURL.Host)
	}

	if _, err := io.WriteString(conn, "hello\n"); err != nil {
		t.Fatalf("write: %v", err)
	}
	line, err := br.ReadString('\n')
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if line != "echo:hello\n" {
		t.Fatalf("got %q, want %q", line, "echo:hello\n")
	}
}
