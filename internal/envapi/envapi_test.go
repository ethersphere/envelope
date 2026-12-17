// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package envapi

import (
	"context"
	"crypto/rand"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ethersphere/bee/v2/pkg/node"
	"github.com/ethersphere/bee/v2/pkg/postage"
	"github.com/ethersphere/bee/v2/pkg/swarm"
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
	// The node cancels the context it gave Start before it calls Stop; that
	// must not cut the requests Stop waits for.
	nodeCtx, cancelNode := context.WithCancel(t.Context())
	s := &Server{}
	addr, err := s.start(nodeCtx, nil, cfg)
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

	cancelNode()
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

// blockingStamper is a stamper whose Stamp waits for release.
type blockingStamper struct {
	postage.Stamper
	started, release chan struct{}
}

func (s blockingStamper) Stamp(swarm.Address, swarm.Address) (*postage.Stamp, error) {
	close(s.started)
	<-s.release
	return &postage.Stamp{}, nil
}

// TestStampGate checks that closing the gate waits for a stamp being
// issued, so it is counted before the node saves its issuers, and refuses
// every stamp after it.
func TestStampGate(t *testing.T) {
	gate := &stampGate{}
	inner := blockingStamper{started: make(chan struct{}), release: make(chan struct{})}
	s := gate.wrap(inner)

	stamped := make(chan error, 1)
	go func() {
		_, err := s.Stamp(swarm.ZeroAddress, swarm.ZeroAddress)
		stamped <- err
	}()
	<-inner.started

	closed := make(chan struct{})
	go func() {
		gate.close()
		close(closed)
	}()
	select {
	case <-closed:
		t.Fatal("the gate closed while a stamp was being issued")
	case <-time.After(100 * time.Millisecond):
	}
	close(inner.release)
	if err := <-stamped; err != nil {
		t.Fatalf("stamp being issued: %v", err)
	}
	<-closed

	if _, err := s.Stamp(swarm.ZeroAddress, swarm.ZeroAddress); !errors.Is(err, errStopping) {
		t.Fatalf("stamp after close: got %v, want %v", err, errStopping)
	}
	// A nil gate, as in tests that build the API by hand, never closes.
	var none *stampGate
	none.close()
	if got := none.wrap(inner); got != postage.Stamper(inner) {
		t.Fatal("a nil gate wrapped the stamper")
	}
}

// TestStopEndsLongUploads checks Stop with an upload still running after
// the timeout, as a large POST /bytes or PUT /stewardship can be: Stop
// cancels it, closes its connection and waits for its handler, and no stamp
// is issued once Stop has returned.
func TestStopEndsLongUploads(t *testing.T) {
	e := newStampingEnv(t, usableBatch())
	chunks := &fakeChunks{}
	cfg := viper.New()
	cfg.Set(optionEnvelopeAPIAddr, "127.0.0.1:0")
	cfg.Set(optionBeeAPIAddr, "127.0.0.1:1") // nothing is proxied
	s := &Server{timeout: 200 * time.Millisecond}
	b := &node.Bee{
		RPCService:    chunks,
		Overlay:       swarm.RandAddress(t),
		Stabilized:    func() bool { return true },
		Stamping:      e.stamping,
		Uploads:       newUploadStore(t),
		Pinning:       &testPins{},
		Stewardship:   &fakeStewardship{},
		AccessControl: &node.AccessControl{},
	}
	addr, err := s.start(t.Context(), b, cfg)
	if err != nil {
		t.Fatal(err)
	}

	// A direct upload whose body never ends: a chunk every 10 ms.
	body, write := io.Pipe()
	cut := make(chan struct{}) // closed when the body can't be written any more
	go func() {
		defer close(cut)
		block := make([]byte, swarm.ChunkSize)
		for {
			_, _ = rand.Read(block)
			if _, err := write.Write(block); err != nil {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
	}()
	t.Cleanup(func() { _ = write.Close() })
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "http://"+addr+"/bytes", body)
	if err != nil {
		t.Fatal(err)
	}
	for k, v := range directUpload(e.batch.id) {
		req.Header.Set(k, v)
	}
	go func() {
		if resp, err := http.DefaultClient.Do(req); err == nil {
			resp.Body.Close()
		}
	}()
	if err := waitFor(5*time.Second, func() bool { return pushes(chunks) > 0 }); err != nil {
		t.Fatal("the upload did not start")
	}

	start := time.Now()
	if err := s.Stop(); err == nil {
		t.Fatal("Stop reported a clean shutdown with an upload still running")
	}
	if took := time.Since(start); took > 2*time.Second {
		t.Fatalf("Stop took %v", took)
	}
	if n := s.running.Load(); n != 0 {
		t.Fatalf("%d requests still running after Stop", n)
	}
	st, _, err := (&Api{stamping: e.stamping, gate: s.gate}).newStamper(e.batch.id)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.Stamp(swarm.RandAddress(t), swarm.RandAddress(t)); !errors.Is(err, errStopping) {
		t.Fatalf("stamp after Stop: got %v, want %v", err, errStopping)
	}
	n := pushes(chunks)
	time.Sleep(200 * time.Millisecond)
	if got := pushes(chunks); got != n {
		t.Fatalf("%d chunks pushed after Stop returned", got-n)
	}
	select {
	case <-cut:
	case <-time.After(2 * time.Second):
		t.Fatal("the upload's connection is still open")
	}
	// A second Stop, as the node's context ending makes, returns the same.
	if err := s.Stop(); err == nil {
		t.Fatal("second Stop: got nil, want the first result")
	}
}

func pushes(c *fakeChunks) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.uploads)
}

func waitFor(d time.Duration, cond func() bool) error {
	deadline := time.Now().Add(d)
	for !cond() {
		if time.Now().After(deadline) {
			return errors.New("timed out")
		}
		time.Sleep(5 * time.Millisecond)
	}
	return nil
}

// TestStopEndsLongRequests checks Stop with a request that issues no stamp
// still running after the timeout, as a large download or a slow call to
// bee: Stop closes its connection, which ends its context, and waits for
// its handler.
func TestStopEndsLongRequests(t *testing.T) {
	ended := make(chan struct{})
	slowBee := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
		close(ended)
	}))
	t.Cleanup(slowBee.Close)
	cfg := viper.New()
	cfg.Set(optionEnvelopeAPIAddr, "127.0.0.1:0")
	cfg.Set(optionBeeAPIAddr, strings.TrimPrefix(slowBee.URL, "http://"))
	s := &Server{timeout: 200 * time.Millisecond}
	addr, err := s.start(t.Context(), nil, cfg)
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		if resp, err := httpGet(t, "http://"+addr+"/health"); err == nil {
			resp.Body.Close()
		}
	}()
	if err := waitFor(5*time.Second, func() bool { return s.running.Load() == 1 }); err != nil {
		t.Fatal("the request did not start")
	}

	if err := s.Stop(); err == nil {
		t.Fatal("Stop reported a clean shutdown with a request still running")
	}
	if n := s.running.Load(); n != 0 {
		t.Fatalf("%d requests still running after Stop", n)
	}
	select {
	case <-ended:
	case <-time.After(2 * time.Second):
		t.Fatal("bee's side of the request was not canceled")
	}
}

// TestStartNeedsSeams checks that the envelope refuses to start on a node
// that lacks a seam it serves from, and names each one, rather than quietly
// forwarding those routes to bee.
func TestStartNeedsSeams(t *testing.T) {
	full := func() *node.Bee {
		return &node.Bee{
			RPCService:    &fakeChunks{},
			Overlay:       swarm.RandAddress(t),
			Stabilized:    func() bool { return true },
			Stamping:      &node.Stamping{},
			Uploads:       newUploadStore(t),
			Pinning:       &testPins{},
			Stewardship:   &fakeStewardship{},
			AccessControl: &node.AccessControl{},
		}
	}
	for _, tc := range []struct {
		name  string
		unset func(*node.Bee)
	}{
		{"RPCService", func(b *node.Bee) { b.RPCService = nil }},
		{"Overlay", func(b *node.Bee) { b.Overlay = swarm.ZeroAddress }},
		{"Stabilized", func(b *node.Bee) { b.Stabilized = nil }},
		{"Stamping", func(b *node.Bee) { b.Stamping = nil }},
		{"Uploads", func(b *node.Bee) { b.Uploads = nil }},
		{"Pinning", func(b *node.Bee) { b.Pinning = nil }},
		{"Stewardship", func(b *node.Bee) { b.Stewardship = nil }},
		{"AccessControl", func(b *node.Bee) { b.AccessControl = nil }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := full()
			tc.unset(b)
			cfg := viper.New()
			cfg.Set(optionEnvelopeAPIAddr, "127.0.0.1:0")
			_, err := (&Server{}).start(t.Context(), b, cfg)
			if err == nil {
				t.Fatal("started without " + tc.name)
			}
			if !strings.Contains(err.Error(), tc.name) {
				t.Fatalf("error %q does not name %s", err, tc.name)
			}
		})
	}

	t.Run("all set", func(t *testing.T) {
		cfg := viper.New()
		cfg.Set(optionEnvelopeAPIAddr, "127.0.0.1:0")
		s := &Server{}
		if _, err := s.start(t.Context(), full(), cfg); err != nil {
			t.Fatal(err)
		}
		if err := s.Stop(); err != nil {
			t.Fatal(err)
		}
	})
}
