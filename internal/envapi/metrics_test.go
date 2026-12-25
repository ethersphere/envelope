// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package envapi

import (
	"context"
	"errors"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/ethersphere/bee/v2/pkg/cac"
	"github.com/ethersphere/bee/v2/pkg/node"
	"github.com/ethersphere/bee/v2/pkg/storage"
	"github.com/ethersphere/bee/v2/pkg/swarm"
	"github.com/ethersphere/bee/v2/pkg/topology"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	dto "github.com/prometheus/client_model/go"
)

// TestRequestMetrics checks that a request the envelope serves is counted
// under its route pattern, method and status code, with and without /v1, and
// that a request forwarded to bee is not counted.
func TestRequestMetrics(t *testing.T) {
	bee := httptest.NewServer(&fakeBee{})
	defer bee.Close()
	beeURL, err := url.Parse(bee.URL)
	if err != nil {
		t.Fatal(err)
	}
	ch, err := cac.New([]byte("counted"))
	if err != nil {
		t.Fatal(err)
	}
	found := ch.Address().String()
	missing := strings.Repeat("ab", 32)

	m := newMetrics()
	router := (&Api{
		beeURL:  beeURL,
		metrics: m,
		chunks:  &fakeChunks{chunks: map[string][]byte{found: ch.Data()}},
	}).newRouter()
	for _, req := range []struct{ method, path string }{
		{http.MethodGet, "/envelope/ping"},
		{http.MethodHead, "/envelope/ping"},
		{http.MethodGet, "/chunks/" + found},
		{http.MethodGet, "/v1/chunks/" + found},
		{http.MethodGet, "/chunks/" + missing},
		// Bee's: a route the envelope doesn't have, and a request on one of
		// its routes that it leaves to bee.
		{http.MethodGet, "/health"},
		{http.MethodHead, "/chunks/" + found},
	} {
		r := httptest.NewRequestWithContext(t.Context(), req.method, req.path, nil)
		router.ServeHTTP(httptest.NewRecorder(), r)
	}

	want := map[string]uint64{
		"code=200 method=get route=/envelope/ping":    1,
		"code=200 method=head route=/envelope/ping":   1,
		"code=200 method=get route=/chunks/{address}": 2,
		"code=404 method=get route=/chunks/{address}": 1,
	}
	if got := histogramCounts(t, m.requestDuration); !maps.Equal(got, want) {
		t.Fatalf("counted requests = %v, want %v", got, want)
	}
}

// TestMetricsRoute checks that GET /metrics serves bee's metrics with the
// envelope's, without counting itself; that other methods and /v1/metrics
// stay bee's; and that the scrape fails when bee's metrics do.
func TestMetricsRoute(t *testing.T) {
	beeRegistry := prometheus.NewRegistry()
	beeCounter := prometheus.NewCounter(prometheus.CounterOpts{Namespace: "bee", Name: "test_total", Help: "A bee metric."})
	beeRegistry.MustRegister(beeCounter)
	beeCounter.Add(7)
	var beeDown atomic.Bool
	bee := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.URL.Path == "/metrics" {
			if beeDown.Load() {
				http.Error(w, "down", http.StatusServiceUnavailable)
				return
			}
			promhttp.HandlerFor(beeRegistry, promhttp.HandlerOpts{}).ServeHTTP(w, r)
			return
		}
		(&fakeBee{}).ServeHTTP(w, r)
	}))
	defer bee.Close()
	beeURL, err := url.Parse(bee.URL)
	if err != nil {
		t.Fatal(err)
	}
	m := newMetrics()
	router := (&Api{beeURL: beeURL, metrics: m}).newRouter()
	do := func(method, path string) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), method, path, nil))
		return rec
	}

	do(http.MethodGet, "/envelope/ping")
	c := measuredChunks{Chunks: &fakeChunks{}, metrics: m, transport: transportInProcess}
	_, _ = c.Get(t.Context(), swarm.ZeroAddress)
	do(http.MethodGet, "/metrics")

	for _, path := range []string{"/metrics"} {
		rec := do(http.MethodGet, path)
		if rec.Code != http.StatusOK || !strings.HasPrefix(rec.Header().Get("Content-Type"), "text/plain") || rec.Header().Get("X-From-Bee") != "" {
			t.Fatalf("%s: got %d %q, want the envelope's 200 text/plain", path, rec.Code, rec.Header().Get("Content-Type"))
		}
		body := rec.Body.String()
		for _, want := range []string{
			`bee_test_total 7`,
			`envelope_request_duration_seconds_count{code="200",method="get",route="/envelope/ping"} 1`,
			`envelope_node_call_duration_seconds_count{op="get",result="internal",transport="in_process"} 1`,
			`envelope_node_calls_in_flight{op="get",transport="in_process"} 0`,
		} {
			if !strings.Contains(body, want+"\n") {
				t.Errorf("%s: metrics lack %s", path, want)
			}
		}
		if strings.Contains(body, "/metrics") {
			t.Errorf("%s: the metrics route counts itself", path)
		}
		if t.Failed() {
			t.Log(body)
		}
	}

	for _, req := range []struct{ method, path string }{
		{http.MethodPost, "/metrics"},
		{http.MethodGet, "/v1/metrics"},
		{http.MethodGet, "/envelope/metrics"},
	} {
		if do(req.method, req.path).Header().Get("X-From-Bee") != "yes" {
			t.Errorf("%s %s: answered by the envelope, want bee", req.method, req.path)
		}
	}

	beeDown.Store(true)
	if rec := do(http.MethodGet, "/metrics"); rec.Code != http.StatusInternalServerError {
		t.Errorf("bee's metrics failing: got %d, want 500", rec.Code)
	}
}

// TestNodeCallMetrics checks that calls to the node are counted by
// operation, transport and result, and as in flight while they run.
func TestNodeCallMetrics(t *testing.T) {
	m := newMetrics()
	inner := &stubChunks{}
	c := measuredChunks{Chunks: inner, metrics: m, transport: transportInProcess}

	for _, err := range []error{
		nil,
		&node.ChunkError{Code: node.ChunkErrorNotFound, Err: storage.ErrNotFound},
		&node.ChunkError{Code: node.ChunkErrorUnavailable, Err: topology.ErrNotFound},
		&node.ChunkError{Code: node.ChunkErrorInvalid, Err: node.ErrChunkInvalidAddress},
		&node.ChunkError{Code: node.ChunkErrorInternal, Err: context.DeadlineExceeded},
		&node.ChunkError{Code: node.ChunkErrorInternal, Err: context.Canceled},
		errors.New("not a chunk error"),
	} {
		inner.call = func(op string) error {
			if got := gaugeValue(t, m.nodeCallsRunning.WithLabelValues(op, transportInProcess)); got != 1 {
				t.Errorf("%s in flight during the call = %v, want 1", op, got)
			}
			return err
		}
		if _, got := c.Get(t.Context(), swarm.ZeroAddress); !errors.Is(got, err) {
			t.Fatalf("get error = %v, want %v", got, err)
		}
		if _, got := c.Put(t.Context(), swarm.ZeroAddress, nil, nil); !errors.Is(got, err) {
			t.Fatalf("put error = %v, want %v", got, err)
		}
	}

	want := make(map[string]uint64)
	for _, op := range []string{"get", "put"} {
		if got := gaugeValue(t, m.nodeCallsRunning.WithLabelValues(op, transportInProcess)); got != 0 {
			t.Errorf("%s in flight after the calls = %v, want 0", op, got)
		}
		for result, n := range map[string]uint64{"ok": 1, "not_found": 1, "unavailable": 1, "invalid": 1, "internal": 2, "canceled": 1} {
			want["op="+op+" result="+result+" transport=in_process"] = n
		}
	}
	if got := histogramCounts(t, m.nodeCallDuration); !maps.Equal(got, want) {
		t.Fatalf("counted calls = %v, want %v", got, want)
	}
}

// gaugeValue returns the value of g.
func gaugeValue(t *testing.T, g prometheus.Gauge) float64 {
	t.Helper()
	var m dto.Metric
	if err := g.Write(&m); err != nil {
		t.Fatal(err)
	}
	return m.GetGauge().GetValue()
}

// stubChunks is a node's chunk service whose calls give call's error.
type stubChunks struct {
	call func(op string) error
}

func (s *stubChunks) Get(context.Context, swarm.Address) (swarm.Chunk, error) {
	return nil, s.call("get")
}

func (s *stubChunks) Put(context.Context, swarm.Address, []byte, []byte) (*node.UploadReceipt, error) {
	return nil, s.call("put")
}

// histogramCounts returns the number of observations of each of c's
// histograms, by its labels in name order.
func histogramCounts(t *testing.T, c prometheus.Collector) map[string]uint64 {
	t.Helper()
	reg := prometheus.NewPedanticRegistry()
	if err := reg.Register(c); err != nil {
		t.Fatal(err)
	}
	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	counts := make(map[string]uint64)
	for _, f := range families {
		for _, m := range f.GetMetric() {
			var labels []string
			for _, l := range m.GetLabel() {
				labels = append(labels, l.GetName()+"="+l.GetValue())
			}
			counts[strings.Join(labels, " ")] = m.GetHistogram().GetSampleCount()
		}
	}
	return counts
}
