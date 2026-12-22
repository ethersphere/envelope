// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package envapi

import (
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/ethersphere/bee/v2/pkg/cac"
	"github.com/prometheus/client_golang/prometheus"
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
