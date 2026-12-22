// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package envapi

import (
	"net/http"
	"strings"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// metricsNamespace is prefixed to the envelope's metrics, to tell them from
// bee's.
const metricsNamespace = "envelope"

// metrics are the envelope's own metrics. The Server keeps one set for its
// whole life, so the counts carry over when the node's router takes over.
type metrics struct {
	requestDuration *prometheus.HistogramVec
}

func newMetrics() *metrics {
	return &metrics{
		requestDuration: prometheus.NewHistogramVec(
			prometheus.HistogramOpts{
				Namespace: metricsNamespace,
				Name:      "request_duration_seconds",
				Help:      "Duration of the requests the envelope serves itself. A chunk stream counts once, when it ends, for as long as it was open.",
				// From a local chunk read to a large upload.
				Buckets: []float64{.001, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30, 60, 120, 300},
			},
			[]string{"route", "method", "code"},
		),
	}
}

// instrument records the duration, method and status code of the requests h
// serves, under the route that matched.
func (m *metrics) instrument(h http.Handler) http.Handler {
	return promhttp.InstrumentHandlerDuration(m.requestDuration, h, promhttp.WithLabelFromRequest("route", routeLabel))
}

// routeLabel is the path pattern the router matched r with, such as
// /chunks/{address}: never the path itself, which would make a time series
// per address. A route has one label, with or without the /v1 prefix.
func routeLabel(r *http.Request) string {
	_, path, _ := strings.Cut(r.Pattern, " ")
	return strings.TrimPrefix(path, "/"+beeAPIVersion)
}
