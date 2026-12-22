// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package envapi

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/ethersphere/bee/v2/pkg/node"
	"github.com/ethersphere/bee/v2/pkg/swarm"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// metricsNamespace is prefixed to the envelope's metrics, to tell them from
// bee's.
const metricsNamespace = "envelope"

// transportInProcess is the transport label of calls made directly to the
// embedded node. Another way to reach a node gets a label of its own, so the
// two can be compared.
const transportInProcess = "in_process"

// metrics are the envelope's own metrics. The Server keeps one set for its
// whole life, so the counts carry over when the node's router takes over.
type metrics struct {
	registry         *prometheus.Registry
	requestDuration  *prometheus.HistogramVec
	nodeCallDuration *prometheus.HistogramVec
	nodeCallsRunning *prometheus.GaugeVec
}

func newMetrics() *metrics {
	m := &metrics{
		registry: prometheus.NewRegistry(),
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
		nodeCallDuration: prometheus.NewHistogramVec(
			prometheus.HistogramOpts{
				Namespace: metricsNamespace,
				Name:      "node_call_duration_seconds",
				Help:      "Duration of the chunk calls to the node, by operation, transport and result. A put tried again for lack of peers counts once per try.",
				// From an in-process read of a local chunk to a slow push. The
				// low end is fine enough to show what a transport adds.
				Buckets: []float64{.00001, .000025, .00005, .0001, .00025, .0005, .001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30, 60},
			},
			[]string{"op", "transport", "result"},
		),
		nodeCallsRunning: prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Namespace: metricsNamespace,
				Name:      "node_calls_in_flight",
				Help:      "Chunk calls to the node that are running now, by operation and transport.",
			},
			[]string{"op", "transport"},
		),
	}
	m.registry.MustRegister(m.requestDuration, m.nodeCallDuration, m.nodeCallsRunning)
	return m
}

// handler serves the metrics in the Prometheus format.
func (m *metrics) handler() http.Handler {
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{})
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

// measuredChunks is a node's chunk service that records its calls.
type measuredChunks struct {
	node.Chunks
	metrics   *metrics
	transport string
}

func (c measuredChunks) Get(ctx context.Context, addr swarm.Address) (ch swarm.Chunk, err error) {
	defer c.metrics.nodeCall("get", c.transport)(&err)
	return c.Chunks.Get(ctx, addr)
}

func (c measuredChunks) Put(ctx context.Context, addr swarm.Address, data, stamp []byte) (receipt *node.UploadReceipt, err error) {
	defer c.metrics.nodeCall("put", c.transport)(&err)
	return c.Chunks.Put(ctx, addr, data, stamp)
}

// nodeCall records the start of a call to the node, and returns the function
// that records its end with the error it gave.
func (m *metrics) nodeCall(op, transport string) func(*error) {
	running := m.nodeCallsRunning.WithLabelValues(op, transport)
	running.Inc()
	start := time.Now()
	return func(err *error) {
		running.Dec()
		m.nodeCallDuration.WithLabelValues(op, transport, callResult(*err)).Observe(time.Since(start).Seconds())
	}
}

// callResult is the result label of a call to the node: ok, canceled when
// the caller gave up, or the node's error code (not_found, unavailable,
// invalid, internal).
func callResult(err error) string {
	if err == nil {
		return "ok"
	}
	if errors.Is(err, context.Canceled) {
		return "canceled"
	}
	var chErr *node.ChunkError
	if errors.As(err, &chErr) {
		return strings.ReplaceAll(chErr.Code.String(), " ", "_")
	}
	return "internal"
}
