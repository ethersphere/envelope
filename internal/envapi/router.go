// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package envapi

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strconv"

	"github.com/ethersphere/bee/v2/pkg/jsonhttp"
	"github.com/ethersphere/bee/v2/pkg/log"
	"github.com/ethersphere/bee/v2/pkg/storage"
	"github.com/ethersphere/bee/v2/pkg/swarm"
	"github.com/ethersphere/bee/v2/pkg/topology"
	"github.com/spf13/viper"
)

const (
	// optionBeeAPIAddr is bee's own listen-address option; the envelope reads it
	// from the shared config to know where to forward proxied calls.
	optionBeeAPIAddr  = "api-addr"
	defaultBeeAPIAddr = "127.0.0.1:1633"
)

// beeAPIURL resolves the base URL of the bee API that the node bootstraps.
// A listen address with no host (e.g. ":1633") is reached via loopback.
func beeAPIURL(cfg *viper.Viper) (*url.URL, error) {
	addr := defaultBeeAPIAddr
	if cfg != nil {
		if a := cfg.GetString(optionBeeAPIAddr); a != "" {
			addr = a
		}
	}
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return nil, fmt.Errorf("parse bee api address %q: %w", addr, err)
	}
	if host == "" || host == "0.0.0.0" || host == "::" {
		host = "127.0.0.1"
	}
	return &url.URL{Scheme: "http", Host: net.JoinHostPort(host, port)}, nil
}

// newBeeProxy returns a reverse proxy that forwards requests unchanged (method,
// path, query, headers including Host, body) to the bee API and relays bee's
// response — status, headers and body — back to the caller. Websocket upgrades
// (e.g. /chunks/stream) are proxied as well. A failure to reach bee is logged
// and answered with 502 Bad Gateway.
func newBeeProxy(target *url.URL, logger log.Logger) *httputil.ReverseProxy {
	return &httputil.ReverseProxy{
		Rewrite: func(r *httputil.ProxyRequest) {
			r.SetURL(target)
			// Keep the caller's Host: bee routes <cid>.swarm.localhost sites by
			// Host and compares Origin with Host for its same-origin checks.
			r.Out.Host = r.In.Host
		},
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
			if errors.Is(err, context.Canceled) {
				// The client went away; bee is fine.
				logger.Debug("proxy request canceled by client", "method", r.Method, "path", r.URL.Path)
			} else {
				logger.Error(err, "bee api unavailable", "method", r.Method, "path", r.URL.Path, "bee", target.String())
			}
			http.Error(w, fmt.Sprintf("bee api unavailable: %v", err), http.StatusBadGateway)
		},
	}
}

func (api *Api) newRouter() http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("/envelope/ping", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		fmt.Fprintln(w, "pong")
	})

	logger := api.logger
	if logger == nil {
		logger = log.Noop
	}
	proxy := newBeeProxy(api.beeURL, logger)

	// Chunk read: GET /chunks/{address} is served in-process from the node's
	// netstore rather than proxied. The pattern also matches HEAD and the
	// websocket stream (GET /chunks/stream); those still go to bee, so HEAD
	// keeps bee's local-only existence check.
	mux.Handle("GET /chunks/{address}", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodHead || r.PathValue("address") == "stream" {
			proxy.ServeHTTP(w, r)
			return
		}
		api.chunkGetHandler(w, r)
	}))

	// Everything the envelope doesn't serve itself goes to bee's API
	// unchanged, so the envelope port exposes bee's whole API: method, path,
	// query, headers and body are forwarded, and bee's status, headers and
	// body come back as they are. Websocket upgrades are forwarded too.
	mux.Handle("/", proxy)

	return mux
}

// chunkGetHandler mirrors bee's GET /chunks/{address}, but fetches the chunk
// directly from the embedded node's netstore (local lookup, then network
// retrieval) instead of going over bee's HTTP API.
func (api *Api) chunkGetHandler(w http.ResponseWriter, r *http.Request) {
	if api.chunks == nil {
		jsonhttp.ServiceUnavailable(w, "node not available")
		return
	}

	address, err := swarm.ParseHexAddress(r.PathValue("address"))
	if err != nil || !address.IsValidNonEmpty() {
		jsonhttp.BadRequest(w, "invalid chunk address")
		return
	}

	chunk, err := api.chunks.GetChunk(r.Context(), address)
	if err != nil {
		switch {
		case errors.Is(err, storage.ErrNotFound):
			jsonhttp.NotFound(w, "chunk not found")
		case errors.Is(err, topology.ErrNotFound):
			jsonhttp.ServiceUnavailable(w, "chunk could not be retrieved because no usable peer was available")
		default:
			jsonhttp.InternalServerError(w, "read chunk failed")
		}
		return
	}

	w.Header().Set("Content-Type", "binary/octet-stream")
	w.Header().Set("Content-Length", strconv.Itoa(len(chunk.Data())))
	_, _ = io.Copy(w, bytes.NewReader(chunk.Data()))
}
