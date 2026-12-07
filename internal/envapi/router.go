package envapi

import (
	"fmt"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"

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
// path, query, headers, body) to the bee API and relays bee's response —
// status, headers and body — back to the caller. Websocket upgrades (e.g.
// /chunks/stream) are proxied as well.
func newBeeProxy(target *url.URL) *httputil.ReverseProxy {
	return &httputil.ReverseProxy{
		Rewrite: func(r *httputil.ProxyRequest) {
			r.SetURL(target)
			r.Out.Host = target.Host
		},
		ErrorHandler: func(w http.ResponseWriter, _ *http.Request, err error) {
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

	proxy := newBeeProxy(api.beeURL)

	// Chunk write: passthrough to bee's POST /chunks. The raw chunk body and the
	// stamping headers (Swarm-Postage-Batch-Id or Swarm-Postage-Stamp, plus the
	// optional Swarm-Tag) are forwarded as-is; bee validates the chunk size and
	// stamp, and its 201 {"reference": ...} response (with Swarm-Tag) or error is
	// relayed back to the caller unchanged.
	mux.Handle("POST /chunks", proxy)

	// Chunk reads (GET/HEAD /chunks/{address}) and the websocket stream
	// (/chunks/stream) are forwarded verbatim as well.
	mux.Handle("/chunks/", proxy)

	return mux
}
