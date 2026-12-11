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
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	beeapi "github.com/ethersphere/bee/v2/pkg/api"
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
// and answered with 502 Bad Gateway. Errors after bee's response has started
// (bee cutting the body) go to the envelope logger, not the standard log.
func newBeeProxy(target *url.URL, logger log.Logger) *httputil.ReverseProxy {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	// Forward the caller's Accept-Encoding as is. Otherwise the transport asks
	// bee for gzip on its own, decompresses the reply and drops Content-Length,
	// so callers that did not ask for gzip lose the length bee sent.
	transport.DisableCompression = true
	return &httputil.ReverseProxy{
		Transport: transport,
		ErrorLog:  newErrorLog(logger, "bee api proxy"),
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

	// Routes the envelope serves itself get the same response headers bee
	// adds to its own routes. Proxied routes don't: bee sets them there.
	own := func(h http.HandlerFunc) http.Handler {
		return noSniffHandler(newCORSHandler(api.corsAllowedOrigins, h))
	}

	mux.Handle("/envelope/ping", own(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		fmt.Fprintln(w, "pong")
	}))

	logger := api.logger
	if logger == nil {
		logger = log.Noop
	}
	proxy := newBeeProxy(api.beeURL, logger)

	// Chunk read: GET /chunks/{address} for a plain hex address is served
	// in-process from the node's netstore. Everything else on this pattern
	// goes to bee, which already handles it: HEAD (bee's local-only existence
	// check), the websocket stream, CIDs and ENS names, invalid addresses, and
	// requests that use ACT or Swarm-Cache.
	chunkGet := own(api.chunkGetHandler)
	mux.Handle("GET /chunks/{address}", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !servedInProcess(r) {
			proxy.ServeHTTP(w, r)
			return
		}
		chunkGet.ServeHTTP(w, r)
	}))

	// Everything the envelope doesn't serve itself goes to bee's API
	// unchanged, so the envelope port exposes bee's whole API: method, path,
	// query, headers and body are forwarded, and bee's status, headers and
	// body come back as they are. Websocket upgrades are forwarded too.
	mux.Handle("/", proxy)

	return mux
}

// proxiedChunkHeaders are request headers that change how bee serves
// GET /chunks/{address}. The in-process handler doesn't implement them, so a
// request carrying any of them is proxied to bee.
var proxiedChunkHeaders = []string{
	beeapi.SwarmActHeader,
	beeapi.SwarmActTimestampHeader,
	beeapi.SwarmActPublisherHeader,
	beeapi.SwarmActHistoryAddressHeader,
	beeapi.SwarmCacheHeader,
}

// servedInProcess reports whether a GET /chunks/{address} request is one the
// envelope serves itself: a GET for a valid, non-zero hex address with none
// of the headers in proxiedChunkHeaders.
func servedInProcess(r *http.Request) bool {
	if r.Method != http.MethodGet {
		return false
	}
	address, err := swarm.ParseHexAddress(r.PathValue("address"))
	if err != nil || !address.IsValidNonEmpty() {
		return false
	}
	for _, h := range proxiedChunkHeaders {
		if _, ok := r.Header[h]; ok {
			return false
		}
	}
	return true
}

// chunkGetHandler mirrors bee's GET /chunks/{address}, but fetches the chunk
// directly from the embedded node's netstore (local lookup, then network
// retrieval) instead of going over bee's HTTP API. The router only sends it
// requests that pass servedInProcess.
func (api *Api) chunkGetHandler(w http.ResponseWriter, r *http.Request) {
	if api.chunks == nil {
		jsonhttp.ServiceUnavailable(w, "node not available")
		return
	}

	address, err := swarm.ParseHexAddress(r.PathValue("address"))
	if err != nil {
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

// noSniffHandler sets X-Content-Type-Options: nosniff, as bee does on every
// response of its API.
func noSniffHandler(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Content-Type-Options", "nosniff")
		h.ServeHTTP(w, r)
	})
}

// corsAllowedHeaders is the Access-Control-Allow-Headers value bee sends; the
// list is copied from bee's corsHandler.
var corsAllowedHeaders = strings.Join([]string{
	"User-Agent", "Accept", "X-Requested-With", "Access-Control-Request-Headers", "Access-Control-Request-Method", "Accept-Ranges", "Content-Encoding",
	beeapi.AuthorizationHeader, beeapi.AcceptEncodingHeader, beeapi.ContentTypeHeader, beeapi.ContentDispositionHeader, beeapi.RangeHeader, beeapi.OriginHeader,
	beeapi.SwarmTagHeader, beeapi.SwarmPinHeader, beeapi.SwarmEncryptHeader, beeapi.SwarmIndexDocumentHeader, beeapi.SwarmErrorDocumentHeader, beeapi.SwarmCollectionHeader,
	beeapi.SwarmPostageBatchIdHeader, beeapi.SwarmPostageStampHeader, beeapi.SwarmDeferredUploadHeader, beeapi.SwarmRedundancyLevelHeader,
	beeapi.SwarmRedundancyStrategyHeader, beeapi.SwarmRedundancyFallbackModeHeader, beeapi.SwarmChunkRetrievalTimeoutHeader, beeapi.SwarmLookAheadBufferSizeHeader,
	beeapi.SwarmFeedIndexHeader, beeapi.SwarmFeedIndexNextHeader, beeapi.SwarmSocSignatureHeader, beeapi.SwarmOnlyRootChunk, beeapi.GasPriceHeader, beeapi.GasLimitHeader, beeapi.FeePriorityHeader, beeapi.GasFeeBumpPercentHeader, beeapi.ImmutableHeader,
	beeapi.SwarmActHeader, beeapi.SwarmActTimestampHeader, beeapi.SwarmActPublisherHeader, beeapi.SwarmActHistoryAddressHeader,
	beeapi.SwarmSocFieldsHeader, beeapi.SwarmCacheWrappedChunkHeader, beeapi.SwarmCacheHeader,
}, ", ")

// newCORSHandler sets CORS response headers the way bee's corsHandler does,
// from the same cors-allowed-origins option. The envelope's own routes are all
// reads, so bee's rejection of cross-origin state-changing requests does not
// apply here.
func newCORSHandler(allowedOrigins []string, h http.Handler) http.Handler {
	wildcard := slices.Contains(allowedOrigins, "*")
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if o := r.Header.Get("Origin"); o != "" && checkOrigin(r, allowedOrigins) {
			// A wildcard lets any page read responses, so it must not also
			// grant access to credentialed requests.
			if isOriginListed(o, allowedOrigins) || !wildcard {
				w.Header().Set("Access-Control-Allow-Credentials", "true")
			}
			w.Header().Set("Access-Control-Allow-Origin", o)
			w.Header().Set("Access-Control-Allow-Headers", corsAllowedHeaders)
			w.Header().Set("Access-Control-Allow-Methods", "GET, HEAD, OPTIONS, POST, PUT, PATCH, DELETE")
			w.Header().Set("Access-Control-Max-Age", "3600")
		}
		h.ServeHTTP(w, r)
	})
}

// isOriginListed reports whether origin is one of the allowed origins, not
// counting the wildcard.
func isOriginListed(origin string, allowedOrigins []string) bool {
	for _, v := range allowedOrigins {
		if v != "*" && equalASCIIFold(origin, v) {
			return true
		}
	}
	return false
}

// checkOrigin reports whether the request's Origin is allowed: listed, the
// wildcard is set, or it is the request's own scheme and host.
func checkOrigin(r *http.Request, allowedOrigins []string) bool {
	origin := r.Header["Origin"]
	if len(origin) == 0 {
		return true
	}
	scheme := "http"
	if r.TLS != nil {
		scheme = "https"
	}
	self := scheme + "://" + r.Host
	for _, v := range append(slices.Clone(allowedOrigins), self) {
		if v == "*" || equalASCIIFold(origin[0], v) {
			return true
		}
	}
	return false
}

// equalASCIIFold reports whether s and t are equal, ignoring ASCII case only,
// as bee compares origins.
func equalASCIIFold(s, t string) bool {
	for s != "" && t != "" {
		sr, size := utf8.DecodeRuneInString(s)
		s = s[size:]
		tr, size := utf8.DecodeRuneInString(t)
		t = t[size:]
		if sr == tr {
			continue
		}
		if 'A' <= sr && sr <= 'Z' {
			sr = sr + 'a' - 'A'
		}
		if 'A' <= tr && tr <= 'Z' {
			tr = tr + 'a' - 'A'
		}
		if sr != tr {
			return false
		}
	}
	return s == t
}
