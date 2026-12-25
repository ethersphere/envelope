// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package envapi

import (
	"bytes"
	"context"
	"encoding/hex"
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
	"syscall"
	"time"
	"unicode/utf8"

	"github.com/ethersphere/bee/v2/pkg/cac"
	"github.com/ethersphere/bee/v2/pkg/log"
	"github.com/ethersphere/bee/v2/pkg/node"
	"github.com/ethersphere/bee/v2/pkg/postage"
	"github.com/ethersphere/bee/v2/pkg/pusher"
	"github.com/ethersphere/bee/v2/pkg/soc"
	"github.com/ethersphere/bee/v2/pkg/storage"
	"github.com/ethersphere/bee/v2/pkg/swarm"
	"github.com/ethersphere/bee/v2/pkg/topology"
	"github.com/ethersphere/envelope/pkg/jsonhttp"
	"github.com/ethersphere/envelope/pkg/log/httpaccess"
	"github.com/gorilla/handlers"
	"github.com/spf13/viper"
)

const (
	// optionBeeAPIAddr is bee's own listen-address option; the envelope reads it
	// from the shared config to know where to forward proxied calls.
	optionBeeAPIAddr  = "api-addr"
	defaultBeeAPIAddr = "127.0.0.1:1633"

	// beeIdleTimeout is how long bee's API server keeps an idle connection
	// (pkg/node). proxyIdleTimeout, the proxy's, stays below it.
	beeIdleTimeout   = 30 * time.Second
	proxyIdleTimeout = 20 * time.Second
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
// and answered with 502 Bad Gateway, in bee's JSON error format. Errors after
// bee's response has started (bee cutting the body) go to the envelope
// logger, not the standard log.
func newBeeProxy(target *url.URL, logger log.Logger) *httputil.ReverseProxy {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	// Forward the caller's Accept-Encoding as is. Otherwise the transport asks
	// bee for gzip on its own, decompresses the reply and drops Content-Length,
	// so callers that did not ask for gzip lose the length bee sent.
	transport.DisableCompression = true
	// Drop idle connections before bee does (its API server closes them after
	// beeIdleTimeout): a request sent on a connection bee is closing fails,
	// and a POST is not retried.
	transport.IdleConnTimeout = proxyIdleTimeout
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
			msg := proxyErrorMessage(err)
			if errors.Is(err, context.Canceled) {
				// The client went away; bee is fine.
				logger.Debug("proxy request canceled by client", "method", r.Method, "path", r.URL.Path)
			} else {
				logger.Error(err, msg, "method", r.Method, "path", r.URL.Path, "bee", target.String())
			}
			// JSON, as every error bee answers.
			jsonhttp.BadGateway(w, fmt.Sprintf("%s: %v", msg, err))
		},
	}
}

// proxyErrorMessage says what went wrong when the proxy got no response from
// bee: bee could not be reached, or bee took the request and closed the
// connection without answering, as it does when one of its handlers panics.
// Only the first means bee's API is down.
func proxyErrorMessage(err error) string {
	var opErr *net.OpError
	if errors.As(err, &opErr) && opErr.Op == "dial" {
		return "bee api unavailable"
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, syscall.ECONNRESET) {
		return "bee closed the connection without a response"
	}
	return "bee api unavailable"
}

func (api *Api) newRouter() http.Handler {
	mux := http.NewServeMux()

	logger := api.logger
	if logger == nil {
		logger = log.Noop
	}
	metrics := api.metrics
	if metrics == nil {
		metrics = newMetrics()
	}

	// Routes the envelope serves itself get the same response headers bee
	// adds to its own routes, an access log entry like bee's ("envelope api
	// access", at debug level) and the envelope's request metrics
	// (metrics.go). Proxied routes get none of them here: bee sets the
	// headers, and logs and counts the request itself.
	accessLog := httpaccess.NewHTTPAccessLogHandler(logger, nil, "envelope api access")
	own := func(h http.HandlerFunc) http.Handler {
		return metrics.instrument(accessLog(noSniffHandler(newCORSHandler(api.corsAllowedOrigins, h))))
	}

	// GET (and HEAD) only: POST /envelope/{address} is bee's stamp signing
	// route, below. Other methods on this path go to bee, as on its port.
	mux.Handle("GET /envelope/ping", own(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		fmt.Fprintln(w, "pong")
	}))

	proxy := newBeeProxy(api.beeURL, logger)

	// handleAPI registers one of bee's API routes the envelope serves, at
	// its path and under /v1, as bee serves each of them at both.
	handleAPI := func(pattern string, h http.Handler) {
		method, path, _ := strings.Cut(pattern, " ")
		mux.Handle(pattern, h)
		mux.Handle(method+" /"+beeAPIVersion+path, h)
	}

	// Metrics: GET /metrics serves bee's metrics with the envelope's own
	// (metrics.go), for one scrape of the process. Scrapes are neither
	// logged nor counted, as bee does with its /metrics. Other methods go to
	// bee, and so does /v1/metrics: bee has no /v1 copy of this route.
	mux.Handle("GET /metrics", noSniffHandler(newCORSHandler(api.corsAllowedOrigins,
		metrics.handler(api.beeURL, &http.Client{Transport: proxy.Transport}, newErrorLog(logger, "metrics")))))

	// Chunk read: GET /chunks/{address} for a hex address, or an ENS name
	// or a CID that resolves to one (resolve.go), is served in-process from
	// the node's netstore. Everything else on this pattern goes to bee,
	// which already handles it: HEAD (bee's local-only existence check),
	// names that don't resolve, invalid addresses, and requests that use
	// ACT or Swarm-Cache.
	// Chunk stream: a GET /chunks/stream websocket upgrade is served
	// in-process (chunk_stream.go): downloads from the node's netstore,
	// uploads stamped with the node's stamping state or the client's stamp
	// and pushed through the node's RPC service. A download that skips the
	// cache goes to bee on a stream of its own. Bee gets handshakes it
	// refuses and streams that skip the cache by default.
	handleAPI("GET /chunks/stream", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		req, ok := api.inProcessChunkStream(r)
		if !ok {
			proxy.ServeHTTP(w, r)
			return
		}
		own(func(w http.ResponseWriter, r *http.Request) {
			api.chunkStreamHandler(w, r, req)
		}).ServeHTTP(w, r)
	}))

	handleAPI("GET /chunks/{address}", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		address, ok := api.inProcessChunkGet(r)
		if !ok {
			proxy.ServeHTTP(w, r)
			return
		}
		own(func(w http.ResponseWriter, r *http.Request) {
			api.chunkGetHandler(w, r, address)
		}).ServeHTTP(w, r)
	}))

	// Data read: GET and HEAD /bytes/{address} for a hex reference, or an
	// ENS name or a CID that resolves to one (resolve.go), are joined
	// in-process with bee's joiner over the node's RPC service (bytes.go);
	// an ACT reference is decrypted first with the node's access control
	// (act.go). Bee gets the rest: names that don't resolve, malformed or
	// empty references, and download headers it would refuse.
	handleAPI("GET /bytes/{address}", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		req, ok := api.inProcessBytesGet(r)
		if !ok {
			proxy.ServeHTTP(w, r)
			return
		}
		own(func(w http.ResponseWriter, r *http.Request) {
			api.bytesGetHandler(w, r, req)
		}).ServeHTTP(w, r)
	}))

	// Website and collection read: GET and HEAD /bzz/{address}/{path} for a
	// reference (hex, or a name, as for /bytes) read the manifest, follow a
	// feed manifest, look the path up and join the entry in-process, over
	// the node's RPC service (bzz.go).
	// An ACT reference is decrypted first, as for /bytes. Bee gets the rest,
	// as for /bytes. /bzz/{address} without a trailing slash is bee's
	// permanent redirect to the URL with one.
	handleAPI("GET /bzz/{address}", own(bzzRedirectHandler))
	handleAPI("GET /bzz/{address}/{path...}", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		req, ok := api.inProcessBzzGet(r)
		if !ok {
			proxy.ServeHTTP(w, r)
			return
		}
		own(func(w http.ResponseWriter, r *http.Request) {
			api.bzzGetHandler(w, r, req)
		}).ServeHTTP(w, r)
	}))

	// Chunk write: POST /chunks with a chunk and either a stamp the caller
	// signed (Swarm-Postage-Stamp) or a batch ID (Swarm-Postage-Batch-Id),
	// which the envelope stamps itself with the node's stamping state, is
	// served in-process. Without a tag (or with tag 0) it is pushed through
	// the node's RPC service; with a tag it is put in the node's upload store
	// under that tag, for its pusher (chunk_stored.go). Bee gets everything
	// else: both headers at once, malformed stamps, batch IDs or tags, and
	// bodies that are not a chunk, so bee gives its own answer to them. Bee
	// compresses the responses of POST routes for clients that accept gzip;
	// so does this.
	handleAPI("POST /chunks", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		up, ok := api.inProcessUpload(r)
		if !ok {
			proxy.ServeHTTP(w, r)
			return
		}
		handlers.CompressHandler(own(func(w http.ResponseWriter, r *http.Request) {
			api.chunkPostHandler(w, r, up)
		})).ServeHTTP(w, r)
	}))

	// Data write: POST /bytes with a batch ID is split with bee's pipeline
	// and stamped with the node's stamping state (bytes_post.go). A direct
	// upload is pushed in-process; a deferred one (the default when
	// Swarm-Deferred-Upload is absent) or a pinned one is put in the node's
	// upload store under a tag, for its pusher. An ACT upload's reference is
	// encrypted with the node's access control (act.go). Bee gets headers it
	// would refuse.
	handleAPI("POST /bytes", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		req, ok := api.inProcessBytesPost(r)
		if !ok {
			proxy.ServeHTTP(w, r)
			return
		}
		handlers.CompressHandler(own(func(w http.ResponseWriter, r *http.Request) {
			api.bytesPostHandler(w, r, req)
		})).ServeHTTP(w, r)
	}))

	// File and directory write: POST /bzz with a batch ID and a single file
	// is split and stamped as POST /bytes is, then named in a manifest made
	// with bee's manifest package and stored the same way (bzz_post.go); a
	// directory (Swarm-Collection, or a multipart/form-data body) has each
	// of its files, from a tar or multipart body, split and named the same
	// way (bzz_dir.go). With ACT, the manifest's reference is encrypted as
	// for POST /bytes. Bee gets names it refuses for a single file and
	// headers it would refuse.
	handleAPI("POST /bzz", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		req, ok := api.inProcessBzzPost(r)
		if !ok {
			proxy.ServeHTTP(w, r)
			return
		}
		handlers.CompressHandler(own(func(w http.ResponseWriter, r *http.Request) {
			if req.dir {
				api.bzzDirPostHandler(w, r, req)
				return
			}
			api.bzzPostHandler(w, r, req)
		})).ServeHTTP(w, r)
	}))

	// Feed manifest write: POST /feeds/{owner}/{topic} with a batch ID makes
	// the manifest of the owner's sequence feed of the topic with bee's
	// manifest package, stamps it with the node's stamping state and pushes
	// or stores it as POST /bytes does; with ACT, the manifest and its
	// reference are encrypted (feeds.go). Bee gets owners, topics and
	// headers it would refuse, and bodies declared over its limit.
	handleAPI("POST /feeds/{owner}/{topic}", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		req, ok := api.inProcessFeedPost(r)
		if !ok {
			proxy.ServeHTTP(w, r)
			return
		}
		handlers.CompressHandler(own(func(w http.ResponseWriter, r *http.Request) {
			api.feedPostHandler(w, r, req)
		})).ServeHTTP(w, r)
	}))

	// Feed lookup: GET /feeds/{owner}/{topic} finds the owner's sequence
	// feed of the topic through the node's Get, resolves the update and
	// joins the wrapped payload as /bytes does, or returns the wrapped
	// chunk with Swarm-Only-Root-Chunk (feeds.go). Bee gets HEAD (405),
	// malformed path, query or headers, and Swarm-Cache: false. GET is not
	// compressed, as bee leaves download GETs uncompressed so Content-Length
	// stays.
	handleAPI("GET /feeds/{owner}/{topic}", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		req, ok := api.inProcessFeedGet(r)
		if !ok {
			proxy.ServeHTTP(w, r)
			return
		}
		own(func(w http.ResponseWriter, r *http.Request) {
			api.feedGetHandler(w, r, req)
		}).ServeHTTP(w, r)
	}))

	// SOC read: GET /soc/{owner}/{id} reads the SOC through the node's Get,
	// unwraps it and joins the wrapped payload as /bytes does, or returns
	// the wrapped chunk with Swarm-Only-Root-Chunk (soc.go). Bee gets HEAD
	// (405), malformed path or headers, and Swarm-Cache: false. GET is not
	// compressed, as bee leaves download GETs uncompressed so Content-Length
	// stays.
	handleAPI("GET /soc/{owner}/{id}", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		req, ok := api.inProcessSOCGet(r)
		if !ok {
			proxy.ServeHTTP(w, r)
			return
		}
		own(func(w http.ResponseWriter, r *http.Request) {
			api.socGetHandler(w, r, req)
		}).ServeHTTP(w, r)
	}))

	// SOC write: POST /soc/{owner}/{id} with a caller's stamp or a batch ID
	// and a validly signed chunk is served in-process the same way: a direct
	// upload is pushed, a deferred or pinned one is put in the upload store.
	// Bee gets everything else, as for POST /chunks: malformed headers, path,
	// signature or body.
	handleAPI("POST /soc/{owner}/{id}", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		up, ok := api.inProcessSOCUpload(r)
		if !ok {
			proxy.ServeHTTP(w, r)
			return
		}
		handlers.CompressHandler(own(func(w http.ResponseWriter, r *http.Request) {
			api.socPostHandler(w, r, up)
		})).ServeHTTP(w, r)
	}))

	// Stewardship: GET /stewardship/{address} for a reference (hex, or a
	// name, as for /bytes) answers with the node's own check, which asks the
	// network only, never the local store; PUT with a batch ID re-uploads the
	// content: every chunk under the reference is stamped with the node's
	// stamping state and pushed through the node's RPC service
	// (stewardship.go). Bee gets other methods, names that don't resolve, and
	// headers it would refuse. Bee compresses these responses for clients
	// that accept gzip; so does this.
	stewardship := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		req, ok := api.inProcessStewardship(r)
		if !ok {
			proxy.ServeHTTP(w, r)
			return
		}
		handlers.CompressHandler(own(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPut {
				api.stewardshipPutHandler(w, r, req)
				return
			}
			api.stewardshipGetHandler(w, r, req)
		})).ServeHTTP(w, r)
	})
	handleAPI("GET /stewardship/{address}", stewardship)
	handleAPI("PUT /stewardship/{address}", stewardship)

	// Tags: POST and GET /tags and GET, DELETE and PATCH /tags/{id} are
	// served over the node's upload store, where the tags are kept as bee
	// keeps them (tags.go). Bee gets HEAD, IDs and query values it would
	// refuse, and bodies over its limit.
	tags := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		req, ok := api.inProcessTags(r)
		if !ok {
			proxy.ServeHTTP(w, r)
			return
		}
		handlers.CompressHandler(own(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost {
				api.createTagHandler(w, r)
				return
			}
			api.listTagsHandler(w, r, req)
		})).ServeHTTP(w, r)
	})
	handleAPI("GET /tags", tags)
	handleAPI("POST /tags", tags)
	tag := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id, ok := api.inProcessTag(r)
		if !ok {
			proxy.ServeHTTP(w, r)
			return
		}
		handlers.CompressHandler(own(func(w http.ResponseWriter, r *http.Request) {
			switch r.Method {
			case http.MethodDelete:
				api.deleteTagHandler(w, r, id)
			case http.MethodPatch:
				api.doneSplitHandler(w, r, id)
			default:
				api.getTagHandler(w, r, id)
			}
		})).ServeHTTP(w, r)
	})
	handleAPI("GET /tags/{id}", tag)
	handleAPI("DELETE /tags/{id}", tag)
	handleAPI("PATCH /tags/{id}", tag)

	// Pins: POST, GET and DELETE /pins/{reference}, GET /pins and GET
	// /pins/check are served over the node's pin store (pins.go). Bee gets
	// HEAD, references and redundancy levels it would refuse, and
	// references of other lengths.
	pin := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		req, ok := api.inProcessPin(r)
		if !ok {
			proxy.ServeHTTP(w, r)
			return
		}
		handlers.CompressHandler(own(func(w http.ResponseWriter, r *http.Request) {
			switch r.Method {
			case http.MethodPost:
				api.pinHandler(w, r, req)
			case http.MethodDelete:
				api.unpinHandler(w, r, req.ref)
			default:
				api.getPinHandler(w, r, req.ref)
			}
		})).ServeHTTP(w, r)
	})
	handleAPI("POST /pins/{reference}", pin)
	handleAPI("GET /pins/{reference}", pin)
	handleAPI("DELETE /pins/{reference}", pin)
	pins := func(check bool, serve func(http.ResponseWriter, *http.Request, swarm.Address)) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			ref, ok := api.inProcessPins(r, check)
			if !ok {
				proxy.ServeHTTP(w, r)
				return
			}
			handlers.CompressHandler(own(func(w http.ResponseWriter, r *http.Request) {
				serve(w, r, ref)
			})).ServeHTTP(w, r)
		})
	}
	handleAPI("GET /pins", pins(false, func(w http.ResponseWriter, r *http.Request, _ swarm.Address) { api.listPinsHandler(w, r) }))
	handleAPI("GET /pins/check", pins(true, api.pinCheckHandler))

	// PSS send: POST /pss/send/{topic}/{targets} with a batch ID wraps the
	// message, stamps it with the node's stamping state and pushes it
	// through the node's Put (pss.go). Bee gets requests it would refuse,
	// batch IDs of other lengths and bodies over its limit.
	handleAPI("POST /pss/send/{topic}/{targets}", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		req, ok := api.inProcessPSSSend(r)
		if !ok {
			proxy.ServeHTTP(w, r)
			return
		}
		handlers.CompressHandler(own(func(w http.ResponseWriter, r *http.Request) {
			api.pssSendHandler(w, r, req)
		})).ServeHTTP(w, r)
	}))

	// Grantee lists: POST /grantee and PATCH /grantee/{address} with a
	// batch ID create and update the node's ACT grantee list with the node's
	// access control, stamping the chunks with the node's stamping state and
	// pushing or storing them as POST /bytes does; GET /grantee/{address}
	// lists the grantees (grantee.go). The list reference is hex, or an ENS
	// name or a CID that resolves to one, as bee resolves it. Bee gets
	// bodiless writes, names that don't resolve, headers it would refuse
	// and Swarm-Cache: false.
	grantee := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			req, ok := api.inProcessGranteeGet(r)
			if !ok {
				proxy.ServeHTTP(w, r)
				return
			}
			handlers.CompressHandler(own(func(w http.ResponseWriter, r *http.Request) {
				api.granteeGetHandler(w, r, req)
			})).ServeHTTP(w, r)
			return
		}
		req, ok := api.inProcessGranteeWrite(r)
		if !ok {
			proxy.ServeHTTP(w, r)
			return
		}
		handlers.CompressHandler(own(func(w http.ResponseWriter, r *http.Request) {
			api.granteeWriteHandler(w, r, req)
		})).ServeHTTP(w, r)
	})
	handleAPI("POST /grantee", grantee)
	handleAPI("GET /grantee/{address}", grantee)
	handleAPI("PATCH /grantee/{address}", grantee)

	// Stamp signing: POST /envelope/{address} with a batch ID signs a stamp
	// for the address with the node's stamping state (stamp_sign.go), as bee
	// does. Requests without a 32-byte hex address and batch ID go to bee.
	// Bee compresses POST responses for clients that accept gzip; so does
	// this.
	handleAPI("POST /envelope/{address}", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		req, ok := api.inProcessStampSign(r)
		if !ok {
			proxy.ServeHTTP(w, r)
			return
		}
		handlers.CompressHandler(own(func(w http.ResponseWriter, r *http.Request) {
			api.stampSignHandler(w, r, req)
		})).ServeHTTP(w, r)
	}))

	// Stamp and batch reads and the label update: the node's batches, one
	// batch, a batch's bucket counts and label, and every batch in the batch
	// store, served from the node's stamping state (stamps.go, batches.go).
	// Other methods, HEAD and malformed batch IDs go to bee. Bee compresses
	// these responses for clients that accept gzip; so does this.
	for pattern, h := range map[string]http.HandlerFunc{
		"GET /stamps":                    api.stampsHandler,
		"GET /stamps/{batch_id}":         api.stampHandler,
		"GET /stamps/{batch_id}/buckets": api.stampBucketsHandler,
		"PATCH /stamps/{batch_id}":       api.stampLabelHandler,
		"GET /batches":                   api.batchesHandler,
		"GET /batches/{batch_id}":        api.batchHandler,
	} {
		served := handlers.CompressHandler(own(h))
		handleAPI(pattern, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if !api.stampsServedInProcess(r) {
				proxy.ServeHTTP(w, r)
				return
			}
			served.ServeHTTP(w, r)
		}))
	}

	// Batch writes: buy, top up and dilute, sent by the envelope through the
	// node's transaction service (stamps_write.go). Requests bee would
	// refuse while reading the path or the gas headers go to bee, and so does
	// everything when the node has no chain. Bee compresses these responses
	// for clients that accept gzip; so does this.
	for pattern, route := range map[string]batchRoute{
		"POST /stamps/{amount}/{depth}":           routeCreate,
		"PATCH /stamps/topup/{batch_id}/{amount}": routeTopUp,
		"PATCH /stamps/dilute/{batch_id}/{depth}": routeDilute,
	} {
		handleAPI(pattern, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if api.batches == nil {
				proxy.ServeHTTP(w, r)
				return
			}
			req, ok := api.batches.parse(r, route)
			if !ok {
				proxy.ServeHTTP(w, r)
				return
			}
			handlers.CompressHandler(own(func(w http.ResponseWriter, r *http.Request) {
				api.serveBatchWrite(w, r, route, req)
			})).ServeHTTP(w, r)
		}))
	}

	// Everything the envelope doesn't serve itself goes to bee's API
	// unchanged, so the envelope port exposes bee's whole API: method, path,
	// query, headers and body are forwarded, and bee's status, headers and
	// body come back as they are. Websocket upgrades are forwarded too.
	mux.Handle("/", proxy)

	// Bee serves a <cid>.swarm.localhost host as a website, whatever the
	// path: its subdomain route comes before /chunks, /bytes, /bzz and the
	// rest. Such requests go to bee whole, so no route of the envelope's
	// answers them instead.
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if isSubdomainHost(r.Host) {
			proxy.ServeHTTP(w, r)
			return
		}
		mux.ServeHTTP(w, r)
	})
}

// isSubdomainHost reports whether host, with or without a port, is one bee
// serves as a website: anything ending in .swarm.localhost. It errs on the
// side of yes (case and port ignored): a request sent to bee gets bee's own
// answer either way.
func isSubdomainHost(host string) bool {
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	}
	return strings.HasSuffix(strings.ToLower(host), ".swarm.localhost")
}

// proxiedChunkHeaders are request headers that change how bee serves
// GET /chunks/{address}. The in-process handler doesn't implement them, so a
// request carrying any of them is proxied to bee.
var proxiedChunkHeaders = []string{
	SwarmActHeader,
	SwarmActTimestampHeader,
	SwarmActPublisherHeader,
	SwarmActHistoryAddressHeader,
	SwarmCacheHeader,
}

// inProcessChunkGet reports whether a GET /chunks/{address} request is one
// the envelope serves itself, and returns the chunk address: a GET with none
// of the headers in proxiedChunkHeaders, for a valid non-zero 32-byte
// address. The address is hex, or an ENS name or a CID, which is resolved
// as bee resolves it (resolveName), once the headers are checked. Bee gets
// everything else, so it gives its own answer.
func (api *Api) inProcessChunkGet(r *http.Request) (swarm.Address, bool) {
	if api.chunks == nil || r.Method != http.MethodGet {
		return swarm.ZeroAddress, false
	}
	for _, h := range proxiedChunkHeaders {
		if _, ok := r.Header[h]; ok {
			return swarm.ZeroAddress, false
		}
	}
	name := r.PathValue("address")
	address, err := swarm.ParseHexAddress(name)
	if err != nil {
		var ok bool
		if address, ok = api.resolveName(name); !ok {
			return swarm.ZeroAddress, false
		}
	}
	if !address.IsValidNonEmpty() {
		return swarm.ZeroAddress, false
	}
	return address, true
}

// chunkGetHandler mirrors bee's GET /chunks/{address}, but fetches the chunk
// directly from the embedded node's netstore (local lookup, then network
// retrieval) instead of going over bee's HTTP API. The router only sends it
// requests that pass inProcessChunkGet, and only once the node is up.
func (api *Api) chunkGetHandler(w http.ResponseWriter, r *http.Request, address swarm.Address) {
	chunk, err := api.chunks.Get(r.Context(), address)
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

// chunkUpload is a POST /chunks or POST /soc request the envelope serves
// itself. It has either a stamp the caller signed or a batch ID to stamp the
// chunk with.
type chunkUpload struct {
	addr                 swarm.Address
	data, stamp, batchID []byte
	// stored is an upload that goes into the node's upload store under a
	// tag, for its pusher (storeChunk). Otherwise the chunk is pushed with
	// the RPC service.
	stored bool
	pin    bool
	tag    uint64 // the tag of a stored upload; 0 makes a new one
}

// inProcessUpload reports whether a POST /chunks request is one the envelope
// serves itself, and returns it: a body that is a chunk, exactly one of a
// valid serialized stamp in Swarm-Postage-Stamp or a batch ID in
// Swarm-Postage-Batch-Id (the latter only when the node's stamping state is
// available), and a Swarm-Tag that parses as bee parses it. As in bee, a tag
// above 0 makes it a stored upload, which needs the node's upload store (and
// its stamping state, for a caller's stamp); otherwise it is direct and needs
// the node's RPC service. Bee ignores Swarm-Pin and Swarm-Deferred-Upload on
// this route. It reads the body; when it returns false, the request still
// carries the whole body, for bee.
func (api *Api) inProcessUpload(r *http.Request) (chunkUpload, bool) {
	tag, _, ok := headerUint(r, SwarmTagHeader)
	if !ok {
		return chunkUpload{}, false
	}
	stored := tag > 0
	if stored && api.uploads == nil || !stored && api.chunks == nil {
		return chunkUpload{}, false
	}
	up, ok := api.uploadStamp(r)
	if !ok || stored && up.stamp != nil && api.stamping == nil {
		return chunkUpload{}, false
	}
	up.stored, up.tag = stored, tag
	// Whatever happens next, bee must be able to read the body as it came.
	data, ok := readBody(r, swarm.SocMaxChunkSize)
	if !ok || len(data) < swarm.SpanSize {
		return chunkUpload{}, false
	}
	addr, err := chunkAddress(data)
	if err != nil {
		return chunkUpload{}, false
	}
	up.addr, up.data = addr, data
	return up, true
}

// uploadStamp reads how an upload the envelope may push itself is stamped:
// exactly one of a valid serialized stamp in Swarm-Postage-Stamp or a batch ID
// in Swarm-Postage-Batch-Id, the latter only when the node's stamping state is
// available. It returns an upload with stamp or batchID set.
func (api *Api) uploadStamp(r *http.Request) (chunkUpload, bool) {
	_, hasBatch := r.Header[SwarmPostageBatchIdHeader]
	_, hasStamp := r.Header[SwarmPostageStampHeader]
	switch {
	case hasStamp && !hasBatch:
		stamp, err := hex.DecodeString(r.Header.Get(SwarmPostageStampHeader))
		if err != nil || len(stamp) == 0 {
			return chunkUpload{}, false
		}
		if err := new(postage.Stamp).UnmarshalBinary(stamp); err != nil {
			return chunkUpload{}, false
		}
		return chunkUpload{stamp: stamp}, true
	case hasBatch && !hasStamp && api.stamping != nil:
		batchID, err := hex.DecodeString(r.Header.Get(SwarmPostageBatchIdHeader))
		if err != nil || len(batchID) == 0 {
			return chunkUpload{}, false
		}
		return chunkUpload{batchID: batchID}, true
	default:
		return chunkUpload{}, false
	}
}

// readBody reads up to limit bytes of the request body and puts them back in
// front of the rest, so bee can still read the body as it came if the
// envelope leaves the request to it. ok is false if the body is longer than
// limit or can't be read.
func readBody(r *http.Request, limit int64) ([]byte, bool) {
	if r.ContentLength > limit {
		return nil, false
	}
	data, err := io.ReadAll(io.LimitReader(r.Body, limit+1))
	r.Body = struct {
		io.Reader
		io.Closer
	}{io.MultiReader(bytes.NewReader(data), r.Body), r.Body}
	if err != nil || int64(len(data)) > limit {
		return nil, false
	}
	return data, true
}

// chunkPostHandler mirrors bee's POST /chunks for a chunk with a caller's
// stamp or a batch ID, but stamps it in the envelope (for a batch ID) and
// pushes it through the node's RPC service instead of bee's HTTP API: same
// statuses, messages and response. A tagged chunk goes to storeChunk.
//
// One difference is deliberate: a caller's stamp has its bucket and index
// checked before the push (as the Chunk RPC SWIP requires), so a stamp the
// network would reject gets 400 here instead of a failed push.
func (api *Api) chunkPostHandler(w http.ResponseWriter, r *http.Request, up chunkUpload) {
	if up.stored {
		api.storeChunk(w, r, up, chunkStoredRoute)
		return
	}
	if up.batchID != nil {
		stamp, err := api.stampChunk(up.batchID, up.addr, up.data)
		if err != nil {
			status, msg := stampError(err)
			api.log().Debug("chunk stamping failed", "chunk_address", up.addr, "batch_id", hex.EncodeToString(up.batchID), "error", err)
			api.log().Error(nil, "chunk stamping failed")
			jsonhttp.Respond(w, status, msg)
			return
		}
		up.stamp = stamp
	}
	receipt, err := api.chunks.Put(r.Context(), up.addr, up.data, up.stamp)
	if err != nil {
		status, msg := chunkUploadError(err)
		api.log().Debug("chunk upload failed", "chunk_address", up.addr, "error", err)
		api.log().Error(nil, "chunk upload failed")
		jsonhttp.Respond(w, status, msg)
		return
	}
	api.log().Debug("chunk uploaded", "chunk_address", up.addr, "storer", receipt.Storer,
		"storage_radius", receipt.StorageRadius, "signature", hex.EncodeToString(receipt.Signature),
		"nonce", hex.EncodeToString(receipt.Nonce))

	w.Header().Set(AccessControlExposeHeaders, SwarmTagHeader)
	jsonhttp.Created(w, struct {
		Reference swarm.Address `json:"reference"`
	}{Reference: up.addr})
}

// chunkAddress returns the address of uploaded chunk data the way bee does:
// a content-addressed chunk if the data is one, otherwise a valid
// single-owner chunk.
func chunkAddress(data []byte) (swarm.Address, error) {
	if ch, err := cac.NewWithDataSpan(data); err == nil {
		return ch.Address(), nil
	}
	sch, err := soc.FromChunk(swarm.NewChunk(swarm.EmptyAddress, data))
	if err != nil {
		return swarm.ZeroAddress, err
	}
	ch, err := sch.Chunk()
	if err != nil {
		return swarm.ZeroAddress, err
	}
	if !soc.Valid(ch) {
		return swarm.ZeroAddress, errors.New("invalid soc chunk")
	}
	return ch.Address(), nil
}

// chunkUploadError maps a Put error to the status and message bee's
// POST /chunks gives for the same failure.
func chunkUploadError(err error) (int, string) {
	if !putRejected(err) {
		// The push failed: bee reports it when the upload session ends.
		if errors.Is(err, pusher.ErrCouldNotSync) {
			return http.StatusInternalServerError, msgCouldNotSync
		}
		return http.StatusInternalServerError, msgDoneSplitFailed
	}
	switch {
	case errors.Is(err, storage.ErrNotFound), errors.Is(err, postage.ErrChainDisabled):
		// bee looks up the stamp's batch before anything else.
		return http.StatusBadRequest, "invalid batch id"
	case errors.Is(err, postage.ErrNotUsable):
		// A batch too new for the network to know, or expired: bee's answer
		// for a batch it won't stamp with.
		return http.StatusUnprocessableEntity, msgBatchNotUsable
	case errors.Is(err, postage.ErrOwnerMismatch):
		return http.StatusBadRequest, "stamp signature is invalid"
	case errors.Is(err, postage.ErrBucketMismatch), errors.Is(err, postage.ErrInvalidIndex):
		return http.StatusBadRequest, "stamp is invalid"
	case errors.Is(err, node.ErrChunkInvalidAddress), errors.Is(err, node.ErrChunkInvalidData):
		return http.StatusInternalServerError, "create chunk error"
	default:
		// A stamp whose signer can't be recovered: bee fails the write.
		return http.StatusInternalServerError, msgChunkWriteError
	}
}

func (api *Api) log() log.Logger {
	if api.logger == nil {
		return log.Noop
	}
	return api.logger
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
	AuthorizationHeader, AcceptEncodingHeader, ContentTypeHeader, ContentDispositionHeader, RangeHeader, OriginHeader,
	SwarmTagHeader, SwarmPinHeader, SwarmEncryptHeader, SwarmIndexDocumentHeader, SwarmErrorDocumentHeader, SwarmCollectionHeader,
	SwarmPostageBatchIdHeader, SwarmPostageStampHeader, SwarmDeferredUploadHeader, SwarmRedundancyLevelHeader,
	SwarmRedundancyStrategyHeader, SwarmRedundancyFallbackModeHeader, SwarmChunkRetrievalTimeoutHeader, SwarmLookAheadBufferSizeHeader,
	SwarmFeedIndexHeader, SwarmFeedIndexNextHeader, SwarmSocSignatureHeader, SwarmOnlyRootChunk, GasPriceHeader, GasLimitHeader, FeePriorityHeader, GasFeeBumpPercentHeader, ImmutableHeader,
	SwarmActHeader, SwarmActTimestampHeader, SwarmActPublisherHeader, SwarmActHistoryAddressHeader,
	SwarmSocFieldsHeader, SwarmCacheWrappedChunkHeader, SwarmCacheHeader,
}, ", ")

// newCORSHandler does what bee's corsHandler does, from the same
// cors-allowed-origins option: it rejects state-changing requests from pages
// that may not use the API, and sets the CORS response headers.
func newCORSHandler(allowedOrigins []string, h http.Handler) http.Handler {
	wildcard := slices.Contains(allowedOrigins, "*")
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if isForbiddenCrossOriginRequest(r, allowedOrigins) {
			jsonhttp.Forbidden(w, "cross origin request not allowed")
			return
		}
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

// isForbiddenCrossOriginRequest reports whether r is a state-changing request
// sent by a browser from a page that may not use the API, as bee decides it:
// Sec-Fetch-Site when the browser sets it, otherwise the Origin host against
// the request host. The scheme is ignored, as in bee.
func isForbiddenCrossOriginRequest(r *http.Request, allowedOrigins []string) bool {
	switch r.Method {
	case http.MethodGet, http.MethodHead, http.MethodOptions:
		return false
	}

	origin := r.Header.Get("Origin")
	allowed := isOriginListed(origin, allowedOrigins) || slices.Contains(allowedOrigins, "*")

	switch r.Header.Get("Sec-Fetch-Site") {
	case "same-origin", "none":
		return false
	case "same-site", "cross-site":
		return !allowed
	}

	if origin == "" || allowed {
		return false
	}
	u, err := url.Parse(origin)
	return err != nil || !strings.EqualFold(u.Host, r.Host)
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
