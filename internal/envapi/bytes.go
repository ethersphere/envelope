// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package envapi

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"github.com/ethersphere/bee/v2/pkg/node"
	"github.com/ethersphere/bee/v2/pkg/storage"
	"github.com/ethersphere/bee/v2/pkg/swarm"
	"github.com/ethersphere/bee/v2/pkg/topology"
	"github.com/ethersphere/envelope/pkg/file"
	"github.com/ethersphere/envelope/pkg/file/joiner"
	"github.com/ethersphere/envelope/pkg/file/redundancy"
	"github.com/ethersphere/envelope/pkg/file/redundancy/getter"
	"github.com/ethersphere/envelope/pkg/jsonhttp"
	"github.com/ethersphere/langos"
)

// Read-ahead buffer sizes for downloads, as in bee's pkg/api: a small buffer
// up to ten megabytes, a large one above, and at most 4 MiB on request.
const (
	smallFileBufferSize          = 8 * 32 * 1024
	largeFileBufferSize          = 16 * 32 * 1024
	largeBufferFilesizeThreshold = 10 * 1000000
	maxLookaheadBufferSize       = 4 * 1024 * 1024
)

// download is a GET or HEAD request for data the envelope joins itself
// (/bytes and /bzz), with its download headers parsed as bee parses them.
type download struct {
	address   swarm.Address // 32 bytes, or 64 for an encrypted reference
	rLevel    redundancy.Level
	strategy  *getter.Strategy
	fallback  *bool
	timeout   *string
	lookahead *int
	noCache   bool // Swarm-Cache: false
	// act is set for an ACT download: address is the encrypted reference,
	// which act decrypts.
	act *actDownload
}

// inProcessBytesGet reports whether a GET or HEAD /bytes/{address} request is
// one the envelope serves itself, and returns it (inProcessACTDownload).
func (api *Api) inProcessBytesGet(r *http.Request) (download, bool) {
	return api.inProcessACTDownload(r)
}

// inProcessBzzGet reports whether a GET or HEAD /bzz/{address}/{path} request
// is one the envelope serves itself, and returns it (inProcessACTDownload).
func (api *Api) inProcessBzzGet(r *http.Request) (download, bool) {
	return api.inProcessACTDownload(r)
}

// inProcessACTDownload is inProcessDownload for a route bee wraps in its
// actDecryptionHandler: an ACT download also needs the node's access
// control.
func (api *Api) inProcessACTDownload(r *http.Request) (download, bool) {
	req, ok := api.inProcessDownload(r)
	if !ok || req.act != nil && api.access == nil {
		return download{}, false
	}
	return req, true
}

// inProcessDownload reports whether a GET or HEAD request for the data at
// {address} is one the envelope serves itself, and returns it: a node to read
// from, a reference of 32 or 64 bytes that isn't empty, and download headers
// that all parse. The reference is hex, or an ENS name or a CID, which is
// resolved as bee resolves it (resolveName), once everything else is
// checked. With ACT headers (a publisher and a history address) the
// reference is an encrypted one, of any length, which bee checks only once
// it is decrypted; req.act is set. Bee gets everything else: names that
// don't resolve, malformed or empty references, and headers bee would
// refuse, so it gives its own answer to them.
func (api *Api) inProcessDownload(r *http.Request) (download, bool) {
	if api.chunks == nil {
		return download{}, false
	}
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		return download{}, false
	}
	name := r.PathValue("address")
	address, err := swarm.ParseHexAddress(name)
	named := err != nil
	act, ok := parseACTDownload(r)
	if !ok {
		return download{}, false
	}

	req := download{rLevel: redundancy.DefaultDownloadLevel, act: act}
	if !parseDownloadHeaders(r, &req) {
		return download{}, false
	}
	// Resolved last, so a request bee would refuse anyway, or that goes to it
	// in any case, costs no ENS lookup.
	if named {
		if req.noCache && api.ownStore == nil {
			return download{}, false
		}
		if address, ok = api.resolveName(name); !ok {
			return download{}, false
		}
	}
	if act == nil {
		if n := len(address.Bytes()); n != swarm.HashSize && n != 2*swarm.HashSize {
			return download{}, false
		}
		if swarm.NewAddress(address.Bytes()[:swarm.HashSize]).IsEmpty() {
			return download{}, false
		}
	}
	if req.noCache && (act != nil || !api.waits(r.Context(), address)) {
		return download{}, false
	}
	req.address = address
	return req, true
}

// parseDownloadHeaders reads the download headers bee's downloadHandler
// reads into req. ok is false when a header is present and bee would
// refuse it. With req.noCache the caller leaves the request to bee, unless
// the content waits in the envelope's own store: the node's Get always
// caches, as the SWIP leaves caching control for later.
func parseDownloadHeaders(r *http.Request, req *download) bool {
	ok := true
	header := func(name string) (string, bool) {
		if _, present := r.Header[name]; !present {
			return "", false
		}
		return r.Header.Get(name), true
	}
	if v, present := header(SwarmCacheHeader); present {
		b, err := strconv.ParseBool(v)
		ok = ok && err == nil
		req.noCache = !b
	}
	if v, present := header(SwarmRedundancyLevelHeader); present {
		n, err := strconv.ParseUint(v, 10, 8)
		l := redundancy.Level(n)
		ok = ok && err == nil && l.Validate()
		req.rLevel = l
	}
	if v, present := header(SwarmRedundancyStrategyHeader); present {
		n, err := strconv.ParseUint(v, 10, 8)
		ok = ok && err == nil
		s := getter.Strategy(n)
		req.strategy = &s
	}
	if v, present := header(SwarmRedundancyFallbackModeHeader); present {
		b, err := strconv.ParseBool(v)
		ok = ok && err == nil
		req.fallback = &b
	}
	if v, present := header(SwarmChunkRetrievalTimeoutHeader); present {
		_, err := time.ParseDuration(v)
		ok = ok && err == nil
		req.timeout = &v
	}
	if v, present := header(SwarmLookAheadBufferSizeHeader); present {
		n, err := strconv.ParseInt(v, 10, 64)
		ok = ok && err == nil && n >= 0 && n <= maxLookaheadBufferSize
		size := int(n)
		req.lookahead = &size
	}
	return ok
}

// bytesGetHandler mirrors bee's GET and HEAD /bytes/{address}: it joins the
// data with bee's joiner, reading the chunks through the node's RPC service
// instead of bee's HTTP API, and answers with the same statuses, headers and
// body, Range and conditional requests included.
//
// Chunks recovered from erasure-coded parity are put in the node's cache,
// as bee does.
//
// An ACT download decrypts the reference first, as bee's
// actDecryptionHandler does, and joins the data at the decrypted one, which
// is also the ETag, as in bee.
func (api *Api) bytesGetHandler(w http.ResponseWriter, r *http.Request, req download) {
	reference := req.address
	if req.act != nil {
		var ok bool
		if reference, ok = api.actDecrypt(w, r, req); !ok {
			return
		}
		if isEmptyReference(reference) {
			if r.Method == http.MethodHead {
				w.WriteHeader(http.StatusBadRequest)
			} else {
				jsonhttp.BadRequest(w, msgEmptyAddress)
			}
			return
		}
	}
	api.serveJoined(w, r, req, reference, http.Header{ContentTypeHeader: {"application/octet-stream"}}, true, nil)
}

// serveJoined mirrors bee's downloadHandler: it joins the data at reference
// and serves it with http.ServeContent, with extra headers added once the
// join has started, and an ETag of the reference when etag is set. When
// rootCh is set, it is the already fetched root, as bee's GET /soc passes
// the chunk a SOC wraps: that chunk is not stored at reference on its own.
func (api *Api) serveJoined(w http.ResponseWriter, r *http.Request, req download, reference swarm.Address, extra http.Header, etag bool, rootCh swarm.Chunk) {
	logger := api.log()

	ctx, err := getter.SetConfigInContext(r.Context(), req.strategy, req.fallback, req.timeout, logger)
	if err != nil {
		// inProcessDownload already parsed the timeout; kept as bee answers.
		logger.Error(err, err.Error())
		jsonhttp.BadRequest(w, "could not parse headers")
		return
	}

	var (
		reader file.Joiner
		size   int64
	)
	if rootCh != nil {
		reader, size, err = joiner.NewJoiner(ctx, rpcChunkGetter{rpc: api.chunks}, api.recovered(), reference, rootCh)
	} else {
		reader, size, err = joiner.New(ctx, rpcChunkGetter{rpc: api.chunks}, api.recovered(), reference, req.rLevel)
	}
	if err != nil {
		switch {
		case errors.Is(err, storage.ErrNotFound):
			logger.Debug("api download: not found", "address", reference, "error", err)
			logger.Error(nil, err.Error())
			jsonhttp.NotFound(w, nil)
		case errors.Is(err, topology.ErrNotFound):
			logger.Debug("api download: no peers available", "address", reference, "error", err)
			logger.Error(nil, err.Error())
			jsonhttp.ServiceUnavailable(w, "content could not be retrieved because no usable peer was available")
		default:
			logger.Debug("api download: unexpected error", "address", reference, "error", err)
			logger.Error(nil, "api download: unexpected error")
			jsonhttp.InternalServerError(w, "joiner failed")
		}
		return
	}

	for name, values := range extra {
		for _, value := range values {
			w.Header().Add(name, value)
		}
	}
	if etag {
		w.Header().Set(ETagHeader, fmt.Sprintf("%q", reference))
	}
	// Content-Length is left to http.ServeContent, as in bee: it knows how many
	// bytes the response carries, and a 412 or 304 carries none.
	w.Header().Add(AccessControlExposeHeaders, ContentDispositionHeader)

	// http.ServeContent writes no body for HEAD; a response without a body has
	// nothing to read ahead for.
	if r.Method == http.MethodHead {
		http.ServeContent(w, r, "", time.Now(), reader)
		return
	}

	bufSize := smallFileBufferSize
	if size > largeBufferFilesizeThreshold {
		bufSize = largeFileBufferSize
	}
	if req.lookahead != nil {
		bufSize = *req.lookahead
	}
	if bufSize > 0 {
		http.ServeContent(w, r, "", time.Now(), langos.NewBufferedLangos(reader, bufSize))
		return
	}
	http.ServeContent(w, r, "", time.Now(), reader)
}

// rpcChunkGetter reads chunks for the joiner through the node's RPC service:
// from the local store or, if a chunk isn't there, from the network. Chunks
// fetched from the network are kept in the node's cache.
type rpcChunkGetter struct {
	rpc node.Chunks
}

func (g rpcChunkGetter) Get(ctx context.Context, addr swarm.Address) (swarm.Chunk, error) {
	return g.rpc.Get(ctx, addr)
}

// recovered is where reads put the chunks they recover from parity: the
// node's cache, as bee does. Without it a second read of the same content
// recovers the chunks again, and the network's short memory of the fetches
// that failed the first time can make that fail. Tests without a node drop
// the chunks.
func (api *Api) recovered() storage.Putter {
	if api.cache == nil {
		return discardPutter{}
	}
	return api.cache
}

// discardPutter takes the chunks a read recovers from parity and drops them.
type discardPutter struct{}

func (discardPutter) Put(context.Context, swarm.Chunk) error { return nil }
