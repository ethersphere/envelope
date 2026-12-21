// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package envapi

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"path"
	"path/filepath"
	"strings"
	"time"

	"github.com/ethereum/go-ethereum/common"
	beeapi "github.com/ethersphere/bee/v2/pkg/api"
	"github.com/ethersphere/bee/v2/pkg/feeds"
	"github.com/ethersphere/bee/v2/pkg/feeds/factory"
	"github.com/ethersphere/bee/v2/pkg/file/loadsave"
	"github.com/ethersphere/bee/v2/pkg/file/redundancy/getter"
	"github.com/ethersphere/bee/v2/pkg/jsonhttp"
	"github.com/ethersphere/bee/v2/pkg/manifest"
	"github.com/ethersphere/bee/v2/pkg/storage"
	"github.com/ethersphere/bee/v2/pkg/swarm"
	"github.com/ethersphere/bee/v2/pkg/topology"
)

// Feed manifest metadata keys, as bee names them (pkg/api/feed.go).
const (
	feedMetadataEntryOwner = "swarm-feed-owner"
	feedMetadataEntryTopic = "swarm-feed-topic"
	feedMetadataEntryType  = "swarm-feed-type"
)

// bzzRedirectHandler mirrors bee's /bzz/{address} without a trailing slash: a
// permanent redirect to the same URL with one.
func bzzRedirectHandler(w http.ResponseWriter, r *http.Request) {
	u := *r.URL
	u.Path += "/"
	http.Redirect(w, r, u.String(), http.StatusPermanentRedirect)
}

// bzzGetHandler mirrors bee's GET and HEAD /bzz/{address}/{path}
// (serveReference): it reads the manifest at the address, follows a feed
// manifest to its latest update, looks the path up (index document,
// directory redirect, error document) and serves the entry it finds with
// bee's joiner. Chunks come through the node's RPC service instead of bee's
// HTTP API. Statuses, messages and headers are bee's.
//
// As for /bytes, the node's Get always caches, so Swarm-Cache: false goes to
// bee, and chunks recovered from parity are not put in the node's cache (no
// CacheChunk yet); the response is the same.
//
// An ACT download decrypts the reference first, as bee's
// actDecryptionHandler does for /bzz too, and reads the manifest at the
// decrypted one. Unlike /bytes, bee doesn't check that it isn't all zeros:
// the manifest read fails instead.
func (api *Api) bzzGetHandler(w http.ResponseWriter, r *http.Request, req download) {
	logger := api.log()

	address := req.address
	if req.act != nil {
		var ok bool
		if address, ok = api.actDecrypt(w, r, req); !ok {
			return
		}
	}

	pathVar := r.PathValue("path")
	if strings.HasSuffix(pathVar, "/") {
		pathVar = strings.TrimRight(pathVar, "/") + "/" // leave one slash if there was some, as bee does
	}

	ctx, err := getter.SetConfigInContext(r.Context(), req.strategy, req.fallback, req.timeout, logger)
	if err != nil {
		// inProcessDownload already parsed the timeout; kept as bee answers.
		logger.Error(err, err.Error())
		jsonhttp.BadRequest(w, "could not parse headers")
		return
	}

	download := rpcChunkGetter{rpc: api.chunks}
	ls := loadsave.NewReadonly(download, discardPutter{}, req.rLevel)
	feedDereferenced := false

FETCH:
	m, err := manifest.NewDefaultManifestReference(address, ls)
	if err != nil {
		logger.Debug("bzz download: not manifest", "address", address, "error", err)
		logger.Error(nil, "not manifest")
		jsonhttp.NotFound(w, nil)
		return
	}

	// The root may be a feed manifest: resolve the feed's latest update and
	// read the manifest it points to instead.
	if !feedDereferenced {
		l, err := api.manifestFeed(ctx, m)
		if errors.Is(err, feeds.ErrFeedTypeNotFound) {
			logger.Debug("bzz download: unsupported feed type", "address", address, "error", err)
			logger.Error(nil, "bzz download: unsupported feed type")
			jsonhttp.NotFound(w, "unsupported feed type")
			return
		}
		if err == nil {
			ch, cur, _, err := l.At(ctx, time.Now().Unix(), 0)
			if err != nil {
				logger.Debug("bzz download: feed lookup failed", "error", err)
				logger.Error(nil, "bzz download: feed lookup failed")
				jsonhttp.NotFound(w, "feed not found")
				return
			}
			if ch == nil {
				logger.Debug("bzz download: feed lookup: no updates")
				logger.Error(nil, "bzz download: feed lookup")
				jsonhttp.NotFound(w, "no update found")
				return
			}

			wc, feedVer, err := resolveFeed(ctx, download, ch)
			if err != nil {
				if errors.Is(err, feeds.ErrNotLegacyPayload) {
					logger.Debug("bzz download: feed is not a legacy payload")
					logger.Error(err, "bzz download: feed is not a legacy payload")
					jsonhttp.BadRequest(w, "bzz download: feed is not a legacy payload")
					return
				}
				if errors.As(err, &feeds.WrappedChunkNotFoundError{}) {
					logger.Debug("bzz download: feed pointing to the wrapped chunk not found", "error", err)
					logger.Error(err, "bzz download: feed pointing to the wrapped chunk not found")
					jsonhttp.NotFound(w, "bzz download: feed pointing to the wrapped chunk not found")
					return
				}
				logger.Debug("bzz download: mapStructure feed update failed", "error", err)
				logger.Error(nil, "bzz download: mapStructure feed update failed")
				jsonhttp.InternalServerError(w, "mapStructure feed update")
				return
			}
			if wc == nil {
				// Bee's resolveFeed gives no chunk and no error when only a v2
				// payload was tried and its wrapped chunk wasn't found, and
				// bee then fails the request with a panic. Answer what bee
				// answers when the error comes through.
				logger.Debug("bzz download: feed pointing to the wrapped chunk not found")
				logger.Error(nil, "bzz download: feed pointing to the wrapped chunk not found")
				jsonhttp.NotFound(w, "bzz download: feed pointing to the wrapped chunk not found")
				return
			}

			address = wc.Address()
			ls = loadsave.NewReadonlyWithRootCh(download, discardPutter{}, wc, req.rLevel)
			feedDereferenced = true
			curBytes, err := cur.MarshalBinary()
			if err != nil {
				logger.Debug("bzz download: marshal feed index failed", "error", err)
				logger.Error(nil, "bzz download: marshal index failed")
				jsonhttp.InternalServerError(w, "marshal index")
				return
			}

			w.Header().Set(beeapi.SwarmFeedIndexHeader, hex.EncodeToString(curBytes))
			w.Header().Set(beeapi.SwarmFeedResolvedVersionHeader, feedVer)
			// Bee sets, not adds, this one here.
			w.Header().Set(beeapi.AccessControlExposeHeaders, beeapi.SwarmFeedIndexHeader)
			goto FETCH
		}
	}

	if pathVar == "" {
		if indexDocumentSuffixKey, ok := manifestMetadataLoad(ctx, m, manifest.RootPath, manifest.WebsiteIndexDocumentSuffixKey); ok {
			pathWithIndex := path.Join(pathVar, indexDocumentSuffixKey)
			if entry, err := m.Lookup(ctx, pathWithIndex); err == nil {
				api.serveManifestEntry(w, r, req, entry, !feedDereferenced)
				return
			}
		}
		logger.Debug("bzz download: address not found or incorrect", "address", address, "path", pathVar)
		logger.Error(nil, "address not found or incorrect")
		jsonhttp.NotFound(w, "address not found or incorrect")
		return
	}

	entry, err := m.Lookup(ctx, pathVar)
	if err != nil {
		logger.Debug("bzz download: invalid path", "address", address, "path", pathVar, "error", err)
		logger.Error(nil, "bzz download: invalid path")
		switch {
		case errors.Is(err, manifest.ErrNotFound):
			if !strings.HasPrefix(pathVar, "/") {
				// A directory: redirect to it with a trailing slash.
				if exists, err := m.HasPrefix(ctx, pathVar+"/"); err == nil && exists {
					u := *r.URL
					u.Path += "/"
					http.Redirect(w, r, u.String(), http.StatusPermanentRedirect)
					return
				}
			}
			// A directory with an index document.
			if indexDocumentSuffixKey, ok := manifestMetadataLoad(ctx, m, manifest.RootPath, manifest.WebsiteIndexDocumentSuffixKey); ok {
				if !strings.HasSuffix(pathVar, indexDocumentSuffixKey) {
					if entry, err := m.Lookup(ctx, path.Join(pathVar, indexDocumentSuffixKey)); err == nil {
						api.serveManifestEntry(w, r, req, entry, !feedDereferenced)
						return
					}
				}
			}
			// The site's error document.
			if errorDocumentPath, ok := manifestMetadataLoad(ctx, m, manifest.RootPath, manifest.WebsiteErrorDocumentPathKey); ok {
				if pathVar != errorDocumentPath {
					if entry, err := m.Lookup(ctx, errorDocumentPath); err == nil {
						api.serveManifestEntry(w, r, req, entry, !feedDereferenced)
						return
					}
				}
			}
			jsonhttp.NotFound(w, "path address not found")
		case errors.Is(err, topology.ErrNotFound):
			jsonhttp.ServiceUnavailable(w, "content could not be retrieved because no usable peer was available")
		default:
			jsonhttp.NotFound(w, nil)
		}
		return
	}

	api.serveManifestEntry(w, r, req, entry, !feedDereferenced)
}

// serveManifestEntry mirrors bee's: the entry's file name and content type
// from its metadata, then the file joined as for /bytes.
func (api *Api) serveManifestEntry(w http.ResponseWriter, r *http.Request, req download, entry manifest.Entry, etag bool) {
	extra := http.Header{}
	meta := entry.Metadata()
	if fname, ok := meta[manifest.EntryMetadataFilenameKey]; ok {
		fname = filepath.Base(fname) // only keep the file name
		extra[beeapi.ContentDispositionHeader] = []string{fmt.Sprintf("inline; filename=\"%s\"", escapeQuotes(fname))}
	}
	if mimeType, ok := meta[manifest.EntryMetadataContentTypeKey]; ok {
		extra[beeapi.ContentTypeHeader] = []string{mimeType}
		// Files uploaded in a collection with an unknown extension are stored
		// with an empty type and served without one. Bee leaves those for the
		// browser to sniff: with nosniff it would not load or render them.
		if mimeType == "" {
			w.Header().Del("X-Content-Type-Options")
		}
	}
	api.serveJoined(w, r, req, entry.Reference(), extra, etag, nil)
}

var quoteEscaper = strings.NewReplacer("\\", "\\\\", `"`, "\\\"")

// escapeQuotes escapes a file name for a quoted header value, as bee does.
func escapeQuotes(s string) string {
	return quoteEscaper.Replace(s)
}

// manifestMetadataLoad returns the value for a key in the metadata of the
// manifest entry at path, as bee's does. ok says whether it was there.
func manifestMetadataLoad(ctx context.Context, m manifest.Interface, path, key string) (string, bool) {
	entry, err := m.Lookup(ctx, path)
	if err != nil {
		return "", false
	}
	val, ok := entry.Metadata()[key]
	return val, ok
}

// manifestFeed mirrors bee's: if the manifest's root entry describes a feed
// (owner, topic and type in its metadata), it returns a lookup for that feed.
// The lookup reads feed updates through the node's RPC service, which caches,
// as bee's feed factory reads its local store's download getter.
func (api *Api) manifestFeed(ctx context.Context, m manifest.Interface) (feeds.Lookup, error) {
	e, err := m.Lookup(ctx, "/")
	if err != nil {
		return nil, fmt.Errorf("node lookup: %w", err)
	}
	var (
		owner, topic []byte
		t            = new(feeds.Type)
	)
	meta := e.Metadata()
	if e := meta[feedMetadataEntryOwner]; e != "" {
		owner, err = hex.DecodeString(e)
		if err != nil {
			return nil, err
		}
	}
	if e := meta[feedMetadataEntryTopic]; e != "" {
		topic, err = hex.DecodeString(e)
		if err != nil {
			return nil, err
		}
	}
	if e := meta[feedMetadataEntryType]; e != "" {
		if err := t.FromString(e); err != nil {
			return nil, fmt.Errorf("feed type %q: %w", e, err)
		}
	}
	if len(owner) == 0 || len(topic) == 0 {
		return nil, fmt.Errorf("node lookup: %s", "feed metadata absent")
	}
	f := feeds.New(topic, common.BytesToAddress(owner))
	return factory.New(rpcChunkGetter{rpc: api.chunks}).NewLookup(*t, f)
}

type getWrappedResult struct {
	ch  swarm.Chunk
	v1  bool // whether the feed that was resolved is v1; false for v2
	err error
}

// resolveFeed is bee's (pkg/api/bzz.go): it races the resolution of both
// feed payload versions and returns the first wrapped chunk found, the
// version found ("v1" or "v2"), or an error.
func resolveFeed(ctx context.Context, getter storage.Getter, ch swarm.Chunk) (swarm.Chunk, string, error) {
	innerCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	getWrapped := func(v1 bool) chan getWrappedResult {
		ret := make(chan getWrappedResult)
		go func() {
			wc, err := feeds.GetWrappedChunk(innerCtx, getter, ch, v1)
			if err != nil {
				select {
				case ret <- getWrappedResult{nil, v1, err}:
				case <-innerCtx.Done():
				}
				return
			}
			// Check that the wrapped chunk is retrievable before handing it
			// back for the feed to be dereferenced.
			_, err = getter.Get(innerCtx, wc.Address())
			select {
			case ret <- getWrappedResult{wc, v1, err}:
			case <-innerCtx.Done():
			}
		}()
		return ret
	}
	isV1, err := feeds.IsV1Payload(ch)
	if err != nil {
		return nil, "", err
	}
	// A v1 length is ambiguous, so both versions are fetched; otherwise only
	// v2.
	var (
		v1C, v2C chan getWrappedResult
		both     = false
	)
	if isV1 {
		both = true
		v1C = getWrapped(true)
		v2C = getWrapped(false)
	} else {
		v2C = getWrapped(false)
	}

	processChanOutput := func(resolving string, result getWrappedResult, other chan getWrappedResult) (swarm.Chunk, string, error) {
		defer cancel()
		if !both {
			if resolving == "v2" {
				return result.ch, resolving, nil
			}
			return result.ch, resolving, result.err
		}
		if result.err == nil {
			return result.ch, resolving, nil
		}
		if resolving == "v1" {
			resolving = "v2"
		} else {
			resolving = "v1"
		}
		select {
		case result := <-other:
			if !result.v1 {
				return result.ch, resolving, nil
			}
			return result.ch, resolving, result.err
		case <-innerCtx.Done():
			return nil, "", ctx.Err()
		}
	}
	select {
	case v1r := <-v1C:
		return processChanOutput("v1", v1r, v2C)
	case v2r := <-v2C:
		return processChanOutput("v2", v2r, v1C)
	case <-innerCtx.Done():
		return nil, "", ctx.Err()
	}
}
