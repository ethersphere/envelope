// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package envapi

import (
	"bytes"
	"encoding/hex"
	"errors"
	"io"
	"net/http"
	"strconv"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethersphere/bee/v2/pkg/encryption"
	"github.com/ethersphere/bee/v2/pkg/postage"
	"github.com/ethersphere/bee/v2/pkg/soc"
	"github.com/ethersphere/bee/v2/pkg/storage"
	"github.com/ethersphere/bee/v2/pkg/swarm"
	"github.com/ethersphere/bee/v2/pkg/topology"
	"github.com/ethersphere/envelope/pkg/feeds"
	"github.com/ethersphere/envelope/pkg/feeds/factory"
	"github.com/ethersphere/envelope/pkg/feeds/sequence"
	"github.com/ethersphere/envelope/pkg/file/redundancy"
	"github.com/ethersphere/envelope/pkg/jsonhttp"
)

// feedUpload is a POST /feeds/{owner}/{topic} request the envelope serves
// itself: the feed's owner and topic, and the upload of its manifest.
type feedUpload struct {
	splitUpload
	owner common.Address
	topic []byte
}

// inProcessFeedPost reports whether a POST /feeds/{owner}/{topic} request is
// one the envelope serves itself, and returns it: a node and stamping state
// to upload with, an owner that is 20 bytes of hex and not zero, a topic
// that is hex and not empty, and the headers bee's feedPostHandler reads,
// parsing as bee parses them: a batch ID, Swarm-Pin, Swarm-Deferred-Upload,
// Swarm-Act, Swarm-Act-History-Address and Swarm-Redundancy-Level. Bee reads
// no Swarm-Tag and no Swarm-Encrypt here: a stored upload always gets a new
// tag, and the manifest is encrypted only for ACT. A body declared over a
// chunk with its span goes to bee, which refuses it (413) without reading
// it; bee reads no body on this route, and neither does the envelope. Bee
// gets everything else, so it gives its own answer to it.
func (api *Api) inProcessFeedPost(r *http.Request) (feedUpload, bool) {
	if api.stamping == nil || r.ContentLength > swarm.ChunkWithSpanSize {
		return feedUpload{}, false
	}
	// Bee reads the owner with common.HexToAddress, which takes any string;
	// only a plain address is served here, where both read the same bytes.
	ownerHex := r.PathValue("owner")
	if !common.IsHexAddress(ownerHex) {
		return feedUpload{}, false
	}
	owner := common.HexToAddress(ownerHex)
	if owner == (common.Address{}) {
		return feedUpload{}, false
	}
	topic, err := hex.DecodeString(r.PathValue("topic"))
	if err != nil || len(topic) == 0 {
		return feedUpload{}, false
	}

	if _, present := r.Header[SwarmPostageBatchIdHeader]; !present {
		return feedUpload{}, false
	}
	batchID, err := hex.DecodeString(r.Header.Get(SwarmPostageBatchIdHeader))
	if err != nil || len(batchID) == 0 {
		return feedUpload{}, false
	}
	req := splitUpload{batchID: batchID, rLevel: redundancy.DefaultUploadLevel}

	pin, _, ok := headerBool(r, SwarmPinHeader)
	if !ok {
		return feedUpload{}, false
	}
	deferred, present, ok := headerBool(r, SwarmDeferredUploadHeader)
	if !ok {
		return feedUpload{}, false
	}
	act, _, ok := headerBool(r, SwarmActHeader)
	if !ok || act && (api.access == nil || api.chunks == nil) {
		return feedUpload{}, false
	}
	if _, present := r.Header[SwarmActHistoryAddressHeader]; present {
		history, err := swarm.ParseHexAddress(r.Header.Get(SwarmActHistoryAddressHeader))
		if err != nil {
			return feedUpload{}, false
		}
		req.history = history
	}
	if _, present := r.Header[SwarmRedundancyLevelHeader]; present {
		n, err := strconv.ParseUint(r.Header.Get(SwarmRedundancyLevelHeader), 10, 8)
		l := redundancy.Level(n)
		if err != nil || !l.Validate() {
			return feedUpload{}, false
		}
		req.rLevel = l
	}
	req.pin = pin
	req.stored = deferred || !present || pin
	if req.stored && api.uploads == nil || !req.stored && api.chunks == nil {
		return feedUpload{}, false
	}
	// The manifest's address follows from the owner and topic, so bee
	// encrypts it for ACT, which would otherwise leave it guessable.
	req.act = act
	req.encrypt = act
	req.encryptForced = act
	return feedUpload{splitUpload: req, owner: owner, topic: topic}, true
}

// feedPostHandler mirrors bee's POST /feeds/{owner}/{topic}: it makes a feed
// manifest for the owner's sequence feed of the topic with bee's manifest
// package, stamps its chunks with the node's stamping state and stores or
// pushes them as POST /bytes does, instead of bee's HTTP API: same
// statuses, messages, headers and response. A stored upload goes under a
// new tag, which the response doesn't name, as in bee.
//
// An ACT upload encrypts the manifest, and its reference as bee's
// actEncryptionHandler does: the response carries the encrypted reference
// and the history address. If the encryption fails, the upload's stored
// chunks are dropped, where bee leaves its upload session open.
//
// The upload ends as for POST /bytes, with the same deliberate difference:
// a push the node refuses because the batch became unusable during the
// upload gets 422.
func (api *Api) feedPostHandler(w http.ResponseWriter, r *http.Request, req feedUpload) {
	up, ok := api.openSplitUpload(w, r, req.splitUpload, "get putter failed")
	if !ok {
		return
	}
	if req.encryptForced {
		w.Header().Set(SwarmEncryptionForcedHeader, "true")
	}
	// drop ends an upload that failed and saves the batch's counters,
	// before the answer.
	drop := func() {
		up.putter.cleanup()
		_ = up.save()
	}

	m, err := newUploadManifest(r.Context(), up.putter, req.encrypt, req.rLevel)
	if err != nil {
		api.log().Debug("create manifest failed", "error", err)
		api.log().Error(nil, "create manifest failed")
		drop()
		if errors.Is(err, errInvalidManifestType) {
			jsonhttp.BadRequest(w, "invalid manifest type")
		} else {
			jsonhttp.InternalServerError(w, "create manifest failed")
		}
		return
	}

	meta := map[string]string{
		feedMetadataEntryOwner: hex.EncodeToString(req.owner.Bytes()),
		feedMetadataEntryTopic: hex.EncodeToString(req.topic),
		feedMetadataEntryType:  feeds.Sequence.String(), // bee allows only sequence feeds for now
	}
	// The root entry is empty, but as wide as the manifest's references:
	// the entry width is written in the node header and the reader uses it
	// for the fork references too.
	emptyAddr := make([]byte, swarm.HashSize)
	if req.encrypt {
		emptyAddr = make([]byte, encryption.ReferenceSize)
	}
	// A feed manifest keeps the metadata at the root path. Bee's answers for
	// an empty path can't come for it.
	if err := m.Add(r.Context(), manifestRootPath, swarm.NewAddress(emptyAddr), meta); err != nil {
		api.log().Debug("add manifest entry failed", "error", err)
		api.log().Error(nil, "add manifest entry failed")
		drop()
		jsonhttp.InternalServerError(w, "add manifest entry failed")
		return
	}
	reference, err := m.Store(r.Context())
	if err != nil {
		api.log().Debug("store manifest failed", "error", err)
		api.log().Error(nil, "store manifest failed")
		drop()
		if errors.Is(err, postage.ErrBucketFull) {
			jsonhttp.PaymentRequired(w, msgBatchOverissued)
		} else {
			jsonhttp.InternalServerError(w, "store manifest failed")
		}
		return
	}

	encrypted := reference
	var history swarm.Address
	if req.act {
		encrypted, history, err = api.actEncrypt(r.Context(), up.putter, reference, req.history, req.rLevel)
		if err != nil {
			api.log().Debug("access control upload failed", "error", err)
			api.log().Error(nil, "access control upload failed")
			drop()
			status, msg := actUploadError(err)
			jsonhttp.Respond(w, status, msg)
			return
		}
	}

	pushErr := up.putter.done(reference)
	_ = up.save()
	if pushErr != nil {
		api.log().Debug("done split failed", "error", pushErr)
		api.log().Error(nil, "done split failed")
		status, msg := bytesPushError(pushErr)
		jsonhttp.Respond(w, status, msg)
		return
	}
	api.log().Debug("feed manifest uploaded", "reference", encrypted, "tag", up.tag, "pin", req.pin)

	if req.act {
		w.Header().Set(SwarmActHistoryAddressHeader, history.String())
		// Bee sets, not adds, this one here.
		w.Header().Set(AccessControlExposeHeaders, SwarmActHistoryAddressHeader)
		w.Header().Add(AccessControlExposeHeaders, SwarmEncryptionForcedHeader)
	}
	jsonhttp.Created(w, struct {
		Reference swarm.Address `json:"reference"`
	}{Reference: encrypted})
}

// feedGet is a GET /feeds/{owner}/{topic} request the envelope serves itself.
type feedGet struct {
	owner    common.Address
	topic    []byte
	after    uint64
	index    *uint64
	onlyRoot bool
	download download
}

// inProcessFeedGet reports whether a GET /feeds/{owner}/{topic} request is
// one the envelope serves itself, and returns it: a GET (HEAD goes to bee,
// which answers 405), a node to read from, an owner that is 20 bytes of hex
// and not zero, a topic that is hex and not empty, after and index that
// parse as uint64 when present, Swarm-Only-Root-Chunk that parses as a bool,
// and, unless only the root is asked for, download headers bee's
// downloadHandler would accept with the cache left on. Query at is ignored,
// as bee ignores it. Bee gets everything else, so it gives its own answer.
func (api *Api) inProcessFeedGet(r *http.Request) (feedGet, bool) {
	if api.chunks == nil || r.Method != http.MethodGet {
		return feedGet{}, false
	}
	ownerHex := r.PathValue("owner")
	if !common.IsHexAddress(ownerHex) {
		return feedGet{}, false
	}
	owner := common.HexToAddress(ownerHex)
	if owner == (common.Address{}) {
		return feedGet{}, false
	}
	topic, err := hex.DecodeString(r.PathValue("topic"))
	if err != nil || len(topic) == 0 {
		return feedGet{}, false
	}

	req := feedGet{owner: owner, topic: topic, download: download{rLevel: redundancy.DefaultDownloadLevel}}
	after, present, ok := queryUint(r, "after")
	if !ok {
		return feedGet{}, false
	}
	if present {
		req.after = after
	}
	index, present, ok := queryUint(r, "index")
	if !ok {
		return feedGet{}, false
	}
	if present {
		req.index = &index
	}

	onlyRoot, _, ok := headerBool(r, SwarmOnlyRootChunk)
	if !ok {
		return feedGet{}, false
	}
	req.onlyRoot = onlyRoot
	if !onlyRoot && !parseDownloadHeaders(r, &req.download) {
		return feedGet{}, false
	}
	return req, true
}

// queryUint reads query name as bee's mapStructure reads a uint64: absent is
// fine, present must parse. The first value is used, as bee takes it.
func queryUint(r *http.Request, name string) (uint64, bool, bool) {
	vals, present := r.URL.Query()[name]
	if !present {
		return 0, false, true
	}
	if len(vals) == 0 {
		return 0, true, false
	}
	n, err := strconv.ParseUint(vals[0], 10, 64)
	return n, true, err == nil
}

// feedGetHandler mirrors bee's GET /feeds/{owner}/{topic}: it looks up the
// owner's sequence feed of the topic through the node's Get, resolves the
// update to its wrapped chunk, and answers with the wrapped payload (joined
// when it is a tree) or, with Swarm-Only-Root-Chunk, the wrapped chunk
// itself. A specific index is read directly; otherwise the latest update
// from after is found. Bee's statuses, messages and headers are kept.
func (api *Api) feedGetHandler(w http.ResponseWriter, r *http.Request, req feedGet) {
	logger := api.log()
	getter := rpcChunkGetter{rpc: api.chunks}
	f := feeds.New(req.topic, req.owner)

	var (
		ch        swarm.Chunk
		cur, next feeds.Index
		err       error
	)
	if req.index != nil {
		cur = sequence.NewIndex(*req.index)
		ch, err = feeds.NewGetter(getter, f).Get(r.Context(), cur)
		if err != nil {
			switch {
			case errors.Is(err, storage.ErrNotFound):
				logger.Debug("feed update not found", "index", *req.index)
				jsonhttp.NotFound(w, "no update found")
			case errors.Is(err, topology.ErrNotFound):
				logger.Debug("no peers available to retrieve feed update", "index", *req.index)
				jsonhttp.ServiceUnavailable(w, "feed update could not be retrieved because no usable peer was available")
			default:
				logger.Debug("get feed update failed", "index", *req.index, "error", err)
				logger.Error(nil, "get feed update failed")
				jsonhttp.InternalServerError(w, "get feed update failed")
			}
			return
		}
	} else {
		lookup, err := factory.New(getter).NewLookup(feeds.Sequence, f)
		if err != nil {
			logger.Debug("new lookup failed", "owner", req.owner, "error", err)
			logger.Error(nil, "new lookup failed")
			switch {
			case errors.Is(err, feeds.ErrFeedTypeNotFound):
				jsonhttp.NotFound(w, "feed type not found")
			default:
				jsonhttp.InternalServerError(w, "new lookup failed")
			}
			return
		}
		ch, cur, next, err = lookup.At(r.Context(), time.Now().Unix(), req.after)
		if err != nil {
			logger.Debug("lookup at failed", "after", req.after, "error", err)
			logger.Error(nil, "lookup at failed")
			jsonhttp.NotFound(w, "lookup at failed")
			return
		}
		if ch == nil {
			logger.Debug("no update found")
			logger.Error(nil, "no update found")
			jsonhttp.NotFound(w, "no update found")
			return
		}
	}

	wc, feedVer, err := resolveFeed(r.Context(), getter, ch)
	if err != nil {
		logger.Error(nil, "wrapped chunk cannot be retrieved")
		jsonhttp.NotFound(w, "wrapped chunk cannot be retrieved")
		return
	}

	curBytes, err := cur.MarshalBinary()
	if err != nil {
		logger.Debug("marshal current index failed", "error", err)
		logger.Error(nil, "marshal current index failed")
		jsonhttp.InternalServerError(w, "marshal current index failed")
		return
	}

	socCh, err := soc.FromChunk(ch)
	if err != nil {
		logger.Error(nil, "wrapped chunk cannot be retrieved")
		jsonhttp.NotFound(w, "wrapped chunk cannot be retrieved")
		return
	}
	sig := socCh.Signature()

	additionalHeaders := http.Header{
		ContentTypeHeader:              {"application/octet-stream"},
		SwarmFeedIndexHeader:           {hex.EncodeToString(curBytes)},
		SwarmSocSignatureHeader:        {hex.EncodeToString(sig)},
		SwarmFeedResolvedVersionHeader: {feedVer},
		AccessControlExposeHeaders:     {SwarmFeedIndexHeader, SwarmFeedIndexNextHeader, SwarmSocSignatureHeader},
	}

	if next != nil {
		nextBytes, err := next.MarshalBinary()
		if err != nil {
			logger.Debug("marshal next index failed", "error", err)
			logger.Error(nil, "marshal next index failed")
			jsonhttp.InternalServerError(w, "marshal next index failed")
			return
		}
		additionalHeaders.Set(SwarmFeedIndexNextHeader, hex.EncodeToString(nextBytes))
	}

	if req.onlyRoot {
		w.Header().Set(ContentLengthHeader, strconv.Itoa(len(wc.Data())))
		for name, values := range additionalHeaders {
			for _, value := range values {
				w.Header().Add(name, value)
			}
		}
		_, _ = io.Copy(w, bytes.NewReader(wc.Data()))
		return
	}

	api.serveJoined(w, r, req.download, wc.Address(), additionalHeaders, true, wc)
}
