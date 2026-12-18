// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package envapi

import (
	"encoding/hex"
	"errors"
	"net/http"
	"strconv"

	"github.com/ethereum/go-ethereum/common"
	beeapi "github.com/ethersphere/bee/v2/pkg/api"
	"github.com/ethersphere/bee/v2/pkg/encryption"
	"github.com/ethersphere/bee/v2/pkg/feeds"
	"github.com/ethersphere/bee/v2/pkg/file/redundancy"
	"github.com/ethersphere/bee/v2/pkg/jsonhttp"
	"github.com/ethersphere/bee/v2/pkg/postage"
	"github.com/ethersphere/bee/v2/pkg/swarm"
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

	if _, present := r.Header[beeapi.SwarmPostageBatchIdHeader]; !present {
		return feedUpload{}, false
	}
	batchID, err := hex.DecodeString(r.Header.Get(beeapi.SwarmPostageBatchIdHeader))
	if err != nil || len(batchID) == 0 {
		return feedUpload{}, false
	}
	req := splitUpload{batchID: batchID, rLevel: redundancy.DefaultUploadLevel}

	pin, _, ok := headerBool(r, beeapi.SwarmPinHeader)
	if !ok {
		return feedUpload{}, false
	}
	deferred, present, ok := headerBool(r, beeapi.SwarmDeferredUploadHeader)
	if !ok {
		return feedUpload{}, false
	}
	act, _, ok := headerBool(r, beeapi.SwarmActHeader)
	if !ok || act && (api.access == nil || api.chunks == nil) {
		return feedUpload{}, false
	}
	if _, present := r.Header[beeapi.SwarmActHistoryAddressHeader]; present {
		history, err := swarm.ParseHexAddress(r.Header.Get(beeapi.SwarmActHistoryAddressHeader))
		if err != nil {
			return feedUpload{}, false
		}
		req.history = history
	}
	if _, present := r.Header[beeapi.SwarmRedundancyLevelHeader]; present {
		n, err := strconv.ParseUint(r.Header.Get(beeapi.SwarmRedundancyLevelHeader), 10, 8)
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
		w.Header().Set(beeapi.SwarmEncryptionForcedHeader, "true")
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
		w.Header().Set(beeapi.SwarmActHistoryAddressHeader, history.String())
		// Bee sets, not adds, this one here.
		w.Header().Set(beeapi.AccessControlExposeHeaders, beeapi.SwarmActHistoryAddressHeader)
		w.Header().Add(beeapi.AccessControlExposeHeaders, beeapi.SwarmEncryptionForcedHeader)
	}
	jsonhttp.Created(w, struct {
		Reference swarm.Address `json:"reference"`
	}{Reference: encrypted})
}
