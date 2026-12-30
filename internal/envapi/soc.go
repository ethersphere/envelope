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

	"github.com/ethersphere/bee/v2/pkg/cac"
	"github.com/ethersphere/bee/v2/pkg/crypto"
	"github.com/ethersphere/bee/v2/pkg/postage"
	"github.com/ethersphere/bee/v2/pkg/pusher"
	"github.com/ethersphere/bee/v2/pkg/soc"
	"github.com/ethersphere/bee/v2/pkg/storage"
	"github.com/ethersphere/bee/v2/pkg/swarm"
	"github.com/ethersphere/envelope/pkg/file/redundancy"
	"github.com/ethersphere/envelope/pkg/jsonhttp"
)

// inProcessSOCUpload reports whether a POST /soc/{owner}/{id} request is one
// the envelope serves itself, and returns it: Swarm-Tag, Swarm-Pin and
// Swarm-Deferred-Upload that parse as bee parses them, a stamp or batch ID as
// for POST /chunks (uploadStamp), and a well-formed, validly signed
// single-owner chunk made of the path, the sig query and the body. As in
// bee, Swarm-Deferred-Upload decides whether the upload is deferred, or, when
// it is absent, a tag above 0 does; a deferred or pinned upload is stored and
// needs the node's upload store (and its stamping state, for a caller's
// stamp), under the tag or a new one; a direct one needs the node's RPC
// service. Anything else goes to bee, which gives its own answer. It reads
// the body; when it returns false, the request still carries the whole body.
func (api *Api) inProcessSOCUpload(r *http.Request) (chunkUpload, bool) {
	tag, _, ok := headerUint(r, SwarmTagHeader)
	if !ok {
		return chunkUpload{}, false
	}
	pin, _, ok := headerBool(r, SwarmPinHeader)
	if !ok {
		return chunkUpload{}, false
	}
	deferred, present, ok := headerBool(r, SwarmDeferredUploadHeader)
	if !ok {
		return chunkUpload{}, false
	}
	if !present {
		deferred = tag > 0
	}
	stored := deferred || pin
	if stored && api.uploads == nil || !stored && api.chunks == nil {
		return chunkUpload{}, false
	}
	up, ok := api.uploadStamp(r)
	if !ok || stored && up.stamp != nil && api.stamping == nil {
		return chunkUpload{}, false
	}
	if stored {
		up.stored, up.pin, up.tag = true, pin, tag
	}

	owner, err := hex.DecodeString(r.PathValue("owner"))
	if err != nil || len(owner) != crypto.AddressSize {
		return chunkUpload{}, false
	}
	id, err := hex.DecodeString(r.PathValue("id"))
	if err != nil || len(id) != swarm.HashSize {
		return chunkUpload{}, false
	}
	sig, err := hex.DecodeString(r.URL.Query().Get("sig"))
	if err != nil || len(sig) != swarm.SocSignatureSize {
		return chunkUpload{}, false
	}

	// bee takes at most a chunk with its span as the body of POST /soc.
	data, ok := readBody(r, swarm.ChunkWithSpanSize)
	if !ok || len(data) < swarm.SpanSize {
		return chunkUpload{}, false
	}
	wrapped, err := cac.NewWithDataSpan(data)
	if err != nil {
		return chunkUpload{}, false
	}
	signed, err := soc.NewSigned(id, wrapped, owner, sig)
	if err != nil {
		return chunkUpload{}, false
	}
	ch, err := signed.Chunk()
	if err != nil || !soc.Valid(ch) {
		return chunkUpload{}, false
	}
	up.addr, up.data = ch.Address(), ch.Data()
	return up, true
}

// socGet is a GET /soc/{owner}/{id} request the envelope serves itself.
type socGet struct {
	owner, id []byte
	onlyRoot  bool
	download  download
}

// inProcessSOCGet reports whether a GET /soc/{owner}/{id} request is one
// the envelope serves itself, and returns it: a GET (HEAD goes to bee,
// which answers 405), a node to read from, owner and id as non-empty hex
// bee's mapStructure would decode, Swarm-Only-Root-Chunk that parses as a
// bool, and, unless only the root is asked for, download headers bee's
// downloadHandler would accept with the cache left on. Bee gets everything
// else, so it gives its own answer.
func (api *Api) inProcessSOCGet(r *http.Request) (socGet, bool) {
	if api.chunks == nil || r.Method != http.MethodGet {
		return socGet{}, false
	}
	owner, err := hex.DecodeString(r.PathValue("owner"))
	if err != nil || len(owner) == 0 {
		return socGet{}, false
	}
	id, err := hex.DecodeString(r.PathValue("id"))
	if err != nil || len(id) == 0 {
		return socGet{}, false
	}
	onlyRoot, _, ok := headerBool(r, SwarmOnlyRootChunk)
	if !ok {
		return socGet{}, false
	}
	address, err := soc.CreateAddress(id, owner)
	if err != nil {
		return socGet{}, false
	}
	req := socGet{owner: owner, id: id, onlyRoot: onlyRoot, download: download{rLevel: redundancy.DefaultDownloadLevel}}
	// Bee's downloadHandler, which joins the wrapped chunk, is not called
	// when only the root is asked for, so those headers are not read then.
	if !onlyRoot && !parseDownloadHeaders(r, &req.download) {
		return socGet{}, false
	}
	if req.download.noCache && !api.chunkWaits(r.Context(), address) {
		return socGet{}, false
	}
	return req, true
}

// socGetHandler mirrors bee's GET /soc/{owner}/{id}: it reads the SOC
// through the node's Get, unwraps it, and answers with the wrapped payload
// (joined when it is a tree) or, with Swarm-Only-Root-Chunk, the wrapped
// chunk itself. Bee's statuses, messages and headers are kept, including
// 404 for any failure to retrieve the SOC.
func (api *Api) socGetHandler(w http.ResponseWriter, r *http.Request, req socGet) {
	logger := api.log()

	address, err := soc.CreateAddress(req.id, req.owner)
	if err != nil {
		logger.Error(err, "soc address cannot be created")
		jsonhttp.BadRequest(w, "soc address cannot be created")
		return
	}

	sch, err := api.chunks.Get(r.Context(), address)
	if err != nil {
		logger.Error(err, "soc retrieval has been failed")
		jsonhttp.NotFound(w, "requested chunk cannot be retrieved")
		return
	}
	socCh, err := soc.FromChunk(sch)
	if err != nil {
		logger.Error(err, "chunk is not a single owner chunk")
		jsonhttp.InternalServerError(w, "chunk is not a single owner chunk")
		return
	}

	sig := socCh.Signature()
	wc := socCh.WrappedChunk()

	additionalHeaders := http.Header{
		ContentTypeHeader:          {"application/octet-stream"},
		SwarmSocSignatureHeader:    {hex.EncodeToString(sig)},
		AccessControlExposeHeaders: {SwarmSocSignatureHeader},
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

// socPostHandler mirrors bee's POST /soc/{owner}/{id} for a direct upload
// (a stored one goes to storeChunk) with a caller's stamp or a batch ID, but stamps the chunk in the envelope
// (for a batch ID) and pushes it through the node's RPC service instead of
// bee's HTTP API: same statuses, messages and response.
//
// As for POST /chunks, a caller's stamp has its bucket and index checked
// before the push, so a stamp the network would reject gets 400 here instead
// of a failed push.
func (api *Api) socPostHandler(w http.ResponseWriter, r *http.Request, up chunkUpload) {
	if up.stored {
		api.storeChunk(w, r, up, socStoredRoute)
		return
	}
	if up.batchID != nil {
		stamp, err := api.stampChunk(up.batchID, up.addr, up.data)
		if err != nil {
			status, msg := socStampError(err)
			api.log().Debug("soc stamping failed", "chunk_address", up.addr, "batch_id", hex.EncodeToString(up.batchID), "error", err)
			api.log().Error(nil, "soc stamping failed")
			jsonhttp.Respond(w, status, msg)
			return
		}
		up.stamp = stamp
	}

	receipt, err := api.chunks.Put(r.Context(), up.addr, up.data, up.stamp)
	if err != nil {
		status, msg := socUploadError(err)
		api.log().Debug("soc upload failed", "chunk_address", up.addr, "error", err)
		api.log().Error(nil, "soc upload failed")
		jsonhttp.Respond(w, status, msg)
		return
	}
	api.log().Debug("soc uploaded", "chunk_address", up.addr, "storer", receipt.Storer,
		"storage_radius", receipt.StorageRadius)

	w.Header().Set(AccessControlExposeHeaders, SwarmTagHeader)
	jsonhttp.Created(w, struct {
		Reference swarm.Address `json:"reference"`
	}{Reference: up.addr})
}

// socStampError maps a stampChunk error to the status and message bee's
// POST /soc gives when it stamps the chunk itself: 402 for a full bucket,
// 400 "chunk write error" for any other failure to stamp, and a bare 400
// for a failed batch lookup.
func socStampError(err error) (int, any) {
	if status, msg, ok := stamperError(err); ok {
		return status, msg
	}
	if errors.Is(err, errStamperSetup) {
		return http.StatusBadRequest, nil
	}
	if errors.Is(err, postage.ErrBucketFull) {
		return http.StatusPaymentRequired, msgBatchOverissued
	}
	return http.StatusBadRequest, msgChunkWriteError
}

// socUploadError maps a Put error to the status and message bee's
// POST /soc gives for the same failure.
func socUploadError(err error) (int, string) {
	if !putRejected(err) {
		// The push failed: bee reports it when the upload session ends.
		if errors.Is(err, pusher.ErrCouldNotSync) {
			return http.StatusInternalServerError, msgCouldNotSync
		}
		return http.StatusInternalServerError, msgDoneSplitFailed
	}
	if errors.Is(err, storage.ErrNotFound) || errors.Is(err, postage.ErrChainDisabled) {
		// bee looks up the stamp's batch before anything else.
		return http.StatusBadRequest, "invalid batch id"
	}
	if errors.Is(err, postage.ErrNotUsable) {
		// A batch too new for the network to know, or expired: bee's answer
		// for a batch it won't stamp with.
		return http.StatusUnprocessableEntity, msgBatchNotUsable
	}
	// bee fails the write of a chunk whose stamp it can't use.
	return http.StatusBadRequest, msgChunkWriteError
}
