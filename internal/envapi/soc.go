// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package envapi

import (
	"encoding/hex"
	"errors"
	"net/http"
	"strconv"

	beeapi "github.com/ethersphere/bee/v2/pkg/api"
	"github.com/ethersphere/bee/v2/pkg/cac"
	"github.com/ethersphere/bee/v2/pkg/crypto"
	"github.com/ethersphere/bee/v2/pkg/jsonhttp"
	"github.com/ethersphere/bee/v2/pkg/node"
	"github.com/ethersphere/bee/v2/pkg/postage"
	"github.com/ethersphere/bee/v2/pkg/pusher"
	"github.com/ethersphere/bee/v2/pkg/soc"
	"github.com/ethersphere/bee/v2/pkg/storage"
	"github.com/ethersphere/bee/v2/pkg/swarm"
)

// inProcessSOCUpload reports whether a POST /soc/{owner}/{id} request is one
// the envelope pushes itself, and returns it: a node to push with, a direct
// upload (no Swarm-Tag, no Swarm-Pin, Swarm-Deferred-Upload absent or false),
// a stamp or batch ID as for POST /chunks (uploadStamp), and a well-formed,
// validly signed single-owner chunk made of the path, the sig query and the
// body. Anything else goes to bee, which gives its own answer. It reads the
// body; when it returns false, the request still carries the whole body.
func (api *Api) inProcessSOCUpload(r *http.Request) (chunkUpload, bool) {
	if api.chunks == nil {
		return chunkUpload{}, false
	}
	for _, h := range []string{beeapi.SwarmTagHeader, beeapi.SwarmPinHeader} {
		if _, ok := r.Header[h]; ok {
			return chunkUpload{}, false
		}
	}
	if _, ok := r.Header[beeapi.SwarmDeferredUploadHeader]; ok {
		deferred, err := strconv.ParseBool(r.Header.Get(beeapi.SwarmDeferredUploadHeader))
		if err != nil || deferred {
			return chunkUpload{}, false
		}
	}
	up, ok := api.uploadStamp(r)
	if !ok {
		return chunkUpload{}, false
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

// socPostHandler mirrors bee's POST /soc/{owner}/{id} for a direct upload
// with a caller's stamp or a batch ID, but stamps the chunk in the envelope
// (for a batch ID) and pushes it through the node's RPC service instead of
// bee's HTTP API: same statuses, messages and response.
//
// As for POST /chunks, a caller's stamp has its bucket and index checked
// before the push, so a stamp the network would reject gets 400 here instead
// of a failed push.
func (api *Api) socPostHandler(w http.ResponseWriter, r *http.Request, up chunkUpload) {
	if up.batchID != nil {
		stamp, err := stampChunk(api.stamping, up.batchID, up.addr, up.data)
		if err != nil {
			status, msg := socStampError(err)
			api.log().Debug("soc stamping failed", "chunk_address", up.addr, "batch_id", hex.EncodeToString(up.batchID), "error", err)
			api.log().Error(nil, "soc stamping failed")
			jsonhttp.Respond(w, status, msg)
			return
		}
		up.stamp = stamp
	}

	receipt, err := api.chunks.UploadChunk(r.Context(), up.addr, up.data, up.stamp)
	if err != nil {
		status, msg := socUploadError(err)
		api.log().Debug("soc upload failed", "chunk_address", up.addr, "error", err)
		api.log().Error(nil, "soc upload failed")
		jsonhttp.Respond(w, status, msg)
		return
	}
	api.log().Debug("soc uploaded", "chunk_address", up.addr, "storer", receipt.Storer,
		"storage_radius", receipt.StorageRadius)

	w.Header().Set(beeapi.AccessControlExposeHeaders, beeapi.SwarmTagHeader)
	jsonhttp.Created(w, struct {
		Reference swarm.Address `json:"reference"`
	}{Reference: up.addr})
}

// socStampError maps a stampChunk error to the status and message bee's
// POST /soc gives when it stamps the chunk itself. Unlike POST /chunks, bee
// answers any failure to stamp (a full bucket too) with 400 "chunk write
// error", and a failed batch lookup with a bare 400.
func socStampError(err error) (int, any) {
	if status, msg, ok := stamperError(err); ok {
		return status, msg
	}
	if errors.Is(err, errStamperSetup) {
		return http.StatusBadRequest, nil
	}
	return http.StatusBadRequest, msgChunkWriteError
}

// socUploadError maps an UploadChunk error to the status and message bee's
// POST /soc gives for the same failure.
func socUploadError(err error) (int, string) {
	var chErr *node.ChunkError
	if !errors.As(err, &chErr) || chErr.Code != node.ChunkErrorInvalid {
		// The push failed: bee reports it when the upload session ends.
		if errors.Is(err, pusher.ErrCouldNotSync) {
			return http.StatusInternalServerError, "could not sync chunk"
		}
		return http.StatusInternalServerError, "done split failed"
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
