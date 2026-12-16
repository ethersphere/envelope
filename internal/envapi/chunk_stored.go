// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package envapi

import (
	"errors"
	"net/http"
	"strconv"

	beeapi "github.com/ethersphere/bee/v2/pkg/api"
	"github.com/ethersphere/bee/v2/pkg/jsonhttp"
	"github.com/ethersphere/bee/v2/pkg/postage"
	"github.com/ethersphere/bee/v2/pkg/pusher"
	"github.com/ethersphere/bee/v2/pkg/storage"
	"github.com/ethersphere/bee/v2/pkg/swarm"
)

// errInvalidBatch is returned when the batch of a caller's stamp is not in
// the node's batch store.
var errInvalidBatch = errors.New("invalid batch id")

// headerUint parses header name as bee parses a uint64 header. ok is false
// when it is present and doesn't parse.
func headerUint(r *http.Request, name string) (value uint64, present, ok bool) {
	if _, present := r.Header[name]; !present {
		return 0, false, true
	}
	v, err := strconv.ParseUint(r.Header.Get(name), 10, 64)
	return v, true, err == nil
}

// headerBool parses header name as bee parses a bool header. ok is false
// when it is present and doesn't parse.
func headerBool(r *http.Request, name string) (value, present, ok bool) {
	if _, present := r.Header[name]; !present {
		return false, false, true
	}
	v, err := strconv.ParseBool(r.Header.Get(name))
	return v, true, err == nil
}

// storedChunkRoute is what differs between bee's POST /chunks and
// POST /soc when they put a chunk in the upload store.
type storedChunkRoute struct {
	name string // for the logs: "chunk" or "soc"
	// putterMsg is bee's message when it can't set up the upload.
	putterMsg any
	// putError maps a failed stamp or put to bee's status and message.
	putError func(error) (int, string)
	// soc saves the chunk's address on the tag, as bee's POST /soc does;
	// POST /chunks saves the zero address.
	soc bool
}

var (
	chunkStoredRoute = storedChunkRoute{
		name:      "chunk",
		putterMsg: "get putter failed",
		putError: func(err error) (int, string) {
			switch {
			case errors.Is(err, postage.ErrBucketFull):
				return http.StatusPaymentRequired, "batch is overissued"
			case errors.Is(err, postage.ErrInvalidBatchSignature):
				return http.StatusBadRequest, "stamp signature is invalid"
			default:
				return http.StatusInternalServerError, msgChunkWriteError
			}
		},
	}
	socStoredRoute = storedChunkRoute{
		name:      "soc",
		putterMsg: nil,
		putError: func(error) (int, string) {
			return http.StatusBadRequest, msgChunkWriteError
		},
		soc: true,
	}
)

// storeChunk mirrors bee's POST /chunks and POST /soc for an upload that
// goes into the node's upload store (a tagged chunk, a deferred or pinned
// SOC): the tag is looked up or made, the chunk stamped with the node's
// batch or the caller's stamp and put in an upload session under the tag,
// and the node's pusher pushes it later. Same statuses, messages and
// response as bee, in bee's order: the tag first, then the batch.
func (api *Api) storeChunk(w http.ResponseWriter, r *http.Request, up chunkUpload, route storedChunkRoute) {
	tag, err := api.uploadTag(up.tag)
	if err != nil {
		api.log().Debug("get or create tag failed", "error", err)
		api.log().Error(nil, "get or create tag failed")
		if errors.Is(err, storage.ErrNotFound) {
			jsonhttp.NotFound(w, "tag not found")
		} else {
			jsonhttp.InternalServerError(w, "cannot get or create tag")
		}
		return
	}

	stamper, save, err := api.chunkStamper(up)
	if err != nil {
		api.log().Debug("get putter failed", "chunk_address", up.addr, "error", err)
		api.log().Error(nil, "get putter failed")
		status, msg, ok := stamperError(err)
		switch {
		case ok:
			jsonhttp.Respond(w, status, msg)
		case errors.Is(err, errInvalidBatch):
			jsonhttp.BadRequest(w, "invalid batch id")
		default:
			jsonhttp.BadRequest(w, route.putterMsg)
		}
		return
	}
	// save marks the issuer dirty, so its counters are persisted. Bee calls
	// it when the upload session ends, whether or not it went through.
	defer func() { _ = save() }()

	session, err := api.uploads.Upload(r.Context(), up.pin, tag)
	if err != nil {
		api.log().Debug("get putter failed", "chunk_address", up.addr, "error", err)
		api.log().Error(nil, "get putter failed")
		jsonhttp.BadRequest(w, route.putterMsg)
		return
	}
	putter := &storePutter{session: session, stamper: stamper}

	if err := putter.Put(r.Context(), swarm.NewChunk(up.addr, up.data)); err != nil {
		putter.cleanup()
		status, msg := route.putError(err)
		api.log().Debug(route.name+" write failed", "chunk_address", up.addr, "error", err)
		api.log().Error(nil, route.name+" write failed")
		jsonhttp.Respond(w, status, msg)
		return
	}

	ref := swarm.ZeroAddress
	if route.soc {
		ref = up.addr
	}
	if err := putter.done(ref); err != nil {
		putter.cleanup()
		api.log().Debug("done split failed", "chunk_address", up.addr, "error", err)
		api.log().Error(nil, "done split failed")
		if errors.Is(err, pusher.ErrCouldNotSync) {
			jsonhttp.InternalServerError(w, msgCouldNotSync)
		} else {
			jsonhttp.InternalServerError(w, msgDoneSplitFailed)
		}
		return
	}

	w.Header().Set(beeapi.SwarmTagHeader, strconv.FormatUint(tag, 10))
	w.Header().Set(beeapi.AccessControlExposeHeaders, beeapi.SwarmTagHeader)
	jsonhttp.Created(w, struct {
		Reference swarm.Address `json:"reference"`
	}{Reference: up.addr})
}

// chunkStamper returns the stamper for a stored upload and the function that
// marks its issuer dirty, as bee's upload putters do: for a batch ID, the
// node's issuer of a usable batch (newStamper); for a caller's stamp, one
// that checks the stamp was signed for the chunk by the owner of its batch,
// which must be in the node's batch store.
func (api *Api) chunkStamper(up chunkUpload) (postage.Stamper, func() error, error) {
	if up.batchID != nil {
		return newStamper(api.stamping, up.batchID)
	}
	stamp := new(postage.Stamp)
	if err := stamp.UnmarshalBinary(up.stamp); err != nil {
		return nil, nil, err
	}
	batch, err := api.stamping.Batches.Get(stamp.BatchID())
	if err != nil {
		return nil, nil, errInvalidBatch
	}
	return postage.NewPresignedStamper(stamp, batch.Owner), func() error { return nil }, nil
}
