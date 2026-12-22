// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package envapi

import (
	"context"
	"crypto/ecdsa"
	"errors"
	"fmt"
	"net/http"
	"strconv"

	"github.com/ethersphere/bee/v2/pkg/accesscontrol"
	"github.com/ethersphere/bee/v2/pkg/postage"
	"github.com/ethersphere/bee/v2/pkg/storage"
	"github.com/ethersphere/bee/v2/pkg/swarm"
	"github.com/ethersphere/bee/v2/pkg/topology"
	"github.com/ethersphere/envelope/pkg/file/loadsave"
	"github.com/ethersphere/envelope/pkg/file/pipeline"
	"github.com/ethersphere/envelope/pkg/file/pipeline/builder"
	"github.com/ethersphere/envelope/pkg/file/redundancy"
	"github.com/ethersphere/envelope/pkg/jsonhttp"
	"github.com/ethersphere/envelope/pkg/pss"
)

// Bee's messages for ACT.
const (
	msgActNotFound    = "act or history entry not found"
	msgActDownload    = "act download failed"
	msgActUpload      = "act upload failed"
	msgActInvalidKey  = "invalid public key"
	msgActHistoryType = "failed to create history"
	// msgEmptyAddress is bee's message for an all-zero reference, here one
	// an ACT reference decrypts to.
	msgEmptyAddress = "all-zero address is not a valid reference"
)

// actDownload is the ACT lookup of a download: the reference in the path is
// encrypted, and the history of publisher at timestamp decrypts it.
type actDownload struct {
	publisher *ecdsa.PublicKey
	history   swarm.Address
	timestamp int64
}

// parseACTDownload parses the ACT headers of a download as bee's
// actDecryptionHandler does. act is nil when the request is no ACT
// download: bee decrypts only with both a publisher and a history address.
// ok is false when a header is present and doesn't parse.
func parseACTDownload(r *http.Request) (act *actDownload, ok bool) {
	ok = true
	timestamp := accesscontrol.LatestTimestamp
	if _, present := r.Header[SwarmActTimestampHeader]; present {
		v, err := strconv.ParseInt(r.Header.Get(SwarmActTimestampHeader), 10, 64)
		ok = ok && err == nil
		timestamp = v
	}
	var publisher *ecdsa.PublicKey
	if _, present := r.Header[SwarmActPublisherHeader]; present {
		k, err := pss.ParseRecipient(r.Header.Get(SwarmActPublisherHeader))
		ok = ok && err == nil
		publisher = k
	}
	var history *swarm.Address
	if _, present := r.Header[SwarmActHistoryAddressHeader]; present {
		a, err := swarm.ParseHexAddress(r.Header.Get(SwarmActHistoryAddressHeader))
		ok = ok && err == nil
		history = &a
	}
	if !ok || publisher == nil || history == nil {
		return nil, ok
	}
	return &actDownload{publisher: publisher, history: *history, timestamp: timestamp}, true
}

// actDecrypt mirrors bee's actDecryptionHandler: it decrypts the ACT
// reference of req with the node's access control, reading the history and
// the access control trie through the node's RPC service, and answers as bee
// does when it can't. ok is false once it has answered.
func (api *Api) actDecrypt(w http.ResponseWriter, r *http.Request, req download) (swarm.Address, bool) {
	ls := loadsave.NewReadonly(rpcChunkGetter{rpc: api.chunks}, api.recovered(), req.rLevel)
	reference, err := api.access.DownloadHandler(r.Context(), ls, req.address, req.act.publisher, req.act.history, req.act.timestamp)
	if err != nil {
		api.log().Debug("access control download failed", "error", err)
		api.log().Error(nil, "access control download failed")
		switch {
		case errors.Is(err, accesscontrol.ErrNotFound):
			jsonhttp.NotFound(w, msgActNotFound)
		case errors.Is(err, accesscontrol.ErrInvalidTimestamp):
			jsonhttp.BadRequest(w, "invalid timestamp")
		case errors.Is(err, accesscontrol.ErrInvalidActNonce):
			jsonhttp.BadRequest(w, "invalid history entry")
		case errors.Is(err, accesscontrol.ErrInvalidReference):
			jsonhttp.BadRequest(w, "invalid encrypted reference")
		case errors.Is(err, accesscontrol.ErrUnsupportedReferenceVersion):
			jsonhttp.BadRequest(w, "unsupported encrypted reference version")
		case errors.Is(err, accesscontrol.ErrInvalidPublicKey) || errors.Is(err, accesscontrol.ErrSecretKeyInfinity):
			jsonhttp.BadRequest(w, msgActInvalidKey)
		case errors.Is(err, accesscontrol.ErrUnexpectedType):
			jsonhttp.BadRequest(w, msgActHistoryType)
		case errors.Is(err, storage.ErrNotFound):
			jsonhttp.NotFound(w, msgActNotFound)
		case errors.Is(err, topology.ErrNotFound):
			jsonhttp.ServiceUnavailable(w, "act history could not be retrieved because no usable peer was available")
		default:
			jsonhttp.InternalServerError(w, msgActDownload)
		}
		return swarm.ZeroAddress, false
	}
	return reference, true
}

// isEmptyReference reports whether ref starts with an all-zero address, as
// bee's isEmptyReference.
func isEmptyReference(ref swarm.Address) bool {
	b := ref.Bytes()
	return len(b) >= swarm.HashSize && swarm.NewAddress(b[:swarm.HashSize]).IsEmpty()
}

// actEncrypt mirrors bee's actEncryptionHandler: it encrypts reference for
// the node's key with the node's access control, under the history at
// history (a new one if it is zero). The history and the access control
// trie it writes are split into putter, stamped as the upload's own chunks,
// and existing ones are read through the node's RPC service. A new history
// and trie are ended in putter, as bee ends them in the upload session.
func (api *Api) actEncrypt(ctx context.Context, putter splitPutter, reference, history swarm.Address, rLevel redundancy.Level) (encrypted, newHistory swarm.Address, err error) {
	ls := loadsave.New(rpcChunkGetter{rpc: api.chunks}, api.recovered(), func() pipeline.Interface {
		return builder.NewPipelineBuilder(ctx, putter, false, redundancy.NONE)
	}, rLevel)
	storageRef, newHistory, encrypted, err := api.access.UploadHandler(ctx, ls, reference, api.access.Publisher, history)
	if err != nil {
		return swarm.ZeroAddress, swarm.ZeroAddress, err
	}
	if !newHistory.Equal(history) {
		if err := putter.done(storageRef); err != nil {
			return swarm.ZeroAddress, swarm.ZeroAddress, fmt.Errorf("done split key-value store failed: %w", err)
		}
		if err := putter.done(newHistory); err != nil {
			return swarm.ZeroAddress, swarm.ZeroAddress, fmt.Errorf("done split history failed: %w", err)
		}
	}
	return encrypted, newHistory, nil
}

// actUploadError maps a failed actEncrypt to bee's status and message.
func actUploadError(err error) (int, string) {
	switch {
	case errors.Is(err, accesscontrol.ErrNotFound):
		return http.StatusNotFound, msgActNotFound
	case errors.Is(err, accesscontrol.ErrInvalidPublicKey) || errors.Is(err, accesscontrol.ErrSecretKeyInfinity):
		return http.StatusBadRequest, msgActInvalidKey
	case errors.Is(err, accesscontrol.ErrUnexpectedType):
		return http.StatusBadRequest, msgActHistoryType
	case errors.Is(err, postage.ErrBucketFull):
		return http.StatusPaymentRequired, msgBatchOverissued
	default:
		return http.StatusInternalServerError, msgActUpload
	}
}
