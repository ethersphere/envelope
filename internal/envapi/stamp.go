// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package envapi

import (
	"errors"
	"fmt"
	"net/http"

	"github.com/ethersphere/bee/v2/pkg/postage"
	"github.com/ethersphere/bee/v2/pkg/storage"
	"github.com/ethersphere/bee/v2/pkg/swarm"
)

const (
	// msgChunkWriteError is bee's message when it can't write an uploaded
	// chunk.
	msgChunkWriteError = "chunk write error"
	// msgBatchNotUsable is bee's message for a batch it won't stamp with:
	// unknown to its issuers, too new or expired.
	msgBatchNotUsable = "batch not usable yet or does not exist"
	// msgCouldNotSync is bee's message when an upload's chunks can't be
	// synced to the network.
	msgCouldNotSync = "could not sync chunk"
	// msgDoneSplitFailed is bee's message when an upload fails as its
	// upload session ends.
	msgDoneSplitFailed = "done split failed"
	// msgBatchNotFound is bee's message for a batch the node has no issuer
	// for, or doesn't know.
	msgBatchNotFound = "batch with id not found"
	// msgBatchOverissued is bee's answer for a batch with a full bucket.
	msgBatchOverissued = "batch is overissued"
)

var (
	// errBatchUnusable is returned for a batch the node has an issuer for but
	// that isn't on chain, or not long enough to be used.
	errBatchUnusable = errors.New("batch not usable")
	// errStamperSetup is returned when the batch can't be looked up.
	errStamperSetup = errors.New("stamper setup")
)

// stampChunk stamps a chunk with one of the node's batches, as bee does for
// an upload with Swarm-Postage-Batch-Id, and returns the serialized stamp.
//
// It uses the node's own stamping state (node.Stamping), the same issuers
// and stamp store that bee's upload paths use, so the bucket counters are
// never kept twice. A chunk stamped again with the same batch keeps its index.
func (api *Api) stampChunk(batchID []byte, addr swarm.Address, data []byte) ([]byte, error) {
	stamper, save, err := api.newStamper(batchID)
	if err != nil {
		return nil, err
	}
	// save marks the issuer dirty, so its counters are persisted. Bee calls it
	// when the upload session ends, whether or not the chunk was stamped.
	defer func() { _ = save() }()

	idAddr, err := storage.IdentityAddress(swarm.NewChunk(addr, data))
	if err != nil {
		return nil, fmt.Errorf("identity address: %w", err)
	}
	stamp, err := stamper.Stamp(addr, idAddr)
	if err != nil {
		return nil, fmt.Errorf("stamp: %w", err)
	}
	b, err := stamp.MarshalBinary()
	if err != nil {
		return nil, fmt.Errorf("marshal stamp: %w", err)
	}
	return b, nil
}

// newStamper returns a stamper for batchID and the function that marks its
// issuer dirty. It follows bee's getStamper (pkg/api): the batch must be on
// chain, have an issuer on this node, and be usable. The stamper issues
// stamps only while the API's stamp gate is open.
func (api *Api) newStamper(batchID []byte) (postage.Stamper, func() error, error) {
	st := api.stamping
	exists, err := st.Batches.Exists(batchID)
	if err != nil {
		return nil, nil, fmt.Errorf("%w: batch exists: %w", errStamperSetup, err)
	}
	issuer, save, err := st.Issuers.GetStampIssuer(batchID)
	if err != nil {
		return nil, nil, fmt.Errorf("stamp issuer: %w", err)
	}
	if !exists || !st.Issuers.IssuerUsable(issuer) {
		return nil, nil, errBatchUnusable
	}
	return api.gate.wrap(st.NewStamper(issuer)), save, nil
}

// stamperError maps the newStamper errors that bee's upload and stamp
// signing routes all answer the same way: an unusable batch and a batch the
// node has no issuer for. ok is false for any other error.
func stamperError(err error) (status int, msg string, ok bool) {
	switch {
	case errors.Is(err, errBatchUnusable), errors.Is(err, postage.ErrNotUsable):
		return http.StatusUnprocessableEntity, msgBatchNotUsable, true
	case errors.Is(err, postage.ErrNotFound):
		return http.StatusNotFound, msgBatchNotFound, true
	}
	return 0, "", false
}

// stampError maps a stampChunk error to the status and message bee's
// POST /chunks gives when it stamps the chunk itself.
func stampError(err error) (int, string) {
	if status, msg, ok := stamperError(err); ok {
		return status, msg
	}
	switch {
	case errors.Is(err, postage.ErrBucketFull):
		return http.StatusPaymentRequired, msgBatchOverissued
	case errors.Is(err, errStamperSetup):
		return http.StatusBadRequest, "get putter failed"
	default:
		return http.StatusInternalServerError, msgChunkWriteError
	}
}
