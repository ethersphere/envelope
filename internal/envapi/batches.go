// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package envapi

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"strings"

	"github.com/ethersphere/bee/v2/pkg/postage"
	"github.com/ethersphere/bee/v2/pkg/storage"
	"github.com/ethersphere/envelope/pkg/bigint"
	"github.com/ethersphere/envelope/pkg/jsonhttp"
)

// GET /batches, GET /batches/{batch_id} and PATCH /stamps/{batch_id} (the
// label update) are served from the node's stamping state (node.Stamping)
// instead of bee's HTTP API, with bee's responses, statuses and messages
// (pkg/api/postage.go). As for the stamp reads, requests with a batch ID that
// is not 32 bytes of hex go to bee (stampsServedInProcess), and so do HEAD
// requests. /batches lists every batch the node's batch store has, not only
// the node's own; bee checks neither the chain nor the postage sync there.

type batchResponse struct {
	BatchID     hexBytes       `json:"batchID"`
	Value       *bigint.BigInt `json:"value"`
	Start       uint64         `json:"start"`
	Owner       hexBytes       `json:"owner"`
	Depth       uint8          `json:"depth"`
	BucketDepth uint8          `json:"bucketDepth"`
	Immutable   bool           `json:"immutable"`
	BatchTTL    int64          `json:"batchTTL"`
}

func (api *Api) newBatchResponse(b *postage.Batch) batchResponse {
	return batchResponse{
		BatchID:     b.ID,
		Value:       bigint.Wrap(b.Value),
		Start:       b.Start,
		Owner:       b.Owner,
		Depth:       b.Depth,
		BucketDepth: b.BucketDepth,
		Immutable:   b.Immutable,
		BatchTTL:    batchTTL(api.stamping, b),
	}
}

// batchesHandler mirrors bee's GET /batches: every batch in the node's batch
// store.
func (api *Api) batchesHandler(w http.ResponseWriter, _ *http.Request) {
	batches := make([]batchResponse, 0)
	err := api.stamping.Batches.Iterate(func(b *postage.Batch) (bool, error) {
		batches = append(batches, api.newBatchResponse(b))
		return false, nil
	})
	if err != nil {
		api.log().Error(err, "iterate batches: iteration failed")
		jsonhttp.InternalServerError(w, "unable to iterate all batches")
		return
	}
	jsonhttp.OK(w, struct {
		Batches []batchResponse `json:"batches"`
	}{Batches: batches})
}

// batchHandler mirrors bee's GET /batches/{batch_id}.
func (api *Api) batchHandler(w http.ResponseWriter, r *http.Request) {
	id, _ := hex.DecodeString(r.PathValue("batch_id")) // checked by stampsServedInProcess
	b, err := api.stamping.Batches.Get(id)
	if err != nil {
		if errors.Is(err, storage.ErrNotFound) {
			jsonhttp.NotFound(w, "batch not found")
			return
		}
		api.log().Error(err, "get batch failed", "batch_id", hex.EncodeToString(id))
		jsonhttp.InternalServerError(w, "unable to get batch")
		return
	}
	jsonhttp.OK(w, api.newBatchResponse(b))
}

// stampLabelHandler mirrors bee's PATCH /stamps/{batch_id}: it sets the label
// of one of the node's batches, in the stamp issuers bee uses too.
func (api *Api) stampLabelHandler(w http.ResponseWriter, r *http.Request) {
	st := api.stamping
	if !api.postageAvailable(w) {
		return
	}
	id, _ := hex.DecodeString(r.PathValue("batch_id")) // checked by stampsServedInProcess
	var body struct {
		Label string `json:"label"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		api.log().Debug("patch stamp: decode body failed", "batch_id", hex.EncodeToString(id), "error", err)
		api.log().Error(nil, "patch stamp: decode body failed")
		jsonhttp.BadRequest(w, "invalid request body")
		return
	}
	if strings.TrimSpace(body.Label) == "" {
		jsonhttp.BadRequest(w, "label is required")
		return
	}
	if err := st.Issuers.UpdateIssuerLabel(id, body.Label); err != nil {
		api.log().Debug("patch stamp: update label failed", "batch_id", hex.EncodeToString(id), "error", err)
		api.log().Error(nil, "patch stamp: update label failed")
		if errors.Is(err, postage.ErrNotFound) {
			jsonhttp.NotFound(w, "issuer does not exist")
		} else {
			jsonhttp.InternalServerError(w, "cannot update label")
		}
		return
	}
	jsonhttp.OK(w, nil)
}
