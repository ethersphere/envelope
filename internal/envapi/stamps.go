// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package envapi

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"net/http"
	"time"

	"github.com/ethersphere/bee/v2/pkg/node"
	"github.com/ethersphere/bee/v2/pkg/postage"
	"github.com/ethersphere/bee/v2/pkg/storage"
	"github.com/ethersphere/bee/v2/pkg/swarm"
	"github.com/ethersphere/envelope/pkg/bigint"
	"github.com/ethersphere/envelope/pkg/jsonhttp"
)

// The /stamps read routes (GET /stamps, GET /stamps/{batch_id} and
// GET /stamps/{batch_id}/buckets) are served from the node's stamping state
// (node.Stamping) instead of bee's HTTP API. Their responses, statuses and
// messages follow bee's postage handlers (pkg/api/postage.go). Requests with
// a batch ID that is not 32 bytes of hex go to bee, which answers them with
// its own validation error.

// hexBytes marshals to JSON as a hex string, as bee's hexByte does.
type hexBytes []byte

func (b hexBytes) MarshalJSON() ([]byte, error) {
	return json.Marshal(hex.EncodeToString(b))
}

type stampResponse struct {
	BatchID          hexBytes       `json:"batchID"`
	Utilization      uint32         `json:"utilization"`
	UtilizationRatio float64        `json:"utilizationRatio"`
	Usable           bool           `json:"usable"`
	Label            string         `json:"label"`
	Depth            uint8          `json:"depth"`
	Amount           *bigint.BigInt `json:"amount"`
	BucketDepth      uint8          `json:"bucketDepth"`
	BlockNumber      uint64         `json:"blockNumber"`
	ImmutableFlag    bool           `json:"immutableFlag"`
	Exists           bool           `json:"exists"`
	BatchTTL         int64          `json:"batchTTL"`
}

type stampBucketsResponse struct {
	Depth            uint8          `json:"depth"`
	BucketDepth      uint8          `json:"bucketDepth"`
	BucketUpperBound uint32         `json:"bucketUpperBound"`
	Buckets          []bucketCounts `json:"buckets"`
}

type bucketCounts struct {
	BucketID   uint32 `json:"bucketID"`
	Collisions uint32 `json:"collisions"`
}

// stampsServedInProcess reports whether a /stamps or /batches request is one
// the envelope serves itself: a GET (not a HEAD, which bee refuses) or the
// label PATCH, with the node's stamping state, and, for the routes with a
// batch ID, a valid one.
func (api *Api) stampsServedInProcess(r *http.Request) bool {
	if (r.Method != http.MethodGet && r.Method != http.MethodPatch) || api.stamping == nil {
		return false
	}
	if id := r.PathValue("batch_id"); id != "" {
		b, err := hex.DecodeString(id)
		return err == nil && len(b) == swarm.HashSize
	}
	return true
}

// postageAvailable answers as bee's checkChainAvailability and
// postageSyncStatusCheckHandler do, and reports whether the request can go
// on: the node has a chain backend, and the postage sync has reached the tip.
func (api *Api) postageAvailable(w http.ResponseWriter) bool {
	st := api.stamping
	// The node has a postage contract client only with a chain backend.
	if st.Contract == nil {
		jsonhttp.Forbidden(w, "Chain is disabled. This endpoint is unavailable.")
		return false
	}
	if st.SyncStatus == nil {
		return true
	}
	done, err := st.SyncStatus()
	switch {
	case err != nil:
		api.log().Debug("postage access: syncing failed", "error", err)
		api.log().Error(nil, "postage access: syncing failed")
		jsonhttp.ServiceUnavailable(w, "syncing failed")
		return false
	case !done:
		api.log().Error(nil, "postage access: syncing in progress")
		jsonhttp.ServiceUnavailable(w, "syncing in progress")
		return false
	}
	return true
}

// stampsHandler mirrors bee's GET /stamps: the node's stamp issuers whose
// batch is still on chain.
func (api *Api) stampsHandler(w http.ResponseWriter, _ *http.Request) {
	st := api.stamping
	if !api.postageAvailable(w) {
		return
	}
	issuers := st.Issuers.StampIssuers()
	resp := struct {
		Stamps []stampResponse `json:"stamps"`
	}{Stamps: make([]stampResponse, 0, len(issuers))}
	for _, issuer := range issuers {
		exists, err := st.Batches.Exists(issuer.ID())
		if err != nil {
			api.log().Error(err, "get stamp issuer: check batch failed", "batch_id", hex.EncodeToString(issuer.ID()))
			jsonhttp.InternalServerError(w, "unable to check batch")
			return
		}
		if !exists {
			continue
		}
		ttl, err := batchTTLFromID(st, issuer.ID())
		if err != nil {
			api.log().Error(err, "get stamp issuer: estimate batch expiration failed", "batch_id", hex.EncodeToString(issuer.ID()))
			jsonhttp.InternalServerError(w, "unable to estimate batch expiration")
			return
		}
		resp.Stamps = append(resp.Stamps, newStampResponse(st, issuer, issuer.ID(), ttl))
	}
	jsonhttp.OK(w, resp)
}

// stampHandler mirrors bee's GET /stamps/{batch_id}.
func (api *Api) stampHandler(w http.ResponseWriter, r *http.Request) {
	st := api.stamping
	if !api.postageAvailable(w) {
		return
	}
	id, _ := hex.DecodeString(r.PathValue("batch_id")) // checked by stampsServedInProcess
	issuer, ok := api.stampIssuer(w, id)
	if !ok {
		return
	}
	exists, err := st.Batches.Exists(id)
	if err != nil {
		api.log().Debug("exist check failed", "batch_id", hex.EncodeToString(id), "error", err)
		api.log().Error(nil, "exist check failed")
		jsonhttp.InternalServerError(w, "unable to check batch")
		return
	}
	if !exists {
		jsonhttp.NotFound(w, "issuer does not exist")
		return
	}
	ttl, err := batchTTLFromID(st, id)
	if err != nil {
		api.log().Debug("estimate batch expiration failed", "batch_id", hex.EncodeToString(id), "error", err)
		api.log().Error(nil, "estimate batch expiration failed")
		jsonhttp.InternalServerError(w, "unable to estimate batch expiration")
		return
	}
	resp := newStampResponse(st, issuer, id, ttl)
	jsonhttp.OK(w, &resp)
}

// stampBucketsHandler mirrors bee's GET /stamps/{batch_id}/buckets: the
// number of stamps issued in each bucket of the batch.
func (api *Api) stampBucketsHandler(w http.ResponseWriter, r *http.Request) {
	if !api.postageAvailable(w) {
		return
	}
	id, _ := hex.DecodeString(r.PathValue("batch_id")) // checked by stampsServedInProcess
	issuer, ok := api.stampIssuer(w, id)
	if !ok {
		return
	}
	counts := issuer.Buckets()
	resp := stampBucketsResponse{
		Depth:            issuer.Depth(),
		BucketDepth:      issuer.BucketDepth(),
		BucketUpperBound: issuer.BucketUpperBound(),
		Buckets:          make([]bucketCounts, len(counts)),
	}
	for i, n := range counts {
		resp.Buckets[i] = bucketCounts{BucketID: uint32(i), Collisions: n}
	}
	jsonhttp.OK(w, resp)
}

// stampIssuer looks up the node's issuer for a batch and, if there is none
// to use, answers as bee does.
func (api *Api) stampIssuer(w http.ResponseWriter, id []byte) (*postage.StampIssuer, bool) {
	issuer, _, err := api.stamping.Issuers.GetStampIssuer(id)
	if err != nil {
		api.log().Debug("get stamp issuer: get issuer failed", "batch_id", hex.EncodeToString(id), "error", err)
		api.log().Error(nil, "get stamp issuer: get issuer failed")
		switch {
		case errors.Is(err, postage.ErrNotUsable):
			jsonhttp.BadRequest(w, "batch not usable")
		case errors.Is(err, postage.ErrNotFound):
			jsonhttp.NotFound(w, "issuer does not exist")
		default:
			jsonhttp.InternalServerError(w, "get issuer failed")
		}
		return nil, false
	}
	return issuer, true
}

func newStampResponse(st *node.Stamping, issuer *postage.StampIssuer, id []byte, ttl int64) stampResponse {
	return stampResponse{
		BatchID:          id,
		Utilization:      issuer.Utilization(),
		UtilizationRatio: issuer.UtilizationRatio(),
		Usable:           st.Issuers.IssuerUsable(issuer),
		Label:            issuer.Label(),
		Depth:            issuer.Depth(),
		Amount:           bigint.Wrap(issuer.Amount()),
		BucketDepth:      issuer.BucketDepth(),
		BlockNumber:      issuer.BlockNumber(),
		ImmutableFlag:    issuer.ImmutableFlag(),
		Exists:           true,
		BatchTTL:         ttl,
	}
}

// batchTTLFromID estimates the seconds until a batch expires, as bee's
// estimateBatchTTLFromID does: -1 for a batch the batch store doesn't have.
func batchTTLFromID(st *node.Stamping, id []byte) (int64, error) {
	batch, err := st.Batches.Get(id)
	switch {
	case errors.Is(err, storage.ErrNotFound):
		return -1, nil
	case err != nil:
		return 0, fmt.Errorf("get batch: %w", err)
	}
	return batchTTL(st, batch), nil
}

// batchTTL estimates the seconds until a batch expires from the chain state,
// as bee's estimateBatchTTL does: -1 (never) while the price is zero.
func batchTTL(st *node.Stamping, batch *postage.Batch) int64 {
	state := st.Batches.GetChainState()
	if len(state.CurrentPrice.Bits()) == 0 {
		return -1
	}
	ttl := new(big.Int).Sub(batch.Value, state.TotalAmount)
	ttl.Mul(ttl, big.NewInt(int64(st.BlockTime/time.Second)))
	ttl.Div(ttl, state.CurrentPrice)
	return ttl.Int64()
}
