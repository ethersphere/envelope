// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package envapi

import (
	"context"
	"encoding/hex"
	"errors"
	"math/big"
	"net/http"
	"strconv"

	beeapi "github.com/ethersphere/bee/v2/pkg/api"
	"github.com/ethersphere/bee/v2/pkg/jsonhttp"
	"github.com/ethersphere/bee/v2/pkg/node"
	"github.com/ethersphere/bee/v2/pkg/postage/postagecontract"
	"github.com/ethersphere/bee/v2/pkg/sctx"
	"github.com/ethersphere/bee/v2/pkg/swarm"
	"github.com/ethersphere/bee/v2/pkg/transaction"
	"golang.org/x/sync/semaphore"
)

// The batch writes (POST /stamps/{amount}/{depth},
// PATCH /stamps/topup/{batch_id}/{amount} and
// PATCH /stamps/dilute/{batch_id}/{depth}) are sent by the envelope: it
// builds its own postage contract client from bee's library
// (postagecontract.New) and sends through the node's transaction service.
// A batch it buys is added to the node's stamp issuers, so the uploads and
// the stamp reads see it at once. Statuses and messages follow bee's postage
// handlers (pkg/api/postage.go) and its gas header middleware.
//
// Only well-formed requests are served: anything bee would refuse while
// reading the path or the headers goes to bee, which gives its own
// validation error.

// maxGasPriceWei is the highest Gas-Price bee accepts.
const maxGasPriceWei = 1_000_000_000_000

// minBatchDepth is the smallest depth bee accepts in POST /stamps.
const minBatchDepth = 17

// batchRoute is one of the batch write routes.
type batchRoute int

const (
	routeCreate batchRoute = iota + 1 // POST /stamps/{amount}/{depth}
	routeTopUp                        // PATCH /stamps/topup/{batch_id}/{amount}
	routeDilute                       // PATCH /stamps/dilute/{batch_id}/{depth}
)

// batchWrites sends the envelope's batch transactions.
type batchWrites struct {
	contract postagecontract.Interface
	min, max int // Fee-Priority bounds
	// writes is the node's one-at-a-time lock for batch writes
	// (node.PostageContract.Writes), shared with bee's API: bee answers 429
	// while it is held, and so does the envelope.
	writes *semaphore.Weighted
}

func newBatchWrites(st *node.Stamping) *batchWrites {
	// Without the node's lock, the envelope leaves batch writes to bee
	// rather than run them beside bee's.
	if st == nil || st.Contract == nil || st.Contract.Writes == nil {
		return nil
	}
	c := st.Contract
	return &batchWrites{
		contract: postagecontract.New(c.Owner, c.Address, c.ABI, c.BZZToken, c.Transactions, st.Issuers, st.Batches, st.ChainEnabled, c.GasLimit),
		min:      c.MinFeePriority,
		max:      c.MaxFeePriority,
		writes:   c.Writes,
	}
}

// batchWrite is a well-formed batch write request.
type batchWrite struct {
	amount    *big.Int
	depth     uint8
	batchID   []byte
	immutable bool
	label     string
	gas       func(context.Context) context.Context // applies the gas headers
}

// parseAmount accepts what bee does for a positive amount: decimal digits.
func parseAmount(s string) (*big.Int, bool) {
	for _, c := range s {
		if c < '0' || c > '9' {
			return nil, false
		}
	}
	v, ok := new(big.Int).SetString(s, 10)
	if !ok || v.Sign() <= 0 {
		return nil, false
	}
	return v, true
}

func parseDepth(s string, least uint8) (uint8, bool) {
	d, err := strconv.ParseUint(s, 10, 8)
	if err != nil || uint8(d) < least {
		return 0, false
	}
	return uint8(d), true
}

func parseBatchID(s string) ([]byte, bool) {
	b, err := hex.DecodeString(s)
	return b, err == nil && len(b) == swarm.HashSize
}

// parseGas reads Gas-Price, Gas-Limit and Fee-Priority as bee's
// gasConfigMiddleware does, and returns how to apply them to the request
// context. It returns false for anything bee would refuse.
func (b *batchWrites) parseGas(r *http.Request) (func(context.Context) context.Context, bool) {
	var price *big.Int
	if _, ok := r.Header[beeapi.GasPriceHeader]; ok {
		p, ok := new(big.Int).SetString(r.Header.Get(beeapi.GasPriceHeader), 10)
		if !ok || p.Sign() < 0 || p.Cmp(big.NewInt(maxGasPriceWei)) > 0 {
			return nil, false
		}
		price = p
	}
	var limit uint64
	if _, ok := r.Header[beeapi.GasLimitHeader]; ok {
		l, err := strconv.ParseUint(r.Header.Get(beeapi.GasLimitHeader), 10, 64)
		if err != nil {
			return nil, false
		}
		limit = l
	}
	tier, err := transaction.ParseFeePriority(r.Header.Get(beeapi.FeePriorityHeader))
	if err != nil {
		return nil, false
	}
	if tier != 0 && (price != nil || tier < b.min || tier > b.max) {
		return nil, false
	}
	return func(ctx context.Context) context.Context {
		if tier != 0 {
			ctx = sctx.SetFeePriority(ctx, tier)
		}
		ctx = sctx.SetGasPrice(ctx, price)
		return sctx.SetGasLimit(ctx, limit)
	}, true
}

// parse returns the request as a batch write if it is well formed for its
// route (create, topup or dilute).
func (b *batchWrites) parse(r *http.Request, route batchRoute) (batchWrite, bool) {
	gas, ok := b.parseGas(r)
	if !ok {
		return batchWrite{}, false
	}
	w := batchWrite{gas: gas}
	switch route {
	case routeCreate:
		if w.amount, ok = parseAmount(r.PathValue("amount")); !ok {
			return batchWrite{}, false
		}
		if w.depth, ok = parseDepth(r.PathValue("depth"), minBatchDepth); !ok {
			return batchWrite{}, false
		}
		w.immutable = true // bee's default
		if _, set := r.Header[beeapi.ImmutableHeader]; set {
			v, err := strconv.ParseBool(r.Header.Get(beeapi.ImmutableHeader))
			if err != nil {
				return batchWrite{}, false
			}
			w.immutable = v
		}
		w.label = r.URL.Query().Get("label")
	case routeTopUp:
		if w.batchID, ok = parseBatchID(r.PathValue("batch_id")); !ok {
			return batchWrite{}, false
		}
		if w.amount, ok = parseAmount(r.PathValue("amount")); !ok {
			return batchWrite{}, false
		}
	case routeDilute:
		if w.batchID, ok = parseBatchID(r.PathValue("batch_id")); !ok {
			return batchWrite{}, false
		}
		if w.depth, ok = parseDepth(r.PathValue("depth"), 1); !ok {
			return batchWrite{}, false
		}
	}
	return w, true
}

type batchWriteResponse struct {
	BatchID hexBytes `json:"batchID"`
	TxHash  string   `json:"txHash"`
}

// serveBatchWrite answers a well-formed batch write as bee does: 429 while
// another on-chain postage operation runs, 403 without a chain, 503 while the
// postage sync runs, then the transaction. The router only sends it requests
// when the node has a postage contract, which it has only with a chain, so
// bee's 403 before the 429 can't come up here.
func (api *Api) serveBatchWrite(w http.ResponseWriter, r *http.Request, route batchRoute, req batchWrite) {
	// The node's lock, shared with bee's API: a write through either port
	// waits for none and gets 429 while another runs, as on bee alone. Two
	// writes at once could fail on chain: each sends an ERC-20 approve that
	// replaces the allowance the other is about to spend.
	if !api.batches.writes.TryAcquire(1) {
		api.log().Error(nil, "postage access: simultaneous on-chain operations not supported")
		jsonhttp.TooManyRequests(w, "simultaneous on-chain operations not supported")
		return
	}
	defer api.batches.writes.Release(1)
	if !api.postageAvailable(w) {
		return
	}
	ctx := req.gas(r.Context())

	switch route {
	case routeCreate:
		txHash, batchID, err := api.batches.contract.CreateBatch(ctx, req.amount, req.depth, req.immutable, req.label)
		if err != nil {
			api.log().Debug("create batch failed", "error", err)
			api.log().Error(nil, "create batch failed")
			batchWriteError(w, err, "cannot create batch",
				batchWriteAnswer{postagecontract.ErrChainDisabled, http.StatusMethodNotAllowed, "no chain backend"},
				batchWriteAnswer{postagecontract.ErrInsufficientFunds, http.StatusBadRequest, "out of funds"},
				batchWriteAnswer{postagecontract.ErrInvalidDepth, http.StatusBadRequest, "invalid depth"},
				batchWriteAnswer{postagecontract.ErrInsufficientValidity, http.StatusBadRequest, "insufficient amount for 24h minimum validity"},
			)
			return
		}
		api.log().Debug("batch created", "batch_id", hex.EncodeToString(batchID), "tx", txHash)
		jsonhttp.Created(w, &batchWriteResponse{BatchID: batchID, TxHash: txHash.String()})
	case routeTopUp:
		txHash, err := api.batches.contract.TopUpBatch(ctx, req.batchID, req.amount)
		if err != nil {
			api.log().Debug("topup batch failed", "batch_id", hex.EncodeToString(req.batchID), "amount", req.amount, "error", err)
			api.log().Error(nil, "topup batch failed")
			batchWriteError(w, err, "cannot topup batch",
				batchWriteAnswer{postagecontract.ErrInsufficientFunds, http.StatusPaymentRequired, "out of funds"},
				batchWriteAnswer{postagecontract.ErrNotImplemented, http.StatusNotImplemented, ""},
			)
			return
		}
		jsonhttp.Accepted(w, &batchWriteResponse{BatchID: req.batchID, TxHash: txHash.String()})
	case routeDilute:
		txHash, err := api.batches.contract.DiluteBatch(ctx, req.batchID, req.depth)
		if err != nil {
			api.log().Debug("dilute batch failed", "batch_id", hex.EncodeToString(req.batchID), "depth", req.depth, "error", err)
			api.log().Error(nil, "dilute batch failed")
			batchWriteError(w, err, "cannot dilute batch",
				batchWriteAnswer{postagecontract.ErrInvalidDepth, http.StatusBadRequest, "invalid depth"},
				batchWriteAnswer{postagecontract.ErrNotImplemented, http.StatusNotImplemented, ""},
			)
			return
		}
		jsonhttp.Accepted(w, &batchWriteResponse{BatchID: req.batchID, TxHash: txHash.String()})
	}
}

type batchWriteAnswer struct {
	err     error
	status  int
	message string // empty: the status text, as jsonhttp gives for nil
}

// batchWriteError answers a failed batch transaction as bee does: 504 with
// the transaction hash when the receipt didn't come in time, the answer for
// a known error, and otherwise 500 with fallback.
func batchWriteError(w http.ResponseWriter, err error, fallback string, known ...batchWriteAnswer) {
	var timeout *transaction.ReceiptTimeoutError
	if errors.As(err, &timeout) {
		jsonhttp.GatewayTimeout(w, struct {
			Code    int    `json:"code"`
			Message string `json:"message"`
			TxHash  string `json:"txHash,omitempty"`
		}{http.StatusGatewayTimeout, timeout.Message(), timeout.TxHash()})
		return
	}
	for _, a := range known {
		if errors.Is(err, a.err) {
			if a.message == "" {
				jsonhttp.Respond(w, a.status, nil)
			} else {
				jsonhttp.Respond(w, a.status, a.message)
			}
			return
		}
	}
	jsonhttp.InternalServerError(w, fallback)
}
