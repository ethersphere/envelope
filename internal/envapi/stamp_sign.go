// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package envapi

import (
	"encoding/hex"
	"errors"
	"net/http"

	beeapi "github.com/ethersphere/bee/v2/pkg/api"
	"github.com/ethersphere/bee/v2/pkg/jsonhttp"
	"github.com/ethersphere/bee/v2/pkg/postage"
	"github.com/ethersphere/bee/v2/pkg/swarm"
)

// POST /envelope/{address} with Swarm-Postage-Batch-Id signs a stamp for a
// chunk address with one of the node's batches and returns it, without the
// chunk: the client attaches it to an upload itself (Swarm-Postage-Stamp).
// The envelope serves it from the node's stamping state, as bee's
// envelopePostHandler (pkg/api/envelope.go) does, with bee's statuses and
// messages. A request without a 32-byte hex address and batch ID goes to bee,
// which answers it with its own validation error.

type stampSignResponse struct {
	Issuer    string `json:"issuer"`    // Ethereum address of the batch owner
	Index     string `json:"index"`     // the stamp's bucket and index in the batch
	Timestamp string `json:"timestamp"` // the stamp's timestamp
	Signature string `json:"signature"` // the stamp's signature
}

// stampSignRequest is a well-formed POST /envelope/{address}.
type stampSignRequest struct {
	addr    swarm.Address
	batchID []byte
}

// inProcessStampSign reports whether the envelope signs this request itself:
// a node with stamping state, a 32-byte hex address and batch ID.
func (api *Api) inProcessStampSign(r *http.Request) (stampSignRequest, bool) {
	if api.stamping == nil {
		return stampSignRequest{}, false
	}
	addr, err := hex.DecodeString(r.PathValue("address"))
	if err != nil || len(addr) != swarm.HashSize {
		return stampSignRequest{}, false
	}
	batchID, err := hex.DecodeString(r.Header.Get(beeapi.SwarmPostageBatchIdHeader))
	if err != nil || len(batchID) != swarm.HashSize {
		return stampSignRequest{}, false
	}
	return stampSignRequest{addr: swarm.NewAddress(addr), batchID: batchID}, true
}

func (api *Api) stampSignHandler(w http.ResponseWriter, _ *http.Request, req stampSignRequest) {
	st := api.stamping
	stamper, save, err := newStamper(st, req.batchID)
	if err != nil {
		api.log().Debug("sign stamp: get stamper failed", "batch_id", hex.EncodeToString(req.batchID), "error", err)
		api.log().Error(err, "sign stamp: get stamper failed")
		if status, msg, ok := stamperError(err); ok {
			jsonhttp.Respond(w, status, msg)
		} else {
			jsonhttp.InternalServerError(w, nil)
		}
		return
	}
	// Bee stamps the address as its own identity: there is no chunk here to
	// tell a CAC from a SOC.
	stamp, err := stamper.Stamp(req.addr, req.addr)
	if err != nil {
		api.log().Debug("sign stamp failed", "batch_id", hex.EncodeToString(req.batchID), "error", err)
		api.log().Error(nil, "sign stamp failed")
		if errors.Is(err, postage.ErrBucketFull) {
			jsonhttp.PaymentRequired(w, "batch is overissued")
		} else {
			jsonhttp.InternalServerError(w, "stamping failed")
		}
		return
	}
	if err := save(); err != nil {
		api.log().Error(err, "sign stamp: save stamp issuer failed", "batch_id", hex.EncodeToString(req.batchID))
		jsonhttp.InternalServerError(w, "failed to save stamp issuer")
		return
	}
	issuer, err := st.Signer.EthereumAddress()
	if err != nil {
		api.log().Error(err, "sign stamp: signer ethereum address failed")
		jsonhttp.InternalServerError(w, "signer ethereum address")
		return
	}
	jsonhttp.Created(w, stampSignResponse{
		Issuer:    issuer.Hex(),
		Index:     hex.EncodeToString(stamp.Index()),
		Timestamp: hex.EncodeToString(stamp.Timestamp()),
		Signature: hex.EncodeToString(stamp.Sig()),
	})
}
