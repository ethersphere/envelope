// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package envapi

import (
	"crypto/ecdsa"
	"encoding/hex"
	"errors"
	"io"
	"net/http"
	"strings"

	beeapi "github.com/ethersphere/bee/v2/pkg/api"
	"github.com/ethersphere/bee/v2/pkg/crypto"
	"github.com/ethersphere/bee/v2/pkg/jsonhttp"
	"github.com/ethersphere/bee/v2/pkg/postage"
	"github.com/ethersphere/bee/v2/pkg/pss"
	"github.com/ethersphere/bee/v2/pkg/swarm"
)

// PSS send is served as bee's pss.Send does it: the message is wrapped in a
// trojan chunk (bee's pss.Wrap), stamped with the node's stamping state and
// pushed through the node's Put. Bee pushes it with push sync itself, which
// fails at once where the node's Put would wait: without peers (so the Put
// here does not wait for them) and during the node's startup warmup (so the
// send fails before the Put, as push sync does).
//
// One difference is left: push sync answers a shallow receipt (a node
// outside the target neighborhood took the chunk) with an error, and bee
// fails the send; the node's Put pushes again first, so the send may
// succeed.

const (
	// msgPSSSendFailed is bee's message for a PSS send that fails.
	msgPSSSendFailed = "pss send failed"
	// pssBodyLimit is the largest body bee takes on POST /pss/send (413
	// above it).
	pssBodyLimit = swarm.ChunkSize
	// pssMaxTargetLen is the longest target prefix bee takes, in bytes.
	pssMaxTargetLen = 3
)

var (
	// errPushedToSelf is returned when the node itself is the closest to
	// the trojan chunk: bee's push sync answers ErrWantSelf to a PSS send.
	errPushedToSelf = errors.New("the node is the closest to the message")
	// errWarmup is push sync's answer during the node's startup warmup.
	errWarmup = errors.New("node warmup time not complete")
)

// pssSend is a POST /pss/send request the envelope serves itself.
type pssSend struct {
	topic     pss.Topic
	targets   pss.Targets
	recipient *ecdsa.PublicKey
	batchID   []byte
}

// inProcessPSSSend reports whether a POST /pss/send/{topic}/{targets} request
// is one the envelope serves itself, and returns it parsed as bee parses it:
// a path without escapes (bee and the envelope's router decode those
// differently), targets that are each one to three bytes of hex, a recipient
// that is absent or a public key in hex, a 32-byte hex batch ID and a body
// whose length, if known, is within bee's limit. Bee gets everything else:
// its 400s, a batch ID of another length (bee's 400 "batch not found") and
// a body over the limit (413).
func (api *Api) inProcessPSSSend(r *http.Request) (pssSend, bool) {
	if api.stamping == nil || api.rpc == nil || api.overlay.IsZero() || api.stabilized == nil {
		return pssSend{}, false
	}
	if r.Method != http.MethodPost || strings.Contains(r.URL.EscapedPath(), "%") || r.ContentLength > pssBodyLimit {
		return pssSend{}, false
	}
	req := pssSend{topic: pss.NewTopic(r.PathValue("topic"))}
	for v := range strings.SplitSeq(r.PathValue("targets"), ",") {
		target, err := hex.DecodeString(v)
		if err != nil || len(target) == 0 || len(target) > pssMaxTargetLen {
			return pssSend{}, false
		}
		req.targets = append(req.targets, target)
	}
	if v, ok := r.URL.Query()["recipient"]; ok && v[0] != "" {
		key, err := pss.ParseRecipient(v[0])
		if err != nil {
			return pssSend{}, false
		}
		req.recipient = key
	} else if ok {
		// An empty recipient: bee skips it, but leave the edge to bee.
		return pssSend{}, false
	} else {
		req.recipient = &crypto.Secp256k1PrivateKeyFromBytes(req.topic[:]).PublicKey
	}
	batchID, err := hex.DecodeString(r.Header.Get(beeapi.SwarmPostageBatchIdHeader))
	if err != nil || len(batchID) != swarm.HashSize {
		return pssSend{}, false
	}
	req.batchID = batchID
	return req, true
}

// pssSendHandler mirrors bee's POST /pss/send: the message is sent to the
// targets' neighborhood, 201 once a peer took it. Bee's answers are kept: 400
// for a batch the node has no usable issuer for, 402 for a full bucket and
// 500 for anything else, also when the node itself is the closest to the
// message.
func (api *Api) pssSendHandler(w http.ResponseWriter, r *http.Request, req pssSend) {
	logger := api.log()
	payload, err := io.ReadAll(http.MaxBytesReader(w, r.Body, pssBodyLimit))
	if err != nil {
		logger.Debug("read body failed", "error", err)
		logger.Error(nil, "read body failed")
		jsonhttp.InternalServerError(w, msgPSSSendFailed)
		return
	}

	st := api.stamping
	issuer, save, err := st.Issuers.GetStampIssuer(req.batchID)
	if err != nil {
		logger.Debug("get postage batch issuer failed", "batch_id", hex.EncodeToString(req.batchID), "error", err)
		logger.Error(nil, "get postage batch issuer failed")
		switch {
		case errors.Is(err, postage.ErrNotFound):
			jsonhttp.BadRequest(w, "batch not found")
		case errors.Is(err, postage.ErrNotUsable):
			jsonhttp.BadRequest(w, "batch not usable yet")
		default:
			jsonhttp.BadRequest(w, "postage stamp issuer")
		}
		return
	}
	stamper := api.gate.wrap(postage.NewStamper(st.Stamps, issuer, st.Signer))

	if err := api.pssPush(r, req, payload, stamper); err != nil {
		logger.Debug("send payload failed", "topic", r.PathValue("topic"), "error", err)
		logger.Error(nil, "send payload failed")
		if errors.Is(err, postage.ErrBucketFull) {
			jsonhttp.PaymentRequired(w, msgBatchOverissued)
			return
		}
		jsonhttp.InternalServerError(w, msgPSSSendFailed)
		return
	}

	if err := save(); err != nil {
		logger.Debug("save stamp failed", "error", err)
		logger.Error(nil, "save stamp failed")
		jsonhttp.InternalServerError(w, msgPSSSendFailed)
		return
	}
	jsonhttp.Created(w, nil)
}

// pssPush wraps the payload in a trojan chunk, stamps it and pushes it, as
// bee's pss.Send.
func (api *Api) pssPush(r *http.Request, req pssSend, payload []byte, stamper postage.Stamper) error {
	ctx := r.Context()
	ch, err := pss.Wrap(ctx, req.topic, payload, req.recipient, req.targets)
	if err != nil {
		return err
	}
	stamp, err := stamper.Stamp(ch.Address(), ch.Address())
	if err != nil {
		return err
	}
	b, err := stamp.MarshalBinary()
	if err != nil {
		return err
	}
	if !api.stabilized() {
		return errWarmup
	}
	receipt, err := api.rpc.Put(ctx, ch.Address(), ch.Data(), b)
	if err != nil {
		return err
	}
	// The node stored the chunk itself: no peer is closer. Bee's push sync
	// answers ErrWantSelf to a PSS send instead, and bee fails it.
	if receipt != nil && receipt.Storer.Equal(api.overlay) {
		return errPushedToSelf
	}
	return nil
}
