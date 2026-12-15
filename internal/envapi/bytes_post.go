// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package envapi

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"strconv"

	beeapi "github.com/ethersphere/bee/v2/pkg/api"
	"github.com/ethersphere/bee/v2/pkg/file/pipeline/builder"
	"github.com/ethersphere/bee/v2/pkg/file/redundancy"
	"github.com/ethersphere/bee/v2/pkg/jsonhttp"
	"github.com/ethersphere/bee/v2/pkg/node"
	"github.com/ethersphere/bee/v2/pkg/postage"
	"github.com/ethersphere/bee/v2/pkg/pusher"
	"github.com/ethersphere/bee/v2/pkg/storage"
	"github.com/ethersphere/bee/v2/pkg/swarm"
	"golang.org/x/sync/errgroup"
)

// bytesUpload is a POST /bytes request the envelope uploads itself, with its
// headers parsed as bee parses them.
type bytesUpload struct {
	batchID []byte
	encrypt bool
	rLevel  redundancy.Level
}

// inProcessBytesPost reports whether a POST /bytes request is one the
// envelope uploads itself, and returns it: a node and stamping state to
// upload with, a batch ID, Swarm-Deferred-Upload set to false (bee treats an
// upload without it as deferred), no pinning and no ACT, and every header bee
// reads parsing as bee parses it. Bee gets everything else: deferred, pinned
// and ACT uploads, and headers bee would refuse, so it gives its own answer
// to them. Only headers are read; the body is left for whoever serves it.
func (api *Api) inProcessBytesPost(r *http.Request) (bytesUpload, bool) {
	if api.chunks == nil || api.stamping == nil {
		return bytesUpload{}, false
	}
	header := func(name string) (string, bool) {
		if _, present := r.Header[name]; !present {
			return "", false
		}
		return r.Header.Get(name), true
	}
	parseBool := func(name string) (value, present, ok bool) {
		v, present := header(name)
		if !present {
			return false, false, true
		}
		b, err := strconv.ParseBool(v)
		return b, true, err == nil
	}

	v, present := header(beeapi.SwarmPostageBatchIdHeader)
	if !present {
		return bytesUpload{}, false
	}
	batchID, err := hex.DecodeString(v)
	if err != nil || len(batchID) == 0 {
		return bytesUpload{}, false
	}
	req := bytesUpload{batchID: batchID, rLevel: redundancy.DefaultUploadLevel}

	if deferred, present, ok := parseBool(beeapi.SwarmDeferredUploadHeader); !present || !ok || deferred {
		return bytesUpload{}, false
	}
	for _, name := range []string{beeapi.SwarmPinHeader, beeapi.SwarmActHeader} {
		if b, _, ok := parseBool(name); !ok || b {
			return bytesUpload{}, false
		}
	}
	encrypt, _, ok := parseBool(beeapi.SwarmEncryptHeader)
	if !ok {
		return bytesUpload{}, false
	}
	req.encrypt = encrypt
	// Bee parses the tag and the ACT history address but uses neither for a
	// direct upload without pinning or ACT.
	if v, present := header(beeapi.SwarmTagHeader); present {
		if _, err := strconv.ParseUint(v, 10, 64); err != nil {
			return bytesUpload{}, false
		}
	}
	if v, present := header(beeapi.SwarmActHistoryAddressHeader); present {
		if _, err := swarm.ParseHexAddress(v); err != nil {
			return bytesUpload{}, false
		}
	}
	if v, present := header(beeapi.SwarmRedundancyLevelHeader); present {
		n, err := strconv.ParseUint(v, 10, 8)
		l := redundancy.Level(n)
		if err != nil || !l.Validate() {
			return bytesUpload{}, false
		}
		req.rLevel = l
	}
	return req, true
}

// bytesPostHandler mirrors bee's POST /bytes for a direct upload: it splits
// the body with bee's pipeline, stamps each chunk with the node's stamping
// state, and pushes it through the node's RPC service instead of bee's HTTP
// API: same statuses, messages and response.
//
// As bee does, it pushes the chunks while the body is still being split, up
// to pusher.ConcurrentPushes at a time, and answers only when every push is
// over. One difference is deliberate: a push the node refuses because the
// batch went or became unusable during the upload gets 422, the answer bee
// gives for such a batch before the upload, where bee reports a failed sync
// or, if the batch is gone when its pusher looks, nothing at all.
func (api *Api) bytesPostHandler(w http.ResponseWriter, r *http.Request, req bytesUpload) {
	stamper, save, err := newStamper(api.stamping, req.batchID)
	if err != nil {
		api.log().Debug("get putter failed", "batch_id", hex.EncodeToString(req.batchID), "error", err)
		api.log().Error(nil, "get putter failed")
		if status, msg, ok := stamperError(err); ok {
			jsonhttp.Respond(w, status, msg)
		} else {
			jsonhttp.BadRequest(w, nil)
		}
		return
	}

	putter := newPushPutter(r.Context(), api.chunks, stamper)
	reference, err := builder.FeedPipeline(r.Context(), builder.NewPipelineBuilder(r.Context(), putter, req.encrypt, req.rLevel), r.Body)
	// Every push is over before the answer, whatever it is, and the issuer's
	// counters are saved, as bee does when its upload session ends.
	pushErr := putter.wait()
	_ = save()
	if err != nil {
		api.log().Debug("split write all failed", "error", err)
		api.log().Error(nil, "split write all failed")
		if errors.Is(err, postage.ErrBucketFull) {
			jsonhttp.PaymentRequired(w, "batch is overissued")
		} else {
			jsonhttp.InternalServerError(w, "split write all failed")
		}
		return
	}
	if pushErr != nil {
		api.log().Debug("done split failed", "reference", reference, "error", pushErr)
		api.log().Error(nil, "done split failed")
		status, msg := bytesPushError(pushErr)
		jsonhttp.Respond(w, status, msg)
		return
	}
	api.log().Debug("bytes uploaded", "reference", reference)

	w.Header().Set(beeapi.AccessControlExposeHeaders, beeapi.SwarmTagHeader)
	jsonhttp.Created(w, struct {
		Reference swarm.Address `json:"reference"`
	}{Reference: reference})
}

// bytesPushError maps the first failed push of a POST /bytes upload to the
// status and message bee's POST /bytes gives when its upload session ends.
func bytesPushError(err error) (int, string) {
	var chErr *node.ChunkError
	if errors.As(err, &chErr) && chErr.Code == node.ChunkErrorInvalid &&
		(errors.Is(err, postage.ErrNotUsable) || errors.Is(err, storage.ErrNotFound)) {
		return http.StatusUnprocessableEntity, msgBatchNotUsable
	}
	if errors.Is(err, pusher.ErrCouldNotSync) {
		return http.StatusInternalServerError, msgCouldNotSync
	}
	return http.StatusInternalServerError, msgDoneSplitFailed
}

// pushPutter is the storage.Putter the upload pipeline writes chunks to. It
// stamps each chunk as it comes, so a full bucket fails the split as in bee,
// and pushes it through the node's RPC service in the background, as bee's
// direct upload session does. The first failed push stops the others.
type pushPutter struct {
	ctx     context.Context
	eg      *errgroup.Group
	chunks  node.RPCService
	stamper postage.Stamper
}

func newPushPutter(ctx context.Context, chunks node.RPCService, stamper postage.Stamper) *pushPutter {
	eg, ctx := errgroup.WithContext(ctx)
	eg.SetLimit(pusher.ConcurrentPushes)
	return &pushPutter{ctx: ctx, eg: eg, chunks: chunks, stamper: stamper}
}

func (p *pushPutter) Put(_ context.Context, ch swarm.Chunk) error {
	idAddr, err := storage.IdentityAddress(ch)
	if err != nil {
		return fmt.Errorf("identity address: %w", err)
	}
	stamp, err := p.stamper.Stamp(ch.Address(), idAddr)
	if err != nil {
		return fmt.Errorf("stamp: %w", err)
	}
	b, err := stamp.MarshalBinary()
	if err != nil {
		return fmt.Errorf("marshal stamp: %w", err)
	}
	addr, data := ch.Address(), ch.Data()
	p.eg.Go(func() error {
		if _, err := p.chunks.UploadChunk(p.ctx, addr, data, b); err != nil {
			return fmt.Errorf("push %s: %w", addr, err)
		}
		return nil
	})
	return nil
}

// wait waits for every push and returns the first that failed.
func (p *pushPutter) wait() error {
	return p.eg.Wait()
}
