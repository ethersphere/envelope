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

	"github.com/ethersphere/bee/v2/pkg/cac"
	"github.com/ethersphere/bee/v2/pkg/encryption"
	beeredundancy "github.com/ethersphere/bee/v2/pkg/file/redundancy"
	"github.com/ethersphere/bee/v2/pkg/postage"
	"github.com/ethersphere/bee/v2/pkg/swarm"
	"github.com/ethersphere/envelope/pkg/file/redundancy"
	"github.com/ethersphere/envelope/pkg/jsonhttp"
	"github.com/ethersphere/envelope/pkg/replicas"
	"github.com/ethersphere/envelope/pkg/traversal"
)

// stewardshipRequest is a GET or PUT /stewardship/{address} request the
// envelope serves itself.
type stewardshipRequest struct {
	addr    swarm.Address
	batchID []byte // PUT only
	rLevel  redundancy.Level
}

// inProcessStewardship reports whether a /stewardship/{address} request is
// one the envelope serves itself, and returns it: a GET or PUT for a hex
// reference (32 bytes, or 64 when encrypted) with a Swarm-Redundancy-Level
// bee accepts, if any. A GET needs the node's retrievability check; a PUT
// needs the node's RPC service and stamping state and a batch ID in
// Swarm-Postage-Batch-Id. An ENS name or a CID is resolved as bee resolves
// it (resolve.go), so a PUT by name is stamped here, not by bee. Bee gets
// everything else: other methods, names that don't resolve, and headers it
// would refuse, so it gives its own answer.
func (api *Api) inProcessStewardship(r *http.Request) (stewardshipRequest, bool) {
	name := r.PathValue("address")
	addr, err := swarm.ParseHexAddress(name)
	named := err != nil
	var req stewardshipRequest
	switch r.Method {
	case http.MethodGet:
		if api.stewardship == nil {
			return stewardshipRequest{}, false
		}
		req.rLevel = redundancy.DefaultDownloadLevel
	case http.MethodPut:
		if api.chunks == nil || api.stamping == nil {
			return stewardshipRequest{}, false
		}
		batchID, err := hex.DecodeString(r.Header.Get(SwarmPostageBatchIdHeader))
		if err != nil || len(batchID) == 0 {
			return stewardshipRequest{}, false
		}
		req.batchID = batchID
		req.rLevel = redundancy.DefaultUploadLevel
	default:
		return stewardshipRequest{}, false
	}
	if _, ok := r.Header[SwarmRedundancyLevelHeader]; ok {
		n, err := strconv.ParseUint(r.Header.Get(SwarmRedundancyLevelHeader), 10, 8)
		l := redundancy.Level(n)
		if err != nil || !l.Validate() {
			return stewardshipRequest{}, false
		}
		req.rLevel = l
	}
	// Resolved last, so a request bee would refuse anyway costs no ENS lookup.
	if named {
		var ok bool
		if addr, ok = api.resolveName(name); !ok {
			return stewardshipRequest{}, false
		}
	}
	if n := len(addr.Bytes()); n != swarm.HashSize && n != encryption.ReferenceSize {
		return stewardshipRequest{}, false
	}
	req.addr = addr
	return req, true
}

// stewardshipGetHandler mirrors bee's GET /stewardship/{address} with the
// node's own check, which retrieves every chunk under the reference from the
// network only: same status, message and response.
func (api *Api) stewardshipGetHandler(w http.ResponseWriter, r *http.Request, req stewardshipRequest) {
	// node.Stewardship takes bee's redundancy.Level. The envelope's copy is a
	// different named type with the same values.
	ok, err := api.stewardship.IsRetrievable(r.Context(), req.addr, beeredundancy.Level(req.rLevel))
	if err != nil {
		api.log().Debug("is retrievable check failed", "chunk_address", req.addr, "error", err)
		api.log().Error(nil, "is retrievable")
		jsonhttp.InternalServerError(w, "is retrievable check failed")
		return
	}
	jsonhttp.OK(w, struct {
		IsRetrievable bool `json:"isRetrievable"`
	}{IsRetrievable: ok})
}

// stewardshipPutHandler mirrors bee's PUT /stewardship/{address}: it walks
// the content under the reference, stamps every chunk with the node's batch
// and pushes it through the node's RPC service, as bee's steward does, with
// the same statuses and messages. As in bee, the batch's counters are saved
// after a failed re-upload too: the chunks stamped before the failure have
// used up their stamp indices.
func (api *Api) stewardshipPutHandler(w http.ResponseWriter, r *http.Request, req stewardshipRequest) {
	stamper, save, err := api.newStamper(req.batchID)
	if err != nil {
		if status, msg, ok := stamperError(err); ok {
			jsonhttp.Respond(w, status, msg)
		} else {
			jsonhttp.BadRequest(w, nil)
		}
		return
	}

	if err := api.reupload(r.Context(), req.addr, stamper, req.rLevel); err != nil {
		_ = save()
		api.log().Debug("re-upload failed", "chunk_address", req.addr, "error", err)
		api.log().Error(nil, "re-upload failed")
		if errors.Is(err, postage.ErrBucketFull) {
			jsonhttp.PaymentRequired(w, msgBatchOverissued)
		} else {
			jsonhttp.InternalServerError(w, "re-upload failed")
		}
		return
	}
	if err := save(); err != nil {
		api.log().Debug("unable to save stamper data", "batch_id", hex.EncodeToString(req.batchID), "error", err)
		api.log().Error(nil, "unable to save stamper data")
		jsonhttp.InternalServerError(w, "unable to save stamper data")
		return
	}
	jsonhttp.OK(w, nil)
}

// reupload follows bee's steward.Reupload over the node's RPC service: it
// traverses root (a file, or a manifest and everything it references),
// stamps each chunk and pushes it, up to pusher.ConcurrentPushes at a time,
// and returns once every push is over. With redundancy, the dispersed
// replicas of each root the traversal meets are stamped and pushed too.
func (api *Api) reupload(ctx context.Context, root swarm.Address, stamper postage.Stamper, rLevel redundancy.Level) error {
	pushes := api.newPushPutter(ctx, stamper)
	// bee walks the content with caching and reads the chunks it pushes
	// without. The node's Get always caches (the SWIP leaves caching control
	// for later), so here the pushed chunks are cached too.
	read := rpcChunkGetter{rpc: api.chunks}

	fn := func(addr swarm.Address) error {
		ch, err := read.Get(ctx, addr)
		if err != nil {
			return err
		}
		// As bee's steward: the chunk's address is its identity too.
		st, err := stamper.Stamp(ch.Address(), ch.Address())
		if err != nil {
			return fmt.Errorf("stamping chunk %s: %w", ch.Address(), err)
		}
		return pushes.push(ch, st)
	}

	var opts []traversal.Option
	if rLevel != redundancy.NONE {
		seen := make(map[string]struct{})
		replicaPutter := replicas.NewPutter(pushes, rLevel)
		opts = append(opts, traversal.WithRootFn(func(ref swarm.Address) error {
			// Replicas are keyed on the 32-byte content address, so an
			// encrypted reference is trimmed.
			addr := ref
			if len(ref.Bytes()) == encryption.ReferenceSize {
				addr = swarm.NewAddress(ref.Bytes()[:swarm.HashSize])
			}
			if _, ok := seen[addr.ByteString()]; ok {
				return nil
			}
			seen[addr.ByteString()] = struct{}{}

			rootChunk, err := read.Get(ctx, addr)
			if err != nil {
				return fmt.Errorf("get root chunk %s for dispersed replicas: %w", addr, err)
			}
			// Replicas exist only for content-addressed roots.
			if !cac.Valid(rootChunk) {
				return nil
			}
			if err := replicaPutter.Put(ctx, rootChunk); err != nil {
				return fmt.Errorf("re-uploading dispersed replicas of %s: %w", addr, err)
			}
			return nil
		}))
	}

	if err := traversal.New(read, api.recovered()).Traverse(ctx, root, fn, rLevel, opts...); err != nil {
		pushes.cleanup()
		return fmt.Errorf("traversal of %s: %w", root, err)
	}
	return pushes.done(root)
}
