// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package envapi

import (
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"sync"

	beeapi "github.com/ethersphere/bee/v2/pkg/api"
	"github.com/ethersphere/bee/v2/pkg/encryption"
	"github.com/ethersphere/bee/v2/pkg/file/redundancy"
	"github.com/ethersphere/bee/v2/pkg/jsonhttp"
	"github.com/ethersphere/bee/v2/pkg/safe"
	"github.com/ethersphere/bee/v2/pkg/storage"
	"github.com/ethersphere/bee/v2/pkg/storer"
	"github.com/ethersphere/bee/v2/pkg/swarm"
	"github.com/ethersphere/bee/v2/pkg/traversal"
	"golang.org/x/sync/semaphore"
)

// The pin API is served over the node's pin store (node.Pinning). POST
// /pins/{reference} reads the content through the node's RPC service, as
// bee reads it from its own store and the network, and puts it in a pin
// collection.

// pinConcurrency is how many chunks POST /pins reads at a time, as bee's.
const pinConcurrency = 100

// pinRequest is a /pins/{reference} request the envelope serves itself.
type pinRequest struct {
	ref    swarm.Address
	rLevel redundancy.Level
}

// pinRef parses a pin reference the envelope serves itself: a plain or an
// encrypted reference in hex. Bee takes any hex string and answers for the
// other lengths itself.
func pinRef(s string) (swarm.Address, bool) {
	ref, err := swarm.ParseHexAddress(s)
	if err != nil {
		return swarm.Address{}, false
	}
	if n := len(ref.Bytes()); n != swarm.HashSize && n != encryption.ReferenceSize {
		return swarm.Address{}, false
	}
	return ref, true
}

// inProcessPin reports whether a /pins/{reference} request is one the
// envelope serves itself: a POST, GET or DELETE of a reference pinRef
// takes, and for a POST a redundancy level bee accepts, if one is given.
// Bee gets everything else: HEAD and other methods, references it refuses
// (400) or takes at other lengths, and levels it refuses (400).
func (api *Api) inProcessPin(r *http.Request) (pinRequest, bool) {
	if api.pins == nil {
		return pinRequest{}, false
	}
	switch r.Method {
	case http.MethodPost, http.MethodGet, http.MethodDelete:
	default:
		return pinRequest{}, false
	}
	ref, ok := pinRef(r.PathValue("reference"))
	if !ok {
		return pinRequest{}, false
	}
	req := pinRequest{ref: ref, rLevel: redundancy.DefaultDownloadLevel}
	if r.Method != http.MethodPost {
		return req, true
	}
	if _, present := r.Header[beeapi.SwarmRedundancyLevelHeader]; present {
		n, err := strconv.ParseUint(r.Header.Get(beeapi.SwarmRedundancyLevelHeader), 10, 8)
		l := redundancy.Level(n)
		if err != nil || !l.Validate() {
			return pinRequest{}, false
		}
		req.rLevel = l
	}
	return req, true
}

// inProcessPins reports whether a GET /pins or, with check, GET /pins/check
// request is one the envelope serves itself, and returns the reference to
// check (the zero address for every pin): a GET, and for the check a ref
// that is absent or one pinRef takes (bee reads the first value). Bee gets
// HEAD and refs it refuses (400) or takes at other lengths.
func (api *Api) inProcessPins(r *http.Request, check bool) (swarm.Address, bool) {
	if api.pins == nil || r.Method != http.MethodGet {
		return swarm.ZeroAddress, false
	}
	if !check {
		return swarm.ZeroAddress, true
	}
	v, ok := r.URL.Query()["ref"]
	if !ok {
		return swarm.ZeroAddress, true
	}
	ref, ok := pinRef(v[0])
	if !ok {
		return swarm.ZeroAddress, false
	}
	return ref, true
}

// pinHandler mirrors bee's POST /pins/{reference}: it is idempotent (200 if
// the reference is pinned, 201 once pinned), and pins every chunk the
// traversal of the reference meets.
func (api *Api) pinHandler(w http.ResponseWriter, r *http.Request, req pinRequest) {
	ctx := r.Context()
	has, err := api.pins.HasPin(req.ref)
	if err != nil {
		api.log().Debug("pin root hash: has pin failed", "chunk_address", req.ref, "error", err)
		api.log().Error(nil, "pin root hash: has pin failed")
		jsonhttp.InternalServerError(w, "pin root hash: checking of tracking pin failed")
		return
	}
	if has {
		jsonhttp.OK(w, nil)
		return
	}

	putter, err := api.pins.NewCollection(ctx)
	if err != nil {
		api.log().Debug("pin root hash: failed to create collection", "error", err)
		api.log().Error(nil, "pin root hash: failed to create collection")
		jsonhttp.InternalServerError(w, "pin root hash: create collection failed")
		return
	}

	getter := rpcChunkGetter{rpc: api.chunks}
	sem := semaphore.NewWeighted(pinConcurrency)
	var (
		errPut error
		mu     sync.Mutex
		wg     sync.WaitGroup
	)
	err = traversal.New(getter, api.recovered()).Traverse(ctx, req.ref, func(addr swarm.Address) error {
		mu.Lock()
		failed := errPut
		mu.Unlock()
		if failed != nil {
			return failed
		}
		if err := sem.Acquire(ctx, 1); err != nil {
			return err
		}
		wg.Go(func() {
			defer sem.Release(1)
			ch, err := getter.Get(ctx, addr)
			if err == nil {
				err = putter.Put(ctx, ch)
			}
			if err != nil {
				mu.Lock()
				errPut = errors.Join(errPut, err)
				mu.Unlock()
			}
		})
		return nil
	}, req.rLevel)
	wg.Wait()

	if err := errors.Join(err, errPut); err != nil {
		api.log().Error(errors.Join(err, putter.Cleanup()), "pin collection failed")
		if errors.Is(err, storage.ErrNotFound) {
			jsonhttp.NotFound(w, "pin collection failed")
			return
		}
		jsonhttp.InternalServerError(w, "pin collection failed")
		return
	}
	if err := putter.Done(req.ref); err != nil {
		api.log().Debug("pin collection failed on done", "error", err)
		api.log().Error(nil, "pin collection failed")
		jsonhttp.InternalServerError(w, "pin collection failed")
		return
	}
	jsonhttp.Created(w, nil)
}

// unpinHandler mirrors bee's DELETE /pins/{reference}: 404 if the reference
// is not pinned.
func (api *Api) unpinHandler(w http.ResponseWriter, r *http.Request, ref swarm.Address) {
	has, err := api.pins.HasPin(ref)
	if err != nil {
		api.log().Debug("unpin root hash: has pin failed", "chunk_address", ref, "error", err)
		api.log().Error(nil, "unpin root hash: has pin failed")
		jsonhttp.InternalServerError(w, "pin root hash: checking of tracking pin")
		return
	}
	if !has {
		jsonhttp.NotFound(w, nil)
		return
	}
	if err := api.pins.DeletePin(r.Context(), ref); err != nil {
		api.log().Debug("unpin root hash: delete pin failed", "chunk_address", ref, "error", err)
		api.log().Error(nil, "unpin root hash: delete pin failed")
		jsonhttp.InternalServerError(w, "unpin root hash: deletion of pin failed")
		return
	}
	jsonhttp.OK(w, nil)
}

// getPinHandler mirrors bee's GET /pins/{reference}: the reference if it is
// pinned, 404 otherwise.
func (api *Api) getPinHandler(w http.ResponseWriter, _ *http.Request, ref swarm.Address) {
	has, err := api.pins.HasPin(ref)
	if err != nil {
		api.log().Debug("pinned root hash: has pin failed", "chunk_address", ref, "error", err)
		api.log().Error(nil, "pinned root hash: has pin failed")
		jsonhttp.InternalServerError(w, "pinned root hash: check reference failed")
		return
	}
	if !has {
		jsonhttp.NotFound(w, nil)
		return
	}
	jsonhttp.OK(w, struct {
		Reference swarm.Address `json:"reference"`
	}{Reference: ref})
}

// listPinsHandler mirrors bee's GET /pins.
func (api *Api) listPinsHandler(w http.ResponseWriter, _ *http.Request) {
	pinned, err := api.pins.Pins()
	if err != nil {
		api.log().Debug("list pinned root references: unable to list references", "error", err)
		api.log().Error(nil, "list pinned root references: unable to list references")
		jsonhttp.InternalServerError(w, "list pinned root references failed")
		return
	}
	jsonhttp.OK(w, struct {
		References []swarm.Address `json:"references"`
	}{References: pinned})
}

// pinCheckResponse is one line of GET /pins/check, as bee's.
type pinCheckResponse struct {
	Reference swarm.Address `json:"reference"`
	Total     int           `json:"total"`
	Missing   int           `json:"missing"`
	Invalid   int           `json:"invalid"`
}

// pinCheckHandler mirrors bee's GET /pins/check: one JSON line per pin
// checked, streamed as each is done. A check of every pin reads every pinned
// chunk, so one runs at a time (429 otherwise). The envelope keeps its own
// guard: a check through bee's port can run beside one through the
// envelope's.
func (api *Api) pinCheckHandler(w http.ResponseWriter, r *http.Request, ref swarm.Address) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.NotFound(w, r)
		return
	}
	fullScan := ref.IsZero()
	if fullScan && !api.pinCheckAll.CompareAndSwap(false, true) {
		jsonhttp.TooManyRequests(w, "pin integrity check of all pins already running")
		return
	}

	logger := api.log().WithName("get_pin_integrity").Build()
	out := make(chan storer.PinStat)
	safe.Go(logger, "pin-integrity-check", func() {
		if fullScan {
			defer api.pinCheckAll.Store(false)
		}
		api.pins.CheckPins(r.Context(), logger, ref, out)
	})

	w.Header().Set("Transfer-Encoding", "chunked")
	w.Header().Set("Content-Type", "application/x-ndjson")
	w.WriteHeader(http.StatusOK)
	flusher.Flush()

	enc := json.NewEncoder(w)
	for v := range out {
		if err := enc.Encode(pinCheckResponse{Reference: v.Ref, Total: v.Total, Missing: v.Missing, Invalid: v.Invalid}); err != nil {
			break
		}
		flusher.Flush()
	}
	// If the client went away, the check ends with the request's context.
}
