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
	"sync"
	"sync/atomic"

	beeapi "github.com/ethersphere/bee/v2/pkg/api"
	"github.com/ethersphere/bee/v2/pkg/file/pipeline/builder"
	"github.com/ethersphere/bee/v2/pkg/file/redundancy"
	"github.com/ethersphere/bee/v2/pkg/jsonhttp"
	"github.com/ethersphere/bee/v2/pkg/node"
	"github.com/ethersphere/bee/v2/pkg/postage"
	"github.com/ethersphere/bee/v2/pkg/pusher"
	"github.com/ethersphere/bee/v2/pkg/storage"
	"github.com/ethersphere/bee/v2/pkg/storer"
	"github.com/ethersphere/bee/v2/pkg/swarm"
	"golang.org/x/sync/errgroup"
)

// splitUpload is an upload the envelope splits itself (POST /bytes, and
// POST /bzz), with the upload headers bee reads for both parsed as bee
// parses them.
type splitUpload struct {
	batchID []byte
	encrypt bool
	rLevel  redundancy.Level
	// stored is a deferred or pinned upload: the chunks go into the node's
	// upload store under a tag, and its pusher pushes them later. Otherwise
	// the upload is direct: each chunk is pushed with the RPC service.
	stored bool
	pin    bool
	tag    uint64 // Swarm-Tag; 0 creates a new tag (stored uploads only)
	// act encrypts the reference for the node's key with the node's access
	// control, under the history at history (a new one if zero). An ACT
	// upload is always encrypted: encryptForced is set when the request
	// didn't ask for encryption, as bee forces it then.
	act           bool
	history       swarm.Address
	encryptForced bool
}

// inProcessBytesPost reports whether a POST /bytes request is one the
// envelope uploads itself, and returns it: see inProcessSplitUpload. Only
// headers are read; the body is left for whoever serves it.
func (api *Api) inProcessBytesPost(r *http.Request) (splitUpload, bool) {
	return api.inProcessSplitUpload(r)
}

// inProcessSplitUpload parses the upload headers bee's POST /bytes and
// POST /bzz both read, and reports whether the envelope can upload the
// request itself: a node and stamping state to upload with, a batch ID, and
// every one of these headers parsing as bee parses it. A direct upload
// (Swarm-Deferred-Upload: false, no pin) needs the node's RPC service; a
// deferred upload (bee's default when the header is absent) or a pinned one
// needs the node's upload store; an ACT upload (Swarm-Act) needs the node's
// access control and RPC service too, and sets req.act, which the caller
// must serve or send to bee. Bee gets everything else: headers bee would
// refuse, so it gives its own answer to them.
func (api *Api) inProcessSplitUpload(r *http.Request) (splitUpload, bool) {
	if api.stamping == nil {
		return splitUpload{}, false
	}

	if _, present := r.Header[beeapi.SwarmPostageBatchIdHeader]; !present {
		return splitUpload{}, false
	}
	batchID, err := hex.DecodeString(r.Header.Get(beeapi.SwarmPostageBatchIdHeader))
	if err != nil || len(batchID) == 0 {
		return splitUpload{}, false
	}
	req := splitUpload{batchID: batchID, rLevel: redundancy.DefaultUploadLevel}

	deferred, present, ok := headerBool(r, beeapi.SwarmDeferredUploadHeader)
	if !ok {
		return splitUpload{}, false
	}
	pin, _, ok := headerBool(r, beeapi.SwarmPinHeader)
	if !ok {
		return splitUpload{}, false
	}
	act, _, ok := headerBool(r, beeapi.SwarmActHeader)
	if !ok || act && (api.access == nil || api.chunks == nil) {
		return splitUpload{}, false
	}
	req.act = act
	req.pin = pin
	req.stored = deferred || !present || pin
	if req.stored && api.uploads == nil || !req.stored && api.chunks == nil {
		return splitUpload{}, false
	}
	encrypt, _, ok := headerBool(r, beeapi.SwarmEncryptHeader)
	if !ok {
		return splitUpload{}, false
	}
	req.encrypt = encrypt || act
	req.encryptForced = act && !encrypt
	// Bee parses the tag for every upload but uses it only for a stored one.
	// It also parses the ACT history address, which it uses only with ACT.
	tag, _, ok := headerUint(r, beeapi.SwarmTagHeader)
	if !ok {
		return splitUpload{}, false
	}
	if req.stored {
		req.tag = tag
	}
	if _, present := r.Header[beeapi.SwarmActHistoryAddressHeader]; present {
		history, err := swarm.ParseHexAddress(r.Header.Get(beeapi.SwarmActHistoryAddressHeader))
		if err != nil {
			return splitUpload{}, false
		}
		req.history = history
	}
	if _, present := r.Header[beeapi.SwarmRedundancyLevelHeader]; present {
		n, err := strconv.ParseUint(r.Header.Get(beeapi.SwarmRedundancyLevelHeader), 10, 8)
		l := redundancy.Level(n)
		if err != nil || !l.Validate() {
			return splitUpload{}, false
		}
		req.rLevel = l
	}
	return req, true
}

// bytesPostHandler mirrors bee's POST /bytes: it splits the body with bee's
// pipeline and stamps each chunk with the node's stamping state, instead of
// bee's HTTP API: same statuses, messages and response.
//
// A stored (deferred or pinned) upload puts the chunks in the node's upload
// store under a tag, the given one or a new one, which the response names in
// Swarm-Tag; the node's pusher pushes them later, as for bee's own uploads.
//
// A direct upload pushes each chunk through the node's RPC service while the
// body is still being split, up to pusher.ConcurrentPushes at a time, and
// answers only when every push is over. One difference is deliberate: a push
// the node refuses because the batch went or became unusable during the
// upload gets 422, the answer bee gives for such a batch before the upload,
// where bee reports a failed sync or, if the batch is gone when its pusher
// looks, nothing at all.
//
// An ACT upload encrypts the reference as bee's actEncryptionHandler does,
// once the body is split: the response carries the encrypted reference and
// the history address in Swarm-Act-History-Address. The history and access
// control trie chunks are stamped and stored or pushed with the upload's
// own. If the encryption fails, the upload's stored chunks are dropped,
// where bee leaves its upload session open.
func (api *Api) bytesPostHandler(w http.ResponseWriter, r *http.Request, req splitUpload) {
	if req.encryptForced {
		w.Header().Set(beeapi.SwarmEncryptionForcedHeader, "true")
	}
	var tag uint64
	if req.stored {
		var err error
		if tag, err = api.uploadTag(req.tag); err != nil {
			api.log().Debug("get or create tag failed", "tag", req.tag, "error", err)
			api.log().Error(nil, "get or create tag failed")
			if errors.Is(err, storage.ErrNotFound) {
				jsonhttp.NotFound(w, "tag not found")
			} else {
				jsonhttp.InternalServerError(w, "cannot get or create tag")
			}
			return
		}
	}

	stamper, save, err := api.newStamper(req.batchID)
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

	upload, err := api.newUpload(r.Context(), stamper, save, req.stored, req.pin, tag)
	if err != nil {
		api.log().Debug("get putter failed", "tag", tag, "error", err)
		api.log().Error(nil, "get putter failed")
		jsonhttp.BadRequest(w, nil)
		return
	}
	defer upload.abort()
	reference, err := builder.FeedPipeline(r.Context(), builder.NewPipelineBuilder(r.Context(), upload, req.encrypt, req.rLevel), r.Body)
	// The upload ends before the answer, whatever it is: every push is over,
	// or the stored chunks are committed (or dropped on any failure, a
	// failed commit included, so neither the pusher nor a half pin is left
	// with them), and the issuer's counters are saved, as bee does when its
	// upload session ends.
	var (
		pushErr            error
		actErr             error
		encryptedReference = reference
		historyReference   swarm.Address
	)
	if err == nil && req.act {
		encryptedReference, historyReference, actErr = api.actEncrypt(r.Context(), upload, reference, req.history, req.rLevel)
	}
	if err == nil && actErr == nil {
		_, pushErr = upload.commit(reference)
	} else {
		upload.abort()
	}
	if err != nil {
		api.log().Debug("split write all failed", "error", err)
		api.log().Error(nil, "split write all failed")
		if errors.Is(err, postage.ErrBucketFull) {
			jsonhttp.PaymentRequired(w, msgBatchOverissued)
		} else {
			jsonhttp.InternalServerError(w, "split write all failed")
		}
		return
	}
	if actErr != nil {
		api.log().Debug("access control upload failed", "error", actErr)
		api.log().Error(nil, "access control upload failed")
		status, msg := actUploadError(actErr)
		jsonhttp.Respond(w, status, msg)
		return
	}
	if pushErr != nil {
		api.log().Debug("done split failed", "reference", reference, "error", pushErr)
		api.log().Error(nil, "done split failed")
		status, msg := bytesPushError(pushErr)
		jsonhttp.Respond(w, status, msg)
		return
	}
	api.log().Debug("bytes uploaded", "reference", encryptedReference, "tag", tag, "pin", req.pin)

	if tag != 0 {
		w.Header().Set(beeapi.SwarmTagHeader, strconv.FormatUint(tag, 10))
	}
	w.Header().Set(beeapi.AccessControlExposeHeaders, beeapi.SwarmTagHeader)
	if req.act {
		w.Header().Set(beeapi.SwarmActHistoryAddressHeader, historyReference.String())
		w.Header().Add(beeapi.AccessControlExposeHeaders, beeapi.SwarmActHistoryAddressHeader)
		if req.encryptForced {
			w.Header().Add(beeapi.AccessControlExposeHeaders, beeapi.SwarmEncryptionForcedHeader)
		}
	}
	jsonhttp.Created(w, struct {
		Reference swarm.Address `json:"reference"`
	}{Reference: encryptedReference})
}

// openUpload is a split upload ready for its body: the putter its chunks
// go to, the tag it goes under (0 for a direct upload), and save, which
// saves the batch's counters once the upload is over.
type openUpload struct {
	putter splitPutter
	save   func() error
	tag    uint64
}

// openSplitUpload does what bee's POST /bytes and POST /bzz do before they
// read the body: get or create the tag of a stored upload, then set up the
// stamper and the putter. When one fails it answers as bee does and ok is
// false. putterLog is the route's log message for a failed putter.
func (api *Api) openSplitUpload(w http.ResponseWriter, r *http.Request, req splitUpload, putterLog string) (up openUpload, ok bool) {
	if req.stored {
		var err error
		if up.tag, err = api.uploadTag(req.tag); err != nil {
			api.log().Debug("get or create tag failed", "tag", req.tag, "error", err)
			api.log().Error(nil, "get or create tag failed")
			if errors.Is(err, storage.ErrNotFound) {
				jsonhttp.NotFound(w, "tag not found")
			} else {
				jsonhttp.InternalServerError(w, "cannot get or create tag")
			}
			return openUpload{}, false
		}
	}

	stamper, save, err := api.newStamper(req.batchID)
	if err != nil {
		api.log().Debug(putterLog, "batch_id", hex.EncodeToString(req.batchID), "error", err)
		api.log().Error(nil, putterLog)
		if status, msg, ok := stamperError(err); ok {
			jsonhttp.Respond(w, status, msg)
		} else {
			jsonhttp.BadRequest(w, nil)
		}
		return openUpload{}, false
	}
	up.save = save

	if req.stored {
		session, err := api.uploads.Upload(r.Context(), req.pin, up.tag)
		if err != nil {
			api.log().Debug(putterLog, "tag", up.tag, "error", err)
			api.log().Error(nil, putterLog)
			jsonhttp.BadRequest(w, nil)
			return openUpload{}, false
		}
		up.putter = &storePutter{session: session, stamper: stamper}
	} else {
		up.putter = api.newPushPutter(r.Context(), stamper)
	}
	return up, true
}

// bytesPushError maps the first failed push of a POST /bytes upload to the
// status and message bee's POST /bytes gives when its upload session ends.
func bytesPushError(err error) (int, string) {
	if putRejected(err) && (errors.Is(err, postage.ErrNotUsable) || errors.Is(err, storage.ErrNotFound)) {
		return http.StatusUnprocessableEntity, msgBatchNotUsable
	}
	if errors.Is(err, pusher.ErrCouldNotSync) {
		return http.StatusInternalServerError, msgCouldNotSync
	}
	return http.StatusInternalServerError, msgDoneSplitFailed
}

// uploadTag returns the tag a stored upload goes under, as bee's
// getOrCreateSessionID: a new one for 0, otherwise the given one, which must
// exist (storage.ErrNotFound if not).
func (api *Api) uploadTag(tag uint64) (uint64, error) {
	if tag == 0 {
		s, err := api.uploads.NewSession()
		if err != nil {
			return 0, fmt.Errorf("new tag: %w", err)
		}
		return s.TagID, nil
	}
	s, err := api.uploads.Session(tag)
	if err != nil {
		return 0, fmt.Errorf("tag %d: %w", tag, err)
	}
	return s.TagID, nil
}

// splitPutter is what the upload pipeline writes the chunks of a
// POST /bytes or POST /bzz to. done ends a split that went through and returns the upload's first
// failure; cleanup ends a split that failed.
type splitPutter interface {
	storage.Putter
	done(reference swarm.Address) error
	cleanup()
}

// stamp stamps ch with stamper, as bee's upload putter does.
func stamp(stamper postage.Stamper, ch swarm.Chunk) (*postage.Stamp, error) {
	idAddr, err := storage.IdentityAddress(ch)
	if err != nil {
		return nil, fmt.Errorf("identity address: %w", err)
	}
	st, err := stamper.Stamp(ch.Address(), idAddr)
	if err != nil {
		return nil, fmt.Errorf("stamp: %w", err)
	}
	return st, nil
}

// storePutter stamps each chunk as it comes and puts it in an upload session
// of the node's upload store, as bee's deferred and pinned uploads do.
type storePutter struct {
	session storer.PutterSession
	stamper postage.Stamper
}

func (p *storePutter) Put(ctx context.Context, ch swarm.Chunk) error {
	st, err := stamp(p.stamper, ch)
	if err != nil {
		return err
	}
	return p.session.Put(ctx, ch.WithStamp(st))
}

func (p *storePutter) done(reference swarm.Address) error { return p.session.Done(reference) }

func (p *storePutter) cleanup() { _ = p.session.Cleanup() }

// pushPutter is the storage.Putter the upload pipeline writes chunks to. It
// stamps each chunk as it comes, so a full bucket fails the split as in bee,
// and pushes it through the node's RPC service in the background, as bee's
// direct upload session does. The first failed push stops the others.
//
// The pushes of every upload share the envelope's push slots: a chunk waits
// for a slot before its goroutine starts, as bee's direct upload waits for
// the node's, so the envelope runs at most pusher.ConcurrentPushes pushes
// (and goroutines for them) however many uploads run.
//
// A chunk that comes again in the same upload, as repeated content makes, is
// pushed only once. Each stamp of it has the same index and a later
// timestamp, and a storer refuses a stamp older than the one it holds, so
// pushing every copy could send an older stamp after a newer one.
type pushPutter struct {
	// ctx is the group's, which ends with the request or the first failed
	// push; parent is the request's.
	ctx, parent context.Context
	eg          *errgroup.Group
	slots       chan struct{}
	chunks      node.RPCService
	stamper     postage.Stamper

	// pushFailed is set when a push fails, before the group cancels ctx.
	// A push cut short by the request's end is not a failed push.
	pushFailed atomic.Bool

	mu   sync.Mutex
	seen map[string]struct{}
}

func (api *Api) newPushPutter(parent context.Context, stamper postage.Stamper) *pushPutter {
	eg, ctx := errgroup.WithContext(parent)
	return &pushPutter{ctx: ctx, parent: parent, eg: eg, slots: api.pushSlots(), chunks: api.chunks, stamper: stamper, seen: make(map[string]struct{})}
}

// pushSlots returns the envelope's push slots, shared by every upload.
func (api *Api) pushSlots() chan struct{} {
	api.pushSlotsOnce.Do(func() { api.pushSlotsCh = make(chan struct{}, pusher.ConcurrentPushes) })
	return api.pushSlotsCh
}

func (p *pushPutter) Put(_ context.Context, ch swarm.Chunk) error {
	if !p.first(ch.Address()) {
		return nil
	}
	// No stamp for a chunk of a request that is over.
	if err := p.over(); err != nil {
		return err
	}
	st, err := stamp(p.stamper, ch)
	if err != nil {
		return err
	}
	return p.start(ch, st)
}

// first reports whether addr comes for the first time in this upload, and
// records it.
func (p *pushPutter) first(addr swarm.Address) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if _, ok := p.seen[addr.ByteString()]; ok {
		return false
	}
	p.seen[addr.ByteString()] = struct{}{}
	return true
}

// over returns the cause when the request is over, and nil while it runs or
// after a failed push, which done reports.
func (p *pushPutter) over() error {
	if p.ctx.Err() != nil && !p.pushFailed.Load() {
		return context.Cause(p.ctx)
	}
	return nil
}

// push pushes ch with st in the background, as Put does once it has stamped
// the chunk, unless ch was pushed before in this upload.
func (p *pushPutter) push(ch swarm.Chunk, st *postage.Stamp) error {
	if !p.first(ch.Address()) {
		return nil
	}
	return p.start(ch, st)
}

// start pushes ch with st in the background.
func (p *pushPutter) start(ch swarm.Chunk, st *postage.Stamp) error {
	b, err := st.MarshalBinary()
	if err != nil {
		return fmt.Errorf("marshal stamp: %w", err)
	}
	addr, data := ch.Address(), ch.Data()
	// Checked first, as select picks a free slot as soon as a done ctx.
	if err := p.over(); err != nil {
		return err
	}
	slot := true
	select {
	case p.slots <- struct{}{}:
	case <-p.ctx.Done():
		if !p.pushFailed.Load() {
			// The request is over.
			return context.Cause(p.ctx)
		}
		// A push failed, and done reports it with the status bee gives
		// for it, so the split must not fail first. The chunk is stamped,
		// so it still goes to the node, as every stamped chunk does. Its
		// push ends at once on the canceled ctx, so it goes without a
		// slot: the slots are shared with other uploads, and waiting for
		// one could last as long as another upload holds every one.
		slot = false
	}
	p.eg.Go(func() error {
		if slot {
			defer func() { <-p.slots }()
		}
		if _, err := p.chunks.Put(p.ctx, addr, data, b); err != nil {
			if p.parent.Err() == nil {
				p.pushFailed.Store(true)
			}
			return fmt.Errorf("push %s: %w", addr, err)
		}
		return nil
	})
	return nil
}

// done waits for every push and returns the first that failed.
func (p *pushPutter) done(swarm.Address) error { return p.eg.Wait() }

// cleanup waits for every push.
func (p *pushPutter) cleanup() { _ = p.eg.Wait() }
