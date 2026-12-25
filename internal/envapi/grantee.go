// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package envapi

import (
	"context"
	"crypto/ecdsa"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"

	"github.com/ethersphere/bee/v2/pkg/accesscontrol"
	"github.com/ethersphere/bee/v2/pkg/crypto"
	"github.com/ethersphere/bee/v2/pkg/postage"
	"github.com/ethersphere/bee/v2/pkg/storage"
	"github.com/ethersphere/bee/v2/pkg/swarm"
	"github.com/ethersphere/envelope/pkg/file"
	"github.com/ethersphere/envelope/pkg/file/loadsave"
	"github.com/ethersphere/envelope/pkg/file/pipeline"
	"github.com/ethersphere/envelope/pkg/file/pipeline/builder"
	"github.com/ethersphere/envelope/pkg/file/redundancy"
	"github.com/ethersphere/envelope/pkg/jsonhttp"
	"github.com/ethersphere/envelope/pkg/pss"
)

// msgGranteeList is bee's message when it can't create or update a grantee
// list for a reason it doesn't name.
const msgGranteeList = "failed to create or update grantee list"

// granteeWrite is a POST /grantee or PATCH /grantee/{address} request the
// envelope serves itself, with its headers parsed as bee parses them.
type granteeWrite struct {
	batchID []byte
	// stored is a deferred or pinned write: the chunks go into the node's
	// upload store under a tag, for its pusher. Otherwise each chunk is
	// pushed with the RPC service.
	stored bool
	pin    bool
	tag    uint64 // Swarm-Tag; 0 creates a new tag (stored writes only)
	// history is the ACT history to add the new access control trie to;
	// zero for a new history (POST only).
	history swarm.Address
	rLevel  redundancy.Level
	// list is the encrypted reference of the grantee list to update (PATCH
	// only).
	list swarm.Address
}

// inProcessGranteeWrite reports whether a POST /grantee or
// PATCH /grantee/{address} request is one the envelope serves itself, and
// returns it: a node with access control, stamping state and the store the
// write needs (the RPC service for a direct write, the upload store for a
// deferred or pinned one), a body, a grantee list reference (PATCH) as hex
// or as an ENS name or a CID that resolves to one, and every header bee
// reads parsing as bee parses it, with a batch ID, and a history address
// for PATCH. A name is resolved once the rest of the request is checked.
// Bee gets everything else, so it gives its own answer to it. Only headers
// and the path are read.
func (api *Api) inProcessGranteeWrite(r *http.Request) (granteeWrite, bool) {
	if api.access == nil || api.stamping == nil || api.chunks == nil {
		return granteeWrite{}, false
	}
	// Only bee's two writes: the mux also sends HEAD to the GET pattern.
	switch r.Method {
	case http.MethodPost, http.MethodPatch:
	default:
		return granteeWrite{}, false
	}
	// Bee refuses a request without a body before it reads anything else.
	if r.Body == nil || r.Body == http.NoBody {
		return granteeWrite{}, false
	}
	var req granteeWrite
	var named bool
	var name string
	if r.Method == http.MethodPatch {
		name = r.PathValue("address")
		list, err := swarm.ParseHexAddress(name)
		named = err != nil
		req.list = list
	}

	if _, present := r.Header[SwarmPostageBatchIdHeader]; !present {
		return granteeWrite{}, false
	}
	batchID, err := hex.DecodeString(r.Header.Get(SwarmPostageBatchIdHeader))
	if err != nil || len(batchID) == 0 {
		return granteeWrite{}, false
	}
	req.batchID = batchID
	tag, _, ok := headerUint(r, SwarmTagHeader)
	if !ok {
		return granteeWrite{}, false
	}
	pin, _, ok := headerBool(r, SwarmPinHeader)
	if !ok {
		return granteeWrite{}, false
	}
	deferred, present, ok := headerBool(r, SwarmDeferredUploadHeader)
	if !ok {
		return granteeWrite{}, false
	}
	req.pin = pin
	req.stored = deferred || !present || pin
	if req.stored {
		if api.uploads == nil {
			return granteeWrite{}, false
		}
		req.tag = tag
	}
	if _, present := r.Header[SwarmActHistoryAddressHeader]; present {
		history, err := swarm.ParseHexAddress(r.Header.Get(SwarmActHistoryAddressHeader))
		if err != nil {
			return granteeWrite{}, false
		}
		req.history = history
	} else if r.Method == http.MethodPatch {
		return granteeWrite{}, false
	}
	req.rLevel = redundancy.DefaultUploadLevel
	if _, present := r.Header[SwarmRedundancyLevelHeader]; present {
		n, err := strconv.ParseUint(r.Header.Get(SwarmRedundancyLevelHeader), 10, 8)
		l := redundancy.Level(n)
		if err != nil || !l.Validate() {
			return granteeWrite{}, false
		}
		req.rLevel = l
	}
	// Resolved last, so a request bee would refuse anyway costs no ENS lookup.
	if named {
		list, ok := api.resolveName(name)
		if !ok {
			return granteeWrite{}, false
		}
		req.list = list
	}
	return req, true
}

// granteeRead is a GET /grantee/{address} request the envelope serves
// itself.
type granteeRead struct {
	list   swarm.Address
	rLevel redundancy.Level
}

// inProcessGranteeGet reports whether a GET /grantee/{address} request is
// one the envelope serves itself, and returns it: a node with access
// control, a grantee list reference as hex or as an ENS name or a CID that
// resolves to one, the cache left on (the node's Get always caches) and a
// redundancy level bee takes. A name is resolved once the rest of the
// request is checked. Bee gets the rest.
func (api *Api) inProcessGranteeGet(r *http.Request) (granteeRead, bool) {
	if api.access == nil || api.chunks == nil {
		return granteeRead{}, false
	}
	name := r.PathValue("address")
	list, err := swarm.ParseHexAddress(name)
	named := err != nil
	req := granteeRead{rLevel: redundancy.DefaultDownloadLevel}
	if cache, present, ok := headerBool(r, SwarmCacheHeader); !ok || present && !cache {
		return granteeRead{}, false
	}
	if _, present := r.Header[SwarmRedundancyLevelHeader]; present {
		n, err := strconv.ParseUint(r.Header.Get(SwarmRedundancyLevelHeader), 10, 8)
		l := redundancy.Level(n)
		if err != nil || !l.Validate() {
			return granteeRead{}, false
		}
		req.rLevel = l
	}
	// Resolved last, so a request bee would refuse anyway costs no ENS lookup.
	if named {
		if list, named = api.resolveName(name); !named {
			return granteeRead{}, false
		}
	}
	req.list = list
	return req, true
}

// granteeGetHandler mirrors bee's actListGranteesHandler: it decrypts the
// grantee list with the node's key, reading it through the node's RPC
// service, and answers with the grantees' compressed public keys.
func (api *Api) granteeGetHandler(w http.ResponseWriter, r *http.Request, req granteeRead) {
	ls := loadsave.NewReadonly(rpcChunkGetter{rpc: api.chunks}, api.recovered(), req.rLevel)
	grantees, err := api.access.Get(r.Context(), ls, api.access.Publisher, req.list)
	if err != nil {
		api.log().Debug("could not get grantees", "error", err)
		api.log().Error(nil, "could not get grantees")
		switch {
		case errors.Is(err, accesscontrol.ErrInvalidReference):
			jsonhttp.BadRequest(w, "invalid grantee list reference")
		case errors.Is(err, accesscontrol.ErrUnsupportedReferenceVersion):
			jsonhttp.BadRequest(w, "unsupported grantee list reference version")
		default:
			jsonhttp.NotFound(w, "granteelist not found")
		}
		return
	}
	keys := make([]string, len(grantees))
	for i, g := range grantees {
		keys[i] = hex.EncodeToString(crypto.EncodeSecp256k1PublicKey(g))
	}
	jsonhttp.OK(w, keys)
}

// granteeResponse is bee's answer to a grantee list write: the encrypted
// grantee list reference and the history reference.
type granteeResponse struct {
	Reference        swarm.Address `json:"ref"`
	HistoryReference swarm.Address `json:"historyref"`
}

// granteeWriteHandler mirrors bee's actCreateGranteesHandler (POST) and
// actGrantRevokeHandler (PATCH): it creates or updates the node's grantee
// list with the node's access control, in bee's order: the tag (made even if
// a later step fails, as in bee), the body, the keys, the batch, the update,
// then the end of the upload. The access control trie, history and grantee
// list are stamped and pushed, or stored under the tag, as bee's upload
// session does; existing ones are read through the node's RPC service. As in
// bee, the upload session ends at the trie's Done, so a deferred write's tag
// names the trie. One difference: a failed update drops what the write
// stored, where bee leaves its upload session open.
func (api *Api) granteeWriteHandler(w http.ResponseWriter, r *http.Request, req granteeWrite) {
	patch := r.Method == http.MethodPatch
	verb := "create"
	if patch {
		verb = "update"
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

	add, revoke, ok := api.granteeKeys(w, r, patch)
	if !ok {
		return
	}

	stamper, save, err := api.newStamper(req.batchID)
	if err != nil {
		api.log().Debug("putter failed", "batch_id", hex.EncodeToString(req.batchID), "error", err)
		api.log().Error(nil, "putter failed")
		if status, msg, ok := stamperError(err); ok {
			jsonhttp.Respond(w, status, msg)
		} else {
			jsonhttp.BadRequest(w, nil)
		}
		return
	}
	// The write ends before the answer, whatever it is, and the issuer's
	// counters are saved, as bee does when its upload session ends.
	upload, err := api.newUpload(r.Context(), stamper, save, req.stored, req.pin, tag)
	if err != nil {
		api.log().Debug("putter failed", "tag", tag, "error", err)
		api.log().Error(nil, "putter failed")
		jsonhttp.BadRequest(w, nil)
		return
	}
	defer upload.abort()

	ctx := r.Context()
	ls := api.granteeLoadSaver(ctx, upload, false, req.rLevel)
	gls := api.granteeLoadSaver(ctx, upload, true, req.rLevel)
	granteeRef, encryptedRef, historyRef, actRef, err := api.access.UpdateHandler(ctx, ls, gls, req.list, req.history, api.access.Publisher, add, revoke)
	if err != nil {
		upload.abort()
		api.log().Debug("failed to "+verb+" grantee list", "error", err)
		api.log().Error(nil, "failed to "+verb+" grantee list")
		status, msg := granteeUpdateError(err, patch)
		jsonhttp.Respond(w, status, msg)
		return
	}

	names := []string{"act", "history", "grantees"}
	if i, err := upload.commit(actRef, historyRef, granteeRef); err != nil {
		api.log().Debug("done split "+names[i]+" failed", "error", err)
		api.log().Error(nil, "done split "+names[i]+" failed")
		jsonhttp.InternalServerError(w, "done split "+names[i]+" failed")
		return
	}

	resp := granteeResponse{Reference: encryptedRef, HistoryReference: historyRef}
	if patch {
		jsonhttp.OK(w, resp)
		return
	}
	jsonhttp.Created(w, resp)
}

// granteeKeys reads the body of a grantee list write and parses its keys as
// bee does: the grantees to create a list with (POST), or to add and revoke
// (PATCH). An empty body has none. ok is false once it has answered.
func (api *Api) granteeKeys(w http.ResponseWriter, r *http.Request, patch bool) (add, revoke []*ecdsa.PublicKey, ok bool) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		if jsonhttp.HandleBodyReadError(err, w) {
			return nil, nil, false
		}
		api.log().Debug("read request body failed", "error", err)
		api.log().Error(nil, "read request body failed")
		jsonhttp.InternalServerError(w, "cannot read request")
		return nil, nil, false
	}
	var (
		post struct {
			Grantees []string `json:"grantees"`
		}
		update struct {
			Add    []string `json:"add"`
			Revoke []string `json:"revoke"`
		}
		into any = &post
	)
	if patch {
		into = &update
	}
	if len(body) > 0 {
		if err := json.Unmarshal(body, into); err != nil {
			api.log().Debug("unmarshal body failed", "error", err)
			api.log().Error(nil, "unmarshal body failed")
			jsonhttp.InternalServerError(w, "error unmarshaling request body")
			return nil, nil, false
		}
	}
	keys := func(list []string, name, msg string) ([]*ecdsa.PublicKey, bool) {
		parsed, err := parseGranteeKeys(list)
		if err != nil {
			api.log().Debug(name+" key parse failed", "error", err)
			api.log().Error(nil, name+" key parse failed")
			jsonhttp.BadRequest(w, msg)
			return nil, false
		}
		return parsed, true
	}
	if !patch {
		add, ok = keys(post.Grantees, "create list", "invalid grantee list")
		return add, nil, ok
	}
	if add, ok = keys(update.Add, "add list", "invalid add list"); !ok {
		return nil, nil, false
	}
	if revoke, ok = keys(update.Revoke, "revoke list", "invalid revoke list"); !ok {
		return nil, nil, false
	}
	return add, revoke, true
}

// parseGranteeKeys parses hex public keys, compressed or not, as bee's
// parseKeys.
func parseGranteeKeys(list []string) ([]*ecdsa.PublicKey, error) {
	keys := make([]*ecdsa.PublicKey, 0, len(list))
	for _, g := range list {
		k, err := pss.ParseRecipient(g)
		if err != nil {
			return nil, fmt.Errorf("grantee %q: %w", g, err)
		}
		keys = append(keys, k)
	}
	return keys, nil
}

// granteeLoadSaver reads through the node's RPC service and writes into
// putter, without redundancy, encrypted for the grantee list, as bee's
// grantee handlers do.
func (api *Api) granteeLoadSaver(ctx context.Context, putter splitPutter, encrypt bool, rLevel redundancy.Level) file.LoadSaver {
	return loadsave.New(rpcChunkGetter{rpc: api.chunks}, api.recovered(), func() pipeline.Interface {
		return builder.NewPipelineBuilder(ctx, putter, encrypt, redundancy.NONE)
	}, rLevel)
}

// granteeUpdateError maps a failed grantee list create (POST) or update
// (PATCH) to bee's status and message, in bee's order for each.
func granteeUpdateError(err error, patch bool) (int, string) {
	if !patch {
		switch {
		case errors.Is(err, accesscontrol.ErrNotFound):
			return http.StatusNotFound, msgActNotFound
		case errors.Is(err, accesscontrol.ErrUnexpectedType):
			return http.StatusBadRequest, msgActHistoryType
		case errors.Is(err, postage.ErrBucketFull):
			return http.StatusPaymentRequired, msgBatchOverissued
		default:
			return http.StatusInternalServerError, msgGranteeList
		}
	}
	switch {
	case errors.Is(err, accesscontrol.ErrNotFound):
		return http.StatusNotFound, msgActNotFound
	case errors.Is(err, accesscontrol.ErrNoGranteeFound):
		return http.StatusBadRequest, "remove from empty grantee list"
	case errors.Is(err, accesscontrol.ErrRevocationIncomplete):
		return http.StatusBadRequest, "revoked key not in grantee list"
	case errors.Is(err, accesscontrol.ErrNothingToAdd):
		return http.StatusBadRequest, "nothing to update: the publisher is not a grantee"
	case errors.Is(err, accesscontrol.ErrInvalidGranteeListRef) || errors.Is(err, accesscontrol.ErrInvalidReference):
		return http.StatusBadRequest, "invalid grantee list reference"
	case errors.Is(err, accesscontrol.ErrUnsupportedReferenceVersion):
		return http.StatusBadRequest, "unsupported grantee list reference version"
	case errors.Is(err, accesscontrol.ErrInvalidActNonce):
		return http.StatusBadRequest, "invalid history entry"
	case errors.Is(err, accesscontrol.ErrUnexpectedType):
		return http.StatusBadRequest, msgActHistoryType
	case errors.Is(err, postage.ErrBucketFull):
		return http.StatusPaymentRequired, msgBatchOverissued
	default:
		return http.StatusInternalServerError, msgGranteeList
	}
}
