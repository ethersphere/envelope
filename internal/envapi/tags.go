// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package envapi

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"time"

	"github.com/ethersphere/bee/v2/pkg/storage"
	"github.com/ethersphere/bee/v2/pkg/storer"
	"github.com/ethersphere/bee/v2/pkg/swarm"
	"github.com/ethersphere/envelope/pkg/jsonhttp"
)

// The tag API is served over the node's upload store (node.Uploads), where
// the tags are kept as bee keeps them: the envelope's deferred uploads count
// chunks in them, and the node's pusher updates their sync counts.

// tagBodyLimit is the largest request body bee takes on POST /tags and
// PATCH /tags/{id}.
const tagBodyLimit = 1024

// defaultTagsLimit is the page size of GET /tags without a limit, as bee's.
const defaultTagsLimit = 100

// tagResponse is a tag as bee's API shows it.
type tagResponse struct {
	Split     uint64        `json:"split"`
	Seen      uint64        `json:"seen"`
	Stored    uint64        `json:"stored"`
	Sent      uint64        `json:"sent"`
	Synced    uint64        `json:"synced"`
	Uid       uint64        `json:"uid"`
	Address   swarm.Address `json:"address"`
	StartedAt time.Time     `json:"startedAt"`
}

func newTagResponse(tag storer.SessionInfo) tagResponse {
	return tagResponse{
		Split:     tag.Split,
		Seen:      tag.Seen,
		Stored:    tag.Stored,
		Sent:      tag.Sent,
		Synced:    tag.Synced,
		Uid:       tag.TagID,
		Address:   tag.Address,
		StartedAt: time.Unix(0, tag.StartedAt),
	}
}

// tagsList is a GET /tags request the envelope serves itself.
type tagsList struct {
	after         uint64
	offset, limit int
}

// inProcessTags reports whether a /tags request is one the envelope serves
// itself, and returns the listing parameters of a GET: a POST whose body, if
// its length is known, is within bee's limit, or a GET whose after, offset
// and limit (bee reads the first value of each) all parse as bee parses them.
// Bee gets everything else, so it gives its own answer: HEAD, a POST over
// the limit (413) and query values it refuses (400).
func (api *Api) inProcessTags(r *http.Request) (tagsList, bool) {
	if api.uploads == nil {
		return tagsList{}, false
	}
	switch r.Method {
	case http.MethodPost:
		return tagsList{}, r.ContentLength <= tagBodyLimit
	case http.MethodGet:
	default:
		return tagsList{}, false
	}
	q := r.URL.Query()
	req := tagsList{limit: defaultTagsLimit}
	if v, ok := q["after"]; ok {
		n, err := strconv.ParseUint(v[0], 10, 64)
		if err != nil {
			return tagsList{}, false
		}
		req.after = n
	}
	for name, dst := range map[string]*int{"offset": &req.offset, "limit": &req.limit} {
		v, ok := q[name]
		if !ok {
			continue
		}
		n, err := strconv.ParseInt(v[0], 10, strconv.IntSize)
		if err != nil || n < 0 {
			return tagsList{}, false
		}
		*dst = int(n)
	}
	return req, true
}

// inProcessTag reports whether a /tags/{id} request is one the envelope
// serves itself, and returns the tag ID: a GET, DELETE or PATCH for a
// decimal ID that bee accepts (a uint64, not zero), and for a PATCH a body
// whose length, if known, is within bee's limit. Bee gets everything else:
// HEAD and other methods, IDs it refuses (400) and a PATCH over the limit
// (413).
func (api *Api) inProcessTag(r *http.Request) (uint64, bool) {
	if api.uploads == nil {
		return 0, false
	}
	switch r.Method {
	case http.MethodGet, http.MethodDelete:
	case http.MethodPatch:
		if r.ContentLength > tagBodyLimit {
			return 0, false
		}
	default:
		return 0, false
	}
	id, err := strconv.ParseUint(r.PathValue("id"), 10, 64)
	if err != nil || id == 0 {
		return 0, false
	}
	return id, true
}

// createTagHandler mirrors bee's POST /tags: a new tag in the node's upload
// store.
func (api *Api) createTagHandler(w http.ResponseWriter, _ *http.Request) {
	tag, err := api.uploads.NewSession()
	if err != nil {
		api.log().Debug("create tag failed", "error", err)
		api.log().Error(nil, "create tag failed")
		jsonhttp.InternalServerError(w, "cannot create tag")
		return
	}
	w.Header().Set("Cache-Control", "no-cache, private, max-age=0")
	jsonhttp.Created(w, newTagResponse(tag))
}

// getTagHandler mirrors bee's GET /tags/{id}.
func (api *Api) getTagHandler(w http.ResponseWriter, _ *http.Request, id uint64) {
	tag, ok := api.sessionOrError(w, id)
	if !ok {
		return
	}
	w.Header().Set("Cache-Control", "no-cache, private, max-age=0")
	jsonhttp.OK(w, newTagResponse(tag))
}

// deleteTagHandler mirrors bee's DELETE /tags/{id}.
func (api *Api) deleteTagHandler(w http.ResponseWriter, _ *http.Request, id uint64) {
	if err := api.uploads.DeleteSession(id); err != nil {
		api.tagError(w, id, err)
		return
	}
	jsonhttp.NoContent(w)
}

// doneSplitHandler mirrors bee's PATCH /tags/{id}: it sets the tag's root
// address, from the body's "address", through an upload session under the
// tag.
func (api *Api) doneSplitHandler(w http.ResponseWriter, r *http.Request, id uint64) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, tagBodyLimit))
	if err != nil {
		if jsonhttp.HandleBodyReadError(err, w) {
			return
		}
		api.log().Debug("read request body failed", "error", err)
		api.log().Error(nil, "read request body failed")
		jsonhttp.InternalServerError(w, "cannot read request")
		return
	}

	var tagr struct {
		Address swarm.Address `json:"address"`
	}
	if len(body) > 0 {
		if err := json.Unmarshal(body, &tagr); err != nil {
			api.log().Debug("unmarshal tag name failed", "error", err)
			api.log().Error(nil, "unmarshal tag name failed")
			jsonhttp.InternalServerError(w, "error unmarshaling metadata")
			return
		}
	}

	tag, ok := api.sessionOrError(w, id)
	if !ok {
		return
	}
	putter, err := api.uploads.Upload(r.Context(), false, tag.TagID)
	if err != nil {
		api.log().Debug("get tag failed", "tag_id", id, "error", err)
		api.log().Error(nil, "get tag failed", "tag_id", id)
		jsonhttp.InternalServerError(w, "cannot get tag")
		return
	}
	if err := putter.Done(tagr.Address); err != nil {
		api.log().Debug("done split failed", "address", tagr.Address, "error", err)
		api.log().Error(nil, "done split failed", "address", tagr.Address)
		jsonhttp.InternalServerError(w, "done split: failed")
		return
	}
	jsonhttp.OK(w, "ok")
}

// listTagsHandler mirrors bee's GET /tags.
func (api *Api) listTagsHandler(w http.ResponseWriter, r *http.Request, req tagsList) {
	list, err := api.uploads.ListSessions(r.Context(), req.after, req.offset, req.limit)
	if err != nil {
		switch {
		case errors.Is(err, context.Canceled):
			api.log().Debug("listing canceled", "offset", req.offset, "limit", req.limit, "error", err)
			jsonhttp.RequestTimeout(w, "listing canceled")
		case errors.Is(err, context.DeadlineExceeded):
			api.log().Debug("listing timed out", "offset", req.offset, "limit", req.limit, "error", err)
			jsonhttp.ServiceUnavailable(w, "listing timed out")
		default:
			api.log().Debug("listing failed", "offset", req.offset, "limit", req.limit, "error", err)
			api.log().Error(nil, "listing failed")
			jsonhttp.InternalServerError(w, "listing failed")
		}
		return
	}
	tags := make([]tagResponse, len(list))
	for i, t := range list {
		tags[i] = newTagResponse(t)
	}
	jsonhttp.OK(w, struct {
		Tags []tagResponse `json:"tags"`
	}{Tags: tags})
}

// sessionOrError returns the tag with the ID, or answers as bee does when it
// can't be read.
func (api *Api) sessionOrError(w http.ResponseWriter, id uint64) (storer.SessionInfo, bool) {
	tag, err := api.uploads.Session(id)
	if err != nil {
		api.tagError(w, id, err)
		return storer.SessionInfo{}, false
	}
	return tag, true
}

// tagError answers a failed tag read or delete as bee does: 404 for an
// unknown tag, 500 otherwise. Bee logs both at error level.
func (api *Api) tagError(w http.ResponseWriter, id uint64, err error) {
	if errors.Is(err, storage.ErrNotFound) {
		api.log().Debug("tag not found", "tag_id", id)
		api.log().Error(nil, "tag not found")
		jsonhttp.NotFound(w, "tag not present")
		return
	}
	api.log().Debug("get tag failed", "tag_id", id, "error", err)
	api.log().Error(nil, "get tag failed", "tag_id", id)
	jsonhttp.InternalServerError(w, "cannot get tag")
}
