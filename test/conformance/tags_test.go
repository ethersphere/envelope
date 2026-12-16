// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

//go:build conformance

package conformance_test

import (
	"encoding/json"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ethersphere/bee/v2/pkg/swarm"
)

// tagView is a tag as GET /tags/{id} and GET /tags show it.
type tagView struct {
	Split     uint64    `json:"split"`
	Seen      uint64    `json:"seen"`
	Stored    uint64    `json:"stored"`
	Sent      uint64    `json:"sent"`
	Synced    uint64    `json:"synced"`
	UID       uint64    `json:"uid"`
	Address   string    `json:"address"`
	StartedAt time.Time `json:"startedAt"`
}

func listTags(t *testing.T, base, query string) []uint64 {
	t.Helper()
	resp := do(t, mustURL(t, base), request{path: "/tags" + query})
	var list struct {
		Tags []tagView `json:"tags"`
	}
	if resp.status != http.StatusOK || json.Unmarshal([]byte(resp.body), &list) != nil || list.Tags == nil {
		t.Fatalf("GET /tags%s: status %d, body %s", query, resp.status, resp.body)
	}
	ids := make([]uint64, len(list.Tags))
	for i, tag := range list.Tags {
		ids[i] = tag.UID
	}
	return ids
}

// TestTags walks a tag through the tag API: create, count a deferred upload
// in it, set its address with PATCH, list it, delete it.
func TestTags(t *testing.T) {
	t.Parallel()
	base := target(t)

	created := do(t, base, request{method: http.MethodPost, path: "/tags"})
	if created.status != http.StatusCreated {
		t.Fatalf("POST /tags: %d %s", created.status, created.body)
	}
	wantHeader(t, created, "Cache-Control", "no-cache, private, max-age=0")
	var tag tagView
	if err := json.Unmarshal([]byte(created.body), &tag); err != nil || tag.UID == 0 || tag.Split != 0 || tag.Address != "" || tag.StartedAt.IsZero() {
		t.Fatalf("POST /tags: %s", created.body)
	}
	uid := newTagID(tag.UID)

	// A deferred upload of one chunk under the tag counts it (no redundancy,
	// so no root replicas).
	ref, _ := upload(t, base.String(), "/bytes", map[string]string{"Swarm-Tag": uid, "Swarm-Redundancy-Level": "0"}, "conformance tags")
	got := do(t, base, request{path: "/tags/" + uid})
	wantHeader(t, got, "Cache-Control", "no-cache, private, max-age=0")
	var counted tagView
	if got.status != http.StatusOK || json.Unmarshal([]byte(got.body), &counted) != nil || counted.UID != tag.UID || counted.Split != 1 || counted.Address != ref || !counted.StartedAt.Equal(tag.StartedAt) {
		t.Fatalf("GET /tags/%s after the upload: %d %s, want split 1, address %s", uid, got.status, got.body, ref)
	}

	// PATCH sets the address.
	root := swarm.RandAddress(t).String()
	patched := do(t, base, request{method: http.MethodPatch, path: "/tags/" + uid, body: `{"address":"` + root + `"}`})
	wantStatusMessage(t, patched, http.StatusOK, "ok")
	if tg := readTag(t, base.String(), uid); tg.Address != root || tg.Split != 1 {
		t.Fatalf("after PATCH: %+v, want address %s", tg, root)
	}

	// Listed, on /v1 too; after skips it; limit 0 lists nothing.
	if !slices.Contains(listTags(t, base.String(), ""), tag.UID) || !slices.Contains(listTags(t, base.String()+"/v1", ""), tag.UID) {
		t.Errorf("tag %s not listed", uid)
	}
	if slices.Contains(listTags(t, base.String(), "?after="+uid), tag.UID) {
		t.Errorf("GET /tags?after=%s lists it", uid)
	}
	if ids := listTags(t, base.String(), "?limit=0"); len(ids) != 0 {
		t.Errorf("GET /tags?limit=0 lists %v", ids)
	}

	// Deleted: gone; a second delete answers the same.
	for range 2 {
		if d := do(t, base, request{method: http.MethodDelete, path: "/tags/" + uid}); d.status != http.StatusNoContent || d.body != "" {
			t.Fatalf("DELETE /tags/%s: %d %q", uid, d.status, d.body)
		}
	}
	wantStatusMessage(t, do(t, base, request{path: "/tags/" + uid}), http.StatusNotFound, "tag not present")
	wantStatusMessage(t, do(t, base, request{method: http.MethodPatch, path: "/tags/" + uid}), http.StatusNotFound, "tag not present")
}

// TestTagsErrors checks the status and message of tag requests bee refuses.
func TestTagsErrors(t *testing.T) {
	t.Parallel()
	base := target(t)
	uid := newTag(t, base.String())
	big := strings.Repeat("x", 1025)

	for _, tc := range []struct {
		name    string
		req     request
		status  int
		message string
	}{
		{"unknown tag", request{path: "/tags/18446744073709551615"}, 404, "tag not present"},
		{"zero id", request{path: "/tags/0"}, 400, "invalid path params"},
		{"id not a number", request{method: http.MethodDelete, path: "/tags/abc"}, 400, "invalid path params"},
		{"id too large", request{path: "/tags/18446744073709551616"}, 400, "invalid path params"},
		{"negative offset", request{path: "/tags?offset=-1"}, 400, "invalid query params"},
		{"limit not a number", request{path: "/tags?limit=x"}, 400, "invalid query params"},
		{"empty after", request{path: "/tags?after="}, 400, "invalid query params"},
		{"post too large", request{method: http.MethodPost, path: "/tags", body: big}, 413, "Request Entity Too Large"},
		{"patch too large", request{method: http.MethodPatch, path: "/tags/" + uid, body: big}, 413, "Request Entity Too Large"},
		{"patch bad json", request{method: http.MethodPatch, path: "/tags/" + uid, body: "{"}, 500, "error unmarshaling metadata"},
		{"patch bad address", request{method: http.MethodPatch, path: "/tags/" + uid, body: `{"address":"zz"}`}, 500, "error unmarshaling metadata"},
		{"head", request{method: http.MethodHead, path: "/tags/" + uid}, 405, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			resp := do(t, base, tc.req)
			if tc.req.method == http.MethodHead {
				if resp.status != tc.status {
					t.Fatalf("status %d, want %d", resp.status, tc.status)
				}
				return
			}
			wantStatusMessage(t, resp, tc.status, tc.message)
		})
	}
}

func newTagID(uid uint64) string {
	b, _ := json.Marshal(uid)
	return string(b)
}

// wantStatusMessage checks a JSON status response: its status and message.
func wantStatusMessage(t *testing.T, resp response, status int, message string) {
	t.Helper()
	var body struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
	}
	if resp.status != status || json.Unmarshal([]byte(resp.body), &body) != nil || body.Code != status || body.Message != message {
		t.Fatalf("got %d %s, want %d %q", resp.status, resp.body, status, message)
	}
}
