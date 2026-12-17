// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package envapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ethersphere/bee/v2/pkg/storage"
	testingc "github.com/ethersphere/bee/v2/pkg/storage/testing"
	"github.com/ethersphere/bee/v2/pkg/storer"
	"github.com/ethersphere/bee/v2/pkg/swarm"
)

// errUploads is the node's upload store with errors to inject.
type errUploads struct {
	*storer.DB
	newErr, sessionErr, deleteErr, listErr, uploadErr, doneErr error
}

func (u *errUploads) NewSession() (storer.SessionInfo, error) {
	if u.newErr != nil {
		return storer.SessionInfo{}, u.newErr
	}
	return u.DB.NewSession()
}

func (u *errUploads) Session(id uint64) (storer.SessionInfo, error) {
	if u.sessionErr != nil {
		return storer.SessionInfo{}, u.sessionErr
	}
	return u.DB.Session(id)
}

func (u *errUploads) DeleteSession(id uint64) error {
	if u.deleteErr != nil {
		return u.deleteErr
	}
	return u.DB.DeleteSession(id)
}

func (u *errUploads) ListSessions(ctx context.Context, after uint64, offset, limit int) ([]storer.SessionInfo, error) {
	if u.listErr != nil {
		return nil, u.listErr
	}
	return u.DB.ListSessions(ctx, after, offset, limit)
}

func (u *errUploads) Upload(ctx context.Context, pin bool, id uint64) (storer.PutterSession, error) {
	if u.uploadErr != nil {
		return nil, u.uploadErr
	}
	s, err := u.DB.Upload(ctx, pin, id)
	if err != nil || u.doneErr == nil {
		return s, err
	}
	return doneErrSession{s, u.doneErr}, nil
}

type doneErrSession struct {
	storer.PutterSession
	err error
}

func (s doneErrSession) Done(swarm.Address) error { return s.err }

// tagsEnv starts the envelope with the node's upload store in front of a
// fake bee.
func tagsEnv(t *testing.T, uploads *errUploads) (string, *fakeBee) {
	t.Helper()
	bee := &fakeBee{}
	beeSrv := httptest.NewServer(bee)
	t.Cleanup(beeSrv.Close)
	beeURL, _ := url.Parse(beeSrv.URL)
	api := &Api{beeURL: beeURL}
	if uploads != nil {
		api.uploads = uploads
	}
	env := httptest.NewServer(api.newRouter())
	t.Cleanup(env.Close)
	return env.URL, bee
}

type tagsResp struct {
	status int
	header http.Header
	body   []byte
}

func tagsDo(t *testing.T, method, u string, body io.Reader, header map[string]string) tagsResp {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), method, u, body)
	if err != nil {
		t.Fatal(err)
	}
	for k, v := range header {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return tagsResp{status: resp.StatusCode, header: resp.Header, body: b}
}

func decodeTag(t *testing.T, b []byte) tagResponse {
	t.Helper()
	var tag tagResponse
	if err := json.Unmarshal(b, &tag); err != nil {
		t.Fatalf("decode tag %s: %v", b, err)
	}
	return tag
}

func listedIDs(t *testing.T, b []byte) []uint64 {
	t.Helper()
	var list struct {
		Tags []tagResponse `json:"tags"`
	}
	if err := json.Unmarshal(b, &list); err != nil {
		t.Fatalf("decode list %s: %v", b, err)
	}
	if list.Tags == nil {
		t.Fatalf("list %s: tags is null, want an array as bee's", b)
	}
	ids := make([]uint64, len(list.Tags))
	for i, tag := range list.Tags {
		ids[i] = tag.Uid
	}
	return ids
}

// TestTagsInProcess walks a tag through the tag API served over the node's
// upload store, as bee serves it: create, count the chunks an upload session
// puts under it, set its root with PATCH, list it, delete it. Bee is never
// asked.
func TestTagsInProcess(t *testing.T) {
	db := newUploadStore(t)
	env, bee := tagsEnv(t, &errUploads{DB: db})

	for _, prefix := range []string{"", "/v1"} {
		t.Run("prefix="+prefix, func(t *testing.T) {
			before := time.Now().Add(-time.Second)
			created := tagsDo(t, http.MethodPost, env+prefix+"/tags", nil, nil)
			if created.status != http.StatusCreated {
				t.Fatalf("POST /tags: %d %s", created.status, created.body)
			}
			if got := created.header.Get("Cache-Control"); got != "no-cache, private, max-age=0" {
				t.Errorf("POST /tags Cache-Control = %q", got)
			}
			tag := decodeTag(t, created.body)
			if tag.Uid == 0 || tag.StartedAt.Before(before) || tag.Split != 0 || !tag.Address.IsZero() {
				t.Fatalf("new tag %+v", tag)
			}
			if !bytes.Contains(created.body, []byte(`"address":""`)) {
				t.Errorf("new tag %s: want an empty address, as bee shows it", created.body)
			}
			id := strconv.FormatUint(tag.Uid, 10)

			// Two chunks put under the tag, one of them twice: split 3,
			// seen 1, root set by Done.
			session, err := db.Upload(t.Context(), false, tag.Uid)
			if err != nil {
				t.Fatal(err)
			}
			a, b := testingc.GenerateTestRandomChunk(), testingc.GenerateTestRandomChunk()
			for _, ch := range []swarm.Chunk{a, b, a} {
				if err := session.Put(t.Context(), ch); err != nil {
					t.Fatal(err)
				}
			}
			if err := session.Done(a.Address()); err != nil {
				t.Fatal(err)
			}
			got := tagsDo(t, http.MethodGet, env+prefix+"/tags/"+id, nil, nil)
			if got.status != http.StatusOK || got.header.Get("Cache-Control") != "no-cache, private, max-age=0" {
				t.Fatalf("GET /tags/%s: %d %s (Cache-Control %q)", id, got.status, got.body, got.header.Get("Cache-Control"))
			}
			if g := decodeTag(t, got.body); g.Uid != tag.Uid || g.Split != 3 || g.Seen != 1 || !g.Address.Equal(a.Address()) || !g.StartedAt.Equal(tag.StartedAt) {
				t.Fatalf("GET /tags/%s = %+v, want split 3, seen 1, address %s", id, g, a.Address())
			}

			// PATCH sets the root, as bee's done-split.
			root := swarm.RandAddress(t)
			patched := tagsDo(t, http.MethodPatch, env+prefix+"/tags/"+id, strings.NewReader(`{"address":"`+root.String()+`"}`), nil)
			if patched.status != http.StatusOK || !sameJSON(patched.body, `{"code":200,"message":"ok"}`) {
				t.Fatalf("PATCH /tags/%s: %d %s", id, patched.status, patched.body)
			}
			if g := decodeTag(t, tagsDo(t, http.MethodGet, env+prefix+"/tags/"+id, nil, nil).body); !g.Address.Equal(root) || g.Split != 3 {
				t.Fatalf("after PATCH: %+v, want address %s, split 3", g, root)
			}

			// Listed; after skips it; limit 0 lists nothing.
			listed := tagsDo(t, http.MethodGet, env+prefix+"/tags", nil, nil)
			if listed.status != http.StatusOK || !containsID(listedIDs(t, listed.body), tag.Uid) {
				t.Fatalf("GET /tags: %d %s, want tag %d listed", listed.status, listed.body, tag.Uid)
			}
			if ids := listedIDs(t, tagsDo(t, http.MethodGet, env+prefix+"/tags?after="+id, nil, nil).body); containsID(ids, tag.Uid) {
				t.Errorf("GET /tags?after=%s listed it: %v", id, ids)
			}
			if ids := listedIDs(t, tagsDo(t, http.MethodGet, env+prefix+"/tags?limit=0&limit=x", nil, nil).body); len(ids) != 0 {
				t.Errorf("GET /tags?limit=0 listed %v", ids)
			}

			// Deleted: gone, and deleting it again answers as bee's store does.
			if d := tagsDo(t, http.MethodDelete, env+prefix+"/tags/"+id, nil, nil); d.status != http.StatusNoContent {
				t.Fatalf("DELETE /tags/%s: %d %s", id, d.status, d.body)
			}
			gone := tagsDo(t, http.MethodGet, env+prefix+"/tags/"+id, nil, nil)
			if gone.status != http.StatusNotFound || !sameJSON(gone.body, `{"code":404,"message":"tag not present"}`) {
				t.Fatalf("GET deleted tag: %d %s", gone.status, gone.body)
			}
			if d := tagsDo(t, http.MethodDelete, env+prefix+"/tags/"+id, nil, nil); d.status != http.StatusNoContent {
				t.Errorf("DELETE deleted tag: %d %s, want 204 as bee's store deletes a missing key", d.status, d.body)
			}
			patchGone := tagsDo(t, http.MethodPatch, env+prefix+"/tags/"+id, nil, nil)
			if patchGone.status != http.StatusNotFound {
				t.Errorf("PATCH deleted tag: %d %s, want 404", patchGone.status, patchGone.body)
			}
		})
	}
	if bee.method != "" {
		t.Fatalf("bee got %s %s", bee.method, bee.path)
	}
}

func containsID(ids []uint64, id uint64) bool {
	for _, i := range ids {
		if i == id {
			return true
		}
	}
	return false
}

// TestTagsErrors checks bee's status and message for each failure of the
// upload store and of the request body.
func TestTagsErrors(t *testing.T) {
	big := strings.Repeat("x", tagBodyLimit+1)
	tests := []struct {
		name         string
		set          func(*errUploads)
		method, path string
		body         io.Reader
		status       int
		message      string
	}{
		{"create", func(u *errUploads) { u.newErr = errors.New("x") }, http.MethodPost, "/tags", nil, 500, "cannot create tag"},
		{"get", func(u *errUploads) { u.sessionErr = errors.New("x") }, http.MethodGet, "/tags/1", nil, 500, "cannot get tag"},
		{"get missing", nil, http.MethodGet, "/tags/999", nil, 404, "tag not present"},
		{"delete", func(u *errUploads) { u.deleteErr = errors.New("x") }, http.MethodDelete, "/tags/1", nil, 500, "cannot get tag"},
		{"delete missing", func(u *errUploads) { u.deleteErr = fmt.Errorf("x: %w", storage.ErrNotFound) }, http.MethodDelete, "/tags/1", nil, 404, "tag not present"},
		{"list", func(u *errUploads) { u.listErr = errors.New("x") }, http.MethodGet, "/tags", nil, 500, "listing failed"},
		{"list canceled", func(u *errUploads) { u.listErr = context.Canceled }, http.MethodGet, "/tags", nil, 408, "listing canceled"},
		{"list timed out", func(u *errUploads) { u.listErr = context.DeadlineExceeded }, http.MethodGet, "/tags", nil, 503, "listing timed out"},
		{"patch json", nil, http.MethodPatch, "/tags/1", strings.NewReader("{"), 500, "error unmarshaling metadata"},
		{"patch address", nil, http.MethodPatch, "/tags/1", strings.NewReader(`{"address":"zz"}`), 500, "error unmarshaling metadata"},
		{"patch body too large", nil, http.MethodPatch, "/tags/1", io.MultiReader(strings.NewReader(big)), 413, "Request Entity Too Large"},
		{"patch missing", nil, http.MethodPatch, "/tags/999", nil, 404, "tag not present"},
		{"patch session", func(u *errUploads) { u.sessionErr = errors.New("x") }, http.MethodPatch, "/tags/1", nil, 500, "cannot get tag"},
		{"patch upload", func(u *errUploads) { u.uploadErr = errors.New("x") }, http.MethodPatch, "/tags/1", nil, 500, "cannot get tag"},
		{"patch done", func(u *errUploads) { u.doneErr = errors.New("x") }, http.MethodPatch, "/tags/1", nil, 500, "done split: failed"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			u := &errUploads{DB: newUploadStore(t)}
			if _, err := u.DB.NewSession(); err != nil { // tag 1
				t.Fatal(err)
			}
			if tc.set != nil {
				tc.set(u)
			}
			env, bee := tagsEnv(t, u)
			got := tagsDo(t, tc.method, env+tc.path, tc.body, nil)
			want := fmt.Sprintf(`{"code":%d,"message":%q}`, tc.status, tc.message)
			if got.status != tc.status || !sameJSON(got.body, want) {
				t.Fatalf("%s %s: %d %s, want %s", tc.method, tc.path, got.status, got.body, want)
			}
			if bee.method != "" {
				t.Fatalf("bee got %s %s", bee.method, bee.path)
			}
		})
	}
}

// TestTagsRouting checks that the tag requests the envelope doesn't serve
// itself reach bee unchanged, and that gzip is offered as bee does.
func TestTagsRouting(t *testing.T) {
	tests := []struct {
		name, method, path string
		header             map[string]string
		body               string
		noNode             bool
	}{
		{"head list", http.MethodHead, "/tags", nil, "", false},
		{"head tag", http.MethodHead, "/tags/1", nil, "", false},
		{"put tag", http.MethodPut, "/tags/1", nil, "", false},
		{"post tag", http.MethodPost, "/tags/1", nil, "", false},
		{"delete list", http.MethodDelete, "/tags", nil, "", false},
		{"zero id", http.MethodGet, "/tags/0", nil, "", false},
		{"negative id", http.MethodGet, "/tags/-1", nil, "", false},
		{"id not a number", http.MethodDelete, "/tags/abc", nil, "", false},
		{"id too large", http.MethodPatch, "/tags/18446744073709551616", nil, "", false},
		{"id with sign", http.MethodGet, "/tags/+1", nil, "", false},
		{"after empty", http.MethodGet, "/tags?after=", nil, "", false},
		{"after negative", http.MethodGet, "/tags?after=-1", nil, "", false},
		{"offset negative", http.MethodGet, "/tags?offset=-1", nil, "", false},
		{"limit not a number", http.MethodGet, "/tags?limit=x&limit=5", nil, "", false},
		{"post too large", http.MethodPost, "/tags", nil, strings.Repeat("x", tagBodyLimit+1), false},
		{"patch too large", http.MethodPatch, "/tags/1", nil, strings.Repeat("x", tagBodyLimit+1), false},
		{"no node", http.MethodGet, "/tags", nil, "", true},
		{"no node post", http.MethodPost, "/tags", nil, "", true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var u *errUploads
			if !tc.noNode {
				u = &errUploads{DB: newUploadStore(t)}
			}
			env, bee := tagsEnv(t, u)
			var body io.Reader
			if tc.body != "" {
				body = strings.NewReader(tc.body)
			}
			got := tagsDo(t, tc.method, env+tc.path, body, tc.header)
			if got.header.Get("X-From-Bee") != "yes" {
				t.Fatalf("answered by the envelope: %d %s", got.status, got.body)
			}
			p, _ := url.Parse(tc.path)
			if bee.method != tc.method || bee.path != p.Path || bee.query != p.RawQuery || bee.body != tc.body {
				t.Errorf("bee got %s %s?%s %q", bee.method, bee.path, bee.query, bee.body)
			}
		})
	}

	t.Run("gzip", func(t *testing.T) {
		env, _ := tagsEnv(t, &errUploads{DB: newUploadStore(t)})
		got := tagsDo(t, http.MethodPost, env+"/tags", nil, map[string]string{"Accept-Encoding": "gzip"})
		if got.status != http.StatusCreated || got.header.Get("Content-Encoding") != "gzip" {
			t.Fatalf("POST /tags with gzip: %d, Content-Encoding %q", got.status, got.header.Get("Content-Encoding"))
		}
	})
}

// TestTagsIntSize checks that offset and limit are parsed at the size of
// int, as bee parses them: a value past it goes to bee, which answers 400,
// instead of wrapping around (on 32-bit, 4294967297 would become 1).
func TestTagsIntSize(t *testing.T) {
	for _, q := range []string{"limit=4294967297", "offset=4294967297", "limit=9223372036854775808"} {
		t.Run(q, func(t *testing.T) {
			n, err := strconv.ParseInt(strings.SplitN(q, "=", 2)[1], 10, strconv.IntSize)
			fits := err == nil && n >= 0
			env, _ := tagsEnv(t, &errUploads{DB: newUploadStore(t)})
			got := tagsDo(t, http.MethodGet, env+"/tags?"+q, nil, nil)
			if fromBee := got.header.Get("X-From-Bee") == "yes"; fromBee == fits {
				t.Fatalf("%d-bit int: forwarded %t, want %t", strconv.IntSize, fromBee, !fits)
			}
		})
	}
}

// TestTagsDefaultLimit checks that GET /tags without a limit lists bee's
// default page of 100 tags.
func TestTagsDefaultLimit(t *testing.T) {
	u := &errUploads{DB: newUploadStore(t)}
	for range defaultTagsLimit + 1 {
		if _, err := u.NewSession(); err != nil {
			t.Fatal(err)
		}
	}
	env, _ := tagsEnv(t, u)
	got := tagsDo(t, http.MethodGet, env+"/tags", nil, nil)
	if got.status != http.StatusOK {
		t.Fatalf("status %d %s", got.status, got.body)
	}
	if n := len(listedIDs(t, got.body)); n != 100 {
		t.Fatalf("listed %d tags, want bee's default of 100", n)
	}
}
