// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package envapi

import (
	"bytes"
	"crypto/ecdsa"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"testing"

	"github.com/ethersphere/bee/v2/pkg/accesscontrol"
	"github.com/ethersphere/bee/v2/pkg/crypto"
	"github.com/ethersphere/bee/v2/pkg/node"
	"github.com/ethersphere/bee/v2/pkg/storer"
	"github.com/ethersphere/bee/v2/pkg/swarm"
	"github.com/ethersphere/envelope/pkg/file/loadsave"
	"github.com/ethersphere/envelope/pkg/file/redundancy"
)

// granteeEnv starts the envelope with the node's stamping state, a node
// service, access control and, if not nil, an upload store, in front of a
// fake bee.
func granteeEnv(t *testing.T, st *stampingEnv, chunks node.Chunks, access *node.AccessControl, uploads *storer.DB) (string, *fakeBee) {
	t.Helper()
	return granteeEnvResolver(t, st, chunks, access, uploads, nil)
}

func granteeEnvResolver(t *testing.T, st *stampingEnv, chunks node.Chunks, access *node.AccessControl, uploads *storer.DB, res nameResolver) (string, *fakeBee) {
	t.Helper()
	bee := &fakeBee{}
	beeSrv := httptest.NewServer(bee)
	t.Cleanup(beeSrv.Close)
	beeURL, _ := url.Parse(beeSrv.URL)
	api := &Api{beeURL: beeURL, stamping: st.stamping, chunks: chunks, access: access, resolver: res}
	if uploads != nil {
		api.uploads = uploads
	}
	env := httptest.NewServer(api.newRouter())
	t.Cleanup(env.Close)
	return env.URL, bee
}

// granteeDo sends a request with body (none if nil) and the headers.
func granteeDo(t *testing.T, method, url string, header map[string]string, body []byte) (int, http.Header, []byte) {
	t.Helper()
	var r io.Reader = http.NoBody
	if body != nil {
		r = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(t.Context(), method, url, r)
	if err != nil {
		t.Fatal(err)
	}
	for k, v := range header {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, url, err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, resp.Header, b
}

// newKeys returns n new keys and their hex public keys, as clients send
// them.
func newKeys(t *testing.T, n int) ([]*ecdsa.PrivateKey, []string) {
	t.Helper()
	keys := make([]*ecdsa.PrivateKey, n)
	hexes := make([]string, n)
	for i := range keys {
		k, err := crypto.GenerateSecp256k1Key()
		if err != nil {
			t.Fatal(err)
		}
		keys[i], hexes[i] = k, publisherHex(&k.PublicKey)
	}
	return keys, hexes
}

// granteeWriteOK sends a grantee list write and returns the response, which
// must have the status.
func granteeWriteOK(t *testing.T, method, url string, header map[string]string, body any, status int) granteeResponse {
	t.Helper()
	b, _ := json.Marshal(body)
	got, _, resp := granteeDo(t, method, url, header, b)
	var r granteeResponse
	if got != status || json.Unmarshal(resp, &r) != nil || r.Reference.IsZero() || r.HistoryReference.IsZero() {
		t.Fatalf("%s: got %d %s, want %d with ref and historyref", method, got, resp, status)
	}
	return r
}

// granteeList lists the grantees of the list at ref.
func granteeList(t *testing.T, env string, ref swarm.Address) []string {
	t.Helper()
	status, _, body := granteeDo(t, http.MethodGet, env+"/grantee/"+ref.String(), nil, nil)
	var list []string
	if status != http.StatusOK || json.Unmarshal(body, &list) != nil {
		t.Fatalf("GET /grantee: got %d %s, want 200 and a list", status, body)
	}
	return list
}

// canRead reports whether grantee can decrypt ref, published by the node
// under history.
func canRead(t *testing.T, chunks *memChunks, grantee *ecdsa.PrivateKey, publisher *ecdsa.PublicKey, ref, history swarm.Address) bool {
	t.Helper()
	ctrl := accesscontrol.NewController(accesscontrol.NewLogic(accesscontrol.NewDefaultSession(grantee)))
	ls := loadsave.NewReadonly(chunks, discardPutter{}, redundancy.DefaultDownloadLevel)
	_, err := ctrl.DownloadHandler(t.Context(), ls, ref, publisher, history, accesscontrol.LatestTimestamp)
	return err == nil
}

// TestGranteeInProcess checks that the grantee list routes are served
// in-process as bee serves them: POST creates the node's list with a new
// history (201), GET lists it, the grantees can read what the node publishes
// under that history; PATCH adds and revokes (200) under a new history, and
// a revoked grantee can't read what is published after it.
func TestGranteeInProcess(t *testing.T) {
	e := newStampingEnv(t, usableBatch())
	chunks := newMemChunks()
	access, _ := newAccess(t)
	env, bee := granteeEnv(t, e, chunks, access, nil)
	keys, hexes := newKeys(t, 3)
	write := directUpload(e.batch.id)

	created := granteeWriteOK(t, http.MethodPost, env+"/grantee", write, map[string]any{"grantees": hexes[:2]}, http.StatusCreated)
	if got := granteeList(t, env, created.Reference); !slices.Equal(got, hexes[:2]) {
		t.Fatalf("grantees %q, want %q", got, hexes[:2])
	}
	pushes := chunks.pushes
	if pushes == 0 {
		t.Fatal("no chunks pushed for the new list")
	}
	ref, _, _ := actUpload(t, env, e.batch.id, []byte("for the grantees"), "Swarm-Act-History-Address", created.HistoryReference.String())
	for i, k := range keys[:2] {
		if !canRead(t, chunks, k, access.Publisher, ref, created.HistoryReference) {
			t.Errorf("grantee %d can't read under the new history", i)
		}
	}
	if canRead(t, chunks, keys[2], access.Publisher, ref, created.HistoryReference) {
		t.Error("a key not in the list reads under the history")
	}

	patch := directUpload(e.batch.id, "Swarm-Act-History-Address", created.HistoryReference.String())
	updated := granteeWriteOK(t, http.MethodPatch, env+"/grantee/"+created.Reference.String(), patch,
		map[string]any{"add": hexes[2:], "revoke": hexes[:1]}, http.StatusOK)
	if updated.HistoryReference.Equal(created.HistoryReference) {
		t.Error("PATCH kept the history, want a new one")
	}
	if got, want := granteeList(t, env, updated.Reference), []string{hexes[1], hexes[2]}; !slices.Equal(got, want) {
		t.Fatalf("grantees after PATCH %q, want %q", got, want)
	}
	ref2, _, _ := actUpload(t, env, e.batch.id, []byte("after the revoke"), "Swarm-Act-History-Address", updated.HistoryReference.String())
	if canRead(t, chunks, keys[0], access.Publisher, ref2, updated.HistoryReference) {
		t.Error("the revoked grantee reads what is published after the revoke")
	}
	for _, k := range keys[1:] {
		if !canRead(t, chunks, k, access.Publisher, ref2, updated.HistoryReference) {
			t.Error("a grantee can't read after the PATCH")
		}
	}
	if bee.method != "" {
		t.Errorf("bee got %s %s, want everything in-process", bee.method, bee.path)
	}
}

// TestGranteeStored checks that a deferred POST /grantee stores the list,
// history and access control trie in the node's upload store under a new
// tag, which names the trie as bee's tag does, and pushes nothing; the list
// reads back from the store.
func TestGranteeStored(t *testing.T) {
	e := newStampingEnv(t, usableBatch())
	db := newUploadStore(t)
	chunks := newMemChunks()
	access, _ := newAccess(t)
	env, bee := granteeEnv(t, e, chunks, access, db)
	_, hexes := newKeys(t, 1)

	header := map[string]string{"Swarm-Postage-Batch-Id": hex.EncodeToString(e.batch.id)}
	created := granteeWriteOK(t, http.MethodPost, env+"/grantee", header, map[string]any{"grantees": hexes}, http.StatusCreated)
	if chunks.pushes != 0 {
		t.Errorf("%d chunks pushed, want them stored", chunks.pushes)
	}
	tags, err := db.ListSessions(t.Context(), 0, 0, 10)
	if err != nil || len(tags) != 1 {
		t.Fatalf("tags %v (err %v), want the one the write made", tags, err)
	}
	ls := loadsave.NewReadonly(db.ChunkStore(), discardPutter{}, redundancy.DefaultDownloadLevel)
	h, err := accesscontrol.NewHistoryReference(ls, created.HistoryReference)
	if err != nil {
		t.Fatal(err)
	}
	entry, err := h.Lookup(t.Context(), accesscontrol.LatestTimestamp)
	if err != nil {
		t.Fatal(err)
	}
	if !tags[0].Address.Equal(entry.Reference()) || tags[0].Split == 0 {
		t.Errorf("tag address %s split %d, want the trie %s and the chunks counted", tags[0].Address, tags[0].Split, entry.Reference())
	}
	got, err := access.Get(t.Context(), ls, access.Publisher, created.Reference)
	if err != nil || len(got) != 1 || publisherHex(got[0]) != hexes[0] {
		t.Errorf("list in the store %v (err %v), want %q", got, err, hexes)
	}
	if bee.method != "" {
		t.Errorf("bee got %s %s, want everything in-process", bee.method, bee.path)
	}
}

// TestGranteeErrors checks bee's status and message for grantee requests
// that fail.
func TestGranteeErrors(t *testing.T) {
	e := newStampingEnv(t, usableBatch())
	chunks := newMemChunks()
	access, _ := newAccess(t)
	env, bee := granteeEnv(t, e, chunks, access, nil)
	_, hexes := newKeys(t, 2)
	write := directUpload(e.batch.id)
	created := granteeWriteOK(t, http.MethodPost, env+"/grantee", write, map[string]any{"grantees": hexes[:1]}, http.StatusCreated)
	list := env + "/grantee/" + created.Reference.String()
	patch := directUpload(e.batch.id, "Swarm-Act-History-Address", created.HistoryReference.String())
	unknownBatch := directUpload(bytes.Repeat([]byte{0xcc}, 32))

	tests := []struct {
		name   string
		method string
		url    string
		header map[string]string
		body   string
		status int
		msg    string
	}{
		{"create: body not json", http.MethodPost, env + "/grantee", write, "{", http.StatusInternalServerError, "error unmarshaling request body"},
		{"create: bad key", http.MethodPost, env + "/grantee", write, `{"grantees":["02ab"]}`, http.StatusBadRequest, "invalid grantee list"},
		{"create: unknown batch", http.MethodPost, env + "/grantee", unknownBatch, `{"grantees":[]}`, http.StatusNotFound, "batch with id not found"},
		{"update: body not json", http.MethodPatch, list, patch, "[", http.StatusInternalServerError, "error unmarshaling request body"},
		{"update: bad add key", http.MethodPatch, list, patch, `{"add":["zz"]}`, http.StatusBadRequest, "invalid add list"},
		{"update: bad revoke key", http.MethodPatch, list, patch, `{"revoke":["02ab"]}`, http.StatusBadRequest, "invalid revoke list"},
		{"update: revoke a key not in the list", http.MethodPatch, list, patch, fmt.Sprintf(`{"revoke":[%q]}`, hexes[1]), http.StatusBadRequest, "revoked key not in grantee list"},
		{"update: only the publisher", http.MethodPatch, list, patch, fmt.Sprintf(`{"add":[%q]}`, publisherHex(access.Publisher)), http.StatusBadRequest, "nothing to update: the publisher is not a grantee"},
		{"update: invalid list reference", http.MethodPatch, env + "/grantee/aabb", patch, `{}`, http.StatusBadRequest, "invalid grantee list reference"},
		{"update: unknown batch", http.MethodPatch, list, map[string]string{"Swarm-Postage-Batch-Id": strings.Repeat("cc", 32), "Swarm-Deferred-Upload": "false", "Swarm-Act-History-Address": created.HistoryReference.String()}, `{}`, http.StatusNotFound, "batch with id not found"},
		{"list: invalid reference", http.MethodGet, env + "/grantee/aabb", nil, "", http.StatusBadRequest, "invalid grantee list reference"},
		{"list: unknown", http.MethodGet, env + "/grantee/" + strings.Repeat("ab", 64), nil, "", http.StatusNotFound, "granteelist not found"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var body []byte
			if tc.method != http.MethodGet {
				body = []byte(tc.body)
			}
			status, _, got := granteeDo(t, tc.method, tc.url, tc.header, body)
			if want := fmt.Sprintf(`{"code":%d,"message":%q}`, tc.status, tc.msg); status != tc.status || strings.TrimSpace(string(got)) != want {
				t.Errorf("got %d %s, want %s", status, got, want)
			}
		})
	}
	if bee.method != "" {
		t.Errorf("bee got %s %s, want everything in-process", bee.method, bee.path)
	}
}

// TestGranteeRouting checks which grantee requests go to bee.
func TestGranteeRouting(t *testing.T) {
	e := newStampingEnv(t, usableBatch())
	access, _ := newAccess(t)
	batch := hex.EncodeToString(e.batch.id)
	ref := strings.Repeat("ab", 32)
	direct := func(extra ...string) map[string]string { return directUpload(e.batch.id, extra...) }
	tests := []struct {
		name     string
		method   string
		path     string
		header   map[string]string
		noBody   bool
		noAccess bool
		noStore  bool
	}{
		{name: "create without access control", method: http.MethodPost, path: "/grantee", header: direct(), noAccess: true},
		{name: "create without a body", method: http.MethodPost, path: "/grantee", header: direct(), noBody: true},
		{name: "create without a batch", method: http.MethodPost, path: "/grantee", header: map[string]string{"Swarm-Deferred-Upload": "false"}},
		{name: "create with a bad batch", method: http.MethodPost, path: "/grantee", header: map[string]string{"Swarm-Postage-Batch-Id": "zz"}},
		{name: "create with a bad tag", method: http.MethodPost, path: "/grantee", header: direct("Swarm-Tag", "x")},
		{name: "create with a bad pin", method: http.MethodPost, path: "/grantee", header: direct("Swarm-Pin", "x")},
		{name: "create with a bad deferred", method: http.MethodPost, path: "/grantee", header: direct("Swarm-Deferred-Upload", "x")},
		{name: "create with a bad history", method: http.MethodPost, path: "/grantee", header: direct("Swarm-Act-History-Address", "zz")},
		{name: "create with a bad level", method: http.MethodPost, path: "/grantee", header: direct("Swarm-Redundancy-Level", "5")},
		{name: "deferred create without an upload store", method: http.MethodPost, path: "/grantee", header: map[string]string{"Swarm-Postage-Batch-Id": batch}, noStore: true},
		{name: "update without a history", method: http.MethodPatch, path: "/grantee/" + ref, header: direct()},
		{name: "update of a name without a resolver", method: http.MethodPatch, path: "/grantee/swarm.eth", header: direct("Swarm-Act-History-Address", ref)},
		{name: "list without access control", method: http.MethodGet, path: "/grantee/" + ref, noAccess: true},
		{name: "list with the cache off", method: http.MethodGet, path: "/grantee/" + ref, header: map[string]string{"Swarm-Cache": "false"}},
		{name: "list with a bad level", method: http.MethodGet, path: "/grantee/" + ref, header: map[string]string{"Swarm-Redundancy-Level": "x"}},
		{name: "list of a name without a resolver", method: http.MethodGet, path: "/grantee/swarm.eth"},
		{name: "other method", method: http.MethodDelete, path: "/grantee/" + ref},
		// The mux sends HEAD to the GET pattern; with a body and a batch it
		// must not be taken for a create.
		{name: "head with a body", method: http.MethodHead, path: "/grantee/" + ref, header: direct()},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			a := access
			if tc.noAccess {
				a = nil
			}
			var db *storer.DB
			if !tc.noStore {
				db = newUploadStore(t)
			}
			env, bee := granteeEnv(t, e, newMemChunks(), a, db)
			var body []byte
			if !tc.noBody && tc.method != http.MethodGet {
				body = []byte(`{}`)
			}
			status, _, _ := granteeDo(t, tc.method, env+tc.path, tc.header, body)
			if bee.method != tc.method || bee.path != tc.path {
				t.Errorf("status %d, bee got %q %q, want %s %s", status, bee.method, bee.path, tc.method, tc.path)
			}
		})
	}
}

// TestGranteeNames checks that GET and PATCH /grantee/{address} with an ENS
// name are served in-process at the list the name resolves to, as bee
// resolves it. A PATCH bee would refuse for its headers costs no lookup.
func TestGranteeNames(t *testing.T) {
	e := newStampingEnv(t, usableBatch())
	chunks := newMemChunks()
	access, _ := newAccess(t)
	_, hexes := newKeys(t, 3)
	write := directUpload(e.batch.id)

	envCreate, bee := granteeEnv(t, e, chunks, access, nil)
	created := granteeWriteOK(t, http.MethodPost, envCreate+"/grantee", write, map[string]any{"grantees": hexes[:2]}, http.StatusCreated)
	if bee.method != "" {
		t.Fatalf("create went to bee: %s %s", bee.method, bee.path)
	}

	res := &fakeResolver{names: map[string]swarm.Address{"list.eth": created.Reference}}
	env, bee := granteeEnvResolver(t, e, chunks, access, nil, res)
	status, _, body := granteeDo(t, http.MethodGet, env+"/grantee/list.eth", nil, nil)
	var got []string
	if status != http.StatusOK || json.Unmarshal(body, &got) != nil || !slices.Equal(got, hexes[:2]) {
		t.Fatalf("GET /grantee/list.eth: %d %s, want the list", status, body)
	}
	if bee.method != "" {
		t.Fatalf("GET by name went to bee: %s %s", bee.method, bee.path)
	}

	patch := directUpload(e.batch.id, "Swarm-Act-History-Address", created.HistoryReference.String())
	updated := granteeWriteOK(t, http.MethodPatch, env+"/grantee/list.eth", patch,
		map[string]any{"add": hexes[2:], "revoke": hexes[:1]}, http.StatusOK)
	if bee.method != "" {
		t.Fatalf("PATCH by name went to bee: %s %s", bee.method, bee.path)
	}
	if got, want := granteeList(t, env, updated.Reference), []string{hexes[1], hexes[2]}; !slices.Equal(got, want) {
		t.Fatalf("grantees after PATCH by name %q, want %q", got, want)
	}

	lookups := res.lookups()
	status, _, _ = granteeDo(t, http.MethodPatch, env+"/grantee/list.eth", write, []byte(`{}`))
	if bee.method != http.MethodPatch || bee.path != "/grantee/list.eth" {
		t.Fatalf("PATCH without a history: status %d, bee got %q %q, want bee", status, bee.method, bee.path)
	}
	if res.lookups() != lookups {
		t.Fatalf("%d lookups after a PATCH bee would refuse, want %d", res.lookups(), lookups)
	}
}
