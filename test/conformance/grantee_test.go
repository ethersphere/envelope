// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

//go:build conformance

package conformance_test

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"

	"github.com/ethersphere/bee/v2/pkg/crypto"
)

// granteeKeys returns n new compressed public keys in hex, as clients send
// them.
func granteeKeys(t *testing.T, n int) []string {
	t.Helper()
	keys := make([]string, n)
	for i := range keys {
		k, err := crypto.GenerateSecp256k1Key()
		if err != nil {
			t.Fatal(err)
		}
		keys[i] = hex.EncodeToString(crypto.EncodeSecp256k1PublicKey(&k.PublicKey))
	}
	return keys
}

// granteeRefs is bee's answer to a grantee list write.
type granteeRefs struct {
	Ref        string `json:"ref"`
	HistoryRef string `json:"historyref"`
}

// writeGrantees sends a grantee list write, deferred, and returns its
// references; the answer must have the status.
func writeGrantees(t *testing.T, method, path string, header map[string]string, body string, status int) granteeRefs {
	t.Helper()
	h := map[string]string{"Swarm-Postage-Batch-Id": batch(t), "Swarm-Deferred-Upload": "true"}
	for k, v := range header {
		h[k] = v
	}
	resp := do(t, target(t), request{method: method, path: path, header: h, body: body})
	var r granteeRefs
	if resp.status != status || json.Unmarshal([]byte(resp.body), &r) != nil || r.Ref == "" || r.HistoryRef == "" {
		t.Fatalf("%s %s: status %d, body %s; want %d with ref and historyref", method, path, resp.status, resp.body, status)
	}
	return r
}

// listGrantees returns the grantees of the list at ref.
func listGrantees(t *testing.T, ref string) []string {
	t.Helper()
	resp := do(t, target(t), request{path: "/grantee/" + ref})
	var list []string
	if resp.status != http.StatusOK || json.Unmarshal([]byte(resp.body), &list) != nil {
		t.Fatalf("GET /grantee: status %d, body %s; want 200 and a list", resp.status, resp.body)
	}
	return list
}

// TestGrantee checks the grantee list routes as bee answers them: POST
// creates a list with a new history (201), GET lists it, content published
// under that history reads back with the node's key, and PATCH adds and
// revokes (200) under a new history.
func TestGrantee(t *testing.T) {
	t.Parallel()
	base := target(t)
	keys := granteeKeys(t, 3)

	created := writeGrantees(t, http.MethodPost, "/grantee", nil, fmt.Sprintf(`{"grantees":[%q,%q]}`, keys[0], keys[1]), http.StatusCreated)
	if got := listGrantees(t, created.Ref); !slices.Equal(got, keys[:2]) {
		t.Fatalf("grantees %q, want %q", got, keys[:2])
	}

	data := "published for the grantees"
	ref, resp := upload(t, base.String(), "/bytes", map[string]string{"Swarm-Act": "true", "Swarm-Act-History-Address": created.HistoryRef}, data)
	wantHeader(t, resp, "Swarm-Act-History-Address", created.HistoryRef)
	act := map[string]string{"Swarm-Act-Publisher": nodePublicKey(t), "Swarm-Act-History-Address": created.HistoryRef}
	if got := do(t, base, request{path: "/bytes/" + ref, header: act}); got.status != http.StatusOK || got.body != data {
		t.Fatalf("GET /bytes under the grantee history: status %d, body %q; want 200, %q", got.status, got.body, data)
	}

	updated := writeGrantees(t, http.MethodPatch, "/grantee/"+created.Ref, map[string]string{"Swarm-Act-History-Address": created.HistoryRef},
		fmt.Sprintf(`{"add":[%q],"revoke":[%q]}`, keys[2], keys[0]), http.StatusOK)
	if updated.HistoryRef == created.HistoryRef {
		t.Error("PATCH kept the history, want a new one")
	}
	if got, want := listGrantees(t, updated.Ref), []string{keys[1], keys[2]}; !slices.Equal(got, want) {
		t.Fatalf("grantees after PATCH %q, want %q", got, want)
	}
}

// TestGranteeErrors checks bee's answers to grantee requests that fail.
func TestGranteeErrors(t *testing.T) {
	t.Parallel()
	keys := granteeKeys(t, 2)
	created := writeGrantees(t, http.MethodPost, "/grantee", nil, fmt.Sprintf(`{"grantees":[%q]}`, keys[0]), http.StatusCreated)
	write := func(extra ...string) map[string]string {
		h := map[string]string{"Swarm-Postage-Batch-Id": batch(t), "Swarm-Deferred-Upload": "true"}
		for i := 0; i+1 < len(extra); i += 2 {
			h[extra[i]] = extra[i+1]
		}
		return h
	}
	patch := write("Swarm-Act-History-Address", created.HistoryRef)
	unknownBatch := map[string]string{"Swarm-Postage-Batch-Id": strings.Repeat("cc", 32), "Swarm-Deferred-Upload": "false"}

	for _, tc := range []struct {
		name   string
		method string
		path   string
		header map[string]string
		body   string
		status int
		want   string
	}{
		{"create without a body", http.MethodPost, "/grantee", write(), "", http.StatusBadRequest, `{"code":400,"message":"could not validate request"}`},
		{"create: body not json", http.MethodPost, "/grantee", write(), "{", http.StatusInternalServerError, `{"code":500,"message":"error unmarshaling request body"}`},
		{"create: bad key", http.MethodPost, "/grantee", write(), `{"grantees":["02ab"]}`, http.StatusBadRequest, `{"code":400,"message":"invalid grantee list"}`},
		{"create: unknown batch", http.MethodPost, "/grantee", unknownBatch, `{"grantees":[]}`, http.StatusNotFound, `{"code":404,"message":"batch with id not found"}`},
		{"update: bad add key", http.MethodPatch, "/grantee/" + created.Ref, patch, `{"add":["zz"]}`, http.StatusBadRequest, `{"code":400,"message":"invalid add list"}`},
		{"update: revoke a key not in the list", http.MethodPatch, "/grantee/" + created.Ref, patch, fmt.Sprintf(`{"revoke":[%q]}`, keys[1]), http.StatusBadRequest, `{"code":400,"message":"revoked key not in grantee list"}`},
		{"update: only the publisher", http.MethodPatch, "/grantee/" + created.Ref, patch, fmt.Sprintf(`{"add":[%q]}`, nodePublicKey(t)), http.StatusBadRequest, `{"code":400,"message":"nothing to update: the publisher is not a grantee"}`},
		{"update: invalid list reference", http.MethodPatch, "/grantee/aabb", patch, `{}`, http.StatusBadRequest, `{"code":400,"message":"invalid grantee list reference"}`},
		{"list: invalid reference", http.MethodGet, "/grantee/aabb", nil, "", http.StatusBadRequest, `{"code":400,"message":"invalid grantee list reference"}`},
		{"list: unknown", http.MethodGet, "/grantee/" + strings.Repeat("ab", 64), nil, "", http.StatusNotFound, `{"code":404,"message":"granteelist not found"}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := do(t, target(t), request{method: tc.method, path: tc.path, header: tc.header, body: tc.body})
			if got.status != tc.status || strings.TrimSpace(got.body) != tc.want {
				t.Errorf("status %d, body %s; want %d, %s", got.status, got.body, tc.status, tc.want)
			}
		})
	}
}
