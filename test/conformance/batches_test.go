// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

//go:build conformance

package conformance_test

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"
)

// batchFields are the fields bee gives for a batch in /batches, sorted.
var batchFields = []string{"batchID", "batchTTL", "bucketDepth", "depth", "immutable", "owner", "start", "value"}

// TestBatches checks GET /batches and GET /batches/{batch_id}: with
// BEE_BATCH_ID, the batch is listed with exactly bee's fields and the single
// batch route agrees.
func TestBatches(t *testing.T) {
	t.Parallel()
	base := target(t)
	b := batch(t)

	resp := do(t, base, request{path: "/batches"})
	var list struct {
		Batches []map[string]any `json:"batches"`
	}
	if resp.status != http.StatusOK || json.Unmarshal([]byte(resp.body), &list) != nil {
		t.Fatalf("GET /batches: status %d, body %s", resp.status, resp.body)
	}
	wantHeader(t, resp, "Content-Type", "application/json; charset=utf-8")
	var listed map[string]any
	for _, x := range list.Batches {
		if x["batchID"] == b {
			listed = x
		}
	}
	if listed == nil {
		t.Fatalf("GET /batches: batch %s not listed", b)
	}
	if got := keys(listed); strings.Join(got, ",") != strings.Join(batchFields, ",") {
		t.Fatalf("GET /batches: batch fields %v, want %v", got, batchFields)
	}

	resp = do(t, base, request{path: "/batches/" + b})
	var one map[string]any
	if resp.status != http.StatusOK || json.Unmarshal([]byte(resp.body), &one) != nil {
		t.Fatalf("GET /batches/%s: status %d, body %s", b, resp.status, resp.body)
	}
	for _, k := range []string{"batchID", "value", "start", "owner", "depth", "bucketDepth", "immutable"} {
		if one[k] != listed[k] {
			t.Fatalf("GET /batches/%s: %s = %v, listed as %v", b, k, one[k], listed[k])
		}
	}
}

// TestBatchesErrors checks the answers to /batches requests that find no
// batch. They need no batch on the node.
func TestBatchesErrors(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name, method, path string
		status             int
		message            string
	}{
		{"unknown batch", http.MethodGet, "/batches/" + strings.Repeat("cd", 32), http.StatusNotFound, "batch not found"},
		{"short batch id", http.MethodGet, "/batches/abcd", http.StatusBadRequest, "invalid path params"},
		{"batch id not hex", http.MethodGet, "/batches/zz", http.StatusBadRequest, "invalid path params"},
		{"wrong method", http.MethodPost, "/batches", http.StatusMethodNotAllowed, http.StatusText(http.StatusMethodNotAllowed)},
		{"unknown batch under /v1", http.MethodGet, "/v1/batches/" + strings.Repeat("cd", 32), http.StatusNotFound, "batch not found"},
		{"unknown stamp under /v1", http.MethodGet, "/v1/stamps/" + strings.Repeat("cd", 32), http.StatusNotFound, "issuer does not exist"},
		{"stamp signing, unknown batch, under /v1", http.MethodPost, "/v1/envelope/" + strings.Repeat("ab", 32), http.StatusBadRequest, "invalid header params"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			resp := do(t, target(t), request{method: tc.method, path: tc.path})
			var e apiError
			if err := json.Unmarshal([]byte(resp.body), &e); err != nil {
				t.Fatalf("status %d, body %q: %v", resp.status, resp.body, err)
			}
			if resp.status != tc.status || e.Code != tc.status || e.Message != tc.message {
				t.Fatalf("got %d %s, want %d %q", resp.status, resp.body, tc.status, tc.message)
			}
		})
	}
}

// TestStampLabel checks PATCH /stamps/{batch_id}: with BEE_BATCH_ID, the new
// label answers 200 and shows in GET /stamps/{batch_id}; the old label is put
// back at the end. Not parallel: TestStamps reads the label twice.
func TestStampLabel(t *testing.T) {
	base := target(t)
	b := batch(t)

	label := func() string {
		t.Helper()
		resp := do(t, base, request{path: "/stamps/" + b})
		var s struct {
			Label string `json:"label"`
		}
		if resp.status != http.StatusOK || json.Unmarshal([]byte(resp.body), &s) != nil {
			t.Fatalf("GET /stamps/%s: status %d, body %s", b, resp.status, resp.body)
		}
		return s.Label
	}
	patch := func(l string) {
		t.Helper()
		body, _ := json.Marshal(map[string]string{"label": l})
		resp := do(t, base, request{method: http.MethodPatch, path: "/stamps/" + b, header: map[string]string{"Content-Type": "application/json"}, body: string(body)})
		var e apiError
		if resp.status != http.StatusOK || json.Unmarshal([]byte(resp.body), &e) != nil || e.Code != http.StatusOK || e.Message != "OK" {
			t.Fatalf("PATCH /stamps/%s: status %d, body %s", b, resp.status, resp.body)
		}
		wantHeader(t, resp, "Content-Type", "application/json; charset=utf-8")
	}

	old := label()
	if old != "" {
		defer patch(old) // not t.Cleanup: the requests' context ends before it runs
	}
	want := "conformance label " + base.Host
	patch(want)
	if got := label(); got != want {
		t.Fatalf("label = %q after the update, want %q", got, want)
	}
}

// TestStampLabelErrors checks the answers to label updates that change
// nothing. They need no batch on the node.
func TestStampLabelErrors(t *testing.T) {
	t.Parallel()
	id := strings.Repeat("cd", 32)
	tests := []struct {
		name, path, body string
		status           int
		message          string
	}{
		{"unknown batch", "/stamps/" + id, `{"label":"x"}`, http.StatusNotFound, "issuer does not exist"},
		{"not json", "/stamps/" + id, `{label`, http.StatusBadRequest, "invalid request body"},
		{"empty body", "/stamps/" + id, ``, http.StatusBadRequest, "invalid request body"},
		{"blank label", "/stamps/" + id, `{"label":" "}`, http.StatusBadRequest, "label is required"},
		{"short batch id", "/stamps/abcd", `{"label":"x"}`, http.StatusBadRequest, "invalid path params"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			resp := do(t, target(t), request{method: http.MethodPatch, path: tc.path, header: map[string]string{"Content-Type": "application/json"}, body: tc.body})
			var e apiError
			if err := json.Unmarshal([]byte(resp.body), &e); err != nil {
				t.Fatalf("status %d, body %q: %v", resp.status, resp.body, err)
			}
			if resp.status != tc.status || e.Code != tc.status || e.Message != tc.message {
				t.Fatalf("got %d %s, want %d %q", resp.status, resp.body, tc.status, tc.message)
			}
		})
	}
}
