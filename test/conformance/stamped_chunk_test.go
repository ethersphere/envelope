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

	"github.com/ethersphere/bee/v2/pkg/cac"
	"github.com/ethersphere/bee/v2/pkg/swarm"
)

// stampFor asks the node to sign a stamp for addr with the test batch
// (POST /envelope/{address}) and returns it serialized, as a client sends it
// in Swarm-Postage-Stamp.
func stampFor(t *testing.T, base string, addr swarm.Address) string {
	t.Helper()
	b := batch(t)
	resp := do(t, mustURL(t, base), request{
		method: http.MethodPost,
		path:   "/envelope/" + addr.String(),
		header: map[string]string{"Swarm-Postage-Batch-Id": b},
	})
	if resp.status != http.StatusCreated {
		t.Fatalf("POST /envelope: status %d, body %s", resp.status, resp.body)
	}
	var e struct {
		Index     string `json:"index"`
		Timestamp string `json:"timestamp"`
		Signature string `json:"signature"`
	}
	if err := json.Unmarshal([]byte(resp.body), &e); err != nil {
		t.Fatalf("POST /envelope: body %q: %v", resp.body, err)
	}
	return b + e.Index + e.Timestamp + e.Signature
}

// canPush skips the test unless the node can complete a direct upload: a full
// node (it stores what no peer takes) or a node with peers.
func canPush(t *testing.T, base string) {
	t.Helper()
	u := mustURL(t, base)
	var n struct {
		BeeMode string `json:"beeMode"`
	}
	if resp := do(t, u, request{path: "/node"}); resp.status != http.StatusOK || json.Unmarshal([]byte(resp.body), &n) != nil {
		t.Fatalf("GET /node: status %d, body %s", resp.status, resp.body)
	}
	if n.BeeMode == "full" {
		return
	}
	if connectedPeers(t, base) == 0 {
		t.Skipf("%s node without peers: a direct upload would wait for peers", n.BeeMode)
	}
}

// connectedPeers returns how many peers the node is connected to.
func connectedPeers(t *testing.T, base string) int {
	t.Helper()
	var topo struct {
		Connected int `json:"connected"`
	}
	if resp := do(t, mustURL(t, base), request{path: "/topology"}); resp.status != http.StatusOK || json.Unmarshal([]byte(resp.body), &topo) != nil {
		t.Fatalf("GET /topology: status %d, body %s", resp.status, resp.body)
	}
	return topo.Connected
}

// TestStampedChunkUpload checks POST /chunks with a stamp the client signed
// and no tag: a direct upload. The node must be able to push (see canPush).
func TestStampedChunkUpload(t *testing.T) {
	t.Parallel()
	base := target(t)
	canPush(t, base.String())

	ch, err := cac.New([]byte("conformance stamped chunk " + t.Name() + " " + base.Host))
	if err != nil {
		t.Fatal(err)
	}
	stamp := stampFor(t, base.String(), ch.Address())

	resp := do(t, base, request{
		method: http.MethodPost,
		path:   "/chunks",
		header: map[string]string{"Swarm-Postage-Stamp": stamp, "Content-Type": "application/octet-stream"},
		body:   string(ch.Data()),
	})
	if resp.status != http.StatusCreated {
		t.Fatalf("POST /chunks: status %d, body %s", resp.status, resp.body)
	}
	var r struct {
		Reference string `json:"reference"`
	}
	if err := json.Unmarshal([]byte(resp.body), &r); err != nil || r.Reference != ch.Address().String() {
		t.Fatalf("POST /chunks: body %s, want reference %s", resp.body, ch.Address())
	}
	wantHeader(t, resp, "Content-Type", "application/json; charset=utf-8")
	wantHeader(t, resp, "Access-Control-Expose-Headers", "Swarm-Tag")
	wantHeader(t, resp, "Swarm-Tag", "")

	got := do(t, base, request{path: "/chunks/" + r.Reference})
	if got.status != http.StatusOK || got.body != string(ch.Data()) {
		t.Fatalf("GET /chunks: status %d, %d bytes; want 200 and the uploaded chunk", got.status, len(got.body))
	}
}

// TestStampedChunkUploadErrors checks the answers to stamped uploads that
// fail before anything is pushed. They need no peers; the cases that use the
// test batch need BEE_BATCH_ID.
func TestStampedChunkUploadErrors(t *testing.T) {
	t.Parallel()
	base := target(t)

	ch, _ := cac.New([]byte("conformance stamped chunk errors"))
	other, _ := cac.New([]byte("conformance another chunk"))
	// A well-formed stamp of a batch no node knows.
	unknownStamp := strings.Repeat("ab", 32) + strings.Repeat("00", 16) + strings.Repeat("11", 65)

	tests := []struct {
		name        string
		stamp       func(t *testing.T) string
		body        []byte
		wantStatus  int
		wantMessage string
	}{
		{"unknown batch", func(*testing.T) string { return unknownStamp }, ch.Data(), http.StatusBadRequest, "invalid batch id"},
		{"unknown batch and short body", func(*testing.T) string { return unknownStamp }, []byte{1, 2, 3}, http.StatusBadRequest, "invalid batch id"},
		{"stamp not hex", func(*testing.T) string { return "zz" }, ch.Data(), http.StatusBadRequest, "invalid header params"},
		{"stamp too short", func(*testing.T) string { return "abcd" }, ch.Data(), http.StatusBadRequest, "Stamp deserialization failure"},
		{"stamp of another chunk", func(t *testing.T) string { t.Helper(); return stampFor(t, base.String(), other.Address()) }, ch.Data(), http.StatusBadRequest, "stamp signature is invalid"},
		{"short body", func(t *testing.T) string { t.Helper(); return stampFor(t, base.String(), ch.Address()) }, ch.Data()[:swarm.SpanSize-1], http.StatusBadRequest, "insufficient data length"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			resp := do(t, base, request{
				method: http.MethodPost,
				path:   "/chunks",
				header: map[string]string{"Swarm-Postage-Stamp": tc.stamp(t), "Content-Type": "application/octet-stream"},
				body:   string(tc.body),
			})
			var e apiError
			if err := json.Unmarshal([]byte(resp.body), &e); err != nil {
				t.Fatalf("status %d, body %q: %v", resp.status, resp.body, err)
			}
			if resp.status != tc.wantStatus || e.Code != tc.wantStatus || e.Message != tc.wantMessage {
				t.Fatalf("got %d %s, want %d %q", resp.status, resp.body, tc.wantStatus, tc.wantMessage)
			}
			wantHeader(t, resp, "Content-Type", "application/json; charset=utf-8")
		})
	}
}

// TestBatchChunkUpload checks POST /chunks with a batch ID and no tag: the
// node stamps the chunk with its own batch and pushes it directly. The node
// must be able to push (see canPush) and own BEE_BATCH_ID.
func TestBatchChunkUpload(t *testing.T) {
	t.Parallel()
	base := target(t)
	b := batch(t)
	canPush(t, base.String())

	ch, err := cac.New([]byte("conformance batch chunk " + t.Name() + " " + base.Host))
	if err != nil {
		t.Fatal(err)
	}
	// The second upload is the same chunk again: bee reuses its stamp index.
	for range 2 {
		resp := do(t, base, request{
			method: http.MethodPost,
			path:   "/chunks",
			header: map[string]string{"Swarm-Postage-Batch-Id": b, "Content-Type": "application/octet-stream"},
			body:   string(ch.Data()),
		})
		if resp.status != http.StatusCreated {
			t.Fatalf("POST /chunks: status %d, body %s", resp.status, resp.body)
		}
		var r struct {
			Reference string `json:"reference"`
		}
		if err := json.Unmarshal([]byte(resp.body), &r); err != nil || r.Reference != ch.Address().String() {
			t.Fatalf("POST /chunks: body %s, want reference %s", resp.body, ch.Address())
		}
		wantHeader(t, resp, "Content-Type", "application/json; charset=utf-8")
		wantHeader(t, resp, "Access-Control-Expose-Headers", "Swarm-Tag")
		wantHeader(t, resp, "Swarm-Tag", "")
	}

	got := do(t, base, request{path: "/chunks/" + ch.Address().String()})
	if got.status != http.StatusOK || got.body != string(ch.Data()) {
		t.Fatalf("GET /chunks: status %d, %d bytes; want 200 and the uploaded chunk", got.status, len(got.body))
	}
}

// TestBatchChunkUploadErrors checks the answers to batch-ID uploads that fail
// before anything is stamped or pushed. They need no peers and no batch.
func TestBatchChunkUploadErrors(t *testing.T) {
	t.Parallel()
	base := target(t)
	ch, _ := cac.New([]byte("conformance batch chunk errors"))

	tests := []struct {
		name        string
		batch       string
		wantStatus  int
		wantMessage string
	}{
		{"unknown batch", strings.Repeat("ab", 32), http.StatusNotFound, "batch with id not found"},
		{"short batch id", "abcd", http.StatusNotFound, "batch with id not found"},
		{"batch id not hex", "zz", http.StatusBadRequest, "invalid header params"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			resp := do(t, base, request{
				method: http.MethodPost,
				path:   "/chunks",
				header: map[string]string{"Swarm-Postage-Batch-Id": tc.batch, "Content-Type": "application/octet-stream"},
				body:   string(ch.Data()),
			})
			var e apiError
			if err := json.Unmarshal([]byte(resp.body), &e); err != nil {
				t.Fatalf("status %d, body %q: %v", resp.status, resp.body, err)
			}
			if resp.status != tc.wantStatus || e.Code != tc.wantStatus || e.Message != tc.wantMessage {
				t.Fatalf("got %d %s, want %d %q", resp.status, resp.body, tc.wantStatus, tc.wantMessage)
			}
			wantHeader(t, resp, "Content-Type", "application/json; charset=utf-8")
		})
	}
}
