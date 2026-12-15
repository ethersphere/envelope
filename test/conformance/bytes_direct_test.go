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

	"github.com/ethersphere/bee/v2/pkg/swarm"
)

// TestBytesDirectUpload checks POST /bytes with Swarm-Deferred-Upload: false:
// the node stamps every chunk with its batch and pushes it directly. The node
// must be able to push (see canPush) and own BEE_BATCH_ID.
func TestBytesDirectUpload(t *testing.T) {
	t.Parallel()
	base := target(t)
	b := batch(t)
	canPush(t, base.String())

	for _, tc := range []struct {
		name    string
		data    []byte
		encrypt bool
	}{
		{"one byte", []byte("conformance direct bytes " + base.Host), false},
		{"one chunk plus one", pattern(swarm.ChunkSize + 1), false},
		{"encrypted", pattern(2 * swarm.ChunkSize), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			header := map[string]string{
				"Swarm-Postage-Batch-Id": b,
				"Swarm-Deferred-Upload":  "false",
				"Content-Type":           "application/octet-stream",
			}
			if tc.encrypt {
				header["Swarm-Encrypt"] = "true"
			}
			resp := do(t, base, request{method: http.MethodPost, path: "/bytes", header: header, body: string(tc.data)})
			if resp.status != http.StatusCreated {
				t.Fatalf("POST /bytes: status %d, body %s", resp.status, resp.body)
			}
			var r struct {
				Reference string `json:"reference"`
			}
			if err := json.Unmarshal([]byte(resp.body), &r); err != nil {
				t.Fatalf("POST /bytes: body %q: %v", resp.body, err)
			}
			if tc.encrypt {
				if len(r.Reference) != 4*swarm.HashSize {
					t.Fatalf("POST /bytes: reference %s, want an encrypted one", r.Reference)
				}
			} else if want := bytesRef(t, tc.data); r.Reference != want {
				t.Fatalf("POST /bytes: reference %s, want %s", r.Reference, want)
			}
			wantHeader(t, resp, "Content-Type", "application/json; charset=utf-8")
			wantHeader(t, resp, "Access-Control-Expose-Headers", "Swarm-Tag")
			wantHeader(t, resp, "Swarm-Tag", "")

			got := do(t, base, request{path: "/bytes/" + r.Reference})
			if got.status != http.StatusOK || got.body != string(tc.data) {
				t.Fatalf("GET /bytes: status %d, %d bytes; want 200 and the %d uploaded", got.status, len(got.body), len(tc.data))
			}
		})
	}
}

// TestBytesDirectUploadErrors checks the answers to direct POST /bytes
// uploads that fail before anything is pushed. They need no peers and no
// batch.
func TestBytesDirectUploadErrors(t *testing.T) {
	t.Parallel()
	base := target(t)
	unknown := strings.Repeat("ab", 32)

	tests := []struct {
		name        string
		header      map[string]string
		wantStatus  int
		wantMessage string
	}{
		{"unknown batch", map[string]string{"Swarm-Postage-Batch-Id": unknown}, http.StatusNotFound, "batch with id not found"},
		{"short batch id", map[string]string{"Swarm-Postage-Batch-Id": "abcd"}, http.StatusNotFound, "batch with id not found"},
		{"unknown batch, encrypted", map[string]string{"Swarm-Postage-Batch-Id": unknown, "Swarm-Encrypt": "true"}, http.StatusNotFound, "batch with id not found"},
		{"unknown batch, level 4", map[string]string{"Swarm-Postage-Batch-Id": unknown, "Swarm-Redundancy-Level": "4"}, http.StatusNotFound, "batch with id not found"},
		{"batch id not hex", map[string]string{"Swarm-Postage-Batch-Id": "zz"}, http.StatusBadRequest, "invalid header params"},
		{"level too high", map[string]string{"Swarm-Postage-Batch-Id": unknown, "Swarm-Redundancy-Level": "5"}, http.StatusBadRequest, "invalid header params"},
		{"encrypt malformed", map[string]string{"Swarm-Postage-Batch-Id": unknown, "Swarm-Encrypt": "x"}, http.StatusBadRequest, "invalid header params"},
		{"pin malformed", map[string]string{"Swarm-Postage-Batch-Id": unknown, "Swarm-Pin": "x"}, http.StatusBadRequest, "invalid header params"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			header := map[string]string{"Swarm-Deferred-Upload": "false", "Content-Type": "application/octet-stream"}
			for k, v := range tc.header {
				header[k] = v
			}
			resp := do(t, base, request{method: http.MethodPost, path: "/bytes", header: header, body: "conformance direct bytes errors"})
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
