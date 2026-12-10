// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

//go:build conformance

package conformance_test

import (
	"encoding/json"
	"net/http"
	"testing"
)

// missingAddrCID is missingAddr as a Swarm manifest CID (codec 0xfa,
// keccak-256 multihash), which bee resolves like a hex address
// (pkg/api/api.go, resolveNameOrAddress).
const missingAddrCID = "bah5acgzaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaq"

// apiError is the JSON body bee sends with error statuses.
type apiError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
	Reasons []struct {
		Field string `json:"field"`
	} `json:"reasons"`
}

// TestErrorResponses checks the status, content type and JSON error body for
// requests that fail before any data is fetched: invalid addresses, unknown
// routes and wrong methods.
func TestErrorResponses(t *testing.T) {
	t.Parallel()
	base := target(t)

	tests := []struct {
		name        string
		method      string
		path        string
		wantStatus  int
		wantMessage string
		wantReason  string // field named in reasons, if any
		wantAllow   string
	}{
		{"chunk address not hex", http.MethodGet, "/chunks/zz", http.StatusBadRequest, "invalid path params", "address", ""},
		{"chunk address too short", http.MethodGet, "/chunks/abcd", http.StatusBadRequest, "chunk address must be 32 bytes and not all zeros", "", ""},
		{"chunk address all zero", http.MethodGet, "/chunks/" + zeroAddr, http.StatusBadRequest, "chunk address must be 32 bytes and not all zeros", "", ""},
		{"bytes address not hex", http.MethodGet, "/bytes/zz", http.StatusBadRequest, "invalid path params", "address", ""},
		{"bzz address not hex", http.MethodGet, "/bzz/zz/", http.StatusBadRequest, "invalid path params", "address", ""},
		{"unknown route", http.MethodGet, "/nonexistent", http.StatusNotFound, "Not Found", "", ""},
		{"chunks without address", http.MethodGet, "/chunks/", http.StatusNotFound, "Not Found", "", ""},
		{"delete on a chunk", http.MethodDelete, "/chunks/" + missingAddr, http.StatusMethodNotAllowed, "Method Not Allowed", "", "GET, HEAD"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			resp := do(t, base, request{method: tc.method, path: tc.path})
			if resp.status != tc.wantStatus {
				t.Fatalf("status = %d, want %d; body %q", resp.status, tc.wantStatus, resp.body)
			}
			wantHeader(t, resp, "Content-Type", "application/json; charset=utf-8")
			if tc.wantAllow != "" {
				wantHeader(t, resp, "Allow", tc.wantAllow)
			}

			var got apiError
			if err := json.Unmarshal([]byte(resp.body), &got); err != nil {
				t.Fatalf("body is not a JSON error: %q", resp.body)
			}
			if got.Code != tc.wantStatus || got.Message != tc.wantMessage {
				t.Errorf("body = {code:%d message:%q}, want {code:%d message:%q}", got.Code, got.Message, tc.wantStatus, tc.wantMessage)
			}
			if tc.wantReason != "" && (len(got.Reasons) == 0 || got.Reasons[0].Field != tc.wantReason) {
				t.Errorf("reasons = %+v, want field %q", got.Reasons, tc.wantReason)
			}
		})
	}
}

// TestChunkAddressAsCID checks that GET /chunks accepts a CID as well as a hex
// address: bee resolves both to the same chunk, so both requests must get the
// same status (whatever the node can do with that chunk).
func TestChunkAddressAsCID(t *testing.T) {
	t.Parallel()
	base := target(t)

	hex := do(t, base, request{method: http.MethodGet, path: "/chunks/" + missingAddr})
	cid := do(t, base, request{method: http.MethodGet, path: "/chunks/" + missingAddrCID})
	if cid.status != hex.status {
		t.Fatalf("CID status = %d (body %q), want %d as for the hex address", cid.status, cid.body, hex.status)
	}
}
