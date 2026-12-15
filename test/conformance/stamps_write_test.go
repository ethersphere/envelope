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

// TestBatchWriteErrors checks the answers to batch writes (buy, top up,
// dilute) that fail before any transaction is sent: the node's account has
// no BZZ, the batch is unknown, or the request is malformed. They need a
// node with a chain backend that has finished its postage sync. The writes
// run one at a time: a node allows one on-chain postage operation at once.
func TestBatchWriteErrors(t *testing.T) {
	base := target(t)
	unknown := strings.Repeat("ab", 32)

	tests := []struct {
		name, method, path string
		header             map[string]string
		wantStatus         int
		wantMessage        string
	}{
		{"buy without funds", http.MethodPost, "/stamps/1000000/20", nil, http.StatusBadRequest, "out of funds"},
		{"buy mutable with gas", http.MethodPost, "/stamps/1000000/20", map[string]string{"Immutable": "false", "Gas-Price": "1", "Gas-Limit": "300000"}, http.StatusBadRequest, "out of funds"},
		{"topup unknown batch", http.MethodPatch, "/stamps/topup/" + unknown + "/10", nil, http.StatusInternalServerError, "cannot topup batch"},
		{"dilute unknown batch", http.MethodPatch, "/stamps/dilute/" + unknown + "/21", nil, http.StatusInternalServerError, "cannot dilute batch"},
		{"buy depth too small", http.MethodPost, "/stamps/1000000/16", nil, http.StatusBadRequest, "invalid path params"},
		{"buy amount not a number", http.MethodPost, "/stamps/abc/20", nil, http.StatusBadRequest, "invalid path params"},
		{"buy immutable not a bool", http.MethodPost, "/stamps/1000000/20", map[string]string{"Immutable": "maybe"}, http.StatusBadRequest, "invalid header params"},
		{"buy gas price too high", http.MethodPost, "/stamps/1000000/20", map[string]string{"Gas-Price": "1000000000001"}, http.StatusBadRequest, "gas price out of range"},
		{"buy fee priority with gas price", http.MethodPost, "/stamps/1000000/20", map[string]string{"Fee-Priority": "market", "Gas-Price": "1"}, http.StatusBadRequest, "invalid header params"},
		{"topup batch id not hex", http.MethodPatch, "/stamps/topup/zz/10", nil, http.StatusBadRequest, "invalid path params"},
		{"dilute depth zero", http.MethodPatch, "/stamps/dilute/" + unknown + "/0", nil, http.StatusBadRequest, "invalid path params"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			resp := do(t, base, request{method: tc.method, path: tc.path, header: tc.header})
			var e apiError
			if err := json.Unmarshal([]byte(resp.body), &e); err != nil {
				t.Fatalf("status %d, body %q: %v", resp.status, resp.body, err)
			}
			if resp.status != tc.wantStatus || e.Code != tc.wantStatus || e.Message != tc.wantMessage {
				t.Fatalf("got %d %s, want %d %q", resp.status, resp.body, tc.wantStatus, tc.wantMessage)
			}
		})
	}
}
