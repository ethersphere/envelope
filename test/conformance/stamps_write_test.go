// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

//go:build conformance

package conformance_test

import (
	"encoding/json"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"
)

// envChainWrites, when set, says the node's chain has the real postage
// contract and the node's account has ETH and BZZ (run.sh with GETH), so
// batch writes can succeed.
const envChainWrites = "BEE_CHAIN_WRITES"

// TestBatchWriteErrors checks the answers to batch writes (buy, top up,
// dilute) that fail before any transaction is sent: the node's account has
// too little BZZ, the batch is unknown, or the request is malformed. They need a
// node with a chain backend that has finished its postage sync. The writes
// run one at a time: a node allows one on-chain postage operation at once.
func TestBatchWriteErrors(t *testing.T) {
	base := target(t)
	unknown := strings.Repeat("ab", 32)
	// More than any test node holds: run.sh funds it with 10^30 BZZ units,
	// and a batch costs the amount times 2^depth.
	tooMuch := "1" + strings.Repeat("0", 40)

	tests := []struct {
		name, method, path string
		header             map[string]string
		wantStatus         int
		wantMessage        string
	}{
		{"buy without funds", http.MethodPost, "/stamps/" + tooMuch + "/20", nil, http.StatusBadRequest, "out of funds"},
		{"buy mutable with gas", http.MethodPost, "/stamps/" + tooMuch + "/20", map[string]string{"Immutable": "false", "Gas-Price": "1", "Gas-Limit": "300000"}, http.StatusBadRequest, "out of funds"},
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

// TestBatchWrites buys a batch, tops it up and dilutes it, and checks that
// the node's chain listener brings each change into the stamp reads: the
// batch exists, then has the new depth. It needs the real postage contract
// and a funded node (BEE_CHAIN_WRITES, set by run.sh with GETH).
func TestBatchWrites(t *testing.T) {
	if os.Getenv(envChainWrites) == "" {
		t.Skipf("%s not set: buying a batch needs the postage contract and a funded node", envChainWrites)
	}
	base := target(t)

	var created struct {
		BatchID string `json:"batchID"`
		TxHash  string `json:"txHash"`
	}
	resp := do(t, base, request{method: http.MethodPost, path: "/stamps/1000/17?label=conformance", header: map[string]string{"Immutable": "false"}})
	if resp.status != http.StatusCreated {
		t.Fatalf("buy: status %d, body %s", resp.status, resp.body)
	}
	if err := json.Unmarshal([]byte(resp.body), &created); err != nil || len(created.BatchID) != 64 || len(created.TxHash) != 66 {
		t.Fatalf("buy: body %s (%v)", resp.body, err)
	}
	id := created.BatchID

	// stamp waits until the batch read satisfies ok.
	stamp := func(what string, ok func(s map[string]any) bool) {
		t.Helper()
		deadline := time.Now().Add(90 * time.Second)
		for {
			resp := do(t, base, request{method: http.MethodGet, path: "/stamps/" + id})
			var s map[string]any
			if resp.status == http.StatusOK && json.Unmarshal([]byte(resp.body), &s) == nil && ok(s) {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("%s: last GET /stamps/%s: status %d, body %s", what, id, resp.status, resp.body)
			}
			time.Sleep(time.Second)
		}
	}
	stamp("bought batch on chain", func(s map[string]any) bool {
		return s["exists"] == true && s["label"] == "conformance" && s["depth"] == float64(17) && s["immutableFlag"] == false
	})

	for _, w := range []struct{ name, path string }{
		{"top up", "/stamps/topup/" + id + "/100"},
		{"dilute", "/stamps/dilute/" + id + "/18"},
	} {
		resp := do(t, base, request{method: http.MethodPatch, path: w.path})
		var got struct {
			BatchID string `json:"batchID"`
			TxHash  string `json:"txHash"`
		}
		if resp.status != http.StatusAccepted || json.Unmarshal([]byte(resp.body), &got) != nil || got.BatchID != id || len(got.TxHash) != 66 {
			t.Fatalf("%s: status %d, body %s", w.name, resp.status, resp.body)
		}
	}
	stamp("diluted batch", func(s map[string]any) bool { return s["depth"] == float64(18) })
}
