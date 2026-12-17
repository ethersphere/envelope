// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

//go:build conformance

package conformance_test

import (
	"crypto/rand"
	"encoding/hex"
	"net/http"
	"testing"
	"time"
)

// randomHex returns n random bytes in hex.
func randomHex(t *testing.T, n int) string {
	t.Helper()
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		t.Fatal(err)
	}
	return hex.EncodeToString(b)
}

// TestPSSSend checks POST /pss/send/{topic}/{targets} with the node's batch.
// With peers: 201 once the message is pushed. Without, bee fails at once
// with 500 "pss send failed" (no peer to push to, or, on a full node, the
// startup warmup that never ends without peers); it doesn't wait for peers
// as uploads do.
func TestPSSSend(t *testing.T) {
	t.Parallel()
	base := target(t)
	header := map[string]string{"Swarm-Postage-Batch-Id": batch(t)}

	if connectedPeers(t, base.String()) > 0 {
		resp := do(t, base, request{method: http.MethodPost, path: "/pss/send/conformance/ab", header: header, body: "hello"})
		wantStatusMessage(t, resp, http.StatusCreated, "Created")
		return
	}
	start := time.Now()
	resp := do(t, base, request{method: http.MethodPost, path: "/pss/send/conformance/ab", header: header, body: "hello"})
	wantStatusMessage(t, resp, http.StatusInternalServerError, "pss send failed")
	if d := time.Since(start); d > 10*time.Second {
		t.Fatalf("answered after %s: a send without peers fails at once", d)
	}
}

// TestPSSSendErrors checks POST /pss/send answers to requests bee refuses
// before it sends anything: a missing, malformed or unknown batch, and
// malformed targets or recipient.
func TestPSSSendErrors(t *testing.T) {
	t.Parallel()
	base := target(t)
	unknown := map[string]string{"Swarm-Postage-Batch-Id": randomHex(t, 32)}

	for _, tc := range []struct {
		name    string
		path    string
		header  map[string]string
		message string
	}{
		{"no batch", "/pss/send/conformance/ab", nil, "invalid header params"},
		{"batch not hex", "/pss/send/conformance/ab", map[string]string{"Swarm-Postage-Batch-Id": "xyz"}, "invalid header params"},
		{"unknown batch", "/pss/send/conformance/ab", unknown, "batch not found"},
		{"target not hex", "/pss/send/conformance/xyz", unknown, "invalid path params"},
		{"target too long", "/pss/send/conformance/abcdef01", unknown, "invalid path params"},
		{"recipient not hex", "/pss/send/conformance/ab?recipient=xyz", unknown, "invalid query params"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			resp := do(t, base, request{method: http.MethodPost, path: tc.path, header: tc.header, body: "hello"})
			wantStatusMessage(t, resp, http.StatusBadRequest, tc.message)
		})
	}
}

// TestGSOCSubscribe checks GET /gsoc/subscribe/{address}: a WebSocket
// upgrade for a valid address (101), with the subscription options as
// headers or query; malformed ones are refused before the upgrade (400). A
// GSOC message reaches a subscriber only when a peer pushes the chunk to the
// node, so delivery is not tested here.
func TestGSOCSubscribe(t *testing.T) {
	t.Parallel()
	base := target(t)
	addr := randomHex(t, 32)

	for _, path := range []string{
		"/gsoc/subscribe/" + addr,
		"/gsoc/subscribe/" + addr + "?swarm-soc-fields=identifier,payload&swarm-cache-wrapped-chunk=true",
	} {
		if got := upgradeStatus(t, base.Host, path, ""); got != http.StatusSwitchingProtocols {
			t.Errorf("upgrade %s: status %d, want 101", path, got)
		}
	}

	for _, tc := range []struct {
		name    string
		req     request
		message string
	}{
		{"address not hex", request{path: "/gsoc/subscribe/xyz"}, "invalid path params"},
		{"cache flag not a bool", request{path: "/gsoc/subscribe/" + addr + "?swarm-cache-wrapped-chunk=maybe"}, "invalid query params"},
		{"cache header not a bool", request{path: "/gsoc/subscribe/" + addr, header: map[string]string{"Swarm-Cache-Wrapped-Chunk": "maybe"}}, "invalid header params"},
		{"unknown soc field", request{path: "/gsoc/subscribe/" + addr + "?swarm-soc-fields=bogus"}, "invalid soc fields"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			wantStatusMessage(t, do(t, base, tc.req), http.StatusBadRequest, tc.message)
		})
	}
}
