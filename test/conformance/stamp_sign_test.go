// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

//go:build conformance

package conformance_test

import (
	"bytes"
	"compress/gzip"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/ethersphere/bee/v2/pkg/postage"
	"github.com/ethersphere/bee/v2/pkg/swarm"
)

// signStamp sends POST /envelope/{address} with the batch ID header.
func signStamp(t *testing.T, address, batchID string, header map[string]string) response {
	t.Helper()
	h := map[string]string{"Swarm-Postage-Batch-Id": batchID}
	for k, v := range header {
		h[k] = v
	}
	return do(t, target(t), request{method: http.MethodPost, path: "/envelope/" + address, header: h})
}

// TestStampSign checks POST /envelope/{address}: the node signs a stamp for
// the address with the test batch and its own key, a valid stamp for the
// batch, and signing the same address again keeps its index. Needs
// BEE_BATCH_ID.
func TestStampSign(t *testing.T) {
	t.Parallel()
	base := target(t)
	b := batch(t)
	batchID, _ := hex.DecodeString(b)

	var addrs struct {
		Ethereum string `json:"ethereum"`
	}
	if resp := do(t, base, request{path: "/addresses"}); resp.status != http.StatusOK || json.Unmarshal([]byte(resp.body), &addrs) != nil {
		t.Fatalf("GET /addresses: status %d, body %s", resp.status, resp.body)
	}
	owner, err := hex.DecodeString(strings.TrimPrefix(addrs.Ethereum, "0x"))
	if err != nil {
		t.Fatalf("node ethereum address %q: %v", addrs.Ethereum, err)
	}
	var bt struct {
		Depth         uint8 `json:"depth"`
		BucketDepth   uint8 `json:"bucketDepth"`
		ImmutableFlag bool  `json:"immutableFlag"`
	}
	if resp := do(t, base, request{path: "/stamps/" + b}); resp.status != http.StatusOK || json.Unmarshal([]byte(resp.body), &bt) != nil {
		t.Fatalf("GET /stamps/%s: status %d, body %s", b, resp.status, resp.body)
	}

	// An address of this test and port, so runs don't share indexes.
	addr := swarm.NewAddress(bytesOf(t.Name() + " " + base.Host))
	var index string
	for i := range 2 {
		resp := signStamp(t, addr.String(), b, nil)
		if resp.status != http.StatusCreated {
			t.Fatalf("POST /envelope: status %d, body %s", resp.status, resp.body)
		}
		wantHeader(t, resp, "Content-Type", "application/json; charset=utf-8")
		var e struct {
			Issuer    string `json:"issuer"`
			Index     string `json:"index"`
			Timestamp string `json:"timestamp"`
			Signature string `json:"signature"`
		}
		if err := json.Unmarshal([]byte(resp.body), &e); err != nil {
			t.Fatalf("body %q: %v", resp.body, err)
		}
		if !strings.EqualFold(e.Issuer, addrs.Ethereum) {
			t.Fatalf("issuer = %s, want the node's %s", e.Issuer, addrs.Ethereum)
		}
		idx, err1 := hex.DecodeString(e.Index)
		ts, err2 := hex.DecodeString(e.Timestamp)
		sig, err3 := hex.DecodeString(e.Signature)
		if err1 != nil || err2 != nil || err3 != nil {
			t.Fatalf("body %s: fields not hex", resp.body)
		}
		stamp := postage.NewStamp(batchID, idx, ts, sig)
		if err := stamp.Valid(addr, owner, bt.Depth, bt.BucketDepth, bt.ImmutableFlag); err != nil {
			t.Fatalf("stamp %s not valid for %s: %v", resp.body, addr, err)
		}
		if i == 0 {
			index = e.Index
		} else if e.Index != index {
			t.Fatalf("index = %s on the second signing, want %s", e.Index, index)
		}
	}

	// Compressed for clients that accept gzip, as bee's API routes are.
	resp := signStamp(t, addr.String(), b, map[string]string{"Accept-Encoding": "gzip"})
	if resp.status != http.StatusCreated {
		t.Fatalf("POST /envelope with gzip: status %d", resp.status)
	}
	wantHeader(t, resp, "Content-Encoding", "gzip")
	zr, err := gzip.NewReader(bytes.NewReader([]byte(resp.body)))
	if err != nil {
		t.Fatalf("body is not gzip: %v", err)
	}
	if plain, err := io.ReadAll(zr); err != nil || !json.Valid(plain) {
		t.Fatalf("decompressed body %q is not JSON (%v)", plain, err)
	}
}

// bytesOf is a 32-byte value derived from s.
func bytesOf(s string) []byte {
	b := make([]byte, swarm.HashSize)
	copy(b, s)
	for i := swarm.HashSize; i < len(s); i++ {
		b[i%swarm.HashSize] ^= s[i]
	}
	return b
}

// TestStampSignErrors checks the answers to POST /envelope/{address} that
// sign nothing. They need no batch on the node.
func TestStampSignErrors(t *testing.T) {
	t.Parallel()
	addr := strings.Repeat("ab", 32)
	unknown := strings.Repeat("cd", 32)

	tests := []struct {
		name        string
		address     string
		header      map[string]string
		wantStatus  int
		wantMessage string
	}{
		{"unknown batch", addr, map[string]string{"Swarm-Postage-Batch-Id": unknown}, http.StatusNotFound, "batch with id not found"},
		{"short batch id", addr, map[string]string{"Swarm-Postage-Batch-Id": "abcd"}, http.StatusNotFound, "batch with id not found"},
		{"batch id not hex", addr, map[string]string{"Swarm-Postage-Batch-Id": "zz"}, http.StatusBadRequest, "invalid header params"},
		{"no batch id", addr, nil, http.StatusBadRequest, "invalid header params"},
		{"address not hex", "zz" + addr[2:], map[string]string{"Swarm-Postage-Batch-Id": unknown}, http.StatusBadRequest, "invalid path params"},
		{"ping", "ping", map[string]string{"Swarm-Postage-Batch-Id": unknown}, http.StatusBadRequest, "invalid path params"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			resp := do(t, target(t), request{method: http.MethodPost, path: "/envelope/" + tc.address, header: tc.header})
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
