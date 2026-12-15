// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package envapi

import (
	"bytes"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	beeapi "github.com/ethersphere/bee/v2/pkg/api"
	"github.com/ethersphere/bee/v2/pkg/node"
	"github.com/ethersphere/bee/v2/pkg/swarm"
)

// FuzzInProcessStampSign feeds POST /envelope/{address} requests to
// inProcessStampSign, which reads the path and the batch ID header before bee
// sees them. When it takes a request, the address and batch ID must be the
// 32 bytes the client sent, in hex; otherwise bee gets it.
func FuzzInProcessStampSign(f *testing.F) {
	addr := strings.Repeat("ab", 32)
	batch := strings.Repeat("cd", 32)

	// address, batch ID, send batch ID
	f.Add(addr, batch, true)                  // taken
	f.Add(strings.ToUpper(addr), batch, true) // upper-case hex: taken
	f.Add(addr, batch, false)                 // no batch ID
	f.Add(addr, "", true)                     // empty batch ID
	f.Add(addr, batch[2:], true)              // batch ID one byte short
	f.Add(addr, batch+"00", true)             // batch ID one byte long
	f.Add(addr, batch[1:], true)              // odd length
	f.Add(addr, "0x"+batch[2:], true)         // 0x prefix
	f.Add(addr[2:], batch, true)              // address one byte short
	f.Add(addr+"00", batch, true)             // address one byte long
	f.Add("ping", batch, true)                // the ping route
	f.Add("", batch, true)                    // no address

	api := &Api{stamping: &node.Stamping{}}
	f.Fuzz(func(t *testing.T, address, batchHeader string, sendBatch bool) {
		if !isValidHeaderValue(batchHeader) {
			return
		}
		r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/envelope/x", nil)
		r.SetPathValue("address", address)
		if sendBatch {
			r.Header.Set(beeapi.SwarmPostageBatchIdHeader, batchHeader)
		}

		req, ok := api.inProcessStampSign(r)

		wantAddr, addrErr := hex.DecodeString(address)
		wantBatch, batchErr := hex.DecodeString(r.Header.Get(beeapi.SwarmPostageBatchIdHeader))
		want := addrErr == nil && len(wantAddr) == swarm.HashSize && batchErr == nil && len(wantBatch) == swarm.HashSize
		if ok != want {
			t.Fatalf("taken = %v for address %q, batch ID %q; want %v", ok, address, batchHeader, want)
		}
		if !ok {
			return
		}
		if !bytes.Equal(req.addr.Bytes(), wantAddr) || !bytes.Equal(req.batchID, wantBatch) {
			t.Fatalf("request = %s %x, want %x %x", req.addr, req.batchID, wantAddr, wantBatch)
		}
	})
}
