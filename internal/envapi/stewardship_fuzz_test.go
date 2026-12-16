// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package envapi

import (
	"bytes"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	beeapi "github.com/ethersphere/bee/v2/pkg/api"
	"github.com/ethersphere/bee/v2/pkg/file/redundancy"
	"github.com/ethersphere/bee/v2/pkg/node"
	"github.com/ethersphere/bee/v2/pkg/swarm"
)

// FuzzInProcessStewardship feeds /stewardship/{address} requests to
// inProcessStewardship, which reads the path and headers of every
// stewardship request before bee sees them. When it takes one, it must be a
// GET or a PUT for a hex reference of 32 or 64 bytes, at the redundancy level
// bee would use (the header's, or bee's default for the method), and a PUT
// must carry the batch ID of its header.
func FuzzInProcessStewardship(f *testing.F) {
	ref := strings.Repeat("ab", 32)
	batch := strings.Repeat("cd", 32)

	// method, address, batch ID, send batch, level, send level
	f.Add("GET", ref, "", false, "", false)                      // taken
	f.Add("PUT", ref, batch, true, "", false)                    // taken
	f.Add("PUT", ref+ref, batch, true, "4", true)                // encrypted reference, paranoid
	f.Add("GET", ref, "", false, "0", true)                      // level none
	f.Add("GET", ref, "", false, "5", true)                      // level too high
	f.Add("GET", ref, "", false, "-1", true)                     // level negative
	f.Add("GET", ref, "", false, "", true)                       // level empty
	f.Add("PUT", ref, "", false, "", false)                      // no batch
	f.Add("PUT", ref, "", true, "", false)                       // empty batch
	f.Add("PUT", ref, "zz", true, "", false)                     // batch not hex
	f.Add("PUT", ref, "abc", true, "", false)                    // batch odd length
	f.Add("HEAD", ref, "", false, "", false)                     // other method
	f.Add("DELETE", ref, batch, true, "", false)                 // other method
	f.Add("GET", "swarm.eth", "", false, "", false)              // ENS name
	f.Add("GET", ref[:62], "", false, "", false)                 // 31 bytes
	f.Add("GET", ref+"00", "", false, "", false)                 // 33 bytes
	f.Add("GET", "", "", false, "", false)                       // empty
	f.Add("GET", strings.Repeat("00", 32), "", false, "", false) // zero reference

	api := &Api{chunks: &fakeChunks{}, stamping: &node.Stamping{}, stewardship: &fakeStewardship{}}
	f.Fuzz(func(t *testing.T, method, address, batchHeader string, sendBatch bool, level string, sendLevel bool) {
		if !isValidHeaderValue(batchHeader) || !isValidHeaderValue(level) {
			return
		}
		r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/stewardship/x", nil)
		r.Method = method
		r.SetPathValue("address", address)
		if sendBatch {
			r.Header.Set(beeapi.SwarmPostageBatchIdHeader, batchHeader)
		}
		if sendLevel {
			r.Header.Set(beeapi.SwarmRedundancyLevelHeader, level)
		}

		req, ok := api.inProcessStewardship(r)
		if !ok {
			return
		}
		if method != http.MethodGet && method != http.MethodPut {
			t.Fatalf("took method %q", method)
		}
		want, err := hex.DecodeString(address)
		if err != nil || (len(want) != swarm.HashSize && len(want) != 2*swarm.HashSize) || !bytes.Equal(req.addr.Bytes(), want) {
			t.Fatalf("took address %q as %s", address, req.addr)
		}
		wantLevel := redundancy.DefaultDownloadLevel
		if method == http.MethodPut {
			wantLevel = redundancy.DefaultUploadLevel
		}
		if sendLevel {
			n, err := strconv.ParseUint(level, 10, 8)
			if err != nil || !redundancy.Level(n).Validate() {
				t.Fatalf("took level %q, which bee refuses", level)
			}
			wantLevel = redundancy.Level(n)
		}
		if req.rLevel != wantLevel {
			t.Fatalf("took level %d, want %d", req.rLevel, wantLevel)
		}
		if method == http.MethodGet {
			if req.batchID != nil {
				t.Fatalf("took a GET with batch %x", req.batchID)
			}
			return
		}
		wantBatch, err := hex.DecodeString(batchHeader)
		if !sendBatch || err != nil || len(wantBatch) == 0 || !bytes.Equal(req.batchID, wantBatch) {
			t.Fatalf("took batch header %q (sent %t) as %x", batchHeader, sendBatch, req.batchID)
		}
	})
}
