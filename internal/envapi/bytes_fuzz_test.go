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
	"github.com/ethersphere/bee/v2/pkg/swarm"
)

// FuzzInProcessBytesGet feeds GET and HEAD /bytes/{address} requests to
// inProcessBytesGet, which reads the path and headers of every download
// before bee sees them. When it takes one, it must be a GET or a HEAD for a
// non-empty hex reference of 32 or 64 bytes, with the cache left on (the
// node's Get always caches), at the redundancy level bee would use.
func FuzzInProcessBytesGet(f *testing.F) {
	ref := strings.Repeat("ab", 32)

	// method, address, cache, send cache, level, send level
	f.Add("GET", ref, "", false, "", false)                      // taken
	f.Add("HEAD", ref+ref, "", false, "", false)                 // encrypted reference
	f.Add("GET", ref, "true", true, "", false)                   // cache on
	f.Add("GET", ref, "1", true, "", false)                      // cache on
	f.Add("GET", ref, "false", true, "", false)                  // cache off
	f.Add("GET", ref, "0", true, "", false)                      // cache off
	f.Add("GET", ref, "maybe", true, "", false)                  // cache invalid
	f.Add("GET", ref, "", true, "", false)                       // cache empty
	f.Add("GET", ref, "", false, "0", true)                      // level none
	f.Add("GET", ref, "", false, "4", true)                      // level paranoid
	f.Add("GET", ref, "", false, "5", true)                      // level too high
	f.Add("GET", ref, "", false, "-1", true)                     // level negative
	f.Add("POST", ref, "", false, "", false)                     // other method
	f.Add("GET", "swarm.eth", "", false, "", false)              // ENS name
	f.Add("GET", ref[:62], "", false, "", false)                 // 31 bytes
	f.Add("GET", ref+"00", "", false, "", false)                 // 33 bytes
	f.Add("GET", "", "", false, "", false)                       // empty
	f.Add("GET", strings.Repeat("00", 32), "", false, "", false) // zero reference
	f.Add("GET", strings.Repeat("00", 32)+ref, "", false, "", false)

	api := &Api{chunks: &fakeChunks{}}
	f.Fuzz(func(t *testing.T, method, address, cache string, sendCache bool, level string, sendLevel bool) {
		if !isValidHeaderValue(cache) || !isValidHeaderValue(level) {
			return
		}
		r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/bytes/x", nil)
		r.Method = method
		r.SetPathValue("address", address)
		if sendCache {
			r.Header.Set(beeapi.SwarmCacheHeader, cache)
		}
		if sendLevel {
			r.Header.Set(beeapi.SwarmRedundancyLevelHeader, level)
		}

		req, ok := api.inProcessBytesGet(r)
		if !ok {
			return
		}
		if method != http.MethodGet && method != http.MethodHead {
			t.Fatalf("took method %q", method)
		}
		want, err := hex.DecodeString(address)
		if err != nil || (len(want) != swarm.HashSize && len(want) != 2*swarm.HashSize) || !bytes.Equal(req.address.Bytes(), want) {
			t.Fatalf("took address %q as %s", address, req.address)
		}
		if swarm.NewAddress(want[:swarm.HashSize]).IsZero() {
			t.Fatalf("took the empty reference %q", address)
		}
		if sendCache {
			if on, err := strconv.ParseBool(cache); err != nil || !on {
				t.Fatalf("took Swarm-Cache %q, which the node's Get can't honor", cache)
			}
		}
		wantLevel := redundancy.DefaultDownloadLevel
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
	})
}
