// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package envapi

import (
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"

	beeapi "github.com/ethersphere/bee/v2/pkg/api"
	"github.com/ethersphere/bee/v2/pkg/soc"
)

// FuzzInProcessSOCGet feeds GET /soc/{owner}/{id} requests to
// inProcessSOCGet, which reads the path and headers of every SOC download
// before bee sees them. When it takes one, it must be a GET whose owner and
// id decode as non-empty hex, whose Swarm-Only-Root-Chunk parses as a bool,
// and, unless only the root is asked for, whose download headers leave the
// cache on.
func FuzzInProcessSOCGet(f *testing.F) {
	s := newTestSOC(f, "fuzz soc get")

	// method, owner, id, only-root, send only-root, cache, send cache
	f.Add("GET", s.owner, s.id, "", false, "", false)                  // taken
	f.Add("GET", s.owner, s.id, "true", true, "", false)               // only root
	f.Add("GET", s.owner, s.id, "false", true, "", false)              // only root false
	f.Add("GET", s.owner, s.id, "maybe", true, "", false)              // only root invalid
	f.Add("GET", s.owner, s.id, "", false, "true", true)               // cache on
	f.Add("GET", s.owner, s.id, "", false, "false", true)              // cache off
	f.Add("GET", s.owner, s.id, "true", true, "false", true)           // only root, cache off: taken
	f.Add("HEAD", s.owner, s.id, "", false, "", false)                 // HEAD
	f.Add("GET", "zz", s.id, "", false, "", false)                     // owner not hex
	f.Add("GET", s.owner, "zz", "", false, "", false)                  // id not hex
	f.Add("GET", "", s.id, "", false, "", false)                       // empty owner
	f.Add("GET", s.owner, "", "", false, "", false)                    // empty id
	f.Add("GET", s.owner[:len(s.owner)-1], s.id, "", false, "", false) // odd owner hex

	api := &Api{chunks: &fakeChunks{}}
	f.Fuzz(func(t *testing.T, method, owner, id, onlyRoot string, sendOnlyRoot bool, cache string, sendCache bool) {
		if !isValidHeaderValue(onlyRoot) || !isValidHeaderValue(cache) {
			return
		}
		r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/soc/x/y", nil)
		r.Method = method
		r.SetPathValue("owner", owner)
		r.SetPathValue("id", id)
		if sendOnlyRoot {
			r.Header.Set(beeapi.SwarmOnlyRootChunk, onlyRoot)
		}
		if sendCache {
			r.Header.Set(beeapi.SwarmCacheHeader, cache)
		}

		req, ok := api.inProcessSOCGet(r)
		if !ok {
			return
		}
		if method != http.MethodGet {
			t.Fatalf("took method %q", method)
		}
		wantOwner, err := hex.DecodeString(owner)
		if err != nil || len(wantOwner) == 0 || string(req.owner) != string(wantOwner) {
			t.Fatalf("took owner %q as %x", owner, req.owner)
		}
		wantID, err := hex.DecodeString(id)
		if err != nil || len(wantID) == 0 || string(req.id) != string(wantID) {
			t.Fatalf("took id %q as %x", id, req.id)
		}
		if _, err := soc.CreateAddress(req.id, req.owner); err != nil {
			t.Fatalf("took owner %q id %q that cannot make an address: %v", owner, id, err)
		}
		if sendOnlyRoot {
			v, err := strconv.ParseBool(onlyRoot)
			if err != nil || req.onlyRoot != v {
				t.Fatalf("took only-root %q as %t", onlyRoot, req.onlyRoot)
			}
		} else if req.onlyRoot {
			t.Fatal("took only-root without the header")
		}
		if !req.onlyRoot && sendCache {
			on, err := strconv.ParseBool(cache)
			if err != nil || !on {
				t.Fatalf("took cache %q on a joined download", cache)
			}
		}
	})
}
