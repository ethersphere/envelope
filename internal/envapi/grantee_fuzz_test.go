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

// FuzzInProcessGrantee feeds grantee requests to inProcessGranteeWrite and
// inProcessGranteeGet, which read their path and headers before bee sees
// them. When one is taken, every header bee reads parses as bee parses it:
// a hex batch ID for a write, a history address for PATCH, a hex list
// reference for PATCH and GET, the cache left on for GET, and the redundancy
// level bee would use.
func FuzzInProcessGrantee(f *testing.F) {
	ref := strings.Repeat("ab", 32)
	batch := strings.Repeat("ba", 32)

	// method, address, batch, tag, pin, deferred, history, level, cache; "-" sends no header
	f.Add("POST", "", batch, "-", "-", "false", "-", "-", "-")
	f.Add("POST", "", batch, "3", "true", "-", ref, "0", "-")
	f.Add("POST", "", batch, "-", "-", "-", "", "4", "-")
	f.Add("POST", "", "", "-", "-", "false", "-", "-", "-")
	f.Add("POST", "", "zz", "-", "-", "false", "-", "-", "-")
	f.Add("POST", "", batch, "x", "-", "false", "-", "-", "-")
	f.Add("POST", "", batch, "-", "-", "false", "-", "5", "-")
	f.Add("PATCH", ref, batch, "-", "-", "false", ref, "-", "-")
	f.Add("PATCH", ref, batch, "-", "-", "false", "-", "-", "-")
	f.Add("PATCH", "swarm.eth", batch, "-", "-", "false", ref, "-", "-")
	f.Add("PATCH", ref+ref+"00", batch, "-", "1", "0", "zz", "-", "-")
	f.Add("GET", ref, "-", "-", "-", "-", "-", "-", "-")
	f.Add("GET", ref, "-", "-", "-", "-", "-", "2", "true")
	f.Add("GET", ref, "-", "-", "-", "-", "-", "-", "false")
	f.Add("GET", ref, "-", "-", "-", "-", "-", "-", "maybe")
	f.Add("GET", "aabb", "-", "-", "-", "-", "-", "-", "-")

	access, _ := newAccess(f)
	// The parser only needs the node's services to be there.
	api := &Api{chunks: &fakeChunks{}, access: access, stamping: &node.Stamping{}, uploads: newUploadStore(f)}
	f.Fuzz(func(t *testing.T, method, address, batchID, tag, pin, deferred, history, level, cache string) {
		values := map[string]string{
			beeapi.SwarmPostageBatchIdHeader:    batchID,
			beeapi.SwarmTagHeader:               tag,
			beeapi.SwarmPinHeader:               pin,
			beeapi.SwarmDeferredUploadHeader:    deferred,
			beeapi.SwarmActHistoryAddressHeader: history,
			beeapi.SwarmRedundancyLevelHeader:   level,
			beeapi.SwarmCacheHeader:             cache,
		}
		r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/grantee", strings.NewReader("{}"))
		r.Method = method
		r.SetPathValue("address", address)
		for name, v := range values {
			if v == "-" {
				continue
			}
			if !isValidHeaderValue(v) {
				return
			}
			r.Header.Set(name, v)
		}
		sent := func(name string) bool { return values[name] != "-" }
		checkLevel := func(got, def redundancy.Level) {
			want := def
			if sent(beeapi.SwarmRedundancyLevelHeader) {
				n, err := strconv.ParseUint(level, 10, 8)
				if err != nil || !redundancy.Level(n).Validate() {
					t.Fatalf("took level %q, which bee refuses", level)
				}
				want = redundancy.Level(n)
			}
			if got != want {
				t.Fatalf("took level %d, want %d", got, want)
			}
		}

		if method == http.MethodGet {
			req, ok := api.inProcessGranteeGet(r)
			if !ok {
				return
			}
			if want, err := hex.DecodeString(address); err != nil || !bytes.Equal(req.list.Bytes(), want) {
				t.Fatalf("took list %q as %s", address, req.list)
			}
			if sent(beeapi.SwarmCacheHeader) {
				if on, err := strconv.ParseBool(cache); err != nil || !on {
					t.Fatalf("took Swarm-Cache %q, which the node's Get can't honor", cache)
				}
			}
			checkLevel(req.rLevel, redundancy.DefaultDownloadLevel)
			return
		}

		req, ok := api.inProcessGranteeWrite(r)
		if !ok {
			return
		}
		if method == http.MethodPatch {
			if want, err := hex.DecodeString(address); err != nil || !bytes.Equal(req.list.Bytes(), want) {
				t.Fatalf("took list %q as %s", address, req.list)
			}
			if !sent(beeapi.SwarmActHistoryAddressHeader) {
				t.Fatal("took a PATCH without a history address")
			}
		}
		if want, err := hex.DecodeString(batchID); !sent(beeapi.SwarmPostageBatchIdHeader) || err != nil || len(want) == 0 || !bytes.Equal(req.batchID, want) {
			t.Fatalf("took batch %q as %x", batchID, req.batchID)
		}
		var wantTag uint64
		if sent(beeapi.SwarmTagHeader) {
			n, err := strconv.ParseUint(tag, 10, 64)
			if err != nil {
				t.Fatalf("took Swarm-Tag %q, which bee refuses", tag)
			}
			wantTag = n
		}
		var wantPin, wantDeferred bool
		if sent(beeapi.SwarmPinHeader) {
			b, err := strconv.ParseBool(pin)
			if err != nil {
				t.Fatalf("took Swarm-Pin %q, which bee refuses", pin)
			}
			wantPin = b
		}
		if sent(beeapi.SwarmDeferredUploadHeader) {
			b, err := strconv.ParseBool(deferred)
			if err != nil {
				t.Fatalf("took Swarm-Deferred-Upload %q, which bee refuses", deferred)
			}
			wantDeferred = b
		}
		wantStored := wantDeferred || !sent(beeapi.SwarmDeferredUploadHeader) || wantPin
		if req.pin != wantPin || req.stored != wantStored {
			t.Fatalf("took pin %t stored %t, want %t %t", req.pin, req.stored, wantPin, wantStored)
		}
		if wantStored && req.tag != wantTag || !wantStored && req.tag != 0 {
			t.Fatalf("took tag %d, want %d (stored %t)", req.tag, wantTag, wantStored)
		}
		wantHistory := swarm.ZeroAddress
		if sent(beeapi.SwarmActHistoryAddressHeader) {
			h, err := swarm.ParseHexAddress(history)
			if err != nil {
				t.Fatalf("took history %q, which bee refuses", history)
			}
			wantHistory = h
		}
		if !req.history.Equal(wantHistory) {
			t.Fatalf("took history %q as %s", history, req.history)
		}
		checkLevel(req.rLevel, redundancy.DefaultUploadLevel)
	})
}
