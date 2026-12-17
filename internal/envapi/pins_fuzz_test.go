// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package envapi

import (
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"testing"

	beeapi "github.com/ethersphere/bee/v2/pkg/api"
	"github.com/ethersphere/bee/v2/pkg/file/redundancy"
	"github.com/ethersphere/bee/v2/pkg/swarm"
)

// FuzzInProcessPins feeds /pins/{reference}, /pins and /pins/check requests
// to inProcessPin and inProcessPins, which read the method, path, redundancy
// header and query of every pin request before bee sees them. When they take
// one, it must be one bee takes too: a POST, GET or DELETE of a 32- or
// 64-byte hex reference (the same bytes), and for a POST a redundancy level
// bee accepts (the default without one); a GET of the list, or of the check
// with no ref or the first ref a 32- or 64-byte hex reference.
func FuzzInProcessPins(f *testing.F) {
	ref := "a928da015756acc421966934d794f834bceb5625edaeeb0c2c5c41218d1fceb2"
	// method, reference, redundancy header ("-" sends none), raw query
	f.Add("POST", ref, "-", "")
	f.Add("POST", ref, "4", "")
	f.Add("POST", ref, "5", "")
	f.Add("POST", ref, "", "")
	f.Add("POST", ref, "+1", "")
	f.Add("GET", ref+ref, "-", "ref="+ref)
	f.Add("DELETE", ref+"00", "-", "ref="+ref+ref)
	f.Add("HEAD", ref, "-", "ref=")
	f.Add("GET", "A928DA015756ACC421966934D794F834BCEB5625EDAEEB0C2C5C41218D1FCEB2", "-", "ref=xyz&ref="+ref)
	f.Add("PUT", "xyz", "-", "ref=abcd")
	f.Add("GET", "", "-", "%zz=1&ref="+ref)

	api := &Api{pins: &testPins{}}
	f.Fuzz(func(t *testing.T, method, reference, level, rawQuery string) {
		r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/pins", nil)
		r.Method = method
		r.URL.RawQuery = rawQuery
		r.SetPathValue("reference", reference)
		if level != "-" {
			r.Header.Set(beeapi.SwarmRedundancyLevelHeader, level)
		}

		if req, ok := api.inProcessPin(r); ok {
			switch method {
			case http.MethodPost, http.MethodGet, http.MethodDelete:
			default:
				t.Fatalf("took %s /pins/{reference}", method)
			}
			b, err := hex.DecodeString(reference)
			if err != nil || (len(b) != 32 && len(b) != 64) || !req.ref.Equal(swarm.NewAddress(b)) {
				t.Fatalf("took reference %q as %s", reference, req.ref)
			}
			want := redundancy.DefaultDownloadLevel
			if method == http.MethodPost && level != "-" {
				n, err := strconv.ParseUint(level, 10, 8)
				if err != nil || !redundancy.Level(n).Validate() {
					t.Fatalf("took level %q", level)
				}
				want = redundancy.Level(n)
			}
			if req.rLevel != want {
				t.Fatalf("level %d, want %d", req.rLevel, want)
			}
		}

		for _, check := range []bool{false, true} {
			got, ok := api.inProcessPins(r, check)
			if !ok {
				continue
			}
			if method != http.MethodGet {
				t.Fatalf("took %s /pins (check %t)", method, check)
			}
			var v []string
			has := false
			if check {
				q, _ := url.ParseQuery(rawQuery)
				v, has = q["ref"]
			}
			if !has {
				if !got.IsZero() {
					t.Fatalf("check %t: ref %s without one", check, got)
				}
				continue
			}
			b, err := hex.DecodeString(v[0])
			if err != nil || (len(b) != 32 && len(b) != 64) || !got.Equal(swarm.NewAddress(b)) {
				t.Fatalf("took check ref %q as %s", v[0], got)
			}
		}
	})
}
