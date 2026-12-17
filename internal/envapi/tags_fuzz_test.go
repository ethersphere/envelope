// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package envapi

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"testing"
)

// FuzzInProcessTags feeds /tags and /tags/{id} requests to inProcessTags and
// inProcessTag, which read the method, path, query and body length of every
// tag request before bee sees them. When they take one, it must be a request
// bee would take too: a POST within bee's body limit or a GET whose after,
// offset and limit (the first value of each) parse as bee's; a GET, DELETE or
// PATCH (within the limit) for a decimal ID that is a non-zero uint64.
func FuzzInProcessTags(f *testing.F) {
	// method, id, raw query, content length
	f.Add("GET", "1", "", int64(0))
	f.Add("DELETE", "18446744073709551615", "", int64(0))
	f.Add("PATCH", "7", "", int64(1024))
	f.Add("PATCH", "7", "", int64(1025))
	f.Add("PATCH", "7", "", int64(-1))
	f.Add("POST", "", "", int64(1025))
	f.Add("POST", "", "", int64(-1))
	f.Add("GET", "0", "after=5&offset=2&limit=3", int64(0))
	f.Add("GET", "-1", "limit=0&limit=x", int64(0))
	f.Add("GET", "+1", "offset=-1", int64(0))
	f.Add("GET", "18446744073709551616", "after=", int64(0))
	f.Add("GET", "abc", "after=18446744073709551616", int64(0))
	f.Add("HEAD", "1", "limit=9223372036854775808", int64(0))
	f.Add("PUT", "1", "%zz=1&limit=1", int64(0))

	api := &Api{uploads: &errUploads{}}
	f.Fuzz(func(t *testing.T, method, id, rawQuery string, contentLength int64) {
		r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/tags", nil)
		r.Method = method
		r.URL.RawQuery = rawQuery
		r.ContentLength = contentLength
		r.SetPathValue("id", id)

		if req, ok := api.inProcessTags(r); ok {
			switch method {
			case http.MethodPost:
				if contentLength > tagBodyLimit {
					t.Fatalf("took a POST of %d bytes", contentLength)
				}
			case http.MethodGet:
				q, _ := url.ParseQuery(rawQuery)
				wantLimit := defaultTagsLimit
				if v, ok := q["limit"]; ok {
					n, err := strconv.ParseInt(v[0], 10, strconv.IntSize)
					if err != nil || n < 0 {
						t.Fatalf("took limit %q", v[0])
					}
					wantLimit = int(n)
				}
				if v, ok := q["offset"]; ok {
					if n, err := strconv.ParseInt(v[0], 10, strconv.IntSize); err != nil || n < 0 || int(n) != req.offset {
						t.Fatalf("took offset %q as %d", v[0], req.offset)
					}
				} else if req.offset != 0 {
					t.Fatalf("took offset %d without one", req.offset)
				}
				if v, ok := q["after"]; ok {
					if n, err := strconv.ParseUint(v[0], 10, 64); err != nil || n != req.after {
						t.Fatalf("took after %q as %d", v[0], req.after)
					}
				} else if req.after != 0 {
					t.Fatalf("took after %d without one", req.after)
				}
				if req.limit != wantLimit {
					t.Fatalf("took limit %d, want %d", req.limit, wantLimit)
				}
			default:
				t.Fatalf("took %s /tags", method)
			}
		}

		if got, ok := api.inProcessTag(r); ok {
			switch method {
			case http.MethodGet, http.MethodDelete:
			case http.MethodPatch:
				if contentLength > tagBodyLimit {
					t.Fatalf("took a PATCH of %d bytes", contentLength)
				}
			default:
				t.Fatalf("took %s /tags/{id}", method)
			}
			want, err := strconv.ParseUint(id, 10, 64)
			if err != nil || want == 0 || got != want {
				t.Fatalf("took id %q as %d", id, got)
			}
		}
	})
}
