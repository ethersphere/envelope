// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

//go:build conformance

package conformance_test

import (
	"net/http"
	"strconv"
	"testing"
)

// TestHeadChunk checks HEAD /chunks/{address}, bee's local-only existence
// check: 404 for an address the node doesn't hold, 400 for invalid ones.
// These need no batch and no peers.
func TestHeadChunk(t *testing.T) {
	t.Parallel()
	base := target(t)

	for _, tc := range []struct {
		name, addr string
		status     int
	}{
		{"missing", missingAddr, http.StatusNotFound},
		{"zero address", zeroAddr, http.StatusBadRequest},
		{"invalid hex", "zz", http.StatusBadRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			resp := do(t, base, request{method: http.MethodHead, path: "/chunks/" + tc.addr})
			if resp.status != tc.status || resp.body != "" {
				t.Fatalf("status %d, body %q; want %d and no body", resp.status, resp.body, tc.status)
			}
			wantHeader(t, resp, "Content-Type", "application/json; charset=utf-8")
			wantHeader(t, resp, "X-Content-Type-Options", "nosniff")
		})
	}
}

// TestHeadChunkOfUpload checks that HEAD /chunks finds the root chunk of an
// upload the node stores.
func TestHeadChunkOfUpload(t *testing.T) {
	t.Parallel()
	base := target(t)
	ref, _ := upload(t, base.String(), "/bytes", nil, "conformance head chunk")

	resp := do(t, base, request{method: http.MethodHead, path: "/chunks/" + ref})
	if resp.status != http.StatusOK || resp.body != "" {
		t.Fatalf("status %d, body %q; want 200 and no body", resp.status, resp.body)
	}
	wantHeader(t, resp, "Content-Type", "application/json; charset=utf-8")
}

// TestHeadBytes checks HEAD /bytes/{address}: the headers of the download,
// without the body.
func TestHeadBytes(t *testing.T) {
	t.Parallel()
	base := target(t)
	data := "conformance head bytes"
	ref, _ := upload(t, base.String(), "/bytes", nil, data)

	resp := do(t, base, request{method: http.MethodHead, path: "/bytes/" + ref})
	if resp.status != http.StatusOK || resp.body != "" {
		t.Fatalf("status %d, body %q; want 200 and no body", resp.status, resp.body)
	}
	wantHeader(t, resp, "Content-Length", strconv.Itoa(len(data)))
	wantHeader(t, resp, "Content-Type", "application/octet-stream")
	wantHeader(t, resp, "Accept-Ranges", "bytes")
	wantHeader(t, resp, "Etag", `"`+ref+`"`)
	wantHeader(t, resp, "Access-Control-Expose-Headers", "Content-Disposition")

	bad := do(t, base, request{method: http.MethodHead, path: "/bytes/zz"})
	if bad.status != http.StatusBadRequest {
		t.Fatalf("HEAD /bytes/zz: status %d, want 400", bad.status)
	}
}

// TestHeadBzz checks HEAD on a single-file /bzz upload: the redirect to the
// trailing-slash path, and the file's headers on the root and on its path.
func TestHeadBzz(t *testing.T) {
	t.Parallel()
	base := target(t)
	ref, _ := upload(t, base.String(), "/bzz?name=a.txt", map[string]string{"Content-Type": "text/plain"}, bzzFileBody)

	redirect := do(t, base, request{method: http.MethodHead, path: "/bzz/" + ref})
	if redirect.status != http.StatusPermanentRedirect {
		t.Fatalf("HEAD /bzz/<ref>: status %d, want 308", redirect.status)
	}
	wantHeader(t, redirect, "Location", "/bzz/"+ref+"/")

	for _, path := range []string{"/bzz/" + ref + "/", "/bzz/" + ref + "/a.txt"} {
		resp := do(t, base, request{method: http.MethodHead, path: path})
		if resp.status != http.StatusOK || resp.body != "" {
			t.Fatalf("HEAD %s: status %d, body %q; want 200 and no body", path, resp.status, resp.body)
		}
		wantHeader(t, resp, "Content-Length", strconv.Itoa(len(bzzFileBody)))
		wantHeader(t, resp, "Content-Type", "text/plain")
		wantHeader(t, resp, "Content-Disposition", `inline; filename="a.txt"`)
		wantHeader(t, resp, "Accept-Ranges", "bytes")
		if resp.header.Get("Etag") == "" {
			t.Errorf("HEAD %s: no Etag", path)
		}
	}
}
