// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

//go:build conformance

package conformance_test

import (
	"fmt"
	"net/http"
	"testing"

	"github.com/ethersphere/bee/v2/pkg/swarm"
	"github.com/ipfs/go-cid"
	"github.com/multiformats/go-multihash"
)

// Swarm's CID codecs, which bee's CID resolver reads (pkg/resolver/cidv1).
const (
	swarmManifestCodec = 0xfa
	swarmFeedCodec     = 0xfb
)

// refCID returns ref as a CID of codec, a keccak-256 multihash of it, as bee
// reads one.
func refCID(t *testing.T, ref string, codec uint64) string {
	t.Helper()
	addr, err := swarm.ParseHexAddress(ref)
	if err != nil {
		t.Fatalf("parse %s: %v", ref, err)
	}
	mh, err := multihash.Encode(addr.Bytes(), multihash.KECCAK_256)
	if err != nil {
		t.Fatalf("multihash: %v", err)
	}
	return cid.NewCidV1(codec, mh).String()
}

// TestDownloadByCID checks that GET and HEAD /bytes, GET /bzz and GET
// /chunks take a CID in place of the hex reference, as bee resolves it: the
// content at the reference the CID holds, with that reference as the ETag
// on /bytes.
func TestDownloadByCID(t *testing.T) {
	t.Parallel()
	base := target(t)
	data := pattern(swarm.ChunkSize + 100)
	bytesRef, _ := upload(t, base.String(), "/bytes", nil, string(data))
	bzzRef, _ := upload(t, base.String(), "/bzz?name=a.txt", map[string]string{"Content-Type": "text/plain"}, bzzFileBody)
	chunkData := []byte("conformance chunk cid")
	chunkRef, _ := upload(t, base.String(), "/bytes", nil, string(chunkData))
	chunkHex := do(t, base, request{path: "/chunks/" + chunkRef})
	if chunkHex.status != http.StatusOK {
		t.Fatalf("GET /chunks/%s: status %d", chunkRef, chunkHex.status)
	}
	chunkBody := chunkHex.body

	tests := []struct {
		name, method, path, body, etag string
	}{
		{"bytes, manifest codec", http.MethodGet, "/bytes/" + refCID(t, bytesRef, swarmManifestCodec), string(data), bytesRef},
		{"bytes, feed codec", http.MethodGet, "/bytes/" + refCID(t, bytesRef, swarmFeedCodec), string(data), bytesRef},
		{"bytes, head", http.MethodHead, "/bytes/" + refCID(t, bytesRef, swarmManifestCodec), "", bytesRef},
		{"bzz index", http.MethodGet, "/bzz/" + refCID(t, bzzRef, swarmManifestCodec) + "/", bzzFileBody, ""},
		{"bzz file", http.MethodGet, "/bzz/" + refCID(t, bzzRef, swarmManifestCodec) + "/a.txt", bzzFileBody, ""},
		{"chunk, manifest codec", http.MethodGet, "/chunks/" + refCID(t, chunkRef, swarmManifestCodec), chunkBody, ""},
		{"chunk, feed codec", http.MethodGet, "/chunks/" + refCID(t, chunkRef, swarmFeedCodec), chunkBody, ""},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			resp := do(t, base, request{method: tc.method, path: tc.path})
			if resp.status != http.StatusOK || resp.body != tc.body {
				t.Fatalf("status %d, %d bytes; want 200 and %d bytes", resp.status, len(resp.body), len(tc.body))
			}
			if tc.etag != "" {
				wantHeader(t, resp, "Etag", fmt.Sprintf("%q", tc.etag))
			}
		})
	}
}
