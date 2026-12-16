// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

//go:build conformance

package conformance_test

import (
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
	"testing"

	"github.com/ethersphere/bee/v2/pkg/cac"
	"github.com/ethersphere/bee/v2/pkg/swarm"
)

// newTag makes a tag with POST /tags and returns its uid.
func newTag(t *testing.T, base string) string {
	t.Helper()
	resp := do(t, mustURL(t, base), request{method: http.MethodPost, path: "/tags"})
	var tag struct {
		UID uint64 `json:"uid"`
	}
	if resp.status != http.StatusCreated || json.Unmarshal([]byte(resp.body), &tag) != nil || tag.UID == 0 {
		t.Fatalf("POST /tags: status %d, body %s", resp.status, resp.body)
	}
	return strconv.FormatUint(tag.UID, 10)
}

// storedTag reads tag uid with GET /tags/{uid}.
type storedTag struct {
	Split   uint64 `json:"split"`
	Address string `json:"address"`
}

func readTag(t *testing.T, base, uid string) storedTag {
	t.Helper()
	resp := do(t, mustURL(t, base), request{path: "/tags/" + uid})
	var tag storedTag
	if resp.status != http.StatusOK || json.Unmarshal([]byte(resp.body), &tag) != nil {
		t.Fatalf("GET /tags/%s: status %d, body %s", uid, resp.status, resp.body)
	}
	return tag
}

// TestStoredChunkUpload checks POST /chunks with a tag and POST /soc when
// deferred or pinned: the chunk goes into the node's upload store under a
// tag, for its pusher, so a node without peers takes it. The answer names
// the tag, the tag counts the chunk (and keeps a SOC's address), and the
// chunk reads back.
func TestStoredChunkUpload(t *testing.T) {
	t.Parallel()
	base := target(t)
	b := batch(t)

	t.Run("chunk", func(t *testing.T) {
		t.Parallel()
		for _, caller := range []bool{false, true} {
			ch, err := cac.New([]byte("conformance tagged chunk " + strconv.FormatBool(caller) + " " + base.Host))
			if err != nil {
				t.Fatal(err)
			}
			tag := newTag(t, base.String())
			header := map[string]string{"Swarm-Tag": tag, "Content-Type": "application/octet-stream"}
			if caller {
				header["Swarm-Postage-Stamp"] = stampFor(t, base.String(), ch.Address())
			} else {
				header["Swarm-Postage-Batch-Id"] = b
			}
			resp := do(t, base, request{method: http.MethodPost, path: "/chunks", header: header, body: string(ch.Data())})
			var r struct {
				Reference string `json:"reference"`
			}
			if resp.status != http.StatusCreated || json.Unmarshal([]byte(resp.body), &r) != nil || r.Reference != ch.Address().String() {
				t.Fatalf("POST /chunks (caller's stamp %t): status %d, body %s; want 201, reference %s", caller, resp.status, resp.body, ch.Address())
			}
			wantHeader(t, resp, "Swarm-Tag", tag)
			wantHeader(t, resp, "Access-Control-Expose-Headers", "Swarm-Tag")
			if got := readTag(t, base.String(), tag); got.Split != 1 {
				t.Fatalf("tag %s split %d, want 1", tag, got.Split)
			}
			if got := do(t, base, request{path: "/chunks/" + ch.Address().String()}); got.status != http.StatusOK || got.body != string(ch.Data()) {
				t.Fatalf("GET /chunks: status %d, %d bytes; want 200 and the chunk", got.status, len(got.body))
			}
		}
	})

	for _, tc := range []struct {
		name   string
		header map[string]string
		pin    bool
	}{
		{"soc deferred", map[string]string{"Swarm-Deferred-Upload": "true"}, false},
		{"soc pinned", map[string]string{"Swarm-Pin": "true", "Swarm-Deferred-Upload": "false"}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			s := newTestSOC(t, "stored "+tc.name+" "+base.Host)
			header := map[string]string{"Swarm-Postage-Batch-Id": b}
			for k, v := range tc.header {
				header[k] = v
			}
			resp := do(t, base, request{method: http.MethodPost, path: s.path() + "?sig=" + s.sig, header: header, body: string(s.wrapped.Data())})
			var r struct {
				Reference string `json:"reference"`
			}
			if resp.status != http.StatusCreated || json.Unmarshal([]byte(resp.body), &r) != nil || r.Reference != s.chunk.Address().String() {
				t.Fatalf("POST /soc: status %d, body %s; want 201, reference %s", resp.status, resp.body, s.chunk.Address())
			}
			wantHeader(t, resp, "Access-Control-Expose-Headers", "Swarm-Tag")
			tag := resp.header.Get("Swarm-Tag")
			if n, err := strconv.ParseUint(tag, 10, 64); err != nil || n == 0 {
				t.Fatalf("Swarm-Tag = %q, want a new tag", tag)
			}
			if got := readTag(t, base.String(), tag); got.Split != 1 || got.Address != s.chunk.Address().String() {
				t.Fatalf("tag %s: split %d, address %s; want 1, %s", tag, got.Split, got.Address, s.chunk.Address())
			}
			if got := do(t, base, request{path: "/chunks/" + s.chunk.Address().String()}); got.status != http.StatusOK || got.body != string(s.chunk.Data()) {
				t.Fatalf("GET /chunks/<soc>: status %d, %d bytes; want 200 and the SOC", got.status, len(got.body))
			}
			pinned := do(t, base, request{path: "/pins/" + s.chunk.Address().String()}).status == http.StatusOK
			if pinned != tc.pin {
				t.Fatalf("pinned %t, want %t", pinned, tc.pin)
			}
		})
	}
}

// TestStoredChunkUploadErrors checks bee's answers to stored chunk and SOC
// uploads that fail before the chunk is stored: an unknown tag (checked
// before the batch), an unknown batch, and a caller's stamp of an unknown
// batch or signed for another chunk.
func TestStoredChunkUploadErrors(t *testing.T) {
	t.Parallel()
	base := target(t)
	b := batch(t)
	unknown := strings.Repeat("ab", 32)
	const unknownTag = "4000000000"

	ch, err := cac.New([]byte("conformance stored chunk errors " + base.Host))
	if err != nil {
		t.Fatal(err)
	}
	other, err := cac.New([]byte("conformance stored chunk other " + base.Host))
	if err != nil {
		t.Fatal(err)
	}
	s := newTestSOC(t, "stored soc errors "+base.Host)
	// A stamp of the test batch for another chunk, and the same with an
	// unknown batch ID.
	otherStamp := stampFor(t, base.String(), other.Address())
	unknownStamp := unknown + otherStamp[len(unknown):]

	tests := []struct {
		name                string
		header              map[string]string
		chunkMsg, socMsg    string
		chunkCode, socCode  int
		chunkStamp, socStmp string // Swarm-Postage-Stamp instead of the batch, per route
	}{
		{name: "unknown tag", header: map[string]string{"Swarm-Tag": unknownTag, "Swarm-Postage-Batch-Id": b}, chunkCode: 404, chunkMsg: "tag not found", socCode: 404, socMsg: "tag not found"},
		{name: "unknown tag and batch", header: map[string]string{"Swarm-Tag": unknownTag, "Swarm-Postage-Batch-Id": unknown}, chunkCode: 404, chunkMsg: "tag not found", socCode: 404, socMsg: "tag not found"},
		{name: "unknown batch", header: map[string]string{"Swarm-Postage-Batch-Id": unknown}, chunkCode: 404, chunkMsg: "batch with id not found", socCode: 404, socMsg: "batch with id not found"},
		{name: "caller's stamp, unknown batch", chunkStamp: unknownStamp, socStmp: unknownStamp, chunkCode: 400, chunkMsg: "invalid batch id", socCode: 400, socMsg: "invalid batch id"},
		{name: "caller's stamp for another chunk", chunkStamp: otherStamp, socStmp: otherStamp, chunkCode: 400, chunkMsg: "stamp signature is invalid", socCode: 400, socMsg: "chunk write error"},
	}
	// The cases run in a group, so the check below runs after all of them.
	t.Run("cases", func(t *testing.T) {
		for _, tc := range tests {
			for _, route := range []string{"chunks", "soc"} {
				t.Run(route+", "+tc.name, func(t *testing.T) {
					t.Parallel()
					header := map[string]string{}
					for k, v := range tc.header {
						header[k] = v
					}
					req := request{method: http.MethodPost, path: "/chunks", header: header, body: string(ch.Data())}
					code, msg, stamp := tc.chunkCode, tc.chunkMsg, tc.chunkStamp
					if route == "soc" {
						req.path, req.body = s.path()+"?sig="+s.sig, string(s.wrapped.Data())
						code, msg, stamp = tc.socCode, tc.socMsg, tc.socStmp
						header["Swarm-Deferred-Upload"] = "true"
					}
					if _, ok := header["Swarm-Tag"]; !ok {
						header["Swarm-Tag"] = newTag(t, base.String())
					}
					if stamp != "" {
						header["Swarm-Postage-Stamp"] = stamp
					}
					resp := do(t, base, req)
					var e apiError
					if err := json.Unmarshal([]byte(resp.body), &e); err != nil || resp.status != code || e.Code != code || e.Message != msg {
						t.Fatalf("got %d %s, want %d %q", resp.status, resp.body, code, msg)
					}
				})
			}
		}
	})

	// Nothing was stored: the chunks of the failed uploads are not on the
	// node.
	for _, a := range []swarm.Address{ch.Address(), s.chunk.Address()} {
		if got := do(t, base, request{method: http.MethodHead, path: "/chunks/" + a.String()}); got.status != http.StatusNotFound {
			t.Errorf("HEAD /chunks/%s after failed uploads: status %d, want 404", a, got.status)
		}
	}
}
