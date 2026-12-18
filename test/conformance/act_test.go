// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

//go:build conformance

package conformance_test

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"
)

// nodePublicKey returns the node's public key, as GET /addresses gives it:
// the publisher of the node's ACT uploads.
func nodePublicKey(t *testing.T) string {
	t.Helper()
	addrs := do(t, target(t), request{path: "/addresses"})
	var a struct {
		PublicKey string `json:"publicKey"`
	}
	if err := json.Unmarshal([]byte(addrs.body), &a); err != nil || a.PublicKey == "" {
		t.Fatalf("GET /addresses: no public key in %q", addrs.body)
	}
	return a.PublicKey
}

// TestACTBytes checks ACT on /bytes as bee answers it: an upload is
// encrypted even when not asked for, and says so; it gets an ACT reference
// (encrypted reference, nonce and version byte) and a new history, which a
// later upload under it keeps; downloads with the node's key decrypt either
// version, and the ETag is the decrypted reference.
func TestACTBytes(t *testing.T) {
	t.Parallel()
	base := target(t)
	pub := nodePublicKey(t)

	data := "act bytes conformance, first version"
	ref, resp := upload(t, base.String(), "/bytes", map[string]string{"Swarm-Act": "true"}, data)
	wantHeader(t, resp, "Swarm-Encryption-Forced", "true")
	if got, want := strings.Join(resp.header.Values("Access-Control-Expose-Headers"), ", "), "Swarm-Tag, Swarm-Act-History-Address, Swarm-Encryption-Forced"; got != want {
		t.Errorf("Access-Control-Expose-Headers %q, want %q", got, want)
	}
	if len(ref) != 2*(64+16+1) {
		t.Fatalf("ACT reference %q: want 81 bytes", ref)
	}
	history := resp.header.Get("Swarm-Act-History-Address")
	if len(history) != 64 {
		t.Fatalf("Swarm-Act-History-Address %q: want a 32-byte reference", history)
	}

	data2 := "act bytes conformance, second version"
	ref2, resp2 := upload(t, base.String(), "/bytes", map[string]string{
		"Swarm-Act": "true", "Swarm-Encrypt": "true", "Swarm-Act-History-Address": history,
	}, data2)
	wantHeader(t, resp2, "Swarm-Encryption-Forced", "")
	wantHeader(t, resp2, "Swarm-Act-History-Address", history)

	act := map[string]string{"Swarm-Act-Publisher": pub, "Swarm-Act-History-Address": history}
	for _, tc := range []struct{ ref, data string }{{ref, data}, {ref2, data2}} {
		get := do(t, base, request{path: "/bytes/" + tc.ref, header: act})
		if get.status != http.StatusOK || get.body != tc.data {
			t.Fatalf("GET /bytes with ACT: status %d, body %q; want 200, %q", get.status, get.body, tc.data)
		}
		if etag := get.header.Get("ETag"); len(etag) != 2+2*64 {
			t.Errorf("ETag %q: want the decrypted 64-byte reference", etag)
		}
		head := do(t, base, request{method: http.MethodHead, path: "/bytes/" + tc.ref, header: act})
		if head.status != http.StatusOK || head.header.Get("ETag") != get.header.Get("ETag") {
			t.Errorf("HEAD /bytes with ACT: status %d, ETag %q; want 200, %q", head.status, head.header.Get("ETag"), get.header.Get("ETag"))
		}
	}
}

// TestACTBzz checks ACT downloads on /bzz as bee answers them: a website
// uploaded with ACT reads back with the node's key as publisher, the index
// document, a file in a directory and the error document, on GET and HEAD.
func TestACTBzz(t *testing.T) {
	t.Parallel()
	base := target(t)
	ref, resp := upload(t, base.String(), "/bzz", siteHeader(map[string]string{"Swarm-Act": "true"}), siteTar(t))
	history := resp.header.Get("Swarm-Act-History-Address")
	if len(history) != 64 {
		t.Fatalf("Swarm-Act-History-Address %q: want a 32-byte reference", history)
	}
	act := map[string]string{"Swarm-Act-Publisher": nodePublicKey(t), "Swarm-Act-History-Address": history}

	for _, tc := range []struct {
		method, path, body string
	}{
		{http.MethodGet, "/", "<h1>index</h1>\n"},
		{http.MethodGet, "/sub/page.txt", "sub page\n"},
		{http.MethodGet, "/nope", "<p>404</p>\n"},
		{http.MethodHead, "/sub/page.txt", ""},
	} {
		t.Run(tc.method+" "+tc.path, func(t *testing.T) {
			t.Parallel()
			got := do(t, base, request{method: tc.method, path: "/bzz/" + ref + tc.path, header: act})
			if got.status != http.StatusOK || got.body != tc.body {
				t.Fatalf("status %d, body %q; want 200, %q", got.status, got.body, tc.body)
			}
			if tc.method == http.MethodHead && got.contentLength != int64(len("sub page\n")) {
				t.Errorf("Content-Length %d, want %d", got.contentLength, len("sub page\n"))
			}
		})
	}
}

// TestACTBzzFile checks an ACT single-file POST /bzz as bee answers it: the
// upload is encrypted even when not asked for, and says so; the reference
// is an ACT one, also as ETag, with a new history; the file reads back
// through GET /bzz with the node's key.
func TestACTBzzFile(t *testing.T) {
	t.Parallel()
	base := target(t)
	data := "act bzz file conformance"
	ref, resp := upload(t, base.String(), "/bzz?name=a.txt", map[string]string{"Swarm-Act": "true", "Content-Type": "text/plain"}, data)
	wantHeader(t, resp, "Swarm-Encryption-Forced", "true")
	wantHeader(t, resp, "Etag", `"`+ref+`"`)
	if got, want := strings.Join(resp.header.Values("Access-Control-Expose-Headers"), ", "), "Swarm-Tag, Swarm-Act-History-Address, Swarm-Encryption-Forced"; got != want {
		t.Errorf("Access-Control-Expose-Headers %q, want %q", got, want)
	}
	if len(ref) != 2*(64+16+1) {
		t.Fatalf("ACT reference %q: want 81 bytes", ref)
	}
	history := resp.header.Get("Swarm-Act-History-Address")
	act := map[string]string{"Swarm-Act-Publisher": nodePublicKey(t), "Swarm-Act-History-Address": history}
	for _, p := range []string{"/", "/a.txt"} {
		got := do(t, base, request{path: "/bzz/" + ref + p, header: act})
		if got.status != http.StatusOK || got.body != data {
			t.Fatalf("GET /bzz%s with ACT: status %d, body %q; want 200, %q", p, got.status, got.body, data)
		}
		wantHeader(t, got, "Content-Type", "text/plain")
	}
}

// TestACTBytesErrors checks bee's answers to ACT requests on /bytes that
// fail, on a node without peers.
func TestACTBytesErrors(t *testing.T) {
	t.Parallel()
	base := target(t)
	pub := nodePublicKey(t)
	ref, resp := upload(t, base.String(), "/bytes", map[string]string{"Swarm-Act": "true"}, "act errors conformance")
	history := resp.header.Get("Swarm-Act-History-Address")
	unknown := strings.Repeat("ab", 32)

	for _, tc := range []struct {
		name   string
		method string
		path   string
		header map[string]string
		status int
		body   string
	}{
		{
			"upload under an unknown history", http.MethodPost, "/bytes",
			map[string]string{"Swarm-Postage-Batch-Id": batch(t), "Swarm-Deferred-Upload": "true", "Swarm-Act": "true", "Swarm-Act-History-Address": unknown},
			http.StatusInternalServerError, `{"code":500,"message":"act upload failed"}`,
		},
		{
			// The conformance node has no peers to ask for the history.
			"unknown history", http.MethodGet, "/bytes/" + ref,
			map[string]string{"Swarm-Act-Publisher": pub, "Swarm-Act-History-Address": unknown},
			http.StatusServiceUnavailable, `{"code":503,"message":"act history could not be retrieved because no usable peer was available"}`,
		},
		{
			"before the history", http.MethodGet, "/bytes/" + ref,
			map[string]string{"Swarm-Act-Publisher": pub, "Swarm-Act-History-Address": history, "Swarm-Act-Timestamp": "1"},
			http.StatusNotFound, `{"code":404,"message":"act or history entry not found"}`,
		},
		{
			"invalid encrypted reference", http.MethodGet, "/bytes/" + ref[:2*66],
			map[string]string{"Swarm-Act-Publisher": pub, "Swarm-Act-History-Address": history},
			http.StatusBadRequest, `{"code":400,"message":"invalid encrypted reference"}`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := do(t, base, request{method: tc.method, path: tc.path, header: tc.header, body: "data"})
			if got.status != tc.status || strings.TrimSpace(got.body) != tc.body {
				t.Errorf("status %d, body %s; want %d, %s", got.status, got.body, tc.status, tc.body)
			}
		})
	}
}
