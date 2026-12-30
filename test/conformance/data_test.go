// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

//go:build conformance

package conformance_test

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"mime/multipart"
	"net/http"
	"net/textproto"
	"os"
	"strconv"
	"strings"
	"testing"

	"github.com/ethersphere/bee/v2/pkg/storage"
	"github.com/ethersphere/bee/v2/pkg/swarm"
	"github.com/ethersphere/envelope/pkg/file/pipeline/builder"
	"github.com/ethersphere/envelope/pkg/file/redundancy"
)

// envBatch names the environment variable holding a usable postage batch ID
// of the node under test. The data tests upload to it and skip without it.
const envBatch = "BEE_BATCH_ID"

// batch returns the postage batch to upload with, or skips the test.
func batch(t *testing.T) string {
	t.Helper()
	b := os.Getenv(envBatch)
	if b == "" {
		t.Skipf("%s not set: the data tests need a usable postage batch on the node", envBatch)
	}
	return b
}

// upload stores body through path and returns the reference and response.
// Uploads are deferred, so they work on a node without peers.
func upload(t *testing.T, base string, path string, header map[string]string, body string) (string, response) {
	t.Helper()
	h := map[string]string{
		"Swarm-Postage-Batch-Id": batch(t),
		"Swarm-Deferred-Upload":  "true",
	}
	for k, v := range header {
		h[k] = v
	}
	resp := do(t, mustURL(t, base), request{method: http.MethodPost, path: path, header: h, body: body})
	if resp.status != http.StatusCreated {
		t.Fatalf("POST %s: status %d, body %s", path, resp.status, resp.body)
	}
	var r struct {
		Reference string `json:"reference"`
	}
	if err := json.Unmarshal([]byte(resp.body), &r); err != nil || r.Reference == "" {
		t.Fatalf("POST %s: no reference in %q", path, resp.body)
	}
	return r.Reference, resp
}

// bytesRef computes the /bytes reference of data with bee's own splitter and
// bee's default upload redundancy level, so the expected value does not come
// from the server under test.
func bytesRef(t *testing.T, data []byte) string {
	t.Helper()
	nop := storage.PutterFunc(func(context.Context, swarm.Chunk) error { return nil })
	p := builder.NewPipelineBuilder(context.Background(), nop, false, redundancy.DefaultUploadLevel)
	addr, err := builder.FeedPipeline(context.Background(), p, bytes.NewReader(data))
	if err != nil {
		t.Fatalf("compute reference: %v", err)
	}
	return addr.String()
}

// pattern returns n bytes of deterministic, non-repeating-per-chunk data.
func pattern(n int) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(i*7 + i/4096)
	}
	return b
}

// TestBytesRoundTrip checks that /bytes uploads give the reference bee's
// splitter computes, and that downloads return the same data.
func TestBytesRoundTrip(t *testing.T) {
	t.Parallel()
	base := target(t)

	for _, tc := range []struct {
		name string
		data []byte
	}{
		{"one byte", []byte{0x42}},
		{"one chunk", pattern(swarm.ChunkSize)},
		{"one chunk plus one", pattern(swarm.ChunkSize + 1)},
		{"5 MB", pattern(5 << 20)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ref, _ := upload(t, base.String(), "/bytes", nil, string(tc.data))
			if want := bytesRef(t, tc.data); ref != want {
				t.Fatalf("reference = %s, want %s (bee's splitter)", ref, want)
			}
			for _, h := range []map[string]string{nil, {"Swarm-Cache": "false"}} {
				resp := do(t, base, request{path: "/bytes/" + ref, header: h})
				if resp.status != http.StatusOK || sha256.Sum256([]byte(resp.body)) != sha256.Sum256(tc.data) {
					t.Fatalf("GET /bytes (headers %v): status %d, %d bytes, want 200 and the uploaded %d bytes", h, resp.status, len(resp.body), len(tc.data))
				}
				if resp.contentLength != int64(len(tc.data)) {
					t.Errorf("GET /bytes (headers %v): Content-Length = %d, want %d", h, resp.contentLength, len(tc.data))
				}
			}
		})
	}
}

// TestChunkOfUpload checks that GET /chunks returns the root chunk of a small
// upload: the 8-byte little-endian span followed by the data.
func TestChunkOfUpload(t *testing.T) {
	t.Parallel()
	base := target(t)
	data := []byte("conformance chunk")
	ref, _ := upload(t, base.String(), "/bytes", nil, string(data))

	want := binary.LittleEndian.AppendUint64(nil, uint64(len(data)))
	want = append(want, data...)
	for _, h := range []map[string]string{nil, {"Swarm-Cache": "false"}} {
		resp := do(t, base, request{path: "/chunks/" + ref, header: h})
		if resp.status != http.StatusOK || resp.body != string(want) {
			t.Fatalf("GET /chunks (headers %v): status %d, body %x; want 200, %x", h, resp.status, resp.body, want)
		}
		wantHeader(t, resp, "Content-Type", "binary/octet-stream")
	}
}

// bzzFileRef is the reference bee gives a /bzz upload of bzzFileBody named
// "a.txt" with Content-Type text/plain (bee 2.8.4-rc2, cli-embedding-poc).
// Update it from bee if the manifest format changes.
const (
	bzzFileBody = "abcdefghijklmnopqrstuvwxyz"
	bzzFileRef  = "7d3e5377d9550e11af78bd4a5dafcaf0350c2d3bbe64ebc53df5d075a5b84094"
)

// TestBzzFile checks a single-file /bzz upload: the reference bee gives, the
// redirect to the trailing-slash path, and the download.
func TestBzzFile(t *testing.T) {
	t.Parallel()
	base := target(t)
	ref, _ := upload(t, base.String(), "/bzz?name=a.txt", map[string]string{"Content-Type": "text/plain"}, bzzFileBody)
	if ref != bzzFileRef {
		t.Fatalf("reference = %s, want %s (bee)", ref, bzzFileRef)
	}

	resp := do(t, base, request{path: "/bzz/" + ref})
	if resp.status != http.StatusPermanentRedirect {
		t.Fatalf("GET /bzz/<ref>: status %d, want 308", resp.status)
	}
	wantHeader(t, resp, "Location", "/bzz/"+ref+"/")

	for _, p := range []string{"/bzz/" + ref + "/", "/bzz/" + ref + "/a.txt"} {
		resp := do(t, base, request{path: p})
		if resp.status != http.StatusOK || resp.body != bzzFileBody {
			t.Fatalf("GET %s: status %d, body %q", p, resp.status, resp.body)
		}
		wantHeader(t, resp, "Content-Type", "text/plain")
	}
}

// uploadSite uploads a small website as a tar collection and returns its
// reference.
func uploadSite(t *testing.T, base string) string {
	t.Helper()
	ref, _ := upload(t, base, "/bzz", siteHeader(nil), siteTar(t))
	return ref
}

// siteHeader is the header of a tar collection upload of siteTar, with extra
// headers added.
func siteHeader(extra map[string]string) map[string]string {
	h := map[string]string{
		"Content-Type":         "application/x-tar",
		"Swarm-Collection":     "true",
		"Swarm-Index-Document": "index.html",
		"Swarm-Error-Document": "error.html",
	}
	for k, v := range extra {
		h[k] = v
	}
	return h
}

// siteTar is a small website as a tar archive: an index and an error
// document, and a page in a directory.
func siteTar(t *testing.T) string {
	t.Helper()
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	for name, body := range map[string]string{
		"index.html":   "<h1>index</h1>\n",
		"error.html":   "<p>404</p>\n",
		"sub/page.txt": "sub page\n",
	} {
		if err := tw.WriteHeader(&tar.Header{Name: name, Mode: 0o644, Size: int64(len(body))}); err != nil {
			t.Fatal(err)
		}
		if _, err := tw.Write([]byte(body)); err != nil {
			t.Fatal(err)
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.String()
}

// TestBzzDirMultipart checks a directory POST /bzz with a multipart body,
// as bee's own TestDirs sends one ("explicit index and error filename"):
// the reference bee's test expects, no ETag, and the files, index and error
// documents read back.
func TestBzzDirMultipart(t *testing.T) {
	t.Parallel()
	base := target(t)
	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	for _, f := range []struct{ name, data string }{{"index.html", "<h1>Swarm"}, {"error.html", "<h2>404"}} {
		hdr := make(textproto.MIMEHeader)
		hdr.Set("Content-Disposition", fmt.Sprintf("form-data; name=%q", f.name))
		hdr.Set("Content-Type", "text/html; charset=utf-8")
		hdr.Set("Content-Length", strconv.Itoa(len(f.data)))
		part, err := mw.CreatePart(hdr)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := part.Write([]byte(f.data)); err != nil {
			t.Fatal(err)
		}
	}
	if err := mw.Close(); err != nil {
		t.Fatal(err)
	}
	ref, resp := upload(t, base.String(), "/bzz", map[string]string{
		"Content-Type":         fmt.Sprintf("multipart/form-data; boundary=%q", mw.Boundary()),
		"Swarm-Collection":     "true",
		"Swarm-Index-Document": "index.html",
		"Swarm-Error-Document": "error.html",
	}, buf.String())
	if want := "2cd9a6ac11eefbb71b372fb97c3ef64109c409955964a294fdc183c1014b3844"; ref != want {
		t.Fatalf("reference = %s, want %s (bee's TestDirs)", ref, want)
	}
	wantHeader(t, resp, "Etag", "")
	for p, want := range map[string]string{"/": "<h1>Swarm", "/index.html": "<h1>Swarm", "/error.html": "<h2>404", "/nope": "<h2>404"} {
		got := do(t, base, request{path: "/bzz/" + ref + p})
		if got.status != http.StatusOK || got.body != want {
			t.Errorf("GET %s: status %d, body %q; want 200, %q", p, got.status, got.body, want)
		}
	}
}

// TestBzzDirErrors checks bee's answers to directory uploads it refuses: no
// body, no or another content type, a body that isn't a tar, a tar with no
// file, and an index document with a slash.
func TestBzzDirErrors(t *testing.T) {
	t.Parallel()
	base := target(t)
	var empty bytes.Buffer
	tw := tar.NewWriter(&empty)
	if err := tw.WriteHeader(&tar.Header{Name: "empty/", Mode: 0o600}); err != nil {
		t.Fatal(err)
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name, body, contentType, index string
		status                         int
		message                        string
	}{
		{"no body", "", "application/x-tar", "", http.StatusBadRequest, "could not validate request"},
		{"no content type", siteTar(t), "", "", http.StatusBadRequest, "invalid content-type"},
		{"other content type", siteTar(t), "other", "", http.StatusBadRequest, "invalid content-type"},
		{"not a tar", "some data", "application/x-tar", "", http.StatusInternalServerError, "could not store directory"},
		{"empty directory", empty.String(), "application/x-tar", "", http.StatusBadRequest, "no files in root directory"},
		{"index document with a slash", siteTar(t), "application/x-tar", "a/index.html", http.StatusInternalServerError, "could not store directory"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			h := map[string]string{
				"Swarm-Postage-Batch-Id": batch(t),
				"Swarm-Deferred-Upload":  "true",
				"Swarm-Collection":       "true",
				"Content-Type":           tc.contentType,
			}
			if tc.index != "" {
				h["Swarm-Index-Document"] = tc.index
			}
			resp := do(t, base, request{method: http.MethodPost, path: "/bzz", header: h, body: tc.body})
			var got apiError
			if err := json.Unmarshal([]byte(resp.body), &got); err != nil || resp.status != tc.status || got.Message != tc.message {
				t.Fatalf("status %d, body %q; want %d %q", resp.status, resp.body, tc.status, tc.message)
			}
		})
	}
}

// TestBzzRedirects checks bee's trailing-slash redirects on a website: 308
// with a relative Location that keeps the query, whatever Host was used.
func TestBzzRedirects(t *testing.T) {
	t.Parallel()
	base := target(t)
	ref := uploadSite(t, base.String())
	site := "/bzz/" + ref

	tests := []struct {
		name, path, host, location string
	}{
		{"root", site, "", site + "/"},
		{"root with query", site + "?x=1", "", site + "/?x=1"},
		{"directory", site + "/sub", "", site + "/sub/"},
		{"other host", site, "swarm.test:8443", site + "/"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			resp := do(t, base, request{path: tc.path, host: tc.host})
			if resp.status != http.StatusPermanentRedirect {
				t.Fatalf("status %d, want 308", resp.status)
			}
			wantHeader(t, resp, "Location", tc.location)
		})
	}
}

// TestBzzWebsite checks what a website serves once the path is right: the
// index document, files in directories, and the error document (with 200,
// as bee does) for missing paths, including a directory without an index.
func TestBzzWebsite(t *testing.T) {
	t.Parallel()
	base := target(t)
	site := "/bzz/" + uploadSite(t, base.String())

	tests := []struct {
		path, body, contentType string
	}{
		{site + "/", "<h1>index</h1>\n", "text/html; charset=utf-8"},
		{site + "/index.html", "<h1>index</h1>\n", "text/html; charset=utf-8"},
		{site + "/sub/page.txt", "sub page\n", "text/plain; charset=utf-8"},
		{site + "/sub/", "<p>404</p>\n", "text/html; charset=utf-8"},
		{site + "/nope", "<p>404</p>\n", "text/html; charset=utf-8"},
	}
	for _, tc := range tests {
		t.Run(strings.TrimPrefix(tc.path, site), func(t *testing.T) {
			t.Parallel()
			resp := do(t, base, request{path: tc.path})
			if resp.status != http.StatusOK || resp.body != tc.body {
				t.Fatalf("status %d, body %q; want 200, %q", resp.status, resp.body, tc.body)
			}
			wantHeader(t, resp, "Content-Type", tc.contentType)
		})
	}
}

// TestRange checks Range requests on /bytes and /bzz downloads against what
// bee answers: 206 with Content-Range for satisfiable ranges, 416 otherwise,
// multipart for several ranges.
func TestRange(t *testing.T) {
	t.Parallel()
	base := target(t)
	const body = bzzFileBody // 26 bytes
	bytesRef, _ := upload(t, base.String(), "/bytes", nil, body)
	bzzRef, _ := upload(t, base.String(), "/bzz?name=a.txt", map[string]string{"Content-Type": "text/plain"}, body)

	tests := []struct {
		rng, contentRange, body string
		status                  int
	}{
		{"", "", body, http.StatusOK},
		{"bytes=0-4", "bytes 0-4/26", "abcde", http.StatusPartialContent},
		{"bytes=5-", "bytes 5-25/26", body[5:], http.StatusPartialContent},
		{"bytes=-3", "bytes 23-25/26", "xyz", http.StatusPartialContent},
		{"bytes=24-40", "bytes 24-25/26", "yz", http.StatusPartialContent},
		{"bytes=30-40", "bytes */26", "invalid range: failed to overlap\n", http.StatusRequestedRangeNotSatisfiable},
		{"bytes=abc", "", "invalid range\n", http.StatusRequestedRangeNotSatisfiable},
	}
	for _, p := range []string{"/bytes/" + bytesRef, "/bzz/" + bzzRef + "/"} {
		for _, tc := range tests {
			t.Run(strings.SplitN(p, "/", 3)[1]+" "+tc.rng, func(t *testing.T) {
				t.Parallel()
				var h map[string]string
				if tc.rng != "" {
					h = map[string]string{"Range": tc.rng}
				}
				resp := do(t, base, request{path: p, header: h})
				if resp.status != tc.status || resp.body != tc.body {
					t.Fatalf("status %d, body %q; want %d, %q", resp.status, resp.body, tc.status, tc.body)
				}
				wantHeader(t, resp, "Content-Range", tc.contentRange)
				if tc.status != http.StatusRequestedRangeNotSatisfiable {
					wantHeader(t, resp, "Accept-Ranges", "bytes")
				}
			})
		}
		t.Run(strings.SplitN(p, "/", 3)[1]+" multipart", func(t *testing.T) {
			t.Parallel()
			resp := do(t, base, request{path: p, header: map[string]string{"Range": "bytes=0-1,3-4"}})
			if resp.status != http.StatusPartialContent || !strings.HasPrefix(resp.header.Get("Content-Type"), "multipart/byteranges; boundary=") {
				t.Fatalf("status %d, Content-Type %q; want 206 multipart/byteranges", resp.status, resp.header.Get("Content-Type"))
			}
			if !strings.Contains(resp.body, "\r\n\r\nab\r\n") || !strings.Contains(resp.body, "\r\n\r\nde\r\n") {
				t.Fatalf("multipart body lacks the two parts: %q", resp.body)
			}
		})
	}
}

// TestACTChunk checks how GET /bytes and GET /chunks treat an ACT reference
// when the ACT headers are given, as bee does. Since bee#5744 an ACT upload is
// always encrypted, so the decrypted reference is 64 bytes (address and key):
// GET /bytes reads the data with it, and GET /chunks rejects it, because a
// chunk address is 32 bytes.
func TestACTChunk(t *testing.T) {
	t.Parallel()
	base := target(t)
	data := "act conformance data"
	ref, resp := upload(t, base.String(), "/bytes", map[string]string{"Swarm-Act": "true"}, data)
	history := resp.header.Get("Swarm-Act-History-Address")
	if history == "" {
		t.Fatalf("ACT upload: no Swarm-Act-History-Address header")
	}
	addrs := do(t, base, request{path: "/addresses"})
	var a struct {
		PublicKey string `json:"publicKey"`
	}
	if err := json.Unmarshal([]byte(addrs.body), &a); err != nil || a.PublicKey == "" {
		t.Fatalf("GET /addresses: no public key in %q", addrs.body)
	}
	act := map[string]string{"Swarm-Act-Publisher": a.PublicKey, "Swarm-Act-History-Address": history}

	file := do(t, base, request{path: "/bytes/" + ref, header: act})
	if file.status != http.StatusOK || file.body != data {
		t.Fatalf("GET /bytes with ACT: status %d, body %q; want 200, %q", file.status, file.body, data)
	}
	skipOwnUploads(t)
	chunk := do(t, base, request{path: "/chunks/" + ref, header: act})
	if chunk.status != http.StatusBadRequest {
		t.Fatalf("GET /chunks with ACT: status %d, body %q; want 400", chunk.status, chunk.body)
	}
}
