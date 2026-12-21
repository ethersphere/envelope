// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package envapi

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"testing"

	"github.com/ethersphere/bee/v2/pkg/crypto"
	"github.com/ethersphere/bee/v2/pkg/swarm"
	"github.com/ethersphere/envelope/pkg/feeds"
	"github.com/ethersphere/envelope/pkg/feeds/sequence"
	"github.com/ethersphere/envelope/pkg/file/loadsave"
	"github.com/ethersphere/envelope/pkg/file/pipeline"
	"github.com/ethersphere/envelope/pkg/file/pipeline/builder"
	"github.com/ethersphere/envelope/pkg/file/redundancy"
	"github.com/ethersphere/envelope/pkg/manifest"
)

// siteFile is a file of a collection: its path in the manifest, its body and
// its metadata.
type siteFile struct {
	path, body string
	meta       map[string]string
}

// storeManifest splits files into the store and writes a manifest for them,
// as bee does for a /bzz collection upload, with rootMeta as the metadata of
// the root path (index and error documents). It returns the manifest's
// reference.
func (s *chunkStore) storeManifest(t *testing.T, files []siteFile, rootMeta map[string]string) swarm.Address {
	t.Helper()
	ctx := context.Background()
	pipelineFn := func() pipeline.Interface {
		return builder.NewPipelineBuilder(ctx, s.putter(), false, redundancy.NONE)
	}
	m, err := manifest.NewDefaultManifest(loadsave.New(s, s.putter(), pipelineFn, redundancy.NONE), false)
	if err != nil {
		t.Fatalf("new manifest: %v", err)
	}
	for _, f := range files {
		ref := s.split(t, []byte(f.body), false, redundancy.NONE)
		if err := m.Add(ctx, f.path, manifest.NewEntry(ref, f.meta)); err != nil {
			t.Fatalf("add %s: %v", f.path, err)
		}
	}
	if rootMeta != nil {
		if err := m.Add(ctx, manifest.RootPath, manifest.NewEntry(swarm.ZeroAddress, rootMeta)); err != nil {
			t.Fatalf("add root metadata: %v", err)
		}
	}
	ref, err := m.Store(ctx)
	if err != nil {
		t.Fatalf("store manifest: %v", err)
	}
	return ref
}

func fileMeta(name, contentType string) map[string]string {
	return map[string]string{
		manifest.EntryMetadataFilenameKey:    name,
		manifest.EntryMetadataContentTypeKey: contentType,
	}
}

// testSite is a website collection: an index document at the root and in a
// directory, an error document, and a few files.
func testSite() ([]siteFile, map[string]string) {
	return []siteFile{
		{"index.html", "<h1>home</h1>", fileMeta("index.html", "text/html; charset=utf-8")},
		{"a.txt", "abcdefghijklmnopqrstuvwxyz", fileMeta("a.txt", "text/plain")},
		{"dir/index.html", "<h1>dir</h1>", fileMeta("index.html", "text/html; charset=utf-8")},
		{"dir/b.txt", "inside dir", fileMeta("b.txt", "text/plain")},
		{"404.html", "<h1>not here</h1>", fileMeta("404.html", "text/html; charset=utf-8")},
		{"unknown.ext", "sniff me", fileMeta("unknown.ext", "")},
		{"quoted.txt", "q", fileMeta(`we"ird.txt`, "text/plain")},
	}, map[string]string{
		manifest.WebsiteIndexDocumentSuffixKey: "index.html",
		manifest.WebsiteErrorDocumentPathKey:   "404.html",
	}
}

// TestBzzGetDirect checks that GET and HEAD /bzz/{address}/{path} read the
// manifest and serve its entries in-process, as bee does: the index
// document, files, a directory's redirect and index, the error document,
// and bee's headers for each.
func TestBzzGetDirect(t *testing.T) {
	store := newChunkStore()
	files, rootMeta := testSite()
	ref := store.storeManifest(t, files, rootMeta).String()
	env := newBytesEnv(t, store)
	noRedirect := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}

	tests := []struct {
		name, method, path string
		status             int
		body               string
		headers            map[string]string
	}{
		{"root is the index document", http.MethodGet, "/bzz/" + ref + "/", http.StatusOK, "<h1>home</h1>", map[string]string{
			"Content-Type":        "text/html; charset=utf-8",
			"Content-Disposition": `inline; filename="index.html"`,
			"Content-Length":      "13",
		}},
		{"file", http.MethodGet, "/bzz/" + ref + "/a.txt", http.StatusOK, "abcdefghijklmnopqrstuvwxyz", map[string]string{
			"Content-Type":           "text/plain",
			"X-Content-Type-Options": "nosniff",
			"Accept-Ranges":          "bytes",
		}},
		{"file in a directory", http.MethodGet, "/bzz/" + ref + "/dir/b.txt", http.StatusOK, "inside dir", nil},
		{"directory redirects", http.MethodGet, "/bzz/" + ref + "/dir", http.StatusPermanentRedirect, "", map[string]string{
			"Location": "/bzz/" + ref + "/dir/",
		}},
		{"directory index", http.MethodGet, "/bzz/" + ref + "/dir/", http.StatusOK, "<h1>dir</h1>", nil},
		{"missing path serves the error document", http.MethodGet, "/bzz/" + ref + "/nope.txt", http.StatusOK, "<h1>not here</h1>", nil},
		{"no slash redirects", http.MethodGet, "/bzz/" + ref, http.StatusPermanentRedirect, "", map[string]string{
			"Location": "/bzz/" + ref + "/",
		}},
		{"empty content type is left to sniff", http.MethodGet, "/bzz/" + ref + "/unknown.ext", http.StatusOK, "sniff me", map[string]string{
			"X-Content-Type-Options": "",
		}},
		{"quotes in the file name are escaped", http.MethodGet, "/bzz/" + ref + "/quoted.txt", http.StatusOK, "q", map[string]string{
			"Content-Disposition": `inline; filename="we\"ird.txt"`,
		}},
		{"head", http.MethodHead, "/bzz/" + ref + "/a.txt", http.StatusOK, "", map[string]string{
			"Content-Length": "26",
			"Content-Type":   "text/plain",
		}},
		{"v1 prefix", http.MethodGet, "/v1/bzz/" + ref + "/a.txt", http.StatusOK, "abcdefghijklmnopqrstuvwxyz", nil},
		{"range", http.MethodGet, "/bzz/" + ref + "/a.txt", http.StatusPartialContent, "cde", map[string]string{
			"Content-Range": "bytes 2-4/26",
		}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req, _ := http.NewRequestWithContext(t.Context(), tc.method, env+tc.path, nil)
			if tc.name == "range" {
				req.Header.Set("Range", "bytes=2-4")
			}
			resp, err := noRedirect.Do(req)
			if err != nil {
				t.Fatalf("%s %s: %v", tc.method, tc.path, err)
			}
			defer resp.Body.Close()
			body := readAll(t, resp)
			if resp.StatusCode != tc.status {
				t.Fatalf("status = %d, want %d (body %s)", resp.StatusCode, tc.status, body)
			}
			if tc.status == http.StatusOK || tc.status == http.StatusPartialContent {
				if body != tc.body {
					t.Errorf("body = %q, want %q", body, tc.body)
				}
				if tc.method == http.MethodGet && resp.Header.Get("ETag") == "" {
					t.Error("no ETag")
				}
			}
			for k, want := range tc.headers {
				if got := resp.Header.Get(k); got != want {
					t.Errorf("%s = %q, want %q", k, got, want)
				}
			}
		})
	}
}

// TestBzzGetNotFound checks bee's 404s: a collection without index or error
// documents, and a reference that is not a manifest.
func TestBzzGetNotFound(t *testing.T) {
	store := newChunkStore()
	plain := store.storeManifest(t, []siteFile{{"a.txt", "a", fileMeta("a.txt", "text/plain")}}, nil).String()
	notManifest := store.split(t, []byte("just bytes"), false, redundancy.NONE).String()
	env := newBytesEnv(t, store)

	tests := []struct {
		name, path, message string
	}{
		{"no index document", "/bzz/" + plain + "/", "address not found or incorrect"},
		{"no such path", "/bzz/" + plain + "/b.txt", "path address not found"},
		// Bee reads a manifest lazily, so a reference that isn't one, or
		// isn't there, fails at the lookup of the index document.
		{"not a manifest", "/bzz/" + notManifest + "/", "address not found or incorrect"},
		{"missing root", "/bzz/aa00000000000000000000000000000000000000000000000000000000000000/", "address not found or incorrect"},
		{"not a manifest, with a path", "/bzz/" + notManifest + "/a.txt", "Not Found"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			resp, body := bytesRequest(t, http.MethodGet, env+tc.path, map[string]string{"Swarm-Redundancy-Level": "0"})
			if resp.StatusCode != http.StatusNotFound {
				t.Fatalf("status = %d, want 404 (body %s)", resp.StatusCode, body)
			}
			var msg struct{ Message string }
			if err := json.Unmarshal(body, &msg); err != nil || msg.Message != tc.message {
				t.Errorf("message = %q (%v), want %q", msg.Message, err, tc.message)
			}
		})
	}
}

// TestBzzGetFeed checks that a feed manifest is followed to the site its
// latest update points to, with bee's feed headers and no ETag, and that a
// feed without updates is bee's 404.
func TestBzzGetFeed(t *testing.T) {
	ctx := context.Background()
	store := newChunkStore()
	files, rootMeta := testSite()
	site := store.storeManifest(t, files, rootMeta)

	key, err := crypto.GenerateSecp256k1Key()
	if err != nil {
		t.Fatal(err)
	}
	signer := crypto.NewDefaultSigner(key)
	owner, err := signer.EthereumAddress()
	if err != nil {
		t.Fatal(err)
	}
	feedManifest := func(topic []byte) string {
		return store.storeManifest(t, nil, map[string]string{
			feedMetadataEntryOwner: hex.EncodeToString(owner.Bytes()),
			feedMetadataEntryTopic: hex.EncodeToString(topic),
			feedMetadataEntryType:  feeds.Sequence.String(),
		}).String()
	}
	topic := make([]byte, 32)
	topic[0] = 1
	withUpdate := feedManifest(topic)
	empty := feedManifest(make([]byte, 32))

	// A v2 update wraps the site manifest's root chunk itself.
	putter, err := feeds.NewPutter(store.putter(), signer, topic)
	if err != nil {
		t.Fatal(err)
	}
	root := store.chunks[site.String()]
	if err := putter.Put(ctx, sequence.NewIndex(0), root[swarm.SpanSize:]); err != nil {
		t.Fatalf("put feed update: %v", err)
	}

	env := newBytesEnv(t, store)
	resp, body := bytesRequest(t, http.MethodGet, env+"/bzz/"+withUpdate+"/a.txt", nil)
	if resp.StatusCode != http.StatusOK || string(body) != "abcdefghijklmnopqrstuvwxyz" {
		t.Fatalf("through the feed: status %d, body %q", resp.StatusCode, body)
	}
	for k, want := range map[string]string{
		"Swarm-Feed-Index":            "0000000000000000",
		"Swarm-Feed-Resolved-Version": "v2",
		"ETag":                        "",
	} {
		if got := resp.Header.Get(k); got != want {
			t.Errorf("%s = %q, want %q", k, got, want)
		}
	}

	resp, body = bytesRequest(t, http.MethodGet, env+"/bzz/"+empty+"/", nil)
	if resp.StatusCode != http.StatusNotFound {
		t.Errorf("feed without updates: status %d, want 404 (body %s)", resp.StatusCode, body)
	}
}

// TestBzzGetProxied checks that the /bzz reads the envelope doesn't serve
// itself reach bee unchanged, and that a <cid>.swarm.localhost host goes to
// bee whatever the path, as bee serves it as a website.
func TestBzzGetProxied(t *testing.T) {
	const ref = "aa00000000000000000000000000000000000000000000000000000000000000"
	tests := []struct {
		name, method, path, host string
		header                   map[string]string
		noNode                   bool
	}{
		{"ens name without a resolver", http.MethodGet, "/bzz/swarm.eth/", "", nil, false},
		{"not hex", http.MethodGet, "/bzz/zz/", "", nil, false},
		{"act without access control", http.MethodGet, "/bzz/" + ref + "/", "", map[string]string{"Swarm-Act-Publisher": testPublisher, "Swarm-Act-History-Address": ref}, false},
		{"bad level", http.MethodGet, "/bzz/" + ref + "/a.txt", "", map[string]string{"Swarm-Redundancy-Level": "9"}, false},
		{"cache off", http.MethodGet, "/bzz/" + ref + "/a.txt", "", map[string]string{"Swarm-Cache": "false"}, false},
		{"no node", http.MethodGet, "/bzz/" + ref + "/", "", nil, true},
		{"post", http.MethodPost, "/bzz/" + ref + "/", "", nil, false},
		{"redirect with another method", http.MethodDelete, "/bzz/" + ref, "", nil, false},
		{"subdomain bzz", http.MethodGet, "/bzz/" + ref + "/", "bah5acgza.swarm.localhost:1733", nil, false},
		{"subdomain bytes", http.MethodGet, "/bytes/" + ref, "bah5acgza.swarm.localhost", nil, false},
		{"subdomain chunks", http.MethodGet, "/chunks/" + ref, "BAH5ACGZA.Swarm.Localhost:1733", nil, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var got string
			bee := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				got = r.Method + " " + r.URL.Path
				w.Header().Set("X-From-Bee", "yes")
			}))
			defer bee.Close()
			beeURL, _ := url.Parse(bee.URL)
			api := &Api{beeURL: beeURL}
			store := newChunkStore()
			if !tc.noNode {
				api.chunks = store
			}
			srv := httptest.NewServer(api.newRouter())
			defer srv.Close()

			req, _ := http.NewRequestWithContext(t.Context(), tc.method, srv.URL+tc.path, nil)
			if tc.host != "" {
				req.Host = tc.host
			}
			for k, v := range tc.header {
				req.Header.Set(k, v)
			}
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			resp.Body.Close()
			if resp.Header.Get("X-From-Bee") != "yes" {
				t.Fatalf("answered by the envelope (status %d), want bee", resp.StatusCode)
			}
			if want := tc.method + " " + tc.path; got != want {
				t.Errorf("bee got %q, want %q", got, want)
			}
			if store.gets != 0 {
				t.Errorf("envelope retrieved %d chunks", store.gets)
			}
		})
	}
}

// TestBytesGetV1 checks that /v1/bytes/{address} is served in-process too,
// as bee serves its routes under /v1.
func TestBytesGetV1(t *testing.T) {
	store := newChunkStore()
	data := testData(100)
	ref := store.split(t, data, false, redundancy.NONE)
	env := newBytesEnv(t, store)
	resp, body := bytesRequest(t, http.MethodGet, env+"/v1/bytes/"+ref.String(), nil)
	if resp.StatusCode != http.StatusOK || string(body) != string(data) {
		t.Fatalf("status %d, %d bytes, want 200 and the %d bytes split", resp.StatusCode, len(body), len(data))
	}
	if got := resp.Header.Get("Content-Length"); got != strconv.Itoa(len(data)) {
		t.Errorf("Content-Length = %q, want %d", got, len(data))
	}
}

func readAll(t *testing.T, resp *http.Response) string {
	t.Helper()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	return string(b)
}
