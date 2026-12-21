// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package envapi

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"testing"

	"github.com/ethersphere/bee/v2/pkg/cac"
	"github.com/ethersphere/bee/v2/pkg/crypto"
	"github.com/ethersphere/bee/v2/pkg/soc"
	"github.com/ethersphere/bee/v2/pkg/storage"
	"github.com/ethersphere/bee/v2/pkg/swarm"
	"github.com/ethersphere/bee/v2/pkg/topology"
	"github.com/ethersphere/envelope/pkg/file/redundancy"
)

func socGetPath(s testSOC) string { return "/soc/" + s.owner + "/" + s.id }

func getSOC(t *testing.T, env, path string, header map[string]string) (*http.Response, []byte) {
	t.Helper()
	return bytesRequest(t, http.MethodGet, env+path, header)
}

func storeSOC(store *chunkStore, s testSOC) {
	store.chunks[s.chunk.Address().String()] = s.chunk.Data()
}

// wrapRoot signs a SOC whose wrapped chunk is root, already in store.
func wrapRoot(t *testing.T, root swarm.Chunk) testSOC {
	t.Helper()
	key, err := crypto.GenerateSecp256k1Key()
	if err != nil {
		t.Fatal(err)
	}
	owner, err := crypto.NewEthereumAddress(key.PublicKey)
	if err != nil {
		t.Fatal(err)
	}
	id := bytes.Repeat([]byte{7}, swarm.HashSize)
	ch, err := soc.New(id, root).Sign(crypto.NewDefaultSigner(key))
	if err != nil {
		t.Fatal(err)
	}
	s, err := soc.FromChunk(ch)
	if err != nil {
		t.Fatal(err)
	}
	return testSOC{
		owner: hex.EncodeToString(owner),
		id:    hex.EncodeToString(id),
		sig:   hex.EncodeToString(s.Signature()),
		body:  root.Data(),
		chunk: ch,
	}
}

func wantSOCHeaders(t *testing.T, resp *http.Response, sig string, joined bool) {
	t.Helper()
	if got := resp.Header.Get("Swarm-Soc-Signature"); got != sig {
		t.Errorf("Swarm-Soc-Signature = %q, want %q", got, sig)
	}
	if got := resp.Header.Get("Content-Type"); got != "application/octet-stream" {
		t.Errorf("Content-Type = %q, want application/octet-stream", got)
	}
	expose := resp.Header.Values("Access-Control-Expose-Headers")
	if !containsHeaderToken(expose, "Swarm-Soc-Signature") {
		t.Errorf("Access-Control-Expose-Headers = %q, want Swarm-Soc-Signature", expose)
	}
	if joined && !containsHeaderToken(expose, "Content-Disposition") {
		t.Errorf("Access-Control-Expose-Headers = %q, want Content-Disposition", expose)
	}
}

func containsHeaderToken(values []string, token string) bool {
	for _, v := range values {
		for _, part := range strings.Split(v, ",") {
			if strings.TrimSpace(part) == token {
				return true
			}
		}
	}
	return false
}

func apiMessage(t *testing.T, body []byte) string {
	t.Helper()
	var e struct {
		Message string `json:"message"`
	}
	if err := json.Unmarshal(body, &e); err != nil {
		t.Fatalf("error body %q: %v", body, err)
	}
	return e.Message
}

// TestSOCGetInProcess checks that GET /soc returns the wrapped payload with
// bee's signature headers, without touching bee's HTTP API.
func TestSOCGetInProcess(t *testing.T) {
	s := newTestSOC(t, "soc payload")
	store := newChunkStore()
	storeSOC(store, s)
	env := newBytesEnv(t, store)

	resp, body := getSOC(t, env, socGetPath(s), nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200 (body %s)", resp.StatusCode, body)
	}
	if !bytes.Equal(body, s.body[swarm.SpanSize:]) {
		t.Fatalf("body = %q, want the wrapped payload", body)
	}
	wantSOCHeaders(t, resp, s.sig, true)
	wrapped, err := cac.NewWithDataSpan(s.body)
	if err != nil {
		t.Fatal(err)
	}
	if got := resp.Header.Get("ETag"); got != strconv.Quote(wrapped.Address().String()) {
		t.Errorf("ETag = %q, want the wrapped chunk address", got)
	}
}

// TestSOCGetOnlyRootChunk checks that Swarm-Only-Root-Chunk returns the
// wrapped chunk with its span and an explicit Content-Length.
func TestSOCGetOnlyRootChunk(t *testing.T) {
	s := newTestSOC(t, "soc root chunk")
	store := newChunkStore()
	storeSOC(store, s)
	env := newBytesEnv(t, store)

	resp, body := getSOC(t, env, socGetPath(s), map[string]string{"Swarm-Only-Root-Chunk": "true"})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200 (body %s)", resp.StatusCode, body)
	}
	if !bytes.Equal(body, s.body) {
		t.Fatalf("body is %d bytes, want the wrapped chunk (%d)", len(body), len(s.body))
	}
	if got := resp.Header.Get("Content-Length"); got != strconv.Itoa(len(s.body)) {
		t.Errorf("Content-Length = %q, want %d", got, len(s.body))
	}
	wantSOCHeaders(t, resp, s.sig, false)
}

// TestSOCGetJoinsWrappedTree checks that GET /soc joins a wrapped payload
// that is a multi-chunk tree: the wrapped root is not stored at its own
// address, so the joiner must use the chunk the SOC already holds.
func TestSOCGetJoinsWrappedTree(t *testing.T) {
	store := newChunkStore()
	data := testData(10 * swarm.ChunkSize)
	ref := store.split(t, data, false, redundancy.NONE)
	root := swarm.NewChunk(ref, store.chunks[ref.String()])
	delete(store.chunks, ref.String())
	s := wrapRoot(t, root)
	storeSOC(store, s)
	env := newBytesEnv(t, store)

	resp, body := getSOC(t, env, socGetPath(s), nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200 (body %s)", resp.StatusCode, body)
	}
	if !bytes.Equal(body, data) {
		t.Fatalf("body is %d bytes, want the %d bytes of the wrapped tree", len(body), len(data))
	}
	wantSOCHeaders(t, resp, s.sig, true)
}

// TestSOCGetRange checks that a Range request on GET /soc is answered as
// bee answers a joined download.
func TestSOCGetRange(t *testing.T) {
	s := newTestSOC(t, "0123456789")
	store := newChunkStore()
	storeSOC(store, s)
	env := newBytesEnv(t, store)

	resp, body := getSOC(t, env, socGetPath(s), map[string]string{"Range": "bytes=2-5"})
	if resp.StatusCode != http.StatusPartialContent {
		t.Fatalf("status = %d, want 206 (body %s)", resp.StatusCode, body)
	}
	if string(body) != "2345" {
		t.Fatalf("body = %q, want 2345", body)
	}
}

// TestSOCGetErrors checks that GET /soc failures get bee's status and
// message: missing and unreachable SOCs are 404, a chunk that is not a SOC
// is 500.
func TestSOCGetErrors(t *testing.T) {
	s := newTestSOC(t, "missing soc")
	payload, err := cac.New([]byte("not a soc"))
	if err != nil {
		t.Fatal(err)
	}

	tests := []struct {
		name    string
		store   *chunkStore
		path    string
		status  int
		message string
	}{
		{"missing", newChunkStore(), socGetPath(s), http.StatusNotFound, "requested chunk cannot be retrieved"},
		{"no peers", &chunkStore{chunks: map[string][]byte{}, err: topology.ErrNotFound}, socGetPath(s), http.StatusNotFound, "requested chunk cannot be retrieved"},
		{"not found error", &chunkStore{chunks: map[string][]byte{}, err: storage.ErrNotFound}, socGetPath(s), http.StatusNotFound, "requested chunk cannot be retrieved"},
		{"not a soc", &chunkStore{chunks: map[string][]byte{s.chunk.Address().String(): payload.Data()}}, socGetPath(s), http.StatusInternalServerError, "chunk is not a single owner chunk"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			env := newBytesEnv(t, tc.store)
			resp, body := getSOC(t, env, tc.path, nil)
			if resp.StatusCode != tc.status {
				t.Fatalf("status = %d, want %d (body %s)", resp.StatusCode, tc.status, body)
			}
			if got := apiMessage(t, body); got != tc.message {
				t.Fatalf("message = %q, want %q", got, tc.message)
			}
		})
	}
}

// TestSOCGetProxied checks that the GET /soc requests the envelope doesn't
// serve itself reach bee, and that HEAD does too.
func TestSOCGetProxied(t *testing.T) {
	s := newTestSOC(t, "proxied soc")
	path := socGetPath(s)
	tests := []struct {
		name   string
		method string
		path   string
		header map[string]string
		noNode bool
	}{
		{"head", http.MethodHead, path, nil, false},
		{"owner not hex", http.MethodGet, "/soc/zz/" + s.id, nil, false},
		{"id not hex", http.MethodGet, "/soc/" + s.owner + "/zz", nil, false},
		{"only root not a bool", http.MethodGet, path, map[string]string{"Swarm-Only-Root-Chunk": "maybe"}, false},
		{"cache off", http.MethodGet, path, map[string]string{"Swarm-Cache": "false"}, false},
		{"bad timeout", http.MethodGet, path, map[string]string{"Swarm-Chunk-Retrieval-Timeout": "soon"}, false},
		{"no node", http.MethodGet, path, nil, true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var got string
			bee := newFakeBeeCapture(t, &got)
			var chunks *chunkStore
			if !tc.noNode {
				chunks = newChunkStore()
			}
			env := newSOCGetEnv(t, bee, chunks)
			resp, _ := bytesRequest(t, tc.method, env+tc.path, tc.header)
			if resp.Header.Get("X-From-Bee") != "yes" {
				t.Fatalf("status %d, from bee = %q; want bee's answer", resp.StatusCode, resp.Header.Get("X-From-Bee"))
			}
			if got != tc.method+" "+tc.path {
				t.Fatalf("bee got %q, want %s %s", got, tc.method, tc.path)
			}
		})
	}
}

func newFakeBeeCapture(t *testing.T, got *string) http.Handler {
	t.Helper()
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		*got = r.Method + " " + r.URL.Path
		w.Header().Set("X-From-Bee", "yes")
		w.WriteHeader(http.StatusOK)
	})
}

func newSOCGetEnv(t *testing.T, bee http.Handler, chunks *chunkStore) string {
	t.Helper()
	beeSrv := httptest.NewServer(bee)
	t.Cleanup(beeSrv.Close)
	beeURL, err := url.Parse(beeSrv.URL)
	if err != nil {
		t.Fatal(err)
	}
	api := &Api{beeURL: beeURL}
	if chunks != nil {
		api.chunks = chunks
	}
	srv := httptest.NewServer(api.newRouter())
	t.Cleanup(srv.Close)
	return srv.URL
}
