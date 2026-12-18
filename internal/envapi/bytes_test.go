// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package envapi

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"sync"
	"testing"

	"github.com/ethersphere/bee/v2/pkg/file/pipeline/builder"
	"github.com/ethersphere/bee/v2/pkg/file/redundancy"
	"github.com/ethersphere/bee/v2/pkg/node"
	"github.com/ethersphere/bee/v2/pkg/storage"
	"github.com/ethersphere/bee/v2/pkg/swarm"
	"github.com/ethersphere/bee/v2/pkg/topology"
)

// chunkStore stands in for the node's RPCService on the download path: it
// serves the chunks of the files split into it and records how they were
// asked for. The joiner fetches concurrently, hence the lock.
type chunkStore struct {
	mu     sync.Mutex
	chunks map[string][]byte
	err    error
	gets   int
}

func newChunkStore() *chunkStore { return &chunkStore{chunks: map[string][]byte{}} }

// split stores data as bee's splitter does for POST /bytes and returns the
// reference.
func (s *chunkStore) split(t *testing.T, data []byte, encrypt bool, rLevel redundancy.Level) swarm.Address {
	t.Helper()
	p := builder.NewPipelineBuilder(context.Background(), s.putter(), encrypt, rLevel)
	addr, err := builder.FeedPipeline(context.Background(), p, bytes.NewReader(data))
	if err != nil {
		t.Fatalf("split: %v", err)
	}
	return addr
}

// putter stores chunks in the store.
func (s *chunkStore) putter() storage.Putter {
	return storage.PutterFunc(func(_ context.Context, ch swarm.Chunk) error {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.chunks[ch.Address().String()] = ch.Data()
		return nil
	})
}

func (s *chunkStore) Get(_ context.Context, addr swarm.Address) (swarm.Chunk, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.gets++
	if s.err != nil {
		return nil, s.err
	}
	data, ok := s.chunks[addr.String()]
	if !ok {
		return nil, storage.ErrNotFound
	}
	return swarm.NewChunk(addr, data), nil
}

func (s *chunkStore) Put(context.Context, swarm.Address, []byte, []byte) (*node.UploadReceipt, error) {
	return nil, fmt.Errorf("not on the download path")
}

// testData returns n bytes that differ from chunk to chunk, so no two data
// chunks share an address.
func testData(n int) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(i*31 + i/swarm.ChunkSize)
	}
	return b
}

// newBytesEnv serves the envelope router over store, with a bee that fails
// the test if anything reaches it.
func newBytesEnv(t *testing.T, store node.RPCService) string {
	t.Helper()
	bee := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("bee api called: %s %s", r.Method, r.URL.Path)
	}))
	t.Cleanup(bee.Close)
	beeURL, _ := url.Parse(bee.URL)
	srv := httptest.NewServer((&Api{beeURL: beeURL, chunks: store}).newRouter())
	t.Cleanup(srv.Close)
	return srv.URL
}

func bytesRequest(t *testing.T, method, url string, header map[string]string) (*http.Response, []byte) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), method, url, nil)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	for k, v := range header {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, url, err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	return resp, body
}

// TestBytesGetDirect checks that GET and HEAD /bytes/{address} join the data
// in-process, without touching bee's HTTP API, for files of one chunk, of
// one level of intermediate chunks and of two, encrypted and erasure-coded.
func TestBytesGetDirect(t *testing.T) {
	tests := []struct {
		name    string
		size    int
		encrypt bool
		rLevel  redundancy.Level
	}{
		{"one chunk", 100, false, redundancy.NONE},
		{"empty", 0, false, redundancy.NONE},
		{"one level", 10 * swarm.ChunkSize, false, redundancy.NONE},
		{"two levels", (swarm.Branches + 3) * swarm.ChunkSize, false, redundancy.NONE},
		{"encrypted", 10 * swarm.ChunkSize, true, redundancy.NONE},
		{"erasure coded", 10 * swarm.ChunkSize, false, redundancy.MEDIUM},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			store := newChunkStore()
			data := testData(tc.size)
			ref := store.split(t, data, tc.encrypt, tc.rLevel)
			if tc.encrypt && len(ref.Bytes()) != 2*swarm.HashSize {
				t.Fatalf("encrypted reference is %d bytes, want 64", len(ref.Bytes()))
			}
			env := newBytesEnv(t, store)

			resp, body := bytesRequest(t, http.MethodGet, env+"/bytes/"+ref.String(), nil)
			if resp.StatusCode != http.StatusOK {
				t.Fatalf("GET status = %d, want 200 (body %s)", resp.StatusCode, body)
			}
			if !bytes.Equal(body, data) {
				t.Fatalf("GET body: %d bytes, want the %d bytes split", len(body), len(data))
			}
			wantHeaders := map[string]string{
				"Content-Type":   "application/octet-stream",
				"Content-Length": strconv.Itoa(len(data)),
				"ETag":           strconv.Quote(ref.String()),
				"Accept-Ranges":  "bytes",
			}
			for k, want := range wantHeaders {
				if got := resp.Header.Get(k); got != want {
					t.Errorf("GET %s = %q, want %q", k, got, want)
				}
			}

			resp, body = bytesRequest(t, http.MethodHead, env+"/bytes/"+ref.String(), nil)
			if resp.StatusCode != http.StatusOK || len(body) != 0 {
				t.Fatalf("HEAD: status %d, %d body bytes, want 200 and none", resp.StatusCode, len(body))
			}
			if got := resp.Header.Get("Content-Length"); got != strconv.Itoa(len(data)) {
				t.Errorf("HEAD Content-Length = %q, want %d", got, len(data))
			}
		})
	}
}

// TestBytesGetRecovers checks that a file with a lost data chunk is still
// served whole from its parity chunks, which the joiner recovers without the
// node's cache.
func TestBytesGetRecovers(t *testing.T) {
	store := newChunkStore()
	data := testData(10 * swarm.ChunkSize)
	ref := store.split(t, data, false, redundancy.MEDIUM)

	// Drop the first data chunk: data chunks are the ones whose content is a
	// span of the file followed by its bytes.
	lost := false
	for addr, ch := range store.chunks {
		if len(ch) == swarm.SpanSize+swarm.ChunkSize && bytes.Equal(ch[swarm.SpanSize:], data[:swarm.ChunkSize]) {
			delete(store.chunks, addr)
			lost = true
			break
		}
	}
	if !lost {
		t.Fatal("first data chunk not found in the store")
	}

	env := newBytesEnv(t, store)
	resp, body := bytesRequest(t, http.MethodGet, env+"/bytes/"+ref.String(), nil)
	if resp.StatusCode != http.StatusOK || !bytes.Equal(body, data) {
		t.Fatalf("GET: status %d, %d bytes, want 200 and the %d bytes split", resp.StatusCode, len(body), len(data))
	}
}

// TestBytesGetRange checks Range and conditional requests, which come from
// http.ServeContent as in bee.
func TestBytesGetRange(t *testing.T) {
	store := newChunkStore()
	data := testData(3 * swarm.ChunkSize)
	ref := store.split(t, data, false, redundancy.NONE)
	env := newBytesEnv(t, store)
	url := env + "/bytes/" + ref.String()

	resp, body := bytesRequest(t, http.MethodGet, url, map[string]string{"Range": "bytes=4090-4100"})
	if resp.StatusCode != http.StatusPartialContent || !bytes.Equal(body, data[4090:4101]) {
		t.Fatalf("Range: status %d, body %x, want 206 and %x", resp.StatusCode, body, data[4090:4101])
	}
	if got, want := resp.Header.Get("Content-Range"), fmt.Sprintf("bytes 4090-4100/%d", len(data)); got != want {
		t.Errorf("Content-Range = %q, want %q", got, want)
	}

	resp, _ = bytesRequest(t, http.MethodGet, url, map[string]string{"If-None-Match": strconv.Quote(ref.String())})
	if resp.StatusCode != http.StatusNotModified {
		t.Errorf("If-None-Match with the ETag: status %d, want 304", resp.StatusCode)
	}
}

// TestBytesGetErrors checks that a failed join gets bee's status for it. At
// the default redundancy level the joiner also looks for replicas of a
// missing root chunk, which takes about a second; the cases other than the
// first skip that with level 0.
func TestBytesGetErrors(t *testing.T) {
	const ref = "aa00000000000000000000000000000000000000000000000000000000000000"
	level0 := map[string]string{"Swarm-Redundancy-Level": "0"}
	tests := []struct {
		name   string
		err    error
		header map[string]string
		status int
	}{
		{"not found", nil, nil, http.StatusNotFound},
		{"not found, level 0", nil, level0, http.StatusNotFound},
		{"no peers", topology.ErrNotFound, level0, http.StatusServiceUnavailable},
		{"other error", io.ErrUnexpectedEOF, level0, http.StatusInternalServerError},
		{"not found through the rpc error", &node.ChunkError{Code: node.ChunkErrorNotFound, Err: storage.ErrNotFound}, level0, http.StatusNotFound},
		{"no peers through the rpc error", &node.ChunkError{Code: node.ChunkErrorUnavailable, Err: topology.ErrNotFound}, level0, http.StatusServiceUnavailable},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			store := newChunkStore()
			store.err = tc.err
			env := newBytesEnv(t, store)
			for _, method := range []string{http.MethodGet, http.MethodHead} {
				resp, body := bytesRequest(t, method, env+"/bytes/"+ref, tc.header)
				if resp.StatusCode != tc.status {
					t.Errorf("%s status = %d, want %d (body %s)", method, resp.StatusCode, tc.status, body)
				}
			}
		})
	}
}

// TestBytesGetCache checks that a request that keeps the cache on, as the
// node's Get always does, is served in-process. Swarm-Cache: false goes to
// bee (TestBytesGetProxied).
func TestBytesGetCache(t *testing.T) {
	for _, header := range []string{"", "true", "1"} {
		t.Run("Swarm-Cache="+header, func(t *testing.T) {
			store := newChunkStore()
			ref := store.split(t, testData(5*swarm.ChunkSize), false, redundancy.NONE)
			env := newBytesEnv(t, store)
			h := map[string]string{}
			if header != "" {
				h["Swarm-Cache"] = header
			}
			if resp, body := bytesRequest(t, http.MethodGet, env+"/bytes/"+ref.String(), h); resp.StatusCode != http.StatusOK {
				t.Fatalf("status = %d (body %s)", resp.StatusCode, body)
			}
			store.mu.Lock()
			defer store.mu.Unlock()
			if store.gets == 0 {
				t.Fatal("no chunk retrieved in-process")
			}
		})
	}
}

// TestBytesGetProxied checks that the /bytes reads the envelope doesn't serve
// itself reach bee unchanged.
func TestBytesGetProxied(t *testing.T) {
	const ref = "aa00000000000000000000000000000000000000000000000000000000000000"
	tests := []struct {
		name   string
		method string
		path   string
		header map[string]string
		noNode bool
	}{
		{"ens name without a resolver", http.MethodGet, "/bytes/swarm.eth", nil, false},
		{"short hex", http.MethodGet, "/bytes/aabb", nil, false},
		{"33 bytes", http.MethodGet, "/bytes/" + ref + "aa", nil, false},
		{"not hex", http.MethodGet, "/bytes/" + ref[:62] + "zz", nil, false},
		{"zero reference", http.MethodGet, "/bytes/" + string(bytes.Repeat([]byte("0"), 64)), nil, false},
		{"zero encrypted reference", http.MethodGet, "/bytes/" + string(bytes.Repeat([]byte("0"), 64)) + ref, nil, false},
		{"act without access control", http.MethodGet, "/bytes/" + ref, map[string]string{"Swarm-Act-Publisher": testPublisher, "Swarm-Act-History-Address": ref}, false},
		{"act publisher on head", http.MethodHead, "/bytes/" + ref, map[string]string{"Swarm-Act-Publisher": "02ab"}, false},
		{"cache off", http.MethodGet, "/bytes/" + ref, map[string]string{"Swarm-Cache": "false"}, false},
		{"cache off on head", http.MethodHead, "/bytes/" + ref, map[string]string{"Swarm-Cache": "0"}, false},
		{"bad cache", http.MethodGet, "/bytes/" + ref, map[string]string{"Swarm-Cache": "maybe"}, false},
		{"bad level", http.MethodGet, "/bytes/" + ref, map[string]string{"Swarm-Redundancy-Level": "9"}, false},
		{"bad strategy", http.MethodGet, "/bytes/" + ref, map[string]string{"Swarm-Redundancy-Strategy": "-1"}, false},
		{"bad fallback", http.MethodGet, "/bytes/" + ref, map[string]string{"Swarm-Redundancy-Fallback-Mode": "x"}, false},
		{"bad timeout", http.MethodGet, "/bytes/" + ref, map[string]string{"Swarm-Chunk-Retrieval-Timeout": "soon"}, false},
		{"lookahead too large", http.MethodGet, "/bytes/" + ref, map[string]string{"Swarm-Lookahead-Buffer-Size": "4194305"}, false},
		{"negative lookahead", http.MethodGet, "/bytes/" + ref, map[string]string{"Swarm-Lookahead-Buffer-Size": "-1"}, false},
		{"no node", http.MethodGet, "/bytes/" + ref, nil, true},
		{"post", http.MethodPost, "/bytes/" + ref, nil, false},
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

			resp, _ := bytesRequest(t, tc.method, srv.URL+tc.path, tc.header)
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

// TestBytesGetHeadersAccepted checks that valid download headers keep the
// request in-process.
func TestBytesGetHeadersAccepted(t *testing.T) {
	store := newChunkStore()
	data := testData(2 * swarm.ChunkSize)
	ref := store.split(t, data, false, redundancy.NONE)
	env := newBytesEnv(t, store)
	header := map[string]string{
		"Swarm-Cache":                    "true",
		"Swarm-Redundancy-Level":         "0",
		"Swarm-Redundancy-Strategy":      "3",
		"Swarm-Redundancy-Fallback-Mode": "true",
		"Swarm-Chunk-Retrieval-Timeout":  "5s",
		"Swarm-Lookahead-Buffer-Size":    "0",
	}
	resp, body := bytesRequest(t, http.MethodGet, env+"/bytes/"+ref.String(), header)
	if resp.StatusCode != http.StatusOK || !bytes.Equal(body, data) {
		t.Fatalf("status %d, %d bytes, want 200 and the %d bytes split", resp.StatusCode, len(body), len(data))
	}
}
