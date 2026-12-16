// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package envapi

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/ethersphere/bee/v2/pkg/cac"
	"github.com/ethersphere/bee/v2/pkg/node"
	"github.com/ethersphere/bee/v2/pkg/postage"
	postagetesting "github.com/ethersphere/bee/v2/pkg/postage/testing"
	"github.com/ethersphere/bee/v2/pkg/pusher"
	"github.com/ethersphere/bee/v2/pkg/storage"
	testingc "github.com/ethersphere/bee/v2/pkg/storage/testing"
	"github.com/ethersphere/bee/v2/pkg/swarm"
)

// chunkPostEnv starts the envelope with chunks as its node service, in front
// of a fake bee. It returns the envelope URL and the fake bee.
func chunkPostEnv(t *testing.T, chunks *fakeChunks, allowedOrigins ...string) (string, *fakeBee) {
	t.Helper()
	bee := &fakeBee{}
	beeSrv := httptest.NewServer(bee)
	t.Cleanup(beeSrv.Close)
	beeURL, _ := url.Parse(beeSrv.URL)
	api := &Api{beeURL: beeURL, corsAllowedOrigins: allowedOrigins}
	if chunks != nil {
		api.chunks = chunks
	}
	env := httptest.NewServer(api.newRouter())
	t.Cleanup(env.Close)
	return env.URL, bee
}

func testStamp(t *testing.T) []byte {
	t.Helper()
	b, err := postagetesting.MustNewStamp().MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func postChunk(t *testing.T, client *http.Client, url string, body []byte, header map[string]string) *http.Response {
	t.Helper()
	req, _ := http.NewRequestWithContext(t.Context(), http.MethodPost, url+"/chunks", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/octet-stream")
	for k, v := range header {
		req.Header.Set(k, v)
	}
	if client == nil {
		client = http.DefaultClient
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("post: %v", err)
	}
	return resp
}

// TestChunkPostInProcess checks that POST /chunks with a caller's stamp is
// pushed through the node service and answered as bee answers it.
func TestChunkPostInProcess(t *testing.T) {
	ch, err := cac.New([]byte("in-process chunk"))
	if err != nil {
		t.Fatal(err)
	}
	soch := testingc.GenerateTestRandomSoChunk(t, testingc.GenerateTestRandomChunk())

	for _, tc := range []struct {
		name  string
		chunk swarm.Chunk
	}{
		{"cac", ch},
		{"soc", soch},
	} {
		t.Run(tc.name, func(t *testing.T) {
			chunks := &fakeChunks{}
			env, bee := chunkPostEnv(t, chunks)
			stamp := testStamp(t)

			resp := postChunk(t, nil, env, tc.chunk.Data(), map[string]string{"Swarm-Postage-Stamp": hex.EncodeToString(stamp)})
			body, _ := io.ReadAll(resp.Body)
			resp.Body.Close()

			if resp.StatusCode != http.StatusCreated {
				t.Fatalf("status = %d, want 201 (body %s)", resp.StatusCode, body)
			}
			if bee.method != "" {
				t.Fatalf("bee api called: %s %s", bee.method, bee.path)
			}
			var got struct {
				Reference string `json:"reference"`
			}
			if err := json.Unmarshal(body, &got); err != nil || got.Reference != tc.chunk.Address().String() {
				t.Fatalf("body = %s, want reference %s", body, tc.chunk.Address())
			}
			if ct := resp.Header.Get("Content-Type"); ct != "application/json; charset=utf-8" {
				t.Fatalf("Content-Type = %q", ct)
			}
			if h := resp.Header.Get("Access-Control-Expose-Headers"); h != "Swarm-Tag" {
				t.Fatalf("Access-Control-Expose-Headers = %q, want Swarm-Tag", h)
			}
			if h := resp.Header.Get("X-Content-Type-Options"); h != "nosniff" {
				t.Fatalf("X-Content-Type-Options = %q, want nosniff", h)
			}
			if len(chunks.uploads) != 1 {
				t.Fatalf("node got %d uploads, want 1", len(chunks.uploads))
			}
			up := chunks.uploads[0]
			if !up.addr.Equal(tc.chunk.Address()) || !bytes.Equal(up.data, tc.chunk.Data()) || !bytes.Equal(up.stamp, stamp) {
				t.Fatalf("node got upload %s, want %s with the caller's data and stamp", up.addr, tc.chunk.Address())
			}
		})
	}
}

// TestChunkPostFallsBackToBee checks that the uploads the in-process handler
// doesn't implement reach bee, and that the node is not asked for them.
// The envelope here has no upload store, so tagged uploads go to bee too
// (chunk_stored_test.go covers them with one).
func TestChunkPostFallsBackToBee(t *testing.T) {
	ch, _ := cac.New([]byte("proxied chunk"))
	stamp := hex.EncodeToString(testStamp(t))
	batch := strings.Repeat("ab", 32)

	withStamp := map[string]string{"Swarm-Postage-Stamp": stamp}
	tooLarge := pattern(swarm.SocMaxChunkSize + 1)

	tests := []struct {
		name    string
		header  map[string]string
		body    []byte
		chunked bool // send without Content-Length
		node    bool
	}{
		{"batch id", map[string]string{"Swarm-Postage-Batch-Id": batch}, ch.Data(), false, true},
		{"batch id and stamp", map[string]string{"Swarm-Postage-Batch-Id": batch, "Swarm-Postage-Stamp": stamp}, ch.Data(), false, true},
		{"tag", map[string]string{"Swarm-Postage-Stamp": stamp, "Swarm-Tag": "1"}, ch.Data(), false, true},
		{"no stamp", nil, ch.Data(), false, true},
		{"stamp not hex", map[string]string{"Swarm-Postage-Stamp": "zz"}, ch.Data(), false, true},
		{"stamp too short", map[string]string{"Swarm-Postage-Stamp": "abcd"}, ch.Data(), false, true},
		{"no node", withStamp, ch.Data(), false, false},
		{"short data", withStamp, make([]byte, swarm.SpanSize-1), false, true},
		{"not a chunk", withStamp, make([]byte, swarm.ChunkWithSpanSize+1), false, true},
		{"too large", withStamp, tooLarge, false, true},
		{"too large without length", withStamp, tooLarge, true, true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var chunks *fakeChunks
			if tc.node {
				chunks = &fakeChunks{}
			}
			env, bee := chunkPostEnv(t, chunks)
			var body io.Reader = bytes.NewReader(tc.body)
			if tc.chunked {
				body = io.MultiReader(body) // hides the length from the client
			}
			req, _ := http.NewRequestWithContext(t.Context(), http.MethodPost, env+"/chunks", body)
			for k, v := range tc.header {
				req.Header.Set(k, v)
			}
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatalf("post: %v", err)
			}
			resp.Body.Close()
			if resp.StatusCode != http.StatusCreated || resp.Header.Get("X-From-Bee") != "yes" {
				t.Fatalf("status = %d, from bee = %q; want bee's 201", resp.StatusCode, resp.Header.Get("X-From-Bee"))
			}
			if bee.method != http.MethodPost || bee.path != "/chunks" || bee.body != string(tc.body) {
				t.Fatalf("bee got %s %s with %d bytes, want the %d bytes sent", bee.method, bee.path, len(bee.body), len(tc.body))
			}
			if chunks != nil && len(chunks.uploads) != 0 {
				t.Fatalf("node got %d uploads, want none", len(chunks.uploads))
			}
		})
	}
}

// TestChunkPostErrors checks that failures get bee's status and message.
func TestChunkPostErrors(t *testing.T) {
	ch, _ := cac.New([]byte("failing chunk"))
	invalid := func(err error) error {
		return &node.ChunkError{Address: ch.Address(), Code: node.ChunkErrorInvalid, Err: err}
	}
	failed := func(code node.ChunkErrorCode, err error) error {
		return &node.ChunkError{Address: ch.Address(), Code: code, Err: err}
	}

	tests := []struct {
		name      string
		body      []byte
		uploadErr error
		status    int
		message   string
	}{
		{"unknown batch", ch.Data(), invalid(fmt.Errorf("get batch: %w", storage.ErrNotFound)), http.StatusBadRequest, "invalid batch id"},
		{"no chain", ch.Data(), invalid(fmt.Errorf("get batch: %w", postage.ErrChainDisabled)), http.StatusBadRequest, "invalid batch id"},
		{"batch not usable", ch.Data(), invalid(fmt.Errorf("batch too new: %w", postage.ErrNotUsable)), http.StatusUnprocessableEntity, "batch not usable yet or does not exist"},
		{"wrong signer", ch.Data(), invalid(postage.ErrOwnerMismatch), http.StatusBadRequest, "stamp signature is invalid"},
		{"wrong bucket", ch.Data(), invalid(postage.ErrBucketMismatch), http.StatusBadRequest, "stamp is invalid"},
		{"signer not recoverable", ch.Data(), invalid(io.ErrUnexpectedEOF), http.StatusInternalServerError, "chunk write error"},
		// The batch went between the node's check and the push (bee's own
		// POST /chunks answers 201 there, for a chunk it never pushed).
		{"batch gone before the push", ch.Data(), invalid(fmt.Errorf("%w: batch gone before the push: %w", node.ErrChunkNotPushed, storage.ErrNotFound)), http.StatusBadRequest, "invalid batch id"},
		{"no node took it", ch.Data(), failed(node.ChunkErrorUnavailable, pusher.ErrCouldNotSync), http.StatusInternalServerError, "could not sync chunk"},
		{"timeout", ch.Data(), failed(node.ChunkErrorInternal, context.DeadlineExceeded), http.StatusInternalServerError, "done split failed"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			chunks := &fakeChunks{uploadErr: tc.uploadErr}
			env, bee := chunkPostEnv(t, chunks)
			resp := postChunk(t, nil, env, tc.body, map[string]string{"Swarm-Postage-Stamp": hex.EncodeToString(testStamp(t))})
			body, _ := io.ReadAll(resp.Body)
			resp.Body.Close()

			if bee.method != "" {
				t.Fatalf("bee api called: %s %s", bee.method, bee.path)
			}
			var got struct {
				Code    int    `json:"code"`
				Message string `json:"message"`
			}
			if err := json.Unmarshal(body, &got); err != nil {
				t.Fatalf("body %q: %v", body, err)
			}
			if resp.StatusCode != tc.status || got.Code != tc.status || got.Message != tc.message {
				t.Fatalf("got %d %s, want %d %q", resp.StatusCode, body, tc.status, tc.message)
			}
		})
	}
}

// TestChunkPostGzip checks that the response is compressed for clients that
// accept gzip, as bee compresses its POST responses.
func TestChunkPostGzip(t *testing.T) {
	ch, _ := cac.New([]byte("gzip chunk"))
	env, _ := chunkPostEnv(t, &fakeChunks{})
	client := &http.Client{Transport: &http.Transport{DisableCompression: true}}
	defer client.CloseIdleConnections()

	resp := postChunk(t, client, env, ch.Data(), map[string]string{
		"Swarm-Postage-Stamp": hex.EncodeToString(testStamp(t)),
		"Accept-Encoding":     "gzip",
	})
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusCreated || resp.Header.Get("Content-Encoding") != "gzip" {
		t.Fatalf("status = %d, Content-Encoding = %q; want 201 gzip", resp.StatusCode, resp.Header.Get("Content-Encoding"))
	}
	zr, err := gzip.NewReader(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(zr)
	if !strings.Contains(string(body), ch.Address().String()) {
		t.Fatalf("body = %s, want the reference", body)
	}
}

// TestChunkPostCrossOrigin checks that a browser page that may not use the
// API can't upload, and that allowed pages get bee's CORS headers.
func TestChunkPostCrossOrigin(t *testing.T) {
	ch, _ := cac.New([]byte("cors chunk"))
	const allowed = "https://app.example"

	tests := []struct {
		name, origin, fetchSite string
		status                  int
	}{
		{"other origin", "https://evil.example", "", http.StatusForbidden},
		{"cross-site fetch", "https://evil.example", "cross-site", http.StatusForbidden},
		{"allowed origin", allowed, "cross-site", http.StatusCreated},
		{"same origin fetch", "https://evil.example", "same-origin", http.StatusCreated},
		{"no origin", "", "", http.StatusCreated},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			chunks := &fakeChunks{}
			env, _ := chunkPostEnv(t, chunks, allowed)
			header := map[string]string{"Swarm-Postage-Stamp": hex.EncodeToString(testStamp(t))}
			if tc.origin != "" {
				header["Origin"] = tc.origin
			}
			if tc.fetchSite != "" {
				header["Sec-Fetch-Site"] = tc.fetchSite
			}
			resp := postChunk(t, nil, env, ch.Data(), header)
			body, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			if resp.StatusCode != tc.status {
				t.Fatalf("status = %d, want %d (body %s)", resp.StatusCode, tc.status, body)
			}
			if tc.status == http.StatusForbidden {
				if len(chunks.uploads) != 0 {
					t.Fatal("forbidden upload reached the node")
				}
				if !strings.Contains(string(body), "cross origin request not allowed") {
					t.Fatalf("body = %s", body)
				}
			}
			if tc.origin == allowed && resp.Header.Get("Access-Control-Allow-Origin") != allowed {
				t.Fatalf("Access-Control-Allow-Origin = %q, want %q", resp.Header.Get("Access-Control-Allow-Origin"), allowed)
			}
		})
	}
}

// pattern returns n bytes that differ from one position to the next.
func pattern(n int) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(i*7 + i/4096)
	}
	return b
}
