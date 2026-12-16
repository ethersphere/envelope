// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package envapi

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/ethersphere/bee/v2/pkg/cac"
	"github.com/ethersphere/bee/v2/pkg/log"
	"github.com/ethersphere/bee/v2/pkg/swarm"
)

// TestOperatorErrorLogs checks that the routes the envelope serves itself
// log their failures at error level, where bee's handlers do, and not only
// at debug level: an operator running at the default verbosity sees them.
func TestOperatorErrorLogs(t *testing.T) {
	ch, _ := cac.New([]byte("chunk for the log test"))
	logSOC := newTestSOC(t, "soc for the log test")
	unknownID := hex.EncodeToString(bytes.Repeat([]byte{0xcc}, 32))
	// Distinct chunks, more than the small batch below has slots for.
	overissue := make([]byte, 5*swarm.ChunkSize)
	_, _ = rand.Read(overissue)

	tests := []struct {
		name   string
		setup  func(e *stampingEnv, chunks *fakeChunks)
		method string
		path   func(e *stampingEnv) string
		header map[string]string
		body   []byte
		want   string
	}{
		{
			name:   "chunk stamping",
			method: http.MethodPost,
			path:   func(*stampingEnv) string { return "/chunks" },
			header: map[string]string{"Swarm-Postage-Batch-Id": unknownID},
			body:   ch.Data(),
			want:   "chunk stamping failed",
		},
		{
			name:   "chunk upload",
			setup:  func(_ *stampingEnv, c *fakeChunks) { c.uploadErr = errors.New("push failed") },
			method: http.MethodPost,
			path:   func(*stampingEnv) string { return "/chunks" },
			body:   ch.Data(),
			want:   "chunk upload failed",
		},
		{
			name:   "chunk tag",
			method: http.MethodPost,
			path:   func(*stampingEnv) string { return "/chunks" },
			header: map[string]string{"Swarm-Tag": "999", "Swarm-Postage-Stamp": hex.EncodeToString(testStamp(t))},
			body:   ch.Data(),
			want:   "get or create tag failed",
		},
		{
			name:   "soc tag",
			method: http.MethodPost,
			path:   func(*stampingEnv) string { return logSOC.path() },
			header: map[string]string{"Swarm-Tag": "999", "Swarm-Postage-Stamp": hex.EncodeToString(testStamp(t))},
			body:   logSOC.body,
			want:   "get or create tag failed",
		},
		{
			name:   "bytes tag",
			method: http.MethodPost,
			path:   func(*stampingEnv) string { return "/bytes" },
			header: map[string]string{"Swarm-Tag": "999"},
			body:   []byte("data"),
			want:   "get or create tag failed",
		},
		{
			name:   "bytes stamper",
			method: http.MethodPost,
			path:   func(*stampingEnv) string { return "/bytes" },
			header: map[string]string{"Swarm-Postage-Batch-Id": unknownID, "Swarm-Deferred-Upload": "false"},
			body:   []byte("data"),
			want:   "get putter failed",
		},
		{
			name:   "bytes push",
			setup:  func(_ *stampingEnv, c *fakeChunks) { c.uploadErr = errors.New("push failed") },
			method: http.MethodPost,
			path:   func(*stampingEnv) string { return "/bytes" },
			header: map[string]string{"Swarm-Deferred-Upload": "false"},
			body:   []byte("data"),
			want:   "done split failed",
		},
		{
			name: "bytes split",
			setup: func(e *stampingEnv, _ *fakeChunks) {
				*e = *newStampingEnv(t, testBatch{id: e.batch.id, depth: 2, bucketDepth: 1, immutable: true, onChain: true})
			},
			method: http.MethodPost,
			path:   func(*stampingEnv) string { return "/bytes" },
			header: map[string]string{"Swarm-Deferred-Upload": "false"},
			body:   overissue,
			want:   "split write all failed",
		},
		{
			name:   "stewardship re-upload",
			method: http.MethodPut,
			path:   func(*stampingEnv) string { return "/stewardship/" + strings.Repeat("ab", 32) },
			header: map[string]string{"Swarm-Postage-Batch-Id": hex.EncodeToString(usableBatch().id)},
			want:   "re-upload failed",
		},
		{
			name:   "stewardship check",
			method: http.MethodGet,
			path:   func(*stampingEnv) string { return "/stewardship/" + strings.Repeat("ab", 32) },
			want:   "is retrievable",
		},
		{
			name:   "stamp signing",
			method: http.MethodPost,
			path:   func(*stampingEnv) string { return "/envelope/" + strings.Repeat("ab", 32) },
			header: map[string]string{"Swarm-Postage-Batch-Id": unknownID},
			want:   "sign stamp: get stamper failed",
		},
		{
			name:   "stamp read",
			method: http.MethodGet,
			path:   func(*stampingEnv) string { return "/stamps/" + unknownID },
			want:   "get stamp issuer: get issuer failed",
		},
		{
			name: "postage sync",
			setup: func(e *stampingEnv, _ *fakeChunks) {
				e.stamping.SyncStatus = func() (bool, error) { return false, nil }
			},
			method: http.MethodGet,
			path:   func(*stampingEnv) string { return "/stamps" },
			want:   "postage access: syncing in progress",
		},
		{
			name:   "label body",
			method: http.MethodPatch,
			path:   func(e *stampingEnv) string { return "/stamps/" + hex.EncodeToString(e.batch.id) },
			body:   []byte("{"),
			want:   "patch stamp: decode body failed",
		},
		{
			name:   "label update",
			method: http.MethodPatch,
			path:   func(*stampingEnv) string { return "/stamps/" + unknownID },
			body:   []byte(`{"label":"x"}`),
			want:   "patch stamp: update label failed",
		},
		{
			name:   "tag read",
			method: http.MethodGet,
			path:   func(*stampingEnv) string { return "/tags/999" },
			want:   "tag not found",
		},
		{
			name:   "tag patch body",
			method: http.MethodPatch,
			path:   func(*stampingEnv) string { return "/tags/999" },
			body:   []byte("{"),
			want:   "unmarshal tag name failed",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			e := newStampingEnv(t, usableBatch())
			chunks := &fakeChunks{}
			if tc.setup != nil {
				tc.setup(e, chunks)
			}
			header := tc.header
			if header == nil && tc.method == http.MethodPost && tc.path(e) == "/chunks" {
				header = map[string]string{"Swarm-Postage-Stamp": hex.EncodeToString(testStamp(t))}
			}
			if tc.path(e) == "/bytes" && header["Swarm-Postage-Batch-Id"] == "" {
				header["Swarm-Postage-Batch-Id"] = hex.EncodeToString(e.batch.id)
			}

			var buf syncBuffer
			logger := log.NewLogger("envelope-test", log.WithSink(&buf), log.WithVerbosity(log.VerbosityInfo))
			bee := httptest.NewServer(&fakeBee{})
			t.Cleanup(bee.Close)
			beeURL, _ := url.Parse(bee.URL)
			env := httptest.NewServer((&Api{logger: logger, beeURL: beeURL, chunks: chunks, stamping: e.stamping, uploads: newUploadStore(t), stewardship: &fakeStewardship{err: errors.New("check failed")}}).newRouter())
			t.Cleanup(env.Close)

			req, err := http.NewRequestWithContext(t.Context(), tc.method, env.URL+tc.path(e), bytes.NewReader(tc.body))
			if err != nil {
				t.Fatal(err)
			}
			for k, v := range header {
				req.Header.Set(k, v)
			}
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			body, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			if resp.StatusCode < http.StatusBadRequest {
				t.Fatalf("got %d %s, want a failure", resp.StatusCode, body)
			}

			got := buf.String()
			for _, want := range []string{`"level"="error"`, `"msg"="` + tc.want + `"`} {
				if !strings.Contains(got, want) {
					t.Errorf("log %q does not contain %q", got, want)
				}
			}
		})
	}
}
