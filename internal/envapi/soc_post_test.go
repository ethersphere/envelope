// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package envapi

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"testing"

	"github.com/ethersphere/bee/v2/pkg/cac"
	"github.com/ethersphere/bee/v2/pkg/crypto"
	"github.com/ethersphere/bee/v2/pkg/node"
	"github.com/ethersphere/bee/v2/pkg/postage"
	"github.com/ethersphere/bee/v2/pkg/pusher"
	"github.com/ethersphere/bee/v2/pkg/soc"
	"github.com/ethersphere/bee/v2/pkg/storage"
	"github.com/ethersphere/bee/v2/pkg/swarm"
)

// testSOC is a single-owner chunk as a client uploads it to POST /soc: the
// owner and ID in the path, the signature in the query, the wrapped chunk as
// the body.
type testSOC struct {
	owner, id, sig string
	body           []byte
	chunk          swarm.Chunk // the SOC bee stores
}

func newTestSOC(tb testing.TB, payload string) testSOC {
	tb.Helper()
	key, err := crypto.GenerateSecp256k1Key()
	if err != nil {
		tb.Fatal(err)
	}
	owner, err := crypto.NewEthereumAddress(key.PublicKey)
	if err != nil {
		tb.Fatal(err)
	}
	id := bytes.Repeat([]byte{7}, swarm.HashSize)
	wrapped, err := cac.New([]byte(payload))
	if err != nil {
		tb.Fatal(err)
	}
	ch, err := soc.New(id, wrapped).Sign(crypto.NewDefaultSigner(key))
	if err != nil {
		tb.Fatal(err)
	}
	s, err := soc.FromChunk(ch)
	if err != nil {
		tb.Fatal(err)
	}
	return testSOC{
		owner: hex.EncodeToString(owner),
		id:    hex.EncodeToString(id),
		sig:   hex.EncodeToString(s.Signature()),
		body:  wrapped.Data(),
		chunk: ch,
	}
}

func (s testSOC) path() string { return "/soc/" + s.owner + "/" + s.id + "?sig=" + s.sig }

func postSOC(t *testing.T, env, path string, body []byte, header map[string]string) (*http.Response, []byte) {
	t.Helper()
	req, _ := http.NewRequestWithContext(t.Context(), http.MethodPost, env+path, bytes.NewReader(body))
	for k, v := range header {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("post: %v", err)
	}
	b, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	return resp, b
}

// TestSOCPostInProcess checks that a direct POST /soc upload is pushed
// through the node service, with the caller's stamp or stamped by the
// envelope with a batch ID, and answered as bee answers it.
func TestSOCPostInProcess(t *testing.T) {
	e := newStampingEnv(t, usableBatch())
	s := newTestSOC(t, "soc payload")
	batch := hex.EncodeToString(e.batch.id)

	tests := []struct {
		name   string
		header map[string]string
	}{
		{"caller's stamp", map[string]string{"Swarm-Postage-Stamp": hex.EncodeToString(testStamp(t))}},
		{"batch id", map[string]string{"Swarm-Postage-Batch-Id": batch}},
		{"batch id, deferred false", map[string]string{"Swarm-Postage-Batch-Id": batch, "Swarm-Deferred-Upload": "false"}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			chunks := &fakeChunks{}
			env, bee := stampEnv(t, chunks, e.stamping)
			resp, body := postSOC(t, env, s.path(), s.body, tc.header)
			var got struct {
				Reference string `json:"reference"`
			}
			if resp.StatusCode != http.StatusCreated || json.Unmarshal(body, &got) != nil || got.Reference != s.chunk.Address().String() {
				t.Fatalf("got %d %s, want 201 with reference %s", resp.StatusCode, body, s.chunk.Address())
			}
			if v := resp.Header.Get("Access-Control-Expose-Headers"); v != "Swarm-Tag" {
				t.Fatalf("Access-Control-Expose-Headers = %q, want Swarm-Tag", v)
			}
			if bee.method != "" {
				t.Fatalf("bee api called: %s %s", bee.method, bee.path)
			}
			if len(chunks.uploads) != 1 || !bytes.Equal(chunks.uploads[0].data, s.chunk.Data()) {
				t.Fatalf("node got %d uploads; want the SOC once", len(chunks.uploads))
			}
			if _, ok := tc.header["Swarm-Postage-Batch-Id"]; ok {
				e.checkStamp(t, chunks.uploads[0], s.chunk.Address())
			}
		})
	}
}

// TestSOCPostStampReused checks that a SOC uploaded again through POST /soc
// keeps its stamp index, and that POST /soc and POST /chunks share the node's
// stamping state: the same SOC through either route gets the same index.
func TestSOCPostStampReused(t *testing.T) {
	e := newStampingEnv(t, usableBatch())
	// A SOC wrapping a full chunk, so POST /chunks reads it as a SOC too.
	s := newTestSOC(t, string(bytes.Repeat([]byte("x"), swarm.ChunkSize)))
	chunks := &fakeChunks{}
	env, _ := stampEnv(t, chunks, e.stamping)
	batch := map[string]string{"Swarm-Postage-Batch-Id": hex.EncodeToString(e.batch.id)}

	for range 2 {
		if resp, body := postSOC(t, env, s.path(), s.body, batch); resp.StatusCode != http.StatusCreated {
			t.Fatalf("POST /soc: %d %s", resp.StatusCode, body)
		}
	}
	if resp, body := postSOC(t, env, "/chunks", s.chunk.Data(), batch); resp.StatusCode != http.StatusCreated {
		t.Fatalf("POST /chunks: %d %s", resp.StatusCode, body)
	}
	if len(chunks.uploads) != 3 {
		t.Fatalf("node got %d uploads, want 3", len(chunks.uploads))
	}
	first := e.checkStamp(t, chunks.uploads[0], s.chunk.Address())
	for i, up := range chunks.uploads[1:] {
		if got := e.checkStamp(t, up, s.chunk.Address()); !bytes.Equal(got.Index(), first.Index()) {
			t.Fatalf("upload %d got index %x, want %x", i+2, got.Index(), first.Index())
		}
	}
}

// TestSOCPostFallsBackToBee checks that the POST /soc requests the envelope
// doesn't push itself reach bee with their whole body, and that the node is
// not asked for them. The envelope here has no upload store, so deferred,
// tagged and pinned uploads go to bee too (chunk_stored_test.go covers them
// with one).
func TestSOCPostFallsBackToBee(t *testing.T) {
	e := newStampingEnv(t, usableBatch())
	s := newTestSOC(t, "soc for bee")
	other := newTestSOC(t, "another soc")
	batch := hex.EncodeToString(e.batch.id)
	withBatch := map[string]string{"Swarm-Postage-Batch-Id": batch}
	with := func(k, v string) map[string]string { return map[string]string{"Swarm-Postage-Batch-Id": batch, k: v} }

	tests := []struct {
		name   string
		path   string
		header map[string]string
		body   []byte
		node   bool
	}{
		{"no node", s.path(), withBatch, s.body, false},
		{"tag", s.path(), with("Swarm-Tag", "1"), s.body, true},
		{"pin", s.path(), with("Swarm-Pin", "true"), s.body, true},
		{"deferred", s.path(), with("Swarm-Deferred-Upload", "true"), s.body, true},
		{"deferred not a bool", s.path(), with("Swarm-Deferred-Upload", "maybe"), s.body, true},
		{"batch id and stamp", s.path(), with("Swarm-Postage-Stamp", hex.EncodeToString(testStamp(t))), s.body, true},
		{"no stamp or batch", s.path(), nil, s.body, true},
		{"owner not hex", "/soc/zz/" + s.id + "?sig=" + s.sig, withBatch, s.body, true},
		{"owner too short", "/soc/" + s.owner[2:] + "/" + s.id + "?sig=" + s.sig, withBatch, s.body, true},
		{"id too short", "/soc/" + s.owner + "/" + s.id[2:] + "?sig=" + s.sig, withBatch, s.body, true},
		{"no sig", "/soc/" + s.owner + "/" + s.id, withBatch, s.body, true},
		{"sig too short", "/soc/" + s.owner + "/" + s.id + "?sig=" + s.sig[2:], withBatch, s.body, true},
		{"sig of another soc", "/soc/" + s.owner + "/" + s.id + "?sig=" + other.sig, withBatch, s.body, true},
		{"short body", s.path(), withBatch, s.body[:swarm.SpanSize-1], true},
		{"body too long", s.path(), withBatch, make([]byte, swarm.ChunkWithSpanSize+1), true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var chunks *fakeChunks
			if tc.node {
				chunks = &fakeChunks{}
			}
			env, bee := stampEnv(t, chunks, e.stamping)
			resp, _ := postSOC(t, env, tc.path, tc.body, tc.header)
			if resp.StatusCode != http.StatusCreated || resp.Header.Get("X-From-Bee") != "yes" {
				t.Fatalf("status = %d, from bee = %q; want bee's 201", resp.StatusCode, resp.Header.Get("X-From-Bee"))
			}
			if bee.method != http.MethodPost || bee.body != string(tc.body) {
				t.Fatalf("bee got %s %s with %d bytes, want the %d bytes sent", bee.method, bee.path, len(bee.body), len(tc.body))
			}
			if chunks != nil && len(chunks.uploads) != 0 {
				t.Fatalf("node got %d uploads, want none", len(chunks.uploads))
			}
		})
	}
}

// TestSOCPostErrors checks that failures of POST /soc get bee's status and
// message, which differ from POST /chunks for some of them.
func TestSOCPostErrors(t *testing.T) {
	s := newTestSOC(t, "failing soc")
	invalid := func(err error) error {
		return &node.ChunkError{Address: s.chunk.Address(), Code: node.ChunkErrorInvalid, Err: err}
	}
	failed := func(code node.ChunkErrorCode, err error) error {
		return &node.ChunkError{Address: s.chunk.Address(), Code: code, Err: err}
	}
	tooNew := usableBatch()
	tooNew.blockNumber = 95
	lookupFails := usableBatch()
	lookupFails.existsErr = errors.New("batch store down")
	full := usableBatch()
	full.depth, full.bucketDepth, full.immutable = 1, 0, true // one bucket, two slots
	callerStamp := hex.EncodeToString(testStamp(t))

	tests := []struct {
		name      string
		batch     testBatch
		stamp     string // a caller's stamp; the env's batch ID when empty
		batchID   string // batch ID sent instead of the env's
		uploadErr error
		preload   bool // fill the batch's two slots with other chunks first
		status    int
		message   string
	}{
		{"unknown batch", usableBatch(), "", hex.EncodeToString(bytes.Repeat([]byte{0xcc}, 32)), nil, false, http.StatusNotFound, "batch with id not found"},
		{"batch too new", tooNew, "", "", nil, false, http.StatusUnprocessableEntity, "batch not usable yet or does not exist"},
		{"batch lookup fails", lookupFails, "", "", nil, false, http.StatusBadRequest, "Bad Request"},
		{"bucket full", full, "", "", nil, true, http.StatusPaymentRequired, "batch is overissued"},
		{"caller's stamp, unknown batch", usableBatch(), callerStamp, "", invalid(fmt.Errorf("get batch: %w", storage.ErrNotFound)), false, http.StatusBadRequest, "invalid batch id"},
		{"caller's stamp, batch not usable", usableBatch(), callerStamp, "", invalid(fmt.Errorf("batch expired: %w", postage.ErrNotUsable)), false, http.StatusUnprocessableEntity, "batch not usable yet or does not exist"},
		{"caller's stamp, wrong signer", usableBatch(), callerStamp, "", invalid(postage.ErrOwnerMismatch), false, http.StatusBadRequest, "chunk write error"},
		{"batch gone before the push", usableBatch(), callerStamp, "", invalid(fmt.Errorf("%w: batch gone before the push: %w", node.ErrChunkNotPushed, storage.ErrNotFound)), false, http.StatusBadRequest, "invalid batch id"},
		{"no node took it", usableBatch(), callerStamp, "", failed(node.ChunkErrorUnavailable, pusher.ErrCouldNotSync), false, http.StatusInternalServerError, "could not sync chunk"},
		{"timeout", usableBatch(), callerStamp, "", failed(node.ChunkErrorInternal, context.DeadlineExceeded), false, http.StatusInternalServerError, "done split failed"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			e := newStampingEnv(t, tc.batch)
			if tc.preload {
				for i := range 2 {
					filler, _ := cac.New([]byte{byte(i)})
					if _, err := (&Api{stamping: e.stamping}).stampChunk(e.batch.id, filler.Address(), filler.Data()); err != nil {
						t.Fatalf("fill the batch: %v", err)
					}
				}
			}
			chunks := &fakeChunks{uploadErr: tc.uploadErr}
			env, bee := stampEnv(t, chunks, e.stamping)
			header := map[string]string{"Swarm-Postage-Stamp": tc.stamp}
			if tc.stamp == "" {
				id := tc.batchID
				if id == "" {
					id = hex.EncodeToString(e.batch.id)
				}
				header = map[string]string{"Swarm-Postage-Batch-Id": id}
			}
			resp, body := postSOC(t, env, s.path(), s.body, header)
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
			if bee.method != "" {
				t.Fatalf("bee api called: %s %s", bee.method, bee.path)
			}
			if tc.uploadErr == nil && len(chunks.uploads) != 0 {
				t.Fatalf("node got %d uploads, want none", len(chunks.uploads))
			}
		})
	}
}
