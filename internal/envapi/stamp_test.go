// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package envapi

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"math/big"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethersphere/bee/v2/pkg/cac"
	"github.com/ethersphere/bee/v2/pkg/crypto"
	"github.com/ethersphere/bee/v2/pkg/log"
	"github.com/ethersphere/bee/v2/pkg/node"
	"github.com/ethersphere/bee/v2/pkg/postage"
	batchstoremock "github.com/ethersphere/bee/v2/pkg/postage/batchstore/mock"
	"github.com/ethersphere/bee/v2/pkg/soc"
	"github.com/ethersphere/bee/v2/pkg/storage"
	"github.com/ethersphere/bee/v2/pkg/storage/inmemstore"
	"github.com/ethersphere/bee/v2/pkg/swarm"
)

// testBatch describes the batch a testStamping node owns.
type testBatch struct {
	id                 []byte
	depth, bucketDepth uint8
	immutable          bool
	blockNumber        uint64 // block the batch was created in
	onChain            bool   // whether the batch store has it
	existsErr          error  // error from the batch store's Exists
	getErr             error  // error from the batch store's Get
	value, price       int64  // the batch's normalized balance and the chain's price per chunk and block
}

// stampingEnv is a node's stamping state built from bee's own stamping code:
// a real issuer service and stamper store, a batch store mock and a key.
type stampingEnv struct {
	stamping *node.Stamping
	owner    []byte // Ethereum address of the signer
	// stamps and signer are the stamper store and key behind
	// stamping.NewStamper, which a node keeps to itself.
	stamps storage.Store
	signer crypto.Signer
	// issuers and batches are the full issuer service and batch store
	// behind stamping.Issuers and stamping.Batches, as the node has them.
	issuers postage.Service
	batches postage.Storer
	batch   testBatch
	// closeIssuers closes the issuer service, which saves dirty issuers to
	// the store; the test cleanup calls it too.
	closeIssuers func() error
}

func newStampingEnv(tb testing.TB, b testBatch) *stampingEnv {
	tb.Helper()
	key, err := crypto.GenerateSecp256k1Key()
	if err != nil {
		tb.Fatal(err)
	}
	owner, err := crypto.NewEthereumAddress(key.PublicKey)
	if err != nil {
		tb.Fatal(err)
	}
	opts := []batchstoremock.Option{batchstoremock.WithChainState(&postage.ChainState{
		Block:        100,
		TotalAmount:  big.NewInt(0),
		CurrentPrice: big.NewInt(b.price),
	})}
	if b.getErr != nil {
		opts = append(opts, batchstoremock.WithGetErr(b.getErr, 0))
	}
	switch {
	case b.existsErr != nil:
		opts = append(opts, batchstoremock.WithExistsFunc(func([]byte) (bool, error) { return false, b.existsErr }))
	case b.onChain:
		opts = append(opts,
			batchstoremock.WithBatch(&postage.Batch{ID: b.id, Owner: owner, Value: big.NewInt(b.value), Depth: b.depth, BucketDepth: b.bucketDepth, Immutable: b.immutable}),
			batchstoremock.WithExistsFunc(func(id []byte) (bool, error) { return bytes.Equal(id, b.id), nil }))
	default:
		opts = append(opts, batchstoremock.WithExistsFunc(func([]byte) (bool, error) { return false, nil }))
	}
	batches := batchstoremock.New(opts...)

	store := inmemstore.New()
	issuers, err := postage.NewService(log.Noop, store, batches, 1, false)
	if err != nil {
		tb.Fatal(err)
	}
	closeIssuers := sync.OnceValue(issuers.Close)
	tb.Cleanup(func() { _ = closeIssuers() })
	if err := issuers.Add(postage.NewStampIssuer("test", "", b.id, big.NewInt(1000), b.depth, b.bucketDepth, b.blockNumber, b.immutable)); err != nil {
		tb.Fatal(err)
	}

	signer := crypto.NewDefaultSigner(key)
	return &stampingEnv{
		stamping: &node.Stamping{
			Issuers:    issuers,
			Batches:    batches,
			Owner:      common.BytesToAddress(owner),
			NewStamper: newStamper(store, signer),
			// A node with a chain backend; no client: batch writes go to bee.
			Contract:   &node.PostageContract{},
			BlockTime:  5 * time.Second,
			SyncStatus: func() (bool, error) { return true, nil },
		},
		owner:        owner,
		stamps:       store,
		signer:       signer,
		issuers:      issuers,
		batches:      batches,
		batch:        b,
		closeIssuers: closeIssuers,
	}
}

// newStamper is node.Stamping.NewStamper as bee builds it, over the given
// stamper store and key.
func newStamper(store storage.Store, signer crypto.Signer) func(*postage.StampIssuer) postage.Stamper {
	return func(issuer *postage.StampIssuer) postage.Stamper {
		return postage.NewStamper(store, issuer, signer)
	}
}

// usableBatch is a batch on chain, old enough to be used.
func usableBatch() testBatch {
	return testBatch{id: bytes.Repeat([]byte{0xba}, 32), depth: 20, bucketDepth: 16, onChain: true}
}

// stampEnv starts the envelope with a node service and the given stamping
// state, in front of a fake bee.
func stampEnv(t *testing.T, chunks *fakeChunks, st *node.Stamping) (string, *fakeBee) {
	t.Helper()
	bee := &fakeBee{}
	beeSrv := httptest.NewServer(bee)
	t.Cleanup(beeSrv.Close)
	beeURL, _ := url.Parse(beeSrv.URL)
	api := &Api{beeURL: beeURL, stamping: st}
	if chunks != nil { // a nil *fakeChunks must mean no node, not a nil service
		api.chunks = chunks
	}
	env := httptest.NewServer(api.newRouter())
	t.Cleanup(env.Close)
	return env.URL, bee
}

// checkStamp checks that the node got ch with a stamp of the env's batch,
// signed by its key, and returns the stamp.
func (e *stampingEnv) checkStamp(t *testing.T, up fakeUpload, addr swarm.Address) *postage.Stamp {
	t.Helper()
	if !up.addr.Equal(addr) {
		t.Fatalf("node got chunk %s, want %s", up.addr, addr)
	}
	stamp := new(postage.Stamp)
	if err := stamp.UnmarshalBinary(up.stamp); err != nil {
		t.Fatalf("stamp: %v", err)
	}
	if !bytes.Equal(stamp.BatchID(), e.batch.id) {
		t.Fatalf("stamp batch = %x, want %x", stamp.BatchID(), e.batch.id)
	}
	if err := stamp.Valid(addr, e.owner, e.batch.depth, e.batch.bucketDepth, e.batch.immutable); err != nil {
		t.Fatalf("stamp not valid for %s: %v", addr, err)
	}
	return stamp
}

// TestChunkPostStampedByEnvelope checks that POST /chunks with a batch ID is
// stamped by the envelope with the node's batch and pushed in-process, and
// that a chunk uploaded again keeps its index, as with bee.
func TestChunkPostStampedByEnvelope(t *testing.T) {
	e := newStampingEnv(t, usableBatch())
	chunks := &fakeChunks{}
	env, bee := stampEnv(t, chunks, e.stamping)
	batch := map[string]string{"Swarm-Postage-Batch-Id": hex.EncodeToString(e.batch.id)}

	ch, _ := cac.New([]byte("stamped by the envelope"))
	other, _ := cac.New([]byte("another chunk"))
	for _, c := range []swarm.Chunk{ch, other, ch} {
		resp := postChunk(t, nil, env, c.Data(), batch)
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		var got struct {
			Reference string `json:"reference"`
		}
		if resp.StatusCode != http.StatusCreated || json.Unmarshal(body, &got) != nil || got.Reference != c.Address().String() {
			t.Fatalf("got %d %s, want 201 with reference %s", resp.StatusCode, body, c.Address())
		}
		if v := resp.Header.Get("Access-Control-Expose-Headers"); v != "Swarm-Tag" {
			t.Fatalf("Access-Control-Expose-Headers = %q, want Swarm-Tag", v)
		}
	}
	if bee.method != "" {
		t.Fatalf("bee api called: %s %s", bee.method, bee.path)
	}
	if len(chunks.uploads) != 3 {
		t.Fatalf("node got %d uploads, want 3", len(chunks.uploads))
	}
	first := e.checkStamp(t, chunks.uploads[0], ch.Address())
	second := e.checkStamp(t, chunks.uploads[1], other.Address())
	again := e.checkStamp(t, chunks.uploads[2], ch.Address())
	if !bytes.Equal(first.Index(), again.Index()) {
		t.Fatalf("chunk uploaded again got index %x, want its first index %x", again.Index(), first.Index())
	}
	if bytes.Equal(first.Index(), second.Index()) {
		t.Fatalf("two chunks share index %x", first.Index())
	}
}

// TestChunkPostSOCStampedByEnvelope checks that a single-owner chunk is
// stamped for its own address, and keeps its index when uploaded again: the
// issued stamp is looked up by chunk identity, which for a SOC is its address
// and the address of the chunk it wraps.
func TestChunkPostSOCStampedByEnvelope(t *testing.T) {
	e := newStampingEnv(t, usableBatch())
	chunks := &fakeChunks{}
	env, _ := stampEnv(t, chunks, e.stamping)
	batch := map[string]string{"Swarm-Postage-Batch-Id": hex.EncodeToString(e.batch.id)}

	key, _ := crypto.GenerateSecp256k1Key()
	signer := crypto.NewDefaultSigner(key)
	id := bytes.Repeat([]byte{1}, swarm.HashSize)
	// Like bee, POST /chunks reads a body as a CAC first; only a body longer
	// than a CAC (a SOC wrapping a full chunk) is read as a SOC.
	socChunk := func(payload string) swarm.Chunk {
		t.Helper()
		wrapped, _ := cac.New(bytes.Repeat([]byte(payload), swarm.ChunkSize/len(payload)+1)[:swarm.ChunkSize])
		ch, err := soc.New(id, wrapped).Sign(signer)
		if err != nil {
			t.Fatal(err)
		}
		return ch
	}
	v1, v1again := socChunk("version 1"), socChunk("version 1")
	for _, c := range []swarm.Chunk{v1, v1again} {
		resp := postChunk(t, nil, env, c.Data(), batch)
		resp.Body.Close()
		if resp.StatusCode != http.StatusCreated {
			t.Fatalf("status %d, want 201", resp.StatusCode)
		}
	}
	first := e.checkStamp(t, chunks.uploads[0], v1.Address())
	again := e.checkStamp(t, chunks.uploads[1], v1.Address())
	if !bytes.Equal(first.Index(), again.Index()) {
		t.Fatalf("same SOC uploaded again got index %x, want %x", again.Index(), first.Index())
	}
}

// TestChunkPostStampErrors checks that a batch the envelope can't stamp with
// gets bee's status and message, and that nothing is pushed.
func TestChunkPostStampErrors(t *testing.T) {
	ch, _ := cac.New([]byte("chunk for a bad batch"))

	unknown := usableBatch()
	tooNew := usableBatch()
	tooNew.blockNumber = 95 // bee waits 10 blocks; the chain is at 100
	notOnChain := usableBatch()
	notOnChain.onChain = false
	lookupFails := usableBatch()
	lookupFails.existsErr = errors.New("batch store down")

	tests := []struct {
		name    string
		batch   testBatch
		header  string // batch ID sent; the env's batch when empty
		status  int
		message string
	}{
		{"unknown batch", unknown, hex.EncodeToString(bytes.Repeat([]byte{0xcc}, 32)), http.StatusNotFound, "batch with id not found"},
		{"short batch id", unknown, "abcd", http.StatusNotFound, "batch with id not found"},
		{"batch too new", tooNew, "", http.StatusUnprocessableEntity, "batch not usable yet or does not exist"},
		{"batch not on chain", notOnChain, "", http.StatusUnprocessableEntity, "batch not usable yet or does not exist"},
		{"batch lookup fails", lookupFails, "", http.StatusBadRequest, "get putter failed"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			e := newStampingEnv(t, tc.batch)
			chunks := &fakeChunks{}
			env, bee := stampEnv(t, chunks, e.stamping)
			id := tc.header
			if id == "" {
				id = hex.EncodeToString(e.batch.id)
			}
			resp := postChunk(t, nil, env, ch.Data(), map[string]string{"Swarm-Postage-Batch-Id": id})
			body, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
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
			if bee.method != "" || len(chunks.uploads) != 0 {
				t.Fatalf("bee called (%s %s) or node got %d uploads; want neither", bee.method, bee.path, len(chunks.uploads))
			}
		})
	}
}

// TestChunkPostBatchFull checks that an immutable batch with a full bucket
// answers as bee does: 402, nothing pushed.
func TestChunkPostBatchFull(t *testing.T) {
	b := usableBatch()
	// Two buckets of two slots each: five chunks overfill one of them.
	b.depth, b.bucketDepth, b.immutable = 2, 1, true
	e := newStampingEnv(t, b)
	chunks := &fakeChunks{}
	env, _ := stampEnv(t, chunks, e.stamping)
	batch := map[string]string{"Swarm-Postage-Batch-Id": hex.EncodeToString(b.id)}

	full := false
	for i := range 5 {
		ch, _ := cac.New([]byte{byte(i)})
		resp := postChunk(t, nil, env, ch.Data(), batch)
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode == http.StatusCreated {
			continue
		}
		var got struct {
			Message string `json:"message"`
		}
		_ = json.Unmarshal(body, &got)
		if resp.StatusCode != http.StatusPaymentRequired || got.Message != "batch is overissued" {
			t.Fatalf("got %d %s, want 402 \"batch is overissued\"", resp.StatusCode, body)
		}
		full = true
	}
	if !full {
		t.Fatal("no upload was refused; want a full bucket")
	}
	if len(chunks.uploads) > 4 {
		t.Fatalf("node got %d uploads; at most 4 fit", len(chunks.uploads))
	}
}

// TestChunkPostBatchFallsBackToBee checks the batch-ID uploads the envelope
// leaves to bee even when it can stamp: tagged uploads when the node has no
// upload store (chunk_stored_test.go covers it with one), both headers, and
// a batch ID that isn't hex.
func TestChunkPostBatchFallsBackToBee(t *testing.T) {
	e := newStampingEnv(t, usableBatch())
	ch, _ := cac.New([]byte("chunk for bee"))
	id := hex.EncodeToString(e.batch.id)

	tests := []struct {
		name   string
		header map[string]string
	}{
		{"tag", map[string]string{"Swarm-Postage-Batch-Id": id, "Swarm-Tag": "1"}},
		{"batch id and stamp", map[string]string{"Swarm-Postage-Batch-Id": id, "Swarm-Postage-Stamp": hex.EncodeToString(testStamp(t))}},
		{"batch id not hex", map[string]string{"Swarm-Postage-Batch-Id": "zz"}},
		{"empty batch id", map[string]string{"Swarm-Postage-Batch-Id": ""}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			chunks := &fakeChunks{}
			env, bee := stampEnv(t, chunks, e.stamping)
			resp := postChunk(t, nil, env, ch.Data(), tc.header)
			resp.Body.Close()
			if resp.StatusCode != http.StatusCreated || resp.Header.Get("X-From-Bee") != "yes" {
				t.Fatalf("status = %d, from bee = %q; want bee's 201", resp.StatusCode, resp.Header.Get("X-From-Bee"))
			}
			if bee.path != "/chunks" || len(chunks.uploads) != 0 {
				t.Fatalf("bee got %q, node got %d uploads; want bee only", bee.path, len(chunks.uploads))
			}
		})
	}
}
