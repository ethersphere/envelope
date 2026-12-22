// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package envapi

import (
	"bytes"
	"encoding/hex"
	"errors"
	"net/http"
	"strconv"
	"testing"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethersphere/bee/v2/pkg/cac"
	"github.com/ethersphere/bee/v2/pkg/crypto"
	"github.com/ethersphere/bee/v2/pkg/soc"
	"github.com/ethersphere/bee/v2/pkg/swarm"
	"github.com/ethersphere/bee/v2/pkg/topology"
	"github.com/ethersphere/envelope/pkg/feeds"
	"github.com/ethersphere/envelope/pkg/feeds/sequence"
	"github.com/ethersphere/envelope/pkg/file/redundancy"
)

// unitFeed is a sequence feed of a fresh owner and topic, for GET /feeds.
type unitFeed struct {
	signer crypto.Signer
	owner  string
	topic  []byte
}

func newUnitFeed(t testing.TB) unitFeed {
	t.Helper()
	key, err := crypto.GenerateSecp256k1Key()
	if err != nil {
		t.Fatal(err)
	}
	signer := crypto.NewDefaultSigner(key)
	owner, err := signer.EthereumAddress()
	if err != nil {
		t.Fatal(err)
	}
	return unitFeed{signer: signer, owner: hex.EncodeToString(owner.Bytes()), topic: []byte{0xaa, 0xbb, 0xcc}}
}

func (f unitFeed) path() string {
	return "/feeds/" + f.owner + "/" + hex.EncodeToString(f.topic)
}

// storeUpdate puts update index of the feed, a SOC wrapping payload, into
// store, and returns the wrapped chunk and the SOC's signature.
func (f unitFeed) storeUpdate(t testing.TB, store *chunkStore, index uint64, payload []byte) (swarm.Chunk, string) {
	t.Helper()
	wrapped, err := cac.New(payload)
	if err != nil {
		t.Fatal(err)
	}
	return wrapped, f.storeWrapping(t, store, index, wrapped)
}

func (f unitFeed) storeWrapping(t testing.TB, store *chunkStore, index uint64, wrapped swarm.Chunk) string {
	t.Helper()
	id, err := feeds.Id(f.topic, sequence.NewIndex(index))
	if err != nil {
		t.Fatal(err)
	}
	ch, err := soc.New(id, wrapped).Sign(f.signer)
	if err != nil {
		t.Fatal(err)
	}
	s, err := soc.FromChunk(ch)
	if err != nil {
		t.Fatal(err)
	}
	store.chunks[ch.Address().String()] = ch.Data()
	store.chunks[wrapped.Address().String()] = wrapped.Data()
	return hex.EncodeToString(s.Signature())
}

func feedIndexHeader(index uint64) string {
	b, _ := sequence.NewIndex(index).MarshalBinary()
	return hex.EncodeToString(b)
}

func wantFeedHeaders(t *testing.T, resp *http.Response, index uint64, next *uint64, sig, version string, joined bool) {
	t.Helper()
	if got := resp.Header.Get("Swarm-Feed-Index"); got != feedIndexHeader(index) {
		t.Errorf("Swarm-Feed-Index = %q, want %q", got, feedIndexHeader(index))
	}
	if next == nil {
		if got := resp.Header.Get("Swarm-Feed-Index-Next"); got != "" {
			t.Errorf("Swarm-Feed-Index-Next = %q, want none", got)
		}
	} else if got := resp.Header.Get("Swarm-Feed-Index-Next"); got != feedIndexHeader(*next) {
		t.Errorf("Swarm-Feed-Index-Next = %q, want %q", got, feedIndexHeader(*next))
	}
	if got := resp.Header.Get("Swarm-Soc-Signature"); got != sig {
		t.Errorf("Swarm-Soc-Signature = %q, want %q", got, sig)
	}
	if got := resp.Header.Get("Swarm-Feed-Resolved-Version"); got != version {
		t.Errorf("Swarm-Feed-Resolved-Version = %q, want %q", got, version)
	}
	if got := resp.Header.Get("Content-Type"); got != "application/octet-stream" {
		t.Errorf("Content-Type = %q, want application/octet-stream", got)
	}
	expose := resp.Header.Values("Access-Control-Expose-Headers")
	for _, token := range []string{"Swarm-Feed-Index", "Swarm-Feed-Index-Next", "Swarm-Soc-Signature"} {
		if !containsHeaderToken(expose, token) {
			t.Errorf("Access-Control-Expose-Headers = %q, want %s", expose, token)
		}
	}
	if joined && !containsHeaderToken(expose, "Content-Disposition") {
		t.Errorf("Access-Control-Expose-Headers = %q, want Content-Disposition", expose)
	}
}

// TestFeedGetInProcess checks that GET /feeds returns the latest update's
// payload with bee's feed headers, without touching bee's HTTP API.
func TestFeedGetInProcess(t *testing.T) {
	f := newUnitFeed(t)
	store := newChunkStore()
	wrapped, sig := f.storeUpdate(t, store, 0, []byte("update zero"))
	env := newBytesEnv(t, store)

	resp, body := bytesRequest(t, http.MethodGet, env+f.path(), nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200 (body %s)", resp.StatusCode, body)
	}
	if string(body) != "update zero" {
		t.Fatalf("body = %q, want the latest payload", body)
	}
	next := uint64(1)
	wantFeedHeaders(t, resp, 0, &next, sig, "v2", true)
	if got := resp.Header.Get("ETag"); got != strconv.Quote(wrapped.Address().String()) {
		t.Errorf("ETag = %q, want the wrapped chunk address", got)
	}
}

// TestFeedGetAfterAndIndex checks that after starts the lookup from that
// index, that index returns that update without a next index, and that
// index wins when both are given.
func TestFeedGetAfterAndIndex(t *testing.T) {
	f := newUnitFeed(t)
	store := newChunkStore()
	f.storeUpdate(t, store, 0, []byte("update zero"))
	_, sig1 := f.storeUpdate(t, store, 1, []byte("update one"))
	env := newBytesEnv(t, store)

	resp, body := bytesRequest(t, http.MethodGet, env+f.path()+"?after=1", nil)
	if resp.StatusCode != http.StatusOK || string(body) != "update one" {
		t.Fatalf("after=1: status %d body %q, want update one", resp.StatusCode, body)
	}

	resp, body = bytesRequest(t, http.MethodGet, env+f.path()+"?index=0", nil)
	if resp.StatusCode != http.StatusOK || string(body) != "update zero" {
		t.Fatalf("index=0: status %d body %q, want update zero", resp.StatusCode, body)
	}
	wantFeedHeaders(t, resp, 0, nil, f.signature(t, store, 0), "v2", true)

	resp, body = bytesRequest(t, http.MethodGet, env+f.path()+"?index=1&after=0", nil)
	if resp.StatusCode != http.StatusOK || string(body) != "update one" {
		t.Fatalf("index=1&after=0: status %d body %q, want update one", resp.StatusCode, body)
	}
	wantFeedHeaders(t, resp, 1, nil, sig1, "v2", true)
}

func (f unitFeed) signature(t *testing.T, store *chunkStore, index uint64) string {
	t.Helper()
	id, err := feeds.Id(f.topic, sequence.NewIndex(index))
	if err != nil {
		t.Fatal(err)
	}
	owner, err := hex.DecodeString(f.owner)
	if err != nil {
		t.Fatal(err)
	}
	addr, err := soc.CreateAddress(id, owner)
	if err != nil {
		t.Fatal(err)
	}
	s, err := soc.FromChunk(swarm.NewChunk(addr, store.chunks[addr.String()]))
	if err != nil {
		t.Fatal(err)
	}
	return hex.EncodeToString(s.Signature())
}

// TestFeedGetOnlyRootChunk checks that Swarm-Only-Root-Chunk returns the
// wrapped chunk with its span and an explicit Content-Length.
func TestFeedGetOnlyRootChunk(t *testing.T) {
	f := newUnitFeed(t)
	store := newChunkStore()
	wrapped, sig := f.storeUpdate(t, store, 0, []byte("root chunk"))
	env := newBytesEnv(t, store)

	resp, body := bytesRequest(t, http.MethodGet, env+f.path(), map[string]string{"Swarm-Only-Root-Chunk": "true"})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200 (body %s)", resp.StatusCode, body)
	}
	if !bytes.Equal(body, wrapped.Data()) {
		t.Fatalf("body is %d bytes, want the wrapped chunk (%d)", len(body), len(wrapped.Data()))
	}
	if got := resp.Header.Get("Content-Length"); got != strconv.Itoa(len(wrapped.Data())) {
		t.Errorf("Content-Length = %q, want %d", got, len(wrapped.Data()))
	}
	next := uint64(1)
	wantFeedHeaders(t, resp, 0, &next, sig, "v2", false)
}

// TestFeedGetJoinsWrappedTree checks that GET /feeds joins a wrapped payload
// that is a multi-chunk tree: the wrapped root is not stored at its own
// address, so the joiner must use the chunk the update already holds.
func TestFeedGetJoinsWrappedTree(t *testing.T) {
	f := newUnitFeed(t)
	store := newChunkStore()
	data := testData(10 * swarm.ChunkSize)
	ref := store.split(t, data, false, redundancy.NONE)
	root := swarm.NewChunk(ref, store.chunks[ref.String()])
	sig := f.storeWrapping(t, store, 0, root)
	delete(store.chunks, ref.String())
	env := newBytesEnv(t, store)

	resp, body := bytesRequest(t, http.MethodGet, env+f.path(), nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200 (body %s)", resp.StatusCode, body)
	}
	if !bytes.Equal(body, data) {
		t.Fatalf("body is %d bytes, want the %d bytes of the wrapped tree", len(body), len(data))
	}
	next := uint64(1)
	wantFeedHeaders(t, resp, 0, &next, sig, "v2", true)
}

// TestFeedGetRange checks that a Range request on GET /feeds is answered as
// bee answers a joined download.
func TestFeedGetRange(t *testing.T) {
	f := newUnitFeed(t)
	store := newChunkStore()
	f.storeUpdate(t, store, 0, []byte("0123456789"))
	env := newBytesEnv(t, store)

	resp, body := bytesRequest(t, http.MethodGet, env+f.path(), map[string]string{"Range": "bytes=2-5"})
	if resp.StatusCode != http.StatusPartialContent {
		t.Fatalf("status = %d, want 206 (body %s)", resp.StatusCode, body)
	}
	if string(body) != "2345" {
		t.Fatalf("body = %q, want 2345", body)
	}
}

// TestFeedGetErrors checks that GET /feeds failures get bee's status and
// message.
func TestFeedGetErrors(t *testing.T) {
	f := newUnitFeed(t)
	store := newChunkStore()
	f.storeUpdate(t, store, 0, []byte("present"))
	notSOC := newChunkStore()
	feed := feeds.New(f.topic, common.HexToAddress(f.owner))
	addr, err := feed.Update(sequence.NewIndex(0)).Address()
	if err != nil {
		t.Fatal(err)
	}
	payload, err := cac.New([]byte("not a soc"))
	if err != nil {
		t.Fatal(err)
	}
	notSOC.chunks[addr.String()] = payload.Data()

	tests := []struct {
		name    string
		store   *chunkStore
		path    string
		status  int
		message string
	}{
		{"no updates", newChunkStore(), f.path(), http.StatusNotFound, "no update found"},
		{"lookup failed", &chunkStore{chunks: map[string][]byte{}, err: errors.New("disk on fire")}, f.path(), http.StatusNotFound, "lookup at failed"},
		{"index missing", store, f.path() + "?index=3", http.StatusNotFound, "no update found"},
		{"index no peers", &chunkStore{chunks: map[string][]byte{}, err: topology.ErrNotFound}, f.path() + "?index=0", http.StatusServiceUnavailable, "feed update could not be retrieved because no usable peer was available"},
		{"index other error", &chunkStore{chunks: map[string][]byte{}, err: errors.New("disk on fire")}, f.path() + "?index=0", http.StatusInternalServerError, "get feed update failed"},
		{"not a soc", notSOC, f.path(), http.StatusNotFound, "wrapped chunk cannot be retrieved"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			env := newBytesEnv(t, tc.store)
			resp, body := bytesRequest(t, http.MethodGet, env+tc.path, nil)
			if resp.StatusCode != tc.status {
				t.Fatalf("status = %d, want %d (body %s)", resp.StatusCode, tc.status, body)
			}
			if got := apiMessage(t, body); got != tc.message {
				t.Fatalf("message = %q, want %q", got, tc.message)
			}
		})
	}
}

// TestFeedGetProxied checks that the GET /feeds requests the envelope
// doesn't serve itself reach bee, and that HEAD does too. A malformed at
// is ignored, as bee ignores it.
func TestFeedGetProxied(t *testing.T) {
	f := newUnitFeed(t)
	path := f.path()
	tests := []struct {
		name      string
		method    string
		path      string
		header    map[string]string
		noNode    bool
		inProcess bool
	}{
		{name: "head", method: http.MethodHead, path: path},
		{name: "owner not hex", method: http.MethodGet, path: "/feeds/xyz/" + hex.EncodeToString(f.topic)},
		{name: "short owner", method: http.MethodGet, path: "/feeds/" + f.owner[2:] + "/" + hex.EncodeToString(f.topic)},
		{name: "zero owner", method: http.MethodGet, path: "/feeds/" + hex.EncodeToString(make([]byte, 20)) + "/" + hex.EncodeToString(f.topic)},
		{name: "topic not hex", method: http.MethodGet, path: "/feeds/" + f.owner + "/xyz"},
		{name: "after not a number", method: http.MethodGet, path: path + "?after=abc"},
		{name: "index not a number", method: http.MethodGet, path: path + "?index=abc"},
		{name: "only root not a bool", method: http.MethodGet, path: path, header: map[string]string{"Swarm-Only-Root-Chunk": "maybe"}},
		{name: "cache off", method: http.MethodGet, path: path, header: map[string]string{"Swarm-Cache": "false"}},
		{name: "bad timeout", method: http.MethodGet, path: path, header: map[string]string{"Swarm-Chunk-Retrieval-Timeout": "soon"}},
		{name: "no node", method: http.MethodGet, path: path, noNode: true},
		{name: "at ignored", method: http.MethodGet, path: path + "?at=abc", inProcess: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var got string
			bee := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				got = r.Method + " " + r.URL.RequestURI()
				w.Header().Set("X-From-Bee", "yes")
				w.WriteHeader(http.StatusOK)
			})
			var chunks *chunkStore
			if !tc.noNode {
				chunks = newChunkStore()
			}
			env := newSOCGetEnv(t, bee, chunks)
			resp, body := bytesRequest(t, tc.method, env+tc.path, tc.header)
			if tc.inProcess {
				if resp.Header.Get("X-From-Bee") == "yes" {
					t.Fatalf("status %d, went to bee; want the envelope's answer", resp.StatusCode)
				}
				if resp.StatusCode != http.StatusNotFound || apiMessage(t, body) != "no update found" {
					t.Fatalf("status %d body %s, want 404 no update found", resp.StatusCode, body)
				}
				return
			}
			if resp.Header.Get("X-From-Bee") != "yes" {
				t.Fatalf("status %d, from bee = %q; want bee's answer", resp.StatusCode, resp.Header.Get("X-From-Bee"))
			}
			if got != tc.method+" "+tc.path {
				t.Fatalf("bee got %q, want %s %s", got, tc.method, tc.path)
			}
		})
	}
}
