// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package envapi

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"strings"
	"sync"
	"testing"

	beeredundancy "github.com/ethersphere/bee/v2/pkg/file/redundancy"
	"github.com/ethersphere/bee/v2/pkg/postage"
	"github.com/ethersphere/bee/v2/pkg/steward"
	"github.com/ethersphere/bee/v2/pkg/storage"
	"github.com/ethersphere/bee/v2/pkg/storage/inmemchunkstore"
	mockstorer "github.com/ethersphere/bee/v2/pkg/storer/mock"
	"github.com/ethersphere/bee/v2/pkg/swarm"
	"github.com/ethersphere/bee/v2/pkg/topology"
	"github.com/ethersphere/envelope/pkg/file/loadsave"
	"github.com/ethersphere/envelope/pkg/file/pipeline"
	"github.com/ethersphere/envelope/pkg/file/pipeline/builder"
	"github.com/ethersphere/envelope/pkg/file/redundancy"
	"github.com/ethersphere/envelope/pkg/manifest"
)

// fakeStewardship is the node's retrievability check: it records what it was
// asked and answers ok or err.
type fakeStewardship struct {
	mu    sync.Mutex
	calls []stewardshipCall
	ok    bool
	err   error
}

type stewardshipCall struct {
	root   swarm.Address
	rLevel beeredundancy.Level
}

func (f *fakeStewardship) IsRetrievable(_ context.Context, root swarm.Address, rLevel beeredundancy.Level) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, stewardshipCall{root, rLevel})
	return f.ok, f.err
}

// stewardshipEnv starts the envelope with a node service, a stamping state
// and a retrievability check, any of them nil for none, in front of a fake
// bee.
func stewardshipEnv(t *testing.T, chunks *fakeChunks, st *stampingEnv, check *fakeStewardship, res ...nameResolver) (string, *fakeBee) {
	t.Helper()
	bee := &fakeBee{}
	beeSrv := httptest.NewServer(bee)
	t.Cleanup(beeSrv.Close)
	beeURL, _ := url.Parse(beeSrv.URL)
	api := &Api{beeURL: beeURL}
	if chunks != nil {
		api.chunks = chunks
	}
	if st != nil {
		api.stamping = st.stamping
	}
	if check != nil {
		api.stewardship = check
	}
	if len(res) > 0 {
		api.resolver = res[0]
	}
	env := httptest.NewServer(api.newRouter())
	t.Cleanup(env.Close)
	return env.URL, bee
}

func stewardshipRequestTo(t *testing.T, method, url string, header map[string]string) (int, http.Header, []byte) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), method, url, nil)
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
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, resp.Header, b
}

// stewardContent stores content in a chunk store as bee's upload paths do:
// bytes (plain or encrypted) or a manifest with two files, at rLevel. It
// returns the reference and the store.
func stewardContent(t *testing.T, kind string, rLevel redundancy.Level) (swarm.Address, storage.ChunkStore) {
	t.Helper()
	ctx := t.Context()
	cs := inmemchunkstore.New()
	file := func(size int, encrypt bool) swarm.Address {
		data := make([]byte, size)
		_, _ = rand.Read(data)
		ref, err := builder.FeedPipeline(ctx, builder.NewPipelineBuilder(ctx, cs, encrypt, rLevel), bytes.NewReader(data))
		if err != nil {
			t.Fatal(err)
		}
		return ref
	}
	switch kind {
	case "bytes":
		return file(5*swarm.ChunkSize+1, false), cs
	case "encrypted":
		return file(5*swarm.ChunkSize+1, true), cs
	case "manifest":
		factory := func() pipeline.Interface { return builder.NewPipelineBuilder(ctx, cs, false, rLevel) }
		m, err := manifest.NewDefaultManifest(loadsave.New(cs, cs, factory, rLevel), false)
		if err != nil {
			t.Fatal(err)
		}
		for path, size := range map[string]int{"index.html": 3000, "big.bin": 3*swarm.ChunkSize + 7} {
			if err := m.Add(ctx, path, manifest.NewEntry(file(size, false), nil)); err != nil {
				t.Fatal(err)
			}
		}
		ref, err := m.Store(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return ref, cs
	case "manifest with a file twice":
		// Two paths to one file: its root comes up twice in the traversal,
		// and bee re-creates its replicas once.
		factory := func() pipeline.Interface { return builder.NewPipelineBuilder(ctx, cs, false, rLevel) }
		m, err := manifest.NewDefaultManifest(loadsave.New(cs, cs, factory, rLevel), false)
		if err != nil {
			t.Fatal(err)
		}
		ref := file(2*swarm.ChunkSize, false)
		for _, path := range []string{"a.bin", "b/a.bin"} {
			if err := m.Add(ctx, path, manifest.NewEntry(ref, nil)); err != nil {
				t.Fatal(err)
			}
		}
		root, err := m.Store(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return root, cs
	}
	t.Fatalf("unknown content %q", kind)
	return swarm.ZeroAddress, nil
}

// beeReupload runs bee's own steward.Reupload on the content and returns how
// many times it pushed each address.
func beeReupload(t *testing.T, cs storage.ChunkStore, root swarm.Address, rLevel redundancy.Level) map[string]int {
	t.Helper()
	store := mockstorer.NewWithChunkStore(cs)
	ctx, cancel := context.WithCancel(t.Context())
	pushed := make(map[string]int)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case <-ctx.Done():
				return
			case op := <-store.PusherFeed():
				pushed[op.Chunk.Address().String()]++
			}
		}
	}()
	err := steward.New(store, nil, cs).Reupload(ctx, root, anyStamper{}, beeredundancy.Level(rLevel))
	cancel()
	<-done
	if err != nil {
		t.Fatalf("bee's reupload: %v", err)
	}
	return pushed
}

// anyStamper gives every chunk the same stamp; bee's reupload in beeReupload
// only needs one to push.
type anyStamper struct{}

func (anyStamper) Stamp(swarm.Address, swarm.Address) (*postage.Stamp, error) {
	return postage.NewStamp(make([]byte, 32), make([]byte, 8), make([]byte, 8), make([]byte, 65)), nil
}
func (anyStamper) BatchId() []byte { return make([]byte, 32) }

// chunkMap returns the chunks of cs as fakeChunks keeps them.
func chunkMap(t *testing.T, cs storage.ChunkStore) map[string][]byte {
	t.Helper()
	out := make(map[string][]byte)
	err := cs.Iterate(t.Context(), func(ch swarm.Chunk) (bool, error) {
		out[ch.Address().String()] = ch.Data()
		return false, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// TestStewardshipPutInProcess checks that PUT /stewardship re-uploads what
// bee's own steward re-uploads, for bytes, encrypted bytes and a manifest at
// each redundancy level: the same chunks and dispersed replicas, each pushed
// once through the node service (also when the content repeats) with a valid
// stamp of the node's batch, and bee's 200 answer.
func TestStewardshipPutInProcess(t *testing.T) {
	levels := []struct {
		header string // "" sends none: bee's default for PUT, MEDIUM
		level  redundancy.Level
	}{{"", redundancy.DefaultUploadLevel}, {"0", redundancy.NONE}, {"4", redundancy.PARANOID}}
	for _, kind := range []string{"bytes", "encrypted", "manifest", "manifest with a file twice"} {
		for _, rl := range levels {
			t.Run(kind+"/level="+rl.header, func(t *testing.T) {
				root, cs := stewardContent(t, kind, rl.level)
				want := beeReupload(t, cs, root, rl.level)

				e := newStampingEnv(t, usableBatch())
				chunks := &fakeChunks{chunks: chunkMap(t, cs)}
				env, bee := stewardshipEnv(t, chunks, e, nil)
				header := map[string]string{"Swarm-Postage-Batch-Id": hex.EncodeToString(e.batch.id)}
				if rl.header != "" {
					header["Swarm-Redundancy-Level"] = rl.header
				}
				status, _, body := stewardshipRequestTo(t, http.MethodPut, env+"/stewardship/"+root.String(), header)
				if status != http.StatusOK || !sameJSON(body, `{"code":200,"message":"OK"}`) {
					t.Fatalf("got %d %q, want 200 OK", status, body)
				}
				if bee.method != "" {
					t.Fatalf("bee got %s %s, want it served in-process", bee.method, bee.path)
				}

				got := make(map[string]int)
				for _, up := range chunks.uploads {
					got[up.addr.String()]++
					stamp := new(postage.Stamp)
					if err := stamp.UnmarshalBinary(up.stamp); err != nil || !bytes.Equal(stamp.BatchID(), e.batch.id) {
						t.Fatalf("chunk %s pushed with stamp %x (%v), want one of the node's batch", up.addr, up.stamp, err)
					}
					if err := stamp.Valid(up.addr, e.owner, e.batch.depth, e.batch.bucketDepth, e.batch.immutable); err != nil {
						t.Fatalf("chunk %s: stamp not valid: %v", up.addr, err)
					}
				}
				if len(got) != len(want) {
					t.Errorf("pushed %d chunks, bee pushes %d", len(got), len(want))
				}
				// Bee pushes a chunk the traversal meets twice two times; the
				// envelope pushes it once, so a stamp with an older timestamp
				// never follows a newer one.
				for a := range want {
					if got[a] != 1 {
						t.Errorf("chunk %s pushed %d times, want once", a, got[a])
					}
				}
				for a := range got {
					if _, ok := want[a]; !ok {
						t.Errorf("chunk %s pushed, bee doesn't push it", a)
					}
				}
				// A chunk pushed twice keeps its index, so the batch counts
				// each chunk once.
				if n := savedStamps(t, e); int(n) != len(got) {
					t.Fatalf("saved issuer has %d stamps, want one per chunk, %d", n, len(got))
				}
			})
		}
	}
}

// TestStewardshipPutErrors checks that a PUT /stewardship that fails answers
// as bee does: the batch's errors before anything is read, and 500 "re-upload
// failed" for content the node can't read or push.
func TestStewardshipPutErrors(t *testing.T) {
	root, cs := stewardContent(t, "bytes", redundancy.NONE)
	unknownBatch := hex.EncodeToString(bytes.Repeat([]byte{0xcc}, 32))

	tests := []struct {
		name       string
		batch      testBatch
		batchID    string
		chunks     map[string][]byte
		pushErr    error
		wantStatus int
		wantMsg    string
	}{
		{name: "unknown batch", batch: usableBatch(), batchID: unknownBatch, wantStatus: http.StatusNotFound, wantMsg: "batch with id not found"},
		{name: "batch too new", batch: testBatch{id: usableBatch().id, depth: 20, bucketDepth: 16, onChain: true, blockNumber: 95}, wantStatus: http.StatusUnprocessableEntity, wantMsg: msgBatchNotUsable},
		{name: "batch lookup", batch: testBatch{id: usableBatch().id, depth: 20, bucketDepth: 16, existsErr: errors.New("boom")}, wantStatus: http.StatusBadRequest, wantMsg: http.StatusText(http.StatusBadRequest)},
		{name: "content not found", batch: usableBatch(), chunks: map[string][]byte{}, wantStatus: http.StatusInternalServerError, wantMsg: "re-upload failed"},
		{name: "no peers", batch: usableBatch(), pushErr: topology.ErrNotFound, wantStatus: http.StatusInternalServerError, wantMsg: "re-upload failed"},
		{name: "batch overissued", batch: testBatch{id: usableBatch().id, depth: 2, bucketDepth: 1, immutable: true, onChain: true}, wantStatus: http.StatusPaymentRequired, wantMsg: "batch is overissued"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			e := newStampingEnv(t, tc.batch)
			chunks := &fakeChunks{chunks: chunkMap(t, cs), uploadErr: tc.pushErr}
			if tc.chunks != nil {
				chunks.chunks = tc.chunks
			}
			env, bee := stewardshipEnv(t, chunks, e, nil)
			id := tc.batchID
			if id == "" {
				id = hex.EncodeToString(e.batch.id)
			}
			status, _, body := stewardshipRequestTo(t, http.MethodPut, env+"/stewardship/"+root.String(),
				map[string]string{"Swarm-Postage-Batch-Id": id, "Swarm-Redundancy-Level": "0"})
			var got struct {
				Message string `json:"message"`
				Code    int    `json:"code"`
			}
			if err := json.Unmarshal(body, &got); err != nil || status != tc.wantStatus || got.Code != tc.wantStatus || got.Message != tc.wantMsg {
				t.Fatalf("got %d %s, want %d %q", status, body, tc.wantStatus, tc.wantMsg)
			}
			if bee.method != "" {
				t.Fatalf("bee got %s %s, want it served in-process", bee.method, bee.path)
			}
			// A full bucket is found while stamping, after the chunks
			// stamped before it were pushed.
			if tc.wantStatus < http.StatusInternalServerError && tc.wantStatus != http.StatusPaymentRequired && len(chunks.uploads) != 0 {
				t.Fatalf("pushed %d chunks before the batch was checked", len(chunks.uploads))
			}
		})
	}
}

// TestStewardshipGet checks that GET /stewardship answers with the node's
// own retrievability check, at bee's default download redundancy level or
// the one asked, and as bee does when the check fails.
func TestStewardshipGet(t *testing.T) {
	root := swarm.RandAddress(t)
	encrypted := swarm.NewAddress(append(swarm.RandAddress(t).Bytes(), swarm.RandAddress(t).Bytes()...))

	for _, tc := range []struct {
		name       string
		root       swarm.Address
		header     map[string]string
		ok         bool
		err        error
		wantLevel  redundancy.Level
		wantStatus int
		wantBody   string
	}{
		{name: "retrievable", root: root, ok: true, wantLevel: redundancy.DefaultDownloadLevel, wantStatus: 200, wantBody: `{"isRetrievable":true}`},
		{name: "not retrievable", root: root, wantLevel: redundancy.DefaultDownloadLevel, wantStatus: 200, wantBody: `{"isRetrievable":false}`},
		{name: "encrypted reference", root: encrypted, ok: true, wantLevel: redundancy.DefaultDownloadLevel, wantStatus: 200, wantBody: `{"isRetrievable":true}`},
		{name: "level asked", root: root, header: map[string]string{"Swarm-Redundancy-Level": "4"}, ok: true, wantLevel: redundancy.PARANOID, wantStatus: 200, wantBody: `{"isRetrievable":true}`},
		{name: "check failed", root: root, err: errors.New("boom"), wantLevel: redundancy.DefaultDownloadLevel, wantStatus: 500, wantBody: `{"message":"is retrievable check failed","code":500}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			check := &fakeStewardship{ok: tc.ok, err: tc.err}
			env, bee := stewardshipEnv(t, nil, nil, check)
			status, header, body := stewardshipRequestTo(t, http.MethodGet, env+"/stewardship/"+tc.root.String(), tc.header)
			if status != tc.wantStatus || !sameJSON(body, tc.wantBody) {
				t.Fatalf("got %d %s, want %d %s", status, body, tc.wantStatus, tc.wantBody)
			}
			if bee.method != "" {
				t.Fatalf("bee got %s %s, want it served in-process", bee.method, bee.path)
			}
			if len(check.calls) != 1 || !check.calls[0].root.Equal(tc.root) || check.calls[0].rLevel != beeredundancy.Level(tc.wantLevel) {
				t.Fatalf("check got %+v, want one call for %s at level %d", check.calls, tc.root, tc.wantLevel)
			}
			if v := header.Get("Content-Type"); v != "application/json; charset=utf-8" {
				t.Fatalf("Content-Type = %q", v)
			}
		})
	}

	t.Run("gzip", func(t *testing.T) {
		env, _ := stewardshipEnv(t, nil, nil, &fakeStewardship{ok: true})
		req, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, env+"/v1/stewardship/"+root.String(), nil)
		req.Header.Set("Accept-Encoding", "gzip")
		resp, err := http.DefaultTransport.RoundTrip(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if resp.Header.Get("Content-Encoding") != "gzip" {
			t.Fatalf("Content-Encoding = %q, want gzip", resp.Header.Get("Content-Encoding"))
		}
		zr, err := gzip.NewReader(resp.Body)
		if err != nil {
			t.Fatal(err)
		}
		b, _ := io.ReadAll(zr)
		if !sameJSON(b, `{"isRetrievable":true}`) {
			t.Fatalf("body %s", b)
		}
	})
}

// TestStewardshipRouting checks which /stewardship requests go to bee: other
// methods, references the envelope doesn't parse (ENS names, CIDs, odd
// lengths), headers bee would refuse, and requests the node can't serve.
func TestStewardshipRouting(t *testing.T) {
	root := swarm.RandAddress(t).String()
	e := newStampingEnv(t, usableBatch())
	batch := hex.EncodeToString(e.batch.id)

	for _, tc := range []struct {
		name      string
		method    string
		path      string
		header    map[string]string
		noNode    bool // no node service or stamping state
		noCheck   bool // no retrievability check
		inProcess bool
	}{
		{name: "get", method: http.MethodGet, path: root, inProcess: true},
		{name: "put", method: http.MethodPut, path: root, header: map[string]string{"Swarm-Postage-Batch-Id": batch}, inProcess: true},
		{name: "v1 get", method: http.MethodGet, path: root, inProcess: true},
		{name: "head", method: http.MethodHead, path: root},
		{name: "post", method: http.MethodPost, path: root},
		{name: "ens name", method: http.MethodGet, path: "swarm.eth"},
		{name: "short reference", method: http.MethodGet, path: root[:62]},
		{name: "33-byte reference", method: http.MethodGet, path: root + "00"},
		{name: "level not a number", method: http.MethodGet, path: root, header: map[string]string{"Swarm-Redundancy-Level": "x"}},
		{name: "level too high", method: http.MethodGet, path: root, header: map[string]string{"Swarm-Redundancy-Level": "5"}},
		{name: "put without batch", method: http.MethodPut, path: root},
		{name: "put empty batch", method: http.MethodPut, path: root, header: map[string]string{"Swarm-Postage-Batch-Id": ""}},
		{name: "put batch not hex", method: http.MethodPut, path: root, header: map[string]string{"Swarm-Postage-Batch-Id": "zz"}},
		{name: "put level too high", method: http.MethodPut, path: root, header: map[string]string{"Swarm-Postage-Batch-Id": batch, "Swarm-Redundancy-Level": "9"}},
		{name: "put without node", method: http.MethodPut, path: root, header: map[string]string{"Swarm-Postage-Batch-Id": batch}, noNode: true},
		{name: "get without check", method: http.MethodGet, path: root, noCheck: true},
		{name: "get without node", method: http.MethodGet, path: root, noNode: true, inProcess: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			chunks, st, check := &fakeChunks{}, e, &fakeStewardship{}
			if tc.noNode {
				chunks, st = nil, nil
			}
			if tc.noCheck {
				check = nil
			}
			env, bee := stewardshipEnv(t, chunks, st, check)
			prefix := "/stewardship/"
			if strings.HasPrefix(tc.name, "v1") {
				prefix = "/v1/stewardship/"
			}
			status, _, body := stewardshipRequestTo(t, tc.method, env+prefix+tc.path, tc.header)
			if toBee := bee.method != ""; toBee == tc.inProcess {
				t.Fatalf("went to bee: %t, want %t (got %d %s)", toBee, !tc.inProcess, status, body)
			}
			if !tc.inProcess && (bee.method != tc.method || bee.path != prefix+tc.path) {
				t.Fatalf("bee got %s %s, want %s %s", bee.method, bee.path, tc.method, prefix+tc.path)
			}
		})
	}
}

// TestStewardshipNames checks that GET and PUT /stewardship/{address} with
// an ENS name or a CID are served in-process at the reference the name
// resolves to, as bee resolves it, so a re-upload by name is stamped by the
// envelope, not by bee. A name that doesn't resolve goes to bee, and a
// request bee would refuse anyway goes there without a lookup.
func TestStewardshipNames(t *testing.T) {
	root, cs := stewardContent(t, "bytes", redundancy.NONE)
	cidName := testCID(t, root, 0xfa)
	e := newStampingEnv(t, usableBatch())
	batch := map[string]string{"Swarm-Postage-Batch-Id": hex.EncodeToString(e.batch.id), "Swarm-Redundancy-Level": "0"}

	for _, name := range []string{"swarm.eth", cidName} {
		t.Run("put "+name, func(t *testing.T) {
			res := &fakeResolver{names: map[string]swarm.Address{"swarm.eth": root, cidName: root}}
			chunks := &fakeChunks{chunks: chunkMap(t, cs)}
			env, bee := stewardshipEnv(t, chunks, e, nil, res)
			status, _, body := stewardshipRequestTo(t, http.MethodPut, env+"/stewardship/"+name, batch)
			if status != http.StatusOK || bee.method != "" {
				t.Fatalf("got %d %q (bee got %q), want 200 served in-process", status, body, bee.method)
			}
			if want := len(beeReupload(t, cs, root, redundancy.NONE)); len(chunks.uploads) != want {
				t.Fatalf("pushed %d chunks, want the %d under the resolved reference", len(chunks.uploads), want)
			}
		})
		t.Run("get "+name, func(t *testing.T) {
			res := &fakeResolver{names: map[string]swarm.Address{"swarm.eth": root, cidName: root}}
			check := &fakeStewardship{ok: true}
			env, bee := stewardshipEnv(t, &fakeChunks{}, e, check, res)
			status, _, body := stewardshipRequestTo(t, http.MethodGet, env+"/stewardship/"+name, nil)
			if status != http.StatusOK || bee.method != "" || len(check.calls) != 1 || !check.calls[0].root.Equal(root) {
				t.Fatalf("got %d %q (bee got %q, checks %v), want 200 served in-process for %s", status, body, bee.method, check.calls, root)
			}
		})
	}

	for _, tc := range []struct {
		name    string
		path    string
		header  map[string]string
		lookups int
	}{
		{name: "name that doesn't resolve", path: "unknown.eth", header: batch, lookups: 1},
		{name: "batch not hex", path: "swarm.eth", header: map[string]string{"Swarm-Postage-Batch-Id": "zz"}},
		{name: "resolves to a short reference", path: "short.eth", header: batch, lookups: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			res := &fakeResolver{names: map[string]swarm.Address{"swarm.eth": root, "short.eth": swarm.NewAddress(root.Bytes()[:16])}}
			chunks := &fakeChunks{chunks: chunkMap(t, cs)}
			env, bee := stewardshipEnv(t, chunks, e, nil, res)
			stewardshipRequestTo(t, http.MethodPut, env+"/stewardship/"+tc.path, tc.header)
			if bee.method != http.MethodPut || bee.path != "/stewardship/"+tc.path {
				t.Fatalf("bee got %q %q, want PUT /stewardship/%s", bee.method, bee.path, tc.path)
			}
			if n := res.lookups(); n != tc.lookups {
				t.Fatalf("%d lookups, want %d", n, tc.lookups)
			}
			if len(chunks.uploads) != 0 {
				t.Fatalf("pushed %d chunks, want none", len(chunks.uploads))
			}
		})
	}
}

// sameJSON reports whether got is the JSON value want.
func sameJSON(got []byte, want string) bool {
	var g, w any
	return json.Unmarshal(got, &g) == nil && json.Unmarshal([]byte(want), &w) == nil && reflect.DeepEqual(g, w)
}
