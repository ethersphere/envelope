// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package envapi

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ethersphere/bee/v2/pkg/log"
	batchstoremock "github.com/ethersphere/bee/v2/pkg/postage/batchstore/mock"
	stabilmock "github.com/ethersphere/bee/v2/pkg/stabilization/mock"
	"github.com/ethersphere/bee/v2/pkg/storer"
	"github.com/ethersphere/bee/v2/pkg/swarm"
	topologymock "github.com/ethersphere/bee/v2/pkg/topology/mock"
	"github.com/ethersphere/envelope/pkg/file/joiner"
	"github.com/ethersphere/envelope/pkg/file/redundancy"
)

// newUploadStore returns bee's storer, in memory, as the node's upload store.
// No pusher runs: stored chunks stay in it.
func newUploadStore(tb testing.TB) *storer.DB {
	tb.Helper()
	db, err := storer.New(tb.Context(), "", &storer.Options{
		Logger:                log.Noop,
		Address:               swarm.RandAddress(tb),
		RadiusSetter:          topologymock.NewTopologyDriver(),
		Batchstore:            batchstoremock.New(),
		StartupStabilizer:     stabilmock.NewSubscriber(true),
		CacheCapacity:         100,
		ReserveWakeUpDuration: time.Minute,
	})
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = db.Close() })
	return db
}

// storedEnv starts the envelope with the node's stamping state, a node
// service and an upload store, in front of a fake bee.
func storedEnv(t *testing.T, st *stampingEnv, chunks *fakeChunks, uploads *storer.DB) (string, *fakeBee) {
	t.Helper()
	bee := &fakeBee{}
	beeSrv := httptest.NewServer(bee)
	t.Cleanup(beeSrv.Close)
	beeURL, _ := url.Parse(beeSrv.URL)
	api := &Api{beeURL: beeURL, stamping: st.stamping, chunks: chunks}
	if uploads != nil { // a nil *storer.DB must mean no upload store
		api.uploads = uploads
	}
	env := httptest.NewServer(api.newRouter())
	t.Cleanup(env.Close)
	return env.URL, bee
}

// TestBytesPostStored checks that a deferred or pinned POST /bytes is split
// with bee's pipeline, every chunk stamped with the node's batch and put in
// the node's upload store under a tag, as bee does: the reference bee gives,
// the tag in Swarm-Tag counting the chunks and naming the reference, the pin
// when asked, nothing pushed directly, and the data joins back from the
// store.
func TestBytesPostStored(t *testing.T) {
	type tc struct {
		name    string
		size    int
		header  []string // besides the batch ID
		pin     bool
		encrypt bool
		oldTag  bool // the upload names a tag made before
	}
	tests := make([]tc, 0, 10)
	for _, size := range []int{1, swarm.ChunkSize + 1, swarm.ChunkSize*swarm.Branches + 1} {
		tests = append(tests, tc{name: fmt.Sprintf("deferred by default, %d bytes", size), size: size})
	}
	tests = append(tests,
		tc{name: "deferred", size: 5000, header: []string{"Swarm-Deferred-Upload", "true"}},
		tc{name: "pinned direct", size: 5000, header: []string{"Swarm-Deferred-Upload", "false", "Swarm-Pin", "true"}, pin: true},
		tc{name: "pinned deferred", size: 5000, header: []string{"Swarm-Pin", "true"}, pin: true},
		tc{name: "encrypted", size: 5000, header: []string{"Swarm-Encrypt", "true"}, encrypt: true},
		tc{name: "redundancy none", size: 5000, header: []string{"Swarm-Redundancy-Level", "0"}},
		tc{name: "tag 0 makes a new one", size: 5000, header: []string{"Swarm-Tag", "0"}},
		tc{name: "existing tag", size: 5000, oldTag: true},
	)

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			e := newStampingEnv(t, usableBatch())
			chunks := &fakeChunks{}
			db := newUploadStore(t)
			env, bee := storedEnv(t, e, chunks, db)

			header := map[string]string{"Swarm-Postage-Batch-Id": hex.EncodeToString(e.batch.id)}
			for i := 0; i+1 < len(tc.header); i += 2 {
				header[tc.header[i]] = tc.header[i+1]
			}
			var wantTag uint64
			if tc.oldTag {
				s, err := db.NewSession()
				if err != nil {
					t.Fatal(err)
				}
				wantTag = s.TagID
				header["Swarm-Tag"] = strconv.FormatUint(wantTag, 10)
			}

			data := make([]byte, tc.size)
			_, _ = rand.Read(data)
			status, respHeader, body := postBytes(t, env+"/bytes", data, header)
			var got struct {
				Reference swarm.Address `json:"reference"`
			}
			if status != http.StatusCreated || json.Unmarshal(body, &got) != nil {
				t.Fatalf("got %d %s, want 201 with a reference", status, body)
			}
			if bee.method != "" || len(chunks.uploads) != 0 {
				t.Fatalf("bee got %q, node pushed %d chunks; want the upload stored in-process", bee.method, len(chunks.uploads))
			}
			if v := respHeader.Get("Access-Control-Expose-Headers"); v != "Swarm-Tag" {
				t.Fatalf("Access-Control-Expose-Headers = %q, want Swarm-Tag", v)
			}
			tag, err := strconv.ParseUint(respHeader.Get("Swarm-Tag"), 10, 64)
			if err != nil || tag == 0 || (tc.oldTag && tag != wantTag) {
				t.Fatalf("Swarm-Tag = %q, want a tag (%d if given)", respHeader.Get("Swarm-Tag"), wantTag)
			}

			level := redundancy.DefaultUploadLevel
			if tc.name == "redundancy none" {
				level = redundancy.NONE
			}
			wantRef, wantChunks := splitOffline(t, data, tc.encrypt, level)
			if tc.encrypt {
				if len(got.Reference.Bytes()) != 2*swarm.HashSize {
					t.Fatalf("reference %s, want an encrypted one", got.Reference)
				}
			} else {
				if !got.Reference.Equal(wantRef) {
					t.Fatalf("reference %s, want %s", got.Reference, wantRef)
				}
				for a := range wantChunks {
					addr, _ := swarm.ParseHexAddress(a)
					if has, err := db.ChunkStore().Has(t.Context(), addr); err != nil || !has {
						t.Fatalf("chunk %s not in the upload store (%v)", a, err)
					}
				}
			}

			s, err := db.Session(tag)
			if err != nil {
				t.Fatal(err)
			}
			// The tag keeps the root chunk's address: the first half of an
			// encrypted reference, as with bee.
			root := swarm.NewAddress(got.Reference.Bytes()[:swarm.HashSize])
			if s.Split != uint64(len(wantChunks)) || !s.Address.Equal(root) {
				t.Fatalf("tag split %d, root %s; want %d, %s", s.Split, s.Address, len(wantChunks), root)
			}
			if has, err := db.HasPin(got.Reference); err != nil || has != tc.pin {
				t.Fatalf("pinned %t (%v), want %t", has, err, tc.pin)
			}

			reader, n, err := joiner.New(t.Context(), db.ChunkStore(), discardPutter{}, got.Reference, level)
			if err != nil {
				t.Fatalf("join: %v", err)
			}
			joined, err := io.ReadAll(reader)
			if err != nil || n != int64(tc.size) || !bytes.Equal(joined, data) {
				t.Fatalf("joined %d bytes (%v), want the %d uploaded", len(joined), err, tc.size)
			}
			if n := savedStamps(t, e); int(n) != len(wantChunks) {
				t.Fatalf("saved issuer has %d stamps, want %d", n, len(wantChunks))
			}
		})
	}
}

// TestBytesPostStoredErrors checks that a stored POST /bytes fails with the
// status and message bee gives, in bee's order: the tag before the batch.
func TestBytesPostStoredErrors(t *testing.T) {
	unknownBatch := bytes.Repeat([]byte{0xcc}, 32)
	data := make([]byte, 5*swarm.ChunkSize)
	_, _ = rand.Read(data)

	tests := []struct {
		name       string
		batch      testBatch
		batchID    []byte
		tag        string
		wantStatus int
		wantMsg    string
	}{
		{name: "unknown tag", batch: usableBatch(), tag: "999", wantStatus: http.StatusNotFound, wantMsg: "tag not found"},
		{name: "unknown tag and batch", batch: usableBatch(), batchID: unknownBatch, tag: "999", wantStatus: http.StatusNotFound, wantMsg: "tag not found"},
		{name: "unknown batch", batch: usableBatch(), batchID: unknownBatch, wantStatus: http.StatusNotFound, wantMsg: "batch with id not found"},
		{name: "batch too new", batch: testBatch{id: usableBatch().id, depth: 20, bucketDepth: 16, onChain: true, blockNumber: 95}, wantStatus: http.StatusUnprocessableEntity, wantMsg: msgBatchNotUsable},
		{name: "batch overissued", batch: testBatch{id: usableBatch().id, depth: 2, bucketDepth: 1, immutable: true, onChain: true}, wantStatus: http.StatusPaymentRequired, wantMsg: "batch is overissued"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			e := newStampingEnv(t, tc.batch)
			db := newUploadStore(t)
			env, bee := storedEnv(t, e, &fakeChunks{}, db)
			id := tc.batchID
			if id == nil {
				id = e.batch.id
			}
			header := map[string]string{"Swarm-Postage-Batch-Id": hex.EncodeToString(id)}
			if tc.tag != "" {
				header["Swarm-Tag"] = tc.tag
			}
			status, _, body := postBytes(t, env+"/bytes", data, header)
			var got struct {
				Message string `json:"message"`
				Code    int    `json:"code"`
			}
			if err := json.Unmarshal(body, &got); err != nil || status != tc.wantStatus || got.Code != tc.wantStatus || got.Message != tc.wantMsg {
				t.Fatalf("got %d %s, want %d %q", status, body, tc.wantStatus, tc.wantMsg)
			}
			if bee.method != "" {
				t.Fatalf("bee got %s %s, want the upload served in-process", bee.method, bee.path)
			}
			// A failed upload leaves nothing in the store for the pusher.
			_, wantChunks := splitOffline(t, data, false, redundancy.DefaultUploadLevel)
			for a := range wantChunks {
				addr, _ := swarm.ParseHexAddress(a)
				if has, _ := db.ChunkStore().Has(t.Context(), addr); has {
					t.Fatalf("chunk %s of the failed upload left in the store", a)
				}
			}
		})
	}
}

// TestBytesPostStoredRouting checks which stored POST /bytes requests the
// envelope serves itself and which go to bee: ACT uploads, headers bee would
// refuse, and every stored upload when the node has no upload store; direct
// uploads still need only the node service.
func TestBytesPostStoredRouting(t *testing.T) {
	e := newStampingEnv(t, usableBatch())
	batch := hex.EncodeToString(e.batch.id)
	with := func(kv ...string) map[string]string {
		h := map[string]string{"Swarm-Postage-Batch-Id": batch}
		for i := 0; i+1 < len(kv); i += 2 {
			h[kv[i]] = kv[i+1]
		}
		return h
	}

	tests := []struct {
		name      string
		header    map[string]string
		noUploads bool
		inProcess bool
	}{
		{name: "deferred by default", header: with(), inProcess: true},
		{name: "deferred", header: with("Swarm-Deferred-Upload", "1"), inProcess: true},
		{name: "pinned", header: with("Swarm-Deferred-Upload", "false", "Swarm-Pin", "true"), inProcess: true},
		{name: "tag", header: with("Swarm-Tag", "0"), inProcess: true},
		{name: "act", header: with("Swarm-Act", "true")},
		{name: "deferred malformed", header: with("Swarm-Deferred-Upload", "maybe")},
		{name: "pin malformed", header: with("Swarm-Pin", "")},
		{name: "tag malformed", header: with("Swarm-Tag", "x")},
		{name: "no upload store", header: with(), noUploads: true},
		{name: "no upload store, pinned direct", header: with("Swarm-Deferred-Upload", "false", "Swarm-Pin", "true"), noUploads: true},
		{name: "no upload store, direct", header: with("Swarm-Deferred-Upload", "false"), noUploads: true, inProcess: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var db *storer.DB
			if !tc.noUploads {
				db = newUploadStore(t)
			}
			env, bee := storedEnv(t, e, &fakeChunks{}, db)
			status, _, body := postBytes(t, env+"/bytes", []byte("routing"), tc.header)
			if tc.inProcess {
				if status != http.StatusCreated || bee.method != "" {
					t.Fatalf("got %d %s, bee %q; want 201 served in-process", status, body, bee.method)
				}
				return
			}
			if bee.method != http.MethodPost || bee.path != "/bytes" || bee.body != "routing" {
				t.Fatalf("bee got %q %q %q, want the request as it came", bee.method, bee.path, bee.body)
			}
		})
	}
}

// failingCommit is the node's upload store whose sessions fail to commit,
// counting their cleanups.
type failingCommit struct {
	*storer.DB
	cleanups atomic.Int32
}

func (u *failingCommit) Upload(ctx context.Context, pin bool, id uint64) (storer.PutterSession, error) {
	s, err := u.DB.Upload(ctx, pin, id)
	if err != nil {
		return nil, err
	}
	return failingCommitSession{PutterSession: s, cleanups: &u.cleanups}, nil
}

type failingCommitSession struct {
	storer.PutterSession
	cleanups *atomic.Int32
}

func (failingCommitSession) Done(swarm.Address) error { return errors.New("commit failed") }

func (s failingCommitSession) Cleanup() error {
	s.cleanups.Add(1)
	return s.PutterSession.Cleanup()
}

// TestBytesPostStoredCommitFails checks that a stored POST /bytes whose
// final commit fails answers 500 and cleans the session up, as bee's handler
// does on any error answer: no chunk of the upload is left in the store for
// the pusher, pinned or not.
func TestBytesPostStoredCommitFails(t *testing.T) {
	data := make([]byte, 3*swarm.ChunkSize)
	_, _ = rand.Read(data)
	_, wantChunks := splitOffline(t, data, false, redundancy.DefaultUploadLevel)

	for _, pin := range []bool{false, true} {
		t.Run(fmt.Sprintf("pin=%t", pin), func(t *testing.T) {
			e := newStampingEnv(t, usableBatch())
			uploads := &failingCommit{DB: newUploadStore(t)}
			bee := &fakeBee{}
			beeSrv := httptest.NewServer(bee)
			t.Cleanup(beeSrv.Close)
			beeURL, _ := url.Parse(beeSrv.URL)
			env := httptest.NewServer((&Api{beeURL: beeURL, stamping: e.stamping, chunks: &fakeChunks{}, uploads: uploads}).newRouter())
			t.Cleanup(env.Close)

			header := map[string]string{"Swarm-Postage-Batch-Id": hex.EncodeToString(e.batch.id), "Swarm-Pin": strconv.FormatBool(pin)}
			status, _, body := postBytes(t, env.URL+"/bytes", data, header)
			if status != http.StatusInternalServerError || bee.method != "" {
				t.Fatalf("got %d %s, bee %q; want 500 served in-process", status, body, bee.method)
			}
			if n := uploads.cleanups.Load(); n != 1 {
				t.Fatalf("session cleaned up %d times, want once", n)
			}
			for a := range wantChunks {
				addr, _ := swarm.ParseHexAddress(a)
				if has, _ := uploads.ChunkStore().Has(t.Context(), addr); has {
					t.Fatalf("chunk %s of the failed upload left in the store", a)
				}
			}
		})
	}
}
