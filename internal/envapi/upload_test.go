// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package envapi

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"testing"

	"github.com/ethersphere/bee/v2/pkg/cac"
	"github.com/ethersphere/bee/v2/pkg/storer"
	"github.com/ethersphere/bee/v2/pkg/swarm"
)

// recordingPutter is a splitPutter that records how an upload ended it.
type recordingPutter struct {
	discardPutter
	dones    []swarm.Address
	failAt   int // the done call that fails, counted from 1; 0 for none
	cleanups int
}

func (p *recordingPutter) done(ref swarm.Address) error {
	p.dones = append(p.dones, ref)
	if len(p.dones) == p.failAt {
		return errors.New("commit failed")
	}
	return nil
}

func (p *recordingPutter) cleanup() { p.cleanups++ }

// TestUploadEndsOnce checks that an upload ends once, with commit or abort,
// and saves the issuer's counters when it ends: a commit ends each reference
// in order, a failed one drops the upload and names the reference, and
// abort, deferred by every handler, does nothing after either.
func TestUploadEndsOnce(t *testing.T) {
	refs := []swarm.Address{swarm.RandAddress(t), swarm.RandAddress(t), swarm.RandAddress(t)}
	for _, tc := range []struct {
		name         string
		failAt       int
		abort        bool // abort instead of commit
		wantIndex    int
		wantErr      bool
		wantDones    int
		wantCleanups int
	}{
		{name: "commit", wantDones: 3},
		{name: "commit fails", failAt: 2, wantIndex: 1, wantErr: true, wantDones: 2, wantCleanups: 1},
		{name: "abort", abort: true, wantCleanups: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := &recordingPutter{failAt: tc.failAt}
			saves := 0
			u := &upload{splitPutter: p, save: func() error { saves++; return nil }}

			if tc.abort {
				u.abort()
			} else {
				i, err := u.commit(refs...)
				if (err != nil) != tc.wantErr || i != tc.wantIndex {
					t.Fatalf("commit = %d, %v; want %d, error %t", i, err, tc.wantIndex, tc.wantErr)
				}
			}
			check := func(when string) {
				t.Helper()
				if len(p.dones) != tc.wantDones || p.cleanups != tc.wantCleanups || saves != 1 {
					t.Fatalf("%s: %d dones, %d cleanups, %d saves; want %d, %d, 1", when, len(p.dones), p.cleanups, saves, tc.wantDones, tc.wantCleanups)
				}
			}
			// The upload has ended before the handler answers.
			check("at the end")
			// What a handler's deferred abort, or a second end, does.
			u.abort()
			if _, err := u.commit(refs...); err != nil {
				t.Fatalf("commit after the end: %v", err)
			}
			check("after the end")
			for i, ref := range p.dones {
				if !ref.Equal(refs[i]) {
					t.Fatalf("done %d ended %s, want %s", i, ref, refs[i])
				}
			}
		})
	}
}

// refusingUploads is the node's upload store refusing every upload session.
type refusingUploads struct{ *storer.DB }

func (refusingUploads) Upload(context.Context, bool, uint64) (storer.PutterSession, error) {
	return nil, errors.New("no session")
}

// TestNewUploadRefused checks that an upload the store refuses still saves
// the issuer's counters, as bee's upload session does on any end.
func TestNewUploadRefused(t *testing.T) {
	api := &Api{uploads: refusingUploads{newUploadStore(t)}}
	saves := 0
	if _, err := api.newUpload(t.Context(), nil, func() error { saves++; return nil }, true, false, 1); err == nil {
		t.Fatal("upload started on a store that refuses it")
	}
	if saves != 1 {
		t.Fatalf("%d saves, want 1", saves)
	}
}

// TestStoredCommitFails checks that a stored POST /chunks and a stored
// grantee write whose commit fails answer 500 and clean the session up once,
// as a stored POST /bytes does (TestBytesPostStoredCommitFails): nothing is
// left under the tag for the pusher.
func TestStoredCommitFails(t *testing.T) {
	ch, err := cac.New([]byte("commit fails"))
	if err != nil {
		t.Fatal(err)
	}
	newEnv := func(t *testing.T, chunks *memChunks) (*stampingEnv, *failingCommit, string, *fakeBee) {
		t.Helper()
		e := newStampingEnv(t, usableBatch())
		uploads := &failingCommit{DB: newUploadStore(t)}
		access, _ := newAccess(t)
		bee := &fakeBee{}
		beeSrv := httptest.NewServer(bee)
		t.Cleanup(beeSrv.Close)
		beeURL, _ := url.Parse(beeSrv.URL)
		env := httptest.NewServer((&Api{beeURL: beeURL, stamping: e.stamping, chunks: chunks, uploads: uploads, access: access}).newRouter())
		t.Cleanup(env.Close)
		return e, uploads, env.URL, bee
	}

	t.Run("chunks", func(t *testing.T) {
		e, uploads, env, bee := newEnv(t, newMemChunks())
		header := map[string]string{
			"Swarm-Postage-Batch-Id": hex.EncodeToString(e.batch.id),
			"Swarm-Tag":              strconv.FormatUint(newTag(t, uploads.DB), 10),
		}
		got := postStored(t, env, "/chunks", ch.Data(), header)
		if got.status != http.StatusInternalServerError || bee.method != "" {
			t.Fatalf("got %d %s, bee %q; want 500 served in-process", got.status, got.body, bee.method)
		}
		if n := uploads.cleanups.Load(); n != 1 {
			t.Fatalf("session cleaned up %d times, want once", n)
		}
		if has, _ := uploads.ChunkStore().Has(t.Context(), ch.Address()); has {
			t.Fatal("chunk of the failed upload left in the store")
		}
	})

	t.Run("grantee", func(t *testing.T) {
		e, uploads, env, bee := newEnv(t, newMemChunks())
		_, hexes := newKeys(t, 1)
		header := map[string]string{"Swarm-Postage-Batch-Id": hex.EncodeToString(e.batch.id)}
		req, _ := json.Marshal(map[string]any{"grantees": hexes})
		status, _, body := granteeDo(t, http.MethodPost, env+"/grantee", header, req)
		if status != http.StatusInternalServerError || bee.method != "" {
			t.Fatalf("got %d %s, bee %q; want 500 served in-process", status, body, bee.method)
		}
		if n := uploads.cleanups.Load(); n != 1 {
			t.Fatalf("session cleaned up %d times, want once", n)
		}
	})
}
