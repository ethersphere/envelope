// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package envapi

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ethersphere/bee/v2/pkg/log"
	batchstoremock "github.com/ethersphere/bee/v2/pkg/postage/batchstore/mock"
	stabilmock "github.com/ethersphere/bee/v2/pkg/stabilization/mock"
	"github.com/ethersphere/bee/v2/pkg/storer"
	"github.com/ethersphere/bee/v2/pkg/swarm"
	topologymock "github.com/ethersphere/bee/v2/pkg/topology/mock"
	"github.com/ethersphere/envelope/pkg/file/redundancy"
)

// testPins is the node's pin store over bee's storer, with errors to inject
// and, if check is set, a pin check of its own.
type testPins struct {
	db                              *storer.DB
	newErr, hasErr, pinsErr, delErr error
	check                           func(ctx context.Context, root swarm.Address, out chan storer.PinStat)
}

func (p *testPins) NewCollection(ctx context.Context) (storer.PutterSession, error) {
	if p.newErr != nil {
		return nil, p.newErr
	}
	return p.db.NewCollection(ctx)
}

func (p *testPins) HasPin(root swarm.Address) (bool, error) {
	if p.hasErr != nil {
		return false, p.hasErr
	}
	return p.db.HasPin(root)
}

func (p *testPins) Pins() ([]swarm.Address, error) {
	if p.pinsErr != nil {
		return nil, p.pinsErr
	}
	return p.db.Pins()
}

func (p *testPins) DeletePin(ctx context.Context, root swarm.Address) error {
	if p.delErr != nil {
		return p.delErr
	}
	return p.db.DeletePin(ctx, root)
}

func (p *testPins) CheckPins(ctx context.Context, logger log.Logger, root swarm.Address, out chan storer.PinStat) {
	if p.check != nil {
		p.check(ctx, root, out)
		return
	}
	pin := ""
	if !root.IsZero() {
		pin = root.String()
	}
	p.db.PinIntegrity().Check(ctx, logger, pin, out)
}

// newPinStore returns bee's storer on disk, as the node's pin store: the
// pin check reads the chunks from disk, so an in-memory storer has none.
func newPinStore(tb testing.TB) *storer.DB {
	tb.Helper()
	db, err := storer.New(tb.Context(), tb.TempDir(), &storer.Options{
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

// pinsEnv starts the envelope with the node's pin store and a node service
// holding chunks, in front of a fake bee. A nil pins means no pin store.
func pinsEnv(t *testing.T, pins *testPins, chunks *fakeChunks) (string, *fakeBee) {
	t.Helper()
	bee := &fakeBee{}
	beeSrv := httptest.NewServer(bee)
	t.Cleanup(beeSrv.Close)
	beeURL, _ := url.Parse(beeSrv.URL)
	api := &Api{beeURL: beeURL, chunks: chunks}
	if pins != nil {
		api.pins = pins
	}
	env := httptest.NewServer(api.newRouter())
	t.Cleanup(env.Close)
	return env.URL, bee
}

// pinLines decodes the lines of a GET /pins/check answer.
func pinLines(t *testing.T, b []byte) []pinCheckResponse {
	t.Helper()
	var lines []pinCheckResponse
	for line := range strings.Lines(string(b)) {
		var l pinCheckResponse
		if err := json.Unmarshal([]byte(line), &l); err != nil {
			t.Fatalf("decode line %q: %v", line, err)
		}
		lines = append(lines, l)
	}
	return lines
}

// TestPinsInProcess checks the pin API over the node's pin store: pinning
// content of several chunks, plain and encrypted, puts every chunk of it in
// the store (201, then 200 again), and it is shown, listed and checked as
// bee shows it; unpinning answers 200, then 404. None of it reaches bee.
func TestPinsInProcess(t *testing.T) {
	t.Parallel()
	for _, encrypt := range []bool{false, true} {
		t.Run(fmt.Sprintf("encrypt=%t", encrypt), func(t *testing.T) {
			t.Parallel()
			ref, chunks := splitOffline(t, make([]byte, 3*swarm.ChunkSize+1), encrypt, redundancy.NONE)
			pins := &testPins{db: newPinStore(t)}
			env, bee := pinsEnv(t, pins, &fakeChunks{chunks: chunks})
			pin := env + "/pins/" + ref.String()

			if r := tagsDo(t, http.MethodGet, pin, nil, nil); r.status != http.StatusNotFound {
				t.Fatalf("GET before pinning: %d %s, want 404", r.status, r.body)
			}
			r := tagsDo(t, http.MethodPost, pin, nil, nil)
			if r.status != http.StatusCreated || !strings.Contains(string(r.body), `"Created"`) {
				t.Fatalf("POST: %d %s, want 201 Created", r.status, r.body)
			}
			if r := tagsDo(t, http.MethodPost, pin, nil, nil); r.status != http.StatusOK {
				t.Fatalf("POST again: %d %s, want 200", r.status, r.body)
			}

			r = tagsDo(t, http.MethodGet, pin, nil, nil)
			var got struct {
				Reference swarm.Address `json:"reference"`
			}
			if r.status != http.StatusOK || json.Unmarshal(r.body, &got) != nil || !got.Reference.Equal(ref) {
				t.Fatalf("GET: %d %s, want 200 with the reference", r.status, r.body)
			}
			if ct := r.header.Get("Content-Type"); ct != "application/json; charset=utf-8" {
				t.Fatalf("GET content type %q", ct)
			}

			r = tagsDo(t, http.MethodGet, env+"/v1/pins", nil, nil)
			var list struct {
				References []swarm.Address `json:"references"`
			}
			if r.status != http.StatusOK || json.Unmarshal(r.body, &list) != nil || !slices.ContainsFunc(list.References, ref.Equal) {
				t.Fatalf("GET /pins: %d %s, want the reference listed", r.status, r.body)
			}

			want := pinCheckResponse{Reference: ref, Total: len(chunks)}
			for _, u := range []string{env + "/pins/check?ref=" + ref.String(), env + "/pins/check"} {
				r = tagsDo(t, http.MethodGet, u, nil, nil)
				if r.status != http.StatusOK || r.header.Get("Content-Type") != "application/x-ndjson" {
					t.Fatalf("GET %s: %d %q", u, r.status, r.header.Get("Content-Type"))
				}
				lines := pinLines(t, r.body)
				if len(lines) != 1 || !lines[0].Reference.Equal(ref) || lines[0].Total != want.Total || lines[0].Missing != 0 || lines[0].Invalid != 0 {
					t.Fatalf("GET %s: %s, want one line %+v (every chunk pinned)", u, r.body, want)
				}
			}

			if r := tagsDo(t, http.MethodDelete, pin, nil, nil); r.status != http.StatusOK {
				t.Fatalf("DELETE: %d %s, want 200", r.status, r.body)
			}
			if r := tagsDo(t, http.MethodDelete, pin, nil, nil); r.status != http.StatusNotFound {
				t.Fatalf("DELETE again: %d %s, want 404", r.status, r.body)
			}
			if r := tagsDo(t, http.MethodGet, pin, nil, nil); r.status != http.StatusNotFound {
				t.Fatalf("GET after unpinning: %d %s, want 404", r.status, r.body)
			}
			if bee.method != "" {
				t.Fatalf("bee got %s %s", bee.method, bee.path)
			}
		})
	}
}

// TestPinCollectionErrors checks bee's answers when a chunk of the content
// can't be read: 404 if it is not found, 500 for any other error; the
// collection is dropped, so nothing is pinned.
func TestPinCollectionErrors(t *testing.T) {
	t.Parallel()
	ref, chunks := splitOffline(t, make([]byte, 3*swarm.ChunkSize), false, redundancy.NONE)
	for _, tc := range []struct {
		name   string
		chunks *fakeChunks
		status int
	}{
		{"missing chunk", &fakeChunks{chunks: withoutLeaf(chunks, ref)}, http.StatusNotFound},
		{"read error", &fakeChunks{chunks: chunks, err: errors.New("disk")}, http.StatusInternalServerError},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			pins := &testPins{db: newUploadStore(t)}
			env, _ := pinsEnv(t, pins, tc.chunks)
			r := tagsDo(t, http.MethodPost, env+"/pins/"+ref.String(), nil, nil)
			if r.status != tc.status || !strings.Contains(string(r.body), "pin collection failed") {
				t.Fatalf("POST: %d %s, want %d pin collection failed", r.status, r.body, tc.status)
			}
			if has, err := pins.db.HasPin(ref); err != nil || has {
				t.Fatalf("pinned after a failure: %v, %v", has, err)
			}
			for addr := range tc.chunks.chunks {
				a, _ := swarm.ParseHexAddress(addr)
				if has, err := pins.db.ChunkStore().Has(t.Context(), a); err != nil || has {
					t.Fatalf("chunk %s left in the store after a failure: %v, %v", addr, has, err)
				}
			}
		})
	}
}

// withoutLeaf returns chunks without one chunk other than root.
func withoutLeaf(chunks map[string][]byte, root swarm.Address) map[string][]byte {
	out := make(map[string][]byte, len(chunks))
	dropped := false
	for k, v := range chunks {
		if !dropped && k != root.String() {
			dropped = true
			continue
		}
		out[k] = v
	}
	return out
}

// TestPinStoreErrors checks bee's answers when the node's pin store fails.
func TestPinStoreErrors(t *testing.T) {
	t.Parallel()
	ref := swarm.RandAddress(t)
	pin := "/pins/" + ref.String()
	storeErr := errors.New("store")
	for _, tc := range []struct {
		name         string
		pins         func(*storer.DB) *testPins
		method, path string
		pinFirst     bool
		msg          string
	}{
		{"POST has", func(db *storer.DB) *testPins { return &testPins{db: db, hasErr: storeErr} }, http.MethodPost, pin, false, "pin root hash: checking of tracking pin failed"},
		{"POST collection", func(db *storer.DB) *testPins { return &testPins{db: db, newErr: storeErr} }, http.MethodPost, pin, false, "pin root hash: create collection failed"},
		{"GET has", func(db *storer.DB) *testPins { return &testPins{db: db, hasErr: storeErr} }, http.MethodGet, pin, false, "pinned root hash: check reference failed"},
		{"DELETE has", func(db *storer.DB) *testPins { return &testPins{db: db, hasErr: storeErr} }, http.MethodDelete, pin, false, "pin root hash: checking of tracking pin"},
		{"DELETE delete", func(db *storer.DB) *testPins { return &testPins{db: db, delErr: storeErr} }, http.MethodDelete, pin, true, "unpin root hash: deletion of pin failed"},
		{"list", func(db *storer.DB) *testPins { return &testPins{db: db, pinsErr: storeErr} }, http.MethodGet, "/pins", false, "list pinned root references failed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			db := newUploadStore(t)
			if tc.pinFirst {
				c, err := db.NewCollection(t.Context())
				if err != nil {
					t.Fatal(err)
				}
				if err := c.Done(ref); err != nil {
					t.Fatal(err)
				}
			}
			env, _ := pinsEnv(t, tc.pins(db), &fakeChunks{})
			r := tagsDo(t, tc.method, env+tc.path, nil, nil)
			var body struct {
				Code    int    `json:"code"`
				Message string `json:"message"`
			}
			if r.status != http.StatusInternalServerError || json.Unmarshal(r.body, &body) != nil || body.Message != tc.msg {
				t.Fatalf("%s %s: %d %s, want 500 %q", tc.method, tc.path, r.status, r.body, tc.msg)
			}
		})
	}
}

// TestPinsForwarded checks that bee gets the pin requests it answers itself:
// HEAD, references it refuses or takes at other lengths, redundancy levels
// it refuses, and every pin request without a pin store.
func TestPinsForwarded(t *testing.T) {
	t.Parallel()
	ref := swarm.RandAddress(t).String()
	type req struct {
		method, path, level string
	}
	served := []req{
		{http.MethodHead, "/pins/" + ref, ""},
		{http.MethodHead, "/pins", ""},
		{http.MethodPut, "/pins/" + ref, ""},
		{http.MethodPost, "/pins/xyz", ""},
		{http.MethodGet, "/pins/abcd", ""},
		{http.MethodDelete, "/pins/" + ref + "00", ""},
		{http.MethodPost, "/pins/" + ref, "5"},
		{http.MethodPost, "/pins/" + ref, "x"},
		{http.MethodGet, "/pins/check?ref=xyz", ""},
		{http.MethodGet, "/pins/check?ref=abcd", ""},
		{http.MethodPost, "/pins/check", ""},
	}
	all := append(slices.Clone(served),
		req{http.MethodGet, "/pins/" + ref, ""},
		req{http.MethodPost, "/pins/" + ref, ""},
		req{http.MethodDelete, "/pins/" + ref, ""},
		req{http.MethodGet, "/pins", ""},
		req{http.MethodGet, "/pins/check", ""},
	)
	for _, tc := range []struct {
		name string
		pins *testPins
		reqs []req
	}{
		{"with a pin store", &testPins{db: newUploadStore(t)}, served},
		{"without", nil, all},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			env, bee := pinsEnv(t, tc.pins, &fakeChunks{})
			for _, q := range tc.reqs {
				h := map[string]string{}
				if q.level != "" {
					h["Swarm-Redundancy-Level"] = q.level
				}
				bee.method = ""
				r := tagsDo(t, q.method, env+q.path, nil, h)
				path, _, _ := strings.Cut(q.path, "?")
				if r.header.Get("X-From-Bee") != "yes" || bee.method != q.method || bee.path != path {
					t.Fatalf("%s %s (level %q): bee got %s %s, want it forwarded", q.method, q.path, q.level, bee.method, bee.path)
				}
			}
		})
	}
}

// TestPinCheckAllOnce checks that one check of every pin runs at a time
// (429 for another), while a check of one pin still runs beside it.
func TestPinCheckAllOnce(t *testing.T) {
	t.Parallel()
	started, release := make(chan struct{}), make(chan struct{})
	ref := swarm.RandAddress(t)
	pins := &testPins{db: newUploadStore(t), check: func(_ context.Context, root swarm.Address, out chan storer.PinStat) {
		defer close(out)
		if root.IsZero() {
			close(started)
			<-release
		}
		out <- storer.PinStat{Ref: ref, Total: 1}
	}}
	env, _ := pinsEnv(t, pins, &fakeChunks{})

	first := make(chan tagsResp, 1)
	go func() { first <- tagsDo(t, http.MethodGet, env+"/pins/check", nil, nil) }()
	<-started

	r := tagsDo(t, http.MethodGet, env+"/pins/check", nil, nil)
	if r.status != http.StatusTooManyRequests || !strings.Contains(string(r.body), "pin integrity check of all pins already running") {
		t.Fatalf("second check of all pins: %d %s, want 429", r.status, r.body)
	}
	if r := tagsDo(t, http.MethodGet, env+"/pins/check?ref="+ref.String(), nil, nil); r.status != http.StatusOK || len(pinLines(t, r.body)) != 1 {
		t.Fatalf("check of one pin beside it: %d %s, want 200 and one line", r.status, r.body)
	}
	close(release)
	if r := <-first; r.status != http.StatusOK || len(pinLines(t, r.body)) != 1 {
		t.Fatalf("first check: %d %s, want 200 and one line", r.status, r.body)
	}
	// Once it is over, another may run (the check reads these anew).
	started, release = make(chan struct{}), make(chan struct{})
	close(release)
	if r := tagsDo(t, http.MethodGet, env+"/pins/check", nil, nil); r.status != http.StatusOK {
		t.Fatalf("check after the first ended: %d %s, want 200", r.status, r.body)
	}
}

// TestPinCheckClientGone checks that the check runs on the request's
// context, so it ends when the client goes away mid-answer.
func TestPinCheckClientGone(t *testing.T) {
	t.Parallel()
	done := make(chan struct{})
	pins := &testPins{db: newUploadStore(t), check: func(ctx context.Context, _ swarm.Address, out chan storer.PinStat) {
		defer close(done)
		defer close(out)
		for {
			select {
			case out <- storer.PinStat{Ref: swarm.RandAddress(t), Total: 1}:
			case <-ctx.Done():
				// As bee's check: it ends with its context.
				return
			}
		}
	}}
	env, _ := pinsEnv(t, pins, &fakeChunks{})

	ctx, cancel := context.WithCancel(t.Context())
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, env+"/pins/check", nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := bufio.NewReader(resp.Body).ReadString('\n'); err != nil {
		t.Fatal(err)
	}
	cancel()
	resp.Body.Close()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the check did not end after the client went away")
	}
}
