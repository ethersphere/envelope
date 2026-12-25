// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package envapi

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"testing"
	"time"

	"github.com/ethersphere/bee/v2/pkg/cac"
	"github.com/ethersphere/bee/v2/pkg/node"
	"github.com/ethersphere/bee/v2/pkg/postage"
	"github.com/ethersphere/bee/v2/pkg/pusher"
	"github.com/ethersphere/bee/v2/pkg/storage"
	"github.com/ethersphere/bee/v2/pkg/swarm"
	"github.com/ethersphere/bee/v2/pkg/topology"
	"github.com/spf13/viper"
)

// noPeersFirst is a node service whose Put has no peer for the first calls.
type noPeersFirst struct {
	node.Chunks
	noPeers int
	err     error // what Put answers once there are peers
	calls   int
}

func (n *noPeersFirst) Put(_ context.Context, addr swarm.Address, _, _ []byte) (*node.UploadReceipt, error) {
	n.calls++
	if n.calls <= n.noPeers {
		return nil, &node.ChunkError{Address: addr, Code: node.ChunkErrorUnavailable, Err: topology.ErrNotFound}
	}
	if n.err != nil {
		return nil, n.err
	}
	return &node.UploadReceipt{Address: addr}, nil
}

// TestWaitForPeers checks that a put waits for peers as bee's direct upload
// does: it tries again while the node has no peer to push to, until the
// request ends, and returns any other answer at once.
func TestWaitForPeers(t *testing.T) {
	t.Parallel()

	addr := swarm.RandAddress(t)
	errOther := &node.ChunkError{Address: addr, Code: node.ChunkErrorUnavailable, Err: pusher.ErrCouldNotSync}

	t.Run("peers come", func(t *testing.T) {
		t.Parallel()
		n := &noPeersFirst{noPeers: 3}
		receipt, err := waitForPeers{Chunks: n, delay: time.Millisecond}.Put(t.Context(), addr, nil, nil)
		if err != nil || receipt == nil || n.calls != 4 {
			t.Fatalf("got %v, %v after %d calls; want a receipt after 4", receipt, err, n.calls)
		}
	})

	t.Run("other errors at once", func(t *testing.T) {
		t.Parallel()
		n := &noPeersFirst{err: errOther}
		_, err := waitForPeers{Chunks: n, delay: time.Millisecond}.Put(t.Context(), addr, nil, nil)
		if !errors.Is(err, pusher.ErrCouldNotSync) || n.calls != 1 {
			t.Fatalf("got %v after %d calls; want the error after 1", err, n.calls)
		}
	})

	t.Run("until the request ends", func(t *testing.T) {
		t.Parallel()
		n := &noPeersFirst{noPeers: 1 << 30}
		ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
		defer cancel()
		_, err := waitForPeers{Chunks: n, delay: time.Millisecond}.Put(ctx, addr, nil, nil)
		if !errors.Is(err, context.DeadlineExceeded) || n.calls < 2 {
			t.Fatalf("got %v after %d calls; want the deadline after more than one", err, n.calls)
		}
	})
}

// TestPutRejectedWhileSyncing checks that while the node's postage sync
// runs, a put the node answers UNAVAILABLE for a batch it doesn't know yet,
// or thinks too new, gets bee's answer for an unknown or unusable batch, as
// bee's API checks batches without waiting for the sync. Other UNAVAILABLE
// answers stay failed pushes.
func TestPutRejectedWhileSyncing(t *testing.T) {
	t.Parallel()

	addr := swarm.RandAddress(t)
	unavailable := func(err error) error {
		return &node.ChunkError{Address: addr, Code: node.ChunkErrorUnavailable, Err: err}
	}
	unknown := unavailable(fmt.Errorf("%w: get batch: %w", node.ErrPostageNotSynced, storage.ErrNotFound))
	tooNew := unavailable(fmt.Errorf("%w: batch too new: %w", node.ErrPostageNotSynced, postage.ErrNotUsable))
	couldNotSync := unavailable(pusher.ErrCouldNotSync)

	for _, tc := range []struct {
		name       string
		got        func(error) (int, string)
		err        error
		wantStatus int
		wantMsg    string
	}{
		{name: "chunks, unknown batch", got: chunkUploadError, err: unknown, wantStatus: http.StatusBadRequest, wantMsg: "invalid batch id"},
		{name: "chunks, too new", got: chunkUploadError, err: tooNew, wantStatus: http.StatusUnprocessableEntity, wantMsg: msgBatchNotUsable},
		{name: "chunks, could not sync", got: chunkUploadError, err: couldNotSync, wantStatus: http.StatusInternalServerError, wantMsg: msgCouldNotSync},
		{name: "soc, unknown batch", got: socUploadError, err: unknown, wantStatus: http.StatusBadRequest, wantMsg: "invalid batch id"},
		{name: "soc, too new", got: socUploadError, err: tooNew, wantStatus: http.StatusUnprocessableEntity, wantMsg: msgBatchNotUsable},
		{name: "bytes, too new", got: bytesPushError, err: tooNew, wantStatus: http.StatusUnprocessableEntity, wantMsg: msgBatchNotUsable},
		{name: "bytes, could not sync", got: bytesPushError, err: couldNotSync, wantStatus: http.StatusInternalServerError, wantMsg: msgCouldNotSync},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			status, msg := tc.got(tc.err)
			if status != tc.wantStatus || msg != tc.wantMsg {
				t.Fatalf("got %d %q, want %d %q", status, msg, tc.wantStatus, tc.wantMsg)
			}
		})
	}
}

// TestStartWaitsForPeers checks that the envelope wraps the node's service
// so its in-process uploads wait for peers: a POST /chunks the node first
// can't push for lack of peers is answered 201 once it can.
func TestStartWaitsForPeers(t *testing.T) {
	t.Parallel()

	ch, err := cac.New([]byte("waits for peers"))
	if err != nil {
		t.Fatal(err)
	}
	chunks := &noPeersFirst{noPeers: 2}
	cfg := viper.New()
	cfg.Set(optionEnvelopeAPIAddr, "127.0.0.1:0")
	cfg.Set(optionBeeAPIAddr, "127.0.0.1:1") // nothing is proxied
	s := &Server{noPeerRetry: time.Millisecond}
	addr, err := s.start(t.Context(), &node.Bee{
		Chunks:        chunks,
		Overlay:       swarm.RandAddress(t),
		Stabilized:    func() bool { return true },
		Stamping:      &node.Stamping{},
		Uploads:       newUploadStore(t),
		Pinning:       &testPins{},
		Cache:         discardPutter{},
		Stewardship:   &fakeStewardship{},
		AccessControl: &node.AccessControl{},
	}, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Stop() })

	resp := postChunk(t, nil, "http://"+addr, ch.Data(), map[string]string{"Swarm-Postage-Stamp": hex.EncodeToString(testStamp(t))})
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusCreated || chunks.calls != 3 {
		t.Fatalf("got %d after %d puts, want 201 after 3", resp.StatusCode, chunks.calls)
	}
	// Each try is a call to the node of its own in the metrics.
	want := map[string]uint64{
		"op=put result=ok transport=in_process":          1,
		"op=put result=unavailable transport=in_process": 2,
	}
	if got := histogramCounts(t, s.metrics.nodeCallDuration); !maps.Equal(got, want) {
		t.Fatalf("counted calls = %v, want %v", got, want)
	}
}
