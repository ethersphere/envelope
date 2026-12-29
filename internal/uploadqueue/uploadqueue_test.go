// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package uploadqueue_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ethersphere/bee/v2/pkg/log"
	"github.com/ethersphere/bee/v2/pkg/node"
	"github.com/ethersphere/bee/v2/pkg/postage"
	"github.com/ethersphere/bee/v2/pkg/pusher"
	"github.com/ethersphere/bee/v2/pkg/storage"
	chunktesting "github.com/ethersphere/bee/v2/pkg/storage/testing"
	"github.com/ethersphere/bee/v2/pkg/swarm"
	"github.com/ethersphere/bee/v2/pkg/topology"
	"github.com/ethersphere/envelope/internal/uploadqueue"
	"github.com/ethersphere/envelope/internal/uploadstore"
	"github.com/prometheus/client_golang/prometheus"
)

var (
	overlay = swarm.MustParseHexAddress("aa00000000000000000000000000000000000000000000000000000000000000")
	peer    = swarm.MustParseHexAddress("bb00000000000000000000000000000000000000000000000000000000000000")

	errNoPeers = &node.ChunkError{Code: node.ChunkErrorUnavailable, Err: topology.ErrNotFound}
	errNoSync  = &node.ChunkError{Code: node.ChunkErrorUnavailable, Err: pusher.ErrCouldNotSync}
	errInvalid = &node.ChunkError{Code: node.ChunkErrorInvalid, Err: postage.ErrNotUsable}
	errOther   = &node.ChunkError{Code: node.ChunkErrorInternal, Err: errors.New("timeout")}
)

// fakeNode is a node.Chunks.Put that records its calls.
type fakeNode struct {
	// put answers the n-th call, from 1, for the chunk; nil always takes it.
	put func(ctx context.Context, addr swarm.Address, n int) (storer swarm.Address, err error)

	mu    sync.Mutex
	calls map[string][]time.Time // by chunk address
	data  map[string][2][]byte   // data and stamp
}

func (f *fakeNode) Put(ctx context.Context, addr swarm.Address, data, stamp []byte) (*node.UploadReceipt, error) {
	f.mu.Lock()
	if f.calls == nil {
		f.calls, f.data = make(map[string][]time.Time), make(map[string][2][]byte)
	}
	k := addr.ByteString()
	f.calls[k] = append(f.calls[k], time.Now())
	f.data[k] = [2][]byte{data, stamp}
	n := len(f.calls[k])
	f.mu.Unlock()

	from := peer
	if f.put != nil {
		var err error
		if from, err = f.put(ctx, addr, n); err != nil {
			return nil, err
		}
	}
	return &node.UploadReceipt{Address: addr, Storer: from}, nil
}

// times returns when the chunk was put, relative to the first put.
func (f *fakeNode) times(ch swarm.Chunk) []time.Duration {
	f.mu.Lock()
	defer f.mu.Unlock()
	calls := f.calls[ch.Address().ByteString()]
	d := make([]time.Duration, 0, len(calls))
	for _, at := range calls {
		d = append(d, at.Sub(calls[0]))
	}
	return d
}

func openStore(t *testing.T) *uploadstore.Store {
	t.Helper()
	s, err := uploadstore.Open("", 1)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func closeStore(t *testing.T, s *uploadstore.Store) {
	t.Helper()
	if err := s.Close(); err != nil {
		t.Error(err)
	}
	time.Sleep(2 * time.Second) // LevelDB's last goroutine ends after 1 s
}

func start(s uploadqueue.Store, n uploadqueue.Putter) *uploadqueue.Queue {
	return uploadqueue.New(uploadqueue.Options{Store: s, Chunks: n, Overlay: overlay, Logger: log.Noop})
}

// upload stores the chunks as one finished upload and returns its tag.
func upload(t *testing.T, s *uploadstore.Store, chunks ...swarm.Chunk) uint64 {
	t.Helper()
	tag, err := s.NewSession()
	if err != nil {
		t.Fatal(err)
	}
	u, err := s.Upload(context.Background(), false, tag.TagID)
	if err != nil {
		t.Fatal(err)
	}
	for _, ch := range chunks {
		if err := u.Put(context.Background(), ch); err != nil {
			t.Fatal(err)
		}
	}
	if err := u.Done(chunks[0].Address()); err != nil {
		t.Fatal(err)
	}
	return tag.TagID
}

func wantPending(t *testing.T, s *uploadstore.Store, want int) {
	t.Helper()
	n := 0
	err := s.IteratePending(context.Background(), func(uploadstore.PendingChunk) (bool, error) { n++; return false, nil })
	if err != nil {
		t.Fatal(err)
	}
	if n != want {
		t.Errorf("have %d pending chunks, want %d", n, want)
	}
}

func wantTag(t *testing.T, s *uploadstore.Store, id, split, stored, synced uint64) {
	t.Helper()
	tag, err := s.Session(id)
	if err != nil {
		t.Fatal(err)
	}
	if tag.Split != split || tag.Stored != stored || tag.Synced != synced {
		t.Errorf("have split %d, stored %d, synced %d, want %d, %d, %d", tag.Split, tag.Stored, tag.Synced, split, stored, synced)
	}
}

// wantOnlySynced checks that the metrics count n synced chunks and no other
// result.
func wantOnlySynced(t *testing.T, q *uploadqueue.Queue, n float64) {
	t.Helper()
	reg := prometheus.NewRegistry()
	reg.MustRegister(q.Metrics()...)
	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	m := families[0].GetMetric()
	if len(m) != 1 || m[0].GetLabel()[0].GetValue() != "synced" || m[0].GetCounter().GetValue() != n {
		t.Errorf("have metrics %v, want %v synced", m, n)
	}
}

func TestSynced(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s := openStore(t)
		defer closeStore(t, s)
		n := new(fakeNode)
		before := chunktesting.GenerateTestRandomChunks(300)
		first := upload(t, s, before...) // left from before a restart

		q := start(s, n)
		defer q.Close()
		synctest.Wait()
		wantPending(t, s, 0)
		wantTag(t, s, first, 300, 0, 300)

		after := chunktesting.GenerateTestRandomChunks(2)
		second := upload(t, s, after...) // wakes the queue
		synctest.Wait()
		wantPending(t, s, 0)
		wantTag(t, s, second, 2, 0, 2)

		for _, ch := range append(before, after...) {
			if have := n.times(ch); len(have) != 1 {
				t.Fatalf("chunk put %d times, want once", len(have))
			}
			stamp, err := ch.Stamp().MarshalBinary()
			if err != nil {
				t.Fatal(err)
			}
			have := n.data[ch.Address().ByteString()]
			if !bytes.Equal(have[0], ch.Data()) || !bytes.Equal(have[1], stamp) {
				t.Fatal("chunk put with other data or stamp")
			}
		}
		wantOnlySynced(t, q, 302)
	})
}

// TestResults checks when a chunk is tried again, when it is given up, and
// what its tag then counts.
func TestResults(t *testing.T) {
	t.Parallel()

	const s = time.Second
	fail := func(times int, err error) func(context.Context, swarm.Address, int) (swarm.Address, error) {
		return func(_ context.Context, _ swarm.Address, n int) (swarm.Address, error) {
			if n <= times {
				return swarm.ZeroAddress, err
			}
			return peer, nil
		}
	}
	for _, tc := range []struct {
		name           string
		put            func(context.Context, swarm.Address, int) (swarm.Address, error)
		stored, synced uint64
		want           []time.Duration // when it was put
	}{
		{"kept by the node", func(context.Context, swarm.Address, int) (swarm.Address, error) { return overlay, nil }, 1, 1, []time.Duration{0}},
		{"no peers", fail(8, errNoPeers), 0, 1, []time.Duration{0, 5 * s, 10 * s, 15 * s, 20 * s, 25 * s, 30 * s, 35 * s, 40 * s}},
		{"postage not synced", fail(1, &node.ChunkError{Code: node.ChunkErrorUnavailable, Err: node.ErrPostageNotSynced}), 0, 1, []time.Duration{0, 5 * s}},
		{"internal", fail(8, errOther), 0, 1, []time.Duration{0, s, 2 * s, 3 * s, 4 * s, 5 * s, 6 * s, 7 * s, 8 * s}},
		{"not a chunk error", fail(1, errors.New("fail")), 0, 1, []time.Duration{0, s}},
		{"no storer at first", fail(5, errNoSync), 0, 1, []time.Duration{0, 5 * s, 10 * s, 15 * s, 20 * s, 25 * s}},
		{"no storer", fail(100, errNoSync), 0, 0, []time.Duration{0, 5 * s, 10 * s, 15 * s, 20 * s, 25 * s}},
		{"invalid", fail(100, errInvalid), 0, 0, []time.Duration{0}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				s := openStore(t)
				defer closeStore(t, s)
				n := &fakeNode{put: tc.put}
				q := start(s, n)
				defer q.Close()

				ch := chunktesting.GenerateTestRandomChunk()
				id := upload(t, s, ch)
				time.Sleep(10 * time.Minute)
				synctest.Wait()

				if have := n.times(ch); fmt.Sprint(have) != fmt.Sprint(tc.want) {
					t.Errorf("chunk put at %v, want %v", have, tc.want)
				}
				wantPending(t, s, 0)
				wantTag(t, s, id, 1, tc.stored, tc.synced)
			})
		})
	}
}

// TestFailingChunksDoNotBlock checks that more chunks that fail than there
// are slots only slow down the others.
func TestFailingChunksDoNotBlock(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s := openStore(t)
		defer closeStore(t, s)
		bad := chunktesting.GenerateTestRandomChunks(200)
		isBad := make(map[string]bool)
		for _, ch := range bad {
			isBad[ch.Address().ByteString()] = true
		}
		var running, most atomic.Int64
		n := &fakeNode{put: func(_ context.Context, addr swarm.Address, _ int) (swarm.Address, error) {
			most.Store(max(most.Load(), running.Add(1)))
			defer running.Add(-1)
			time.Sleep(100 * time.Millisecond)
			if isBad[addr.ByteString()] {
				return swarm.ZeroAddress, errOther
			}
			return peer, nil
		}}
		upload(t, s, bad...)
		good := upload(t, s, chunktesting.GenerateTestRandomChunks(500)...)
		q := start(s, n)
		defer q.Close()

		time.Sleep(time.Minute)
		synctest.Wait()
		wantTag(t, s, good, 500, 0, 500)
		wantPending(t, s, len(bad))
		if have := most.Load(); have != pusher.ConcurrentPushes {
			t.Errorf("have %d puts at once, want %d", have, pusher.ConcurrentPushes)
		}
		if have := len(n.times(bad[0])); have < 10 {
			t.Errorf("failing chunk put %d times in a minute, want it tried again", have)
		}
	})
}

// TestClose checks that Close cuts the puts short and leaves their chunks,
// without counting the try, for the next queue.
func TestClose(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s := openStore(t)
		defer closeStore(t, s)
		chunks := chunktesting.GenerateTestRandomChunks(200)
		id := upload(t, s, chunks...)
		done := chunks[0].Address()
		blocked := &fakeNode{put: func(ctx context.Context, addr swarm.Address, _ int) (swarm.Address, error) {
			<-ctx.Done()
			if addr.Equal(done) { // taken just before the end
				return peer, nil
			}
			return swarm.ZeroAddress, &node.ChunkError{Code: node.ChunkErrorInternal, Err: ctx.Err()}
		}}
		q := start(s, blocked)
		synctest.Wait()
		begin := time.Now()
		if err := q.Close(); err != nil {
			t.Fatal(err)
		}
		if d := time.Since(begin); d != 0 {
			t.Errorf("close took %v", d)
		}
		wantPending(t, s, len(chunks)-1)
		wantTag(t, s, id, 200, 0, 1)
		wantOnlySynced(t, q, 1)

		q = start(s, new(fakeNode))
		defer q.Close()
		synctest.Wait()
		wantPending(t, s, 0)
		wantTag(t, s, id, 200, 0, 200)
	})
}

func TestStabilized(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s := openStore(t)
		defer closeStore(t, s)
		id := upload(t, s, chunktesting.GenerateTestRandomChunk())
		var stabilized atomic.Bool
		o := uploadqueue.Options{Store: s, Chunks: new(fakeNode), Stabilized: stabilized.Load, Logger: log.Noop}

		if err := uploadqueue.New(o).Close(); err != nil { // during the warmup
			t.Fatal(err)
		}
		q := uploadqueue.New(o)
		defer q.Close()
		time.Sleep(time.Minute)
		wantTag(t, s, id, 1, 0, 0)
		stabilized.Store(true)
		time.Sleep(time.Second)
		synctest.Wait()
		wantTag(t, s, id, 1, 0, 1)
	})
}

// TestDoneMeanwhile checks that a chunk that was done after the queue read it
// is not handed over again.
func TestDoneMeanwhile(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s := openStore(t)
		defer closeStore(t, s)
		upload(t, s, chunktesting.GenerateTestRandomChunk())
		n := new(fakeNode)
		q := start(staleStore{s}, n)
		defer q.Close()
		synctest.Wait()
		if len(n.calls) != 0 {
			t.Error("chunk that was done handed over")
		}
	})
}

// staleStore gives out chunks that are done.
type staleStore struct{ *uploadstore.Store }

func (s staleStore) IteratePending(ctx context.Context, fn func(uploadstore.PendingChunk) (bool, error)) error {
	return s.Store.IteratePending(ctx, func(p uploadstore.PendingChunk) (bool, error) {
		if err := s.Report(p, storage.ChunkSynced); err != nil {
			return true, err
		}
		return fn(p)
	})
}

// failingStore fails its first read, look up and report.
type failingStore struct {
	*uploadstore.Store
	reads, lookups, reports atomic.Int64
}

func (f *failingStore) IteratePending(ctx context.Context, fn func(uploadstore.PendingChunk) (bool, error)) error {
	if f.reads.Add(1) == 1 {
		return errors.New("fail")
	}
	return f.Store.IteratePending(ctx, fn)
}

func (f *failingStore) IsPending(p uploadstore.PendingChunk) (bool, error) {
	if f.lookups.Add(1) == 1 {
		return false, errors.New("fail")
	}
	return f.Store.IsPending(p)
}

func (f *failingStore) Report(p uploadstore.PendingChunk, state storage.ChunkState) error {
	if f.reports.Add(1) == 1 {
		return errors.New("fail")
	}
	return f.Store.Report(p, state)
}

func TestStoreErrors(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s := openStore(t)
		defer closeStore(t, s)
		id := upload(t, s, chunktesting.GenerateTestRandomChunk())
		q := start(&failingStore{Store: s}, new(fakeNode))
		defer q.Close()
		time.Sleep(time.Minute)
		synctest.Wait()
		wantPending(t, s, 0)
		wantTag(t, s, id, 1, 0, 1)
	})
}
