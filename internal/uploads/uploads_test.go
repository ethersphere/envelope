// Copyright 2026 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package uploads_test

import (
	"context"
	"errors"
	"math"
	"slices"
	"strconv"
	"sync"
	"testing"

	"github.com/ethersphere/bee/v2/pkg/log"
	"github.com/ethersphere/bee/v2/pkg/node"
	"github.com/ethersphere/bee/v2/pkg/storage"
	chunktesting "github.com/ethersphere/bee/v2/pkg/storage/testing"
	"github.com/ethersphere/bee/v2/pkg/storer"
	"github.com/ethersphere/bee/v2/pkg/swarm"
	"github.com/ethersphere/envelope/internal/uploads"
	"github.com/ethersphere/envelope/internal/uploadstore"
)

var errTest = errors.New("test")

// pinning is bee's pin store, with errors to inject.
type pinning struct {
	*storer.DB
	newErr, hasErr, putErr, doneErr error
}

func (p *pinning) CheckPins(context.Context, log.Logger, swarm.Address, chan storer.PinStat) {
	panic("not used")
}

func (p *pinning) HasPin(root swarm.Address) (bool, error) {
	if p.hasErr != nil {
		return false, p.hasErr
	}
	return p.DB.HasPin(root)
}

func (p *pinning) NewCollection(ctx context.Context) (storer.PutterSession, error) {
	if p.newErr != nil {
		return nil, p.newErr
	}
	s, err := p.DB.NewCollection(ctx)
	return &collection{PutterSession: s, pins: p}, err
}

type collection struct {
	storer.PutterSession
	pins *pinning
}

func (c *collection) Put(ctx context.Context, ch swarm.Chunk) error {
	if c.pins.putErr != nil {
		return c.pins.putErr
	}
	return c.PutterSession.Put(ctx, ch)
}

func (c *collection) Done(root swarm.Address) error {
	if c.pins.doneErr != nil {
		return c.pins.doneErr
	}
	return c.PutterSession.Done(root)
}

type stores struct {
	*uploads.Uploads
	own  *uploadstore.Store
	bee  *storer.DB
	pins *pinning
}

func newBee(t *testing.T) *storer.DB {
	t.Helper()
	db, err := storer.New(context.Background(), "", nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func newStores(t *testing.T) stores {
	t.Helper()
	own, err := uploadstore.Open("", uploads.FirstTag)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := own.Close(); err != nil {
			t.Error(err)
		}
	})
	db := newBee(t)
	pins := &pinning{DB: db}
	return stores{Uploads: uploads.New(uploads.Options{Own: own, Node: db, Pins: pins}), own: own, bee: db, pins: pins}
}

func newTag(t *testing.T, s node.Uploads) uint64 {
	t.Helper()
	tag, err := s.NewSession()
	if err != nil {
		t.Fatal(err)
	}
	return tag.TagID
}

func start(t *testing.T, s node.Uploads, pin bool, tag uint64) storer.PutterSession {
	t.Helper()
	u, err := s.Upload(context.Background(), pin, tag)
	if err != nil {
		t.Fatal(err)
	}
	return u
}

func put(t *testing.T, u storage.Putter, chunks ...swarm.Chunk) {
	t.Helper()
	for _, ch := range chunks {
		if err := u.Put(context.Background(), ch); err != nil {
			t.Fatal(err)
		}
	}
}

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func wantSplit(t *testing.T, s node.Uploads, tag, want uint64) {
	t.Helper()
	info, err := s.Session(tag)
	check(t, err)
	if info.TagID != tag || info.Split != want {
		t.Fatalf("have tag %d, split %d, want tag %d, split %d", info.TagID, info.Split, tag, want)
	}
}

// wantPending checks how many chunks wait in the envelope's store.
func wantPending(t *testing.T, s stores, want int) {
	t.Helper()
	have := 0
	check(t, s.own.IteratePending(context.Background(), func(uploadstore.PendingChunk) (bool, error) {
		have++
		return false, nil
	}))
	if have != want {
		t.Fatalf("have %d pending chunks, want %d", have, want)
	}
}

// wantPin checks that root is pinned in bee with exactly the chunks.
func wantPin(t *testing.T, db *storer.DB, root swarm.Address, chunks ...swarm.Chunk) {
	t.Helper()
	var have []string
	want := make([]string, 0, len(chunks))
	check(t, db.IteratePinCollection(root, func(a swarm.Address) (bool, error) {
		have = append(have, a.String())
		return false, nil
	}))
	for _, ch := range chunks {
		want = append(want, ch.Address().String())
		if _, err := db.ChunkStore().Get(context.Background(), ch.Address()); err != nil {
			t.Fatalf("pinned chunk is not in bee: %v", err)
		}
	}
	slices.Sort(have)
	slices.Sort(want)
	if !slices.Equal(have, want) {
		t.Fatalf("pinned %v, want %v", have, want)
	}
}

func wantPins(t *testing.T, db *storer.DB, want int) {
	t.Helper()
	pins, err := db.Pins()
	check(t, err)
	if len(pins) != want {
		t.Fatalf("have %d pins, want %d", len(pins), want)
	}
}

// wantNoChunks checks that bee keeps none of the chunks.
func wantNoChunks(t *testing.T, db *storer.DB, chunks ...swarm.Chunk) {
	t.Helper()
	for _, ch := range chunks {
		if has, err := db.ChunkStore().Has(context.Background(), ch.Address()); err != nil || has {
			t.Fatalf("chunk in bee's store: %t, error %v", has, err)
		}
	}
}

func TestTags(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	s := newStores(t)
	chunks := chunktesting.GenerateTestRandomChunks(3)

	old := newTag(t, s.bee)
	tag := newTag(t, s)
	if old != 1 || tag != uploads.FirstTag {
		t.Fatalf("have tags %d and %d, want 1 and %d", old, tag, uploads.FirstTag)
	}

	u := start(t, s, false, tag)
	put(t, u, chunks[:2]...)
	check(t, u.Done(chunks[0].Address()))
	wantSplit(t, s, tag, 2)
	wantPending(t, s, 2)
	wantNoChunks(t, s.bee, chunks...)

	u = start(t, s, false, old)
	put(t, u, chunks[2])
	check(t, u.Done(chunks[2].Address()))
	wantSplit(t, s, old, 1)
	wantSplit(t, s.bee, old, 1)
	wantPending(t, s, 2) // the other one went to bee

	for _, id := range []uint64{old, tag} {
		check(t, s.DeleteSession(id))
		if _, err := s.Session(id); !errors.Is(err, storage.ErrNotFound) {
			t.Errorf("deleted tag %d: have error %v, want %v", id, err, storage.ErrNotFound)
		}
	}
	for _, id := range []uint64{old, tag, uploads.FirstTag - 1, math.MaxUint64} {
		for _, pin := range []bool{false, true} {
			if _, err := s.Upload(ctx, pin, id); !errors.Is(err, storage.ErrNotFound) {
				t.Errorf("upload to missing tag %d, pin %t: have error %v, want %v", id, pin, err, storage.ErrNotFound)
			}
		}
	}
	if _, err := s.Upload(ctx, false, 0); err == nil {
		t.Error("upload without a tag: no error")
	}
}

// TestNewTagsInNode checks that the envelope's store takes no new tags then,
// while the ones it has stay usable.
func TestNewTagsInNode(t *testing.T) {
	t.Parallel()
	s := newStores(t)
	tag := newTag(t, s)
	s.Uploads = uploads.New(uploads.Options{Own: s.own, Node: s.bee, Pins: s.pins, NewTagsInNode: true})
	if id := newTag(t, s); id != 1 {
		t.Fatalf("have tag %d, want 1, the node's first", id)
	}
	ch := chunktesting.GenerateTestRandomChunk()
	u := start(t, s, false, tag)
	put(t, u, ch)
	check(t, u.Done(ch.Address()))
	wantSplit(t, s, tag, 1)
	wantPending(t, s, 1)
}

// TestListTags compares every page with a list of all tags.
func TestListTags(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	s := newStores(t)

	const n = 1100
	all := make([]uint64, 0, 2*n)
	for range n { // more than a page in each store
		all = append(all, newTag(t, s.bee), newTag(t, s))
	}
	slices.SortFunc(all, func(a, b uint64) int {
		if strconv.FormatUint(a, 10) < strconv.FormatUint(b, 10) {
			return -1
		}
		return 1
	})
	afters := []uint64{0, 1, 10, 100, 1000, 1001, 1100, 2, 999, 5000, uploads.FirstTag, uploads.FirstTag + 500, uploads.FirstTag + 1099, 2_000_000_000}
	for _, after := range afters {
		rest := all
		if after != 0 {
			rest = nil
			for _, id := range all {
				if strconv.FormatUint(id, 10) > strconv.FormatUint(after, 10) {
					rest = append(rest, id)
				}
			}
		}
		for _, offset := range []int{-1, 0, 1, 7, 999, 1000, 1500, 2199, 2200, math.MaxInt} {
			for _, limit := range []int{-1, 0, 1, 10, 1000, 5000, math.MaxInt} {
				from := min(max(offset, 0), len(rest))
				want := rest[from:min(from+min(max(limit, 0), 1000), len(rest))]
				tags, err := s.ListSessions(ctx, after, offset, limit)
				check(t, err)
				have := make([]uint64, 0, len(tags))
				for _, tag := range tags {
					have = append(have, tag.TagID)
				}
				if !slices.Equal(have, want) {
					t.Fatalf("after %d, offset %d, limit %d: have %d tags, want %d, or in another order", after, offset, limit, len(have), len(want))
				}
			}
		}
	}

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	for _, limit := range []int{0, 1} {
		if _, err := s.ListSessions(canceled, 0, 0, limit); !errors.Is(err, context.Canceled) {
			t.Errorf("have error %v, want %v", err, context.Canceled)
		}
	}
}

// TestPinAsBee runs the same pinned uploads on bee's store and on the two
// joined: the pins must be the same.
func TestPinAsBee(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		open func(*testing.T) (node.Uploads, *storer.DB)
	}{
		{"bee", func(t *testing.T) (node.Uploads, *storer.DB) { t.Helper(); db := newBee(t); return db, db }},
		{"joined", func(t *testing.T) (node.Uploads, *storer.DB) { t.Helper(); s := newStores(t); return s, s.bee }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			s, db := tc.open(t)
			chunks := chunktesting.GenerateTestRandomChunks(8)
			tag := newTag(t, s)

			u := start(t, s, true, tag)
			put(t, u, chunks[:3]...)
			put(t, u, chunks[0])
			wantPins(t, db, 0)
			check(t, u.Done(chunks[0].Address()))
			check(t, u.Cleanup()) // after done: ignored
			wantPins(t, db, 1)
			wantPin(t, db, chunks[0].Address(), chunks[:3]...)
			wantSplit(t, s, tag, 4)

			u = start(t, s, true, tag) // pinned already
			put(t, u, chunks[:3]...)
			check(t, u.Done(chunks[0].Address()))
			wantPins(t, db, 1)
			wantPin(t, db, chunks[0].Address(), chunks[:3]...)
			wantSplit(t, s, tag, 7)

			u = start(t, s, true, tag) // several roots, as POST /grantee
			put(t, u, chunks[3:6]...)
			for _, ch := range chunks[3:6] {
				check(t, u.Done(ch.Address()))
			}
			wantPins(t, db, 4)
			for _, ch := range chunks[3:6] {
				wantPin(t, db, ch.Address(), chunks[3:6]...)
			}

			u = start(t, s, true, tag) // dropped
			put(t, u, chunks[6])
			check(t, u.Cleanup())
			wantPins(t, db, 4)
			wantNoChunks(t, db, chunks[6])
			wantSplit(t, s, tag, 10)

			u = start(t, s, true, tag) // a pin needs a root
			put(t, u, chunks[7])
			if err := u.Done(swarm.ZeroAddress); err == nil {
				t.Error("pin without a root: no error")
			}
			check(t, u.Cleanup())
			wantPins(t, db, 4)

			check(t, db.DeletePin(context.Background(), chunks[0].Address()))
			wantPins(t, db, 3)
		})
	}
}

func TestPin(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	t.Run("chunks go to both", func(t *testing.T) {
		t.Parallel()
		s := newStores(t)
		chunks := chunktesting.GenerateTestRandomChunks(3)
		u := start(t, s, true, newTag(t, s))
		put(t, u, chunks...)
		wantPending(t, s, 0)
		check(t, u.Done(chunks[0].Address()))
		wantPending(t, s, 3)
		wantPin(t, s.bee, chunks[0].Address(), chunks...)
	})

	t.Run("under an old tag", func(t *testing.T) {
		t.Parallel()
		s := newStores(t)
		chunks := chunktesting.GenerateTestRandomChunks(3)
		u := start(t, s, true, newTag(t, s.bee))
		put(t, u, chunks...)
		check(t, u.Done(chunks[0].Address()))
		wantPending(t, s, 0)
		wantPin(t, s.bee, chunks[0].Address(), chunks...)
	})

	t.Run("no collection", func(t *testing.T) {
		t.Parallel()
		s := newStores(t)
		s.pins.newErr = errTest
		if _, err := s.Upload(ctx, true, newTag(t, s)); !errors.Is(err, errTest) {
			t.Fatalf("have error %v, want %v", err, errTest)
		}
	})

	t.Run("put fails", func(t *testing.T) {
		t.Parallel()
		s := newStores(t)
		ch := chunktesting.GenerateTestRandomChunk()
		u := start(t, s, true, newTag(t, s))
		s.pins.putErr = errTest
		if err := u.Put(ctx, ch); !errors.Is(err, errTest) {
			t.Fatalf("have error %v, want %v", err, errTest)
		}
		check(t, u.Cleanup())
		wantPending(t, s, 0)
		if _, err := s.own.Get(ctx, ch.Address()); !errors.Is(err, storage.ErrNotFound) {
			t.Errorf("dropped chunk: have error %v, want %v", err, storage.ErrNotFound)
		}
	})

	t.Run("no stamp", func(t *testing.T) {
		t.Parallel()
		s := newStores(t)
		ch := chunktesting.GenerateTestRandomChunk()
		ch = swarm.NewChunk(ch.Address(), ch.Data())
		u := start(t, s, true, newTag(t, s))
		if err := u.Put(ctx, ch); err == nil {
			t.Error("no error")
		}
		wantNoChunks(t, s.bee, ch) // not pinned if it can't be uploaded
		check(t, u.Cleanup())
	})

	t.Run("done fails", func(t *testing.T) {
		t.Parallel()
		for _, hasErr := range []error{nil, errors.New("has pin")} {
			s := newStores(t)
			ch := chunktesting.GenerateTestRandomChunk()
			u := start(t, s, true, newTag(t, s))
			put(t, u, ch)
			s.pins.doneErr, s.pins.hasErr = errTest, hasErr
			err := u.Done(ch.Address())
			if !errors.Is(err, errTest) || hasErr != nil && !errors.Is(err, hasErr) {
				t.Fatalf("have error %v, want %v and %v", err, errTest, hasErr)
			}
			check(t, u.Cleanup())
			wantPins(t, s.bee, 0)
			wantNoChunks(t, s.bee, ch)
			wantPending(t, s, 1) // as in bee, the upload itself went through
		}
	})

	t.Run("done after cleanup", func(t *testing.T) {
		t.Parallel()
		s := newStores(t)
		ch := chunktesting.GenerateTestRandomChunk()
		u := start(t, s, true, newTag(t, s))
		put(t, u, ch)
		check(t, u.Cleanup())
		if err := u.Done(ch.Address()); !errors.Is(err, uploadstore.ErrSessionEnded) {
			t.Fatalf("have error %v, want %v", err, uploadstore.ErrSessionEnded)
		}
		wantPins(t, s.bee, 0)
	})
}

// TestPinSameContent pins the same content in uploads that run at once: all
// succeed and it is pinned once.
func TestPinSameContent(t *testing.T) {
	t.Parallel()
	s := newStores(t)
	chunks := chunktesting.GenerateTestRandomChunks(20)
	root := chunks[0].Address()

	const n = 8
	sessions := make([]storer.PutterSession, n)
	for i := range sessions {
		sessions[i] = start(t, s, true, newTag(t, s))
	}
	errs := make([]error, n)
	var wg sync.WaitGroup
	for i, u := range sessions {
		wg.Go(func() {
			for _, ch := range chunks {
				if err := u.Put(context.Background(), ch); err != nil {
					errs[i] = err
					return
				}
			}
			errs[i] = u.Done(root)
		})
	}
	wg.Wait()
	check(t, errors.Join(errs...))
	wantPins(t, s.bee, 1)
	wantPin(t, s.bee, root, chunks...)
	check(t, s.bee.DeletePin(context.Background(), root))
	wantNoChunks(t, s.bee, chunks...) // nothing left of the other collections
}
